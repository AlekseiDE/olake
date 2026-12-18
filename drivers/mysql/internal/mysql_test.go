package driver

import (
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/mysql/internal/binlog"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// mysqlPointWKB builds what MySQL returns for a geometry column: a 4-byte SRID
// prefix followed by little-endian WKB.
func mysqlPointWKB(x, y float64) []byte {
	b := []byte{0, 0, 0, 0}
	b = append(b, 1) // little-endian byte order marker
	b = binary.LittleEndian.AppendUint32(b, 1)
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
	return binary.LittleEndian.AppendUint64(b, math.Float64bits(y))
}

func TestDataTypeConverter(t *testing.T) {
	decimal, err := typeutils.ReformatDecimal(types.DecimalOf(10, 2), "123.45")
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		// columnType as MySQL reports it; "unsigned <type>" for UNSIGNED columns.
		columnType string
		value      any
		// stateVersion overrides constants.LoadedStateVersion; nil means the latest.
		stateVersion *int
		expected     any
		expectedErr  error
		wantErr      bool
	}{
		// ===== unsigned tinyint: binlog int8 bits read back as 0-255, mapped to Int32 =====
		{
			name:       "unsigned tinyint zero",
			columnType: "unsigned tinyint",
			value:      int8(0),
			expected:   int32(0),
		},
		{
			name:       "unsigned tinyint signed max",
			columnType: "unsigned tinyint",
			value:      int8(math.MaxInt8),
			expected:   int32(math.MaxInt8),
		},
		// the sign bit alone is the midpoint of the unsigned range
		{
			name:       "unsigned tinyint sign bit",
			columnType: "unsigned tinyint",
			value:      int8(math.MinInt8),
			expected:   int32(-math.MinInt8),
		},
		{
			name:       "unsigned tinyint max",
			columnType: "unsigned tinyint",
			value:      int8(-1),
			expected:   int32(math.MaxUint8),
		},

		// ===== unsigned smallint: int16 bits read back as 0-65535, mapped to Int32 =====
		{
			name:       "unsigned smallint signed max",
			columnType: "unsigned smallint",
			value:      int16(math.MaxInt16),
			expected:   int32(math.MaxInt16),
		},
		{
			name:       "unsigned smallint sign bit",
			columnType: "unsigned smallint",
			value:      int16(math.MinInt16),
			expected:   int32(-math.MinInt16),
		},
		{
			name:       "unsigned smallint max",
			columnType: "unsigned smallint",
			value:      int16(-1),
			expected:   int32(math.MaxUint16),
		},

		// ===== unsigned mediumint: 3-byte range, still mapped to Int32 =====
		{
			name:       "unsigned mediumint zero",
			columnType: "unsigned mediumint",
			value:      int32(0),
			expected:   int32(0),
		},
		{
			name:       "unsigned mediumint last value not sign extended",
			columnType: "unsigned mediumint",
			value:      int32(8388607),
			expected:   int32(8388607),
		},
		// mediumint is 3 bytes wide but arrives in a 4-byte int32, so from 8388608 up go-mysql
		// pads the top byte with the sign bit; only masking to the storage width recovers the value
		{
			name:       "unsigned mediumint sign bit",
			columnType: "unsigned mediumint",
			value:      int32(-8388608),
			expected:   int32(8388608),
		},
		{
			name:       "unsigned mediumint sign bit plus one",
			columnType: "unsigned mediumint",
			value:      int32(-8388607),
			expected:   int32(8388609),
		},
		{
			name:       "unsigned mediumint max minus one",
			columnType: "unsigned mediumint",
			value:      int32(-2),
			expected:   int32(16777214),
		},
		{
			// go-mysql hands back the sign-extended 3-byte value, not 16777215
			name:       "unsigned mediumint max",
			columnType: "unsigned mediumint",
			value:      int32(-1),
			expected:   int32(16777215),
		},
		{
			// a value that never went through the binlog is already correct and must survive the mask
			name:       "unsigned mediumint already unsigned",
			columnType: "unsigned mediumint",
			value:      int32(16777215),
			expected:   int32(16777215),
		},

		// ===== unsigned int/integer: int32 bits read back as 0-4294967295, mapped to Int64 =====
		{
			name:       "unsigned int signed max",
			columnType: "unsigned int",
			value:      int32(math.MaxInt32),
			expected:   int64(math.MaxInt32),
		},
		{
			name:       "unsigned int sign bit",
			columnType: "unsigned int",
			value:      int32(math.MinInt32),
			expected:   int64(-math.MinInt32),
		},
		{
			name:       "unsigned int max",
			columnType: "unsigned int",
			value:      int32(-1),
			expected:   int64(math.MaxUint32),
		},
		{
			name:       "unsigned integer max",
			columnType: "unsigned integer",
			value:      int32(-1),
			expected:   int64(math.MaxUint32),
		},
		// column types arrive in mixed case from some code paths
		{
			name:       "unsigned int uppercase column type",
			columnType: "UNSIGNED INT",
			value:      int32(-1),
			expected:   int64(math.MaxUint32),
		},

		// ===== unsigned bigint: no int64 headroom left, so the bits survive as-is =====
		{
			name:       "unsigned bigint small value",
			columnType: "unsigned bigint",
			value:      int64(42),
			expected:   int64(42),
		},
		// TODO: olake has no uint64 data type, so BIGINT UNSIGNED past MaxInt64 stays wrapped
		// negative -- the cases below pin that loss, they are not the values MySQL stored
		{
			// should be uint64(math.MaxUint64): these bits are BIGINT UNSIGNED's 2^64-1
			name:       "unsigned bigint above max int64",
			columnType: "unsigned bigint",
			value:      int64(-1),
			expected:   int64(-1),
		},
		{
			// should be uint64(1<<63): the sign bit alone is 2^63, the midpoint of the range
			name:       "unsigned bigint min int64",
			columnType: "unsigned bigint",
			value:      int64(math.MinInt64),
			expected:   int64(math.MinInt64),
		},

		// ===== unsigned columns outside the binlog path: values arrive already unsigned or widened =====
		{
			name:       "unsigned tinyint already uint8",
			columnType: "unsigned tinyint",
			value:      uint8(math.MaxUint8),
			expected:   int32(math.MaxUint8),
		},
		// the server applies signedness itself on the backfill path, so values come back widened
		// and correct and never reach the mask
		{
			name:       "unsigned mediumint already widened to int64",
			columnType: "unsigned mediumint",
			value:      int64(16777215),
			expected:   int32(16777215),
		},
		{
			name:       "unsigned int already widened to int64",
			columnType: "unsigned int",
			value:      int64(math.MaxUint32),
			expected:   int64(math.MaxUint32),
		},
		{
			// should be uint64(math.MaxUint64): the value arrives correct and only the cast loses it
			name:       "unsigned bigint already uint64",
			columnType: "unsigned bigint",
			value:      uint64(math.MaxUint64),
			expected:   int64(-1),
		},

		// ===== state version gate: v4 introduced the unsigned handling =====
		{
			name:         "unsigned tinyint at version 4",
			columnType:   "unsigned tinyint",
			value:        int8(-1),
			stateVersion: new(4),
			expected:     int32(math.MaxUint8),
		},
		// v3 and below drop the unsigned prefix and keep the signed value
		{
			name:         "unsigned tinyint at version 3",
			columnType:   "unsigned tinyint",
			value:        int8(-1),
			stateVersion: new(3),
			expected:     int32(-1),
		},
		{
			name:         "unsigned mediumint at version 3",
			columnType:   "unsigned mediumint",
			value:        int32(-1),
			stateVersion: new(3),
			expected:     int32(-1),
		},
		// legacy maps unsigned int to Int32 (the overflow v4 fixed), not Int64
		{
			name:         "unsigned int at version 3",
			columnType:   "unsigned int",
			value:        int32(-1),
			stateVersion: new(3),
			expected:     int32(-1),
		},
		{
			name:         "unsigned bigint at version 0",
			columnType:   "UNSIGNED BIGINT",
			value:        int64(-1),
			stateVersion: new(0),
			expected:     int64(-1),
		},

		// ===== geospatial columns: binary WKB is converted to WKT =====
		{
			name:       "point wkb",
			columnType: "point",
			value:      mysqlPointWKB(1, 2),
			expected:   "POINT(1 2)",
		},
		{
			name:       "geometry wkb",
			columnType: "geometry",
			value:      mysqlPointWKB(-3.5, 4.25),
			expected:   "POINT(-3.5 4.25)",
		},
		// textual geometry is already WKT and passes through untouched
		{
			name:       "point already wkt",
			columnType: "point",
			value:      "POINT(1 2)",
			expected:   "POINT(1 2)",
		},
		// non-geospatial binary keeps its bytes
		{
			name:       "varbinary is not geospatial",
			columnType: "varbinary(16)",
			value:      []byte("abc"),
			expected:   []byte("abc"),
		},
		{
			name:       "blob keeps non-utf8 bytes",
			columnType: "blob",
			value:      []byte{0xff, 0x00, 0x80},
			expected:   []byte{0xff, 0x00, 0x80},
		},
		{
			name:         "binary at version 7",
			columnType:   "binary(16)",
			value:        []byte{0xff, 0x00, 0x80},
			stateVersion: new(7),
			expected:     string([]byte{0xff, 0x00, 0x80}),
		},
		{
			name:         "varbinary at version 7",
			columnType:   "varbinary(16)",
			value:        []byte("abc"),
			stateVersion: new(7),
			expected:     "abc",
		},
		{
			name:         "blob at version 7",
			columnType:   "blob",
			value:        []byte{0xff, 0x00, 0x80},
			stateVersion: new(7),
			expected:     string([]byte{0xff, 0x00, 0x80}),
		},

		// ===== signed and non-integer columns =====
		{
			name:       "signed tinyint keeps sign",
			columnType: "tinyint",
			value:      int8(-1),
			expected:   int32(-1),
		},
		// the width mask must not reach signed columns, which share mediumint's int32 shape
		{
			name:       "signed mediumint min keeps sign",
			columnType: "mediumint",
			value:      int32(-8388608),
			expected:   int32(-8388608),
		},
		{
			name:       "signed bigint keeps sign",
			columnType: "bigint",
			value:      int64(-9007199254740993),
			expected:   int64(-9007199254740993),
		},
		// the length suffix is stripped before the type lookup
		{
			name:       "varchar with length",
			columnType: "varchar(50)",
			value:      "hello",
			expected:   "hello",
		},
		{
			name:       "decimal from byte slice",
			columnType: "decimal(10,2)",
			value:      []uint8("123.45"),
			expected:   decimal,
		},
		{
			name:         "decimal from byte slice at version 8",
			columnType:   "decimal(10,2)",
			value:        []uint8("123.45"),
			stateVersion: new(8),
			expected:     float64(123.45),
		},
		// ===== date and time: DATE and DATETIME keep their wall clock, TIMESTAMP arrives in UTC =====
		{
			name:       "date keeps its day",
			columnType: "date",
			value:      []uint8("2024-03-10"),
			expected:   typeutils.Date{Time: time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC)},
		},
		{
			name:       "datetime keeps its wall clock",
			columnType: "datetime(6)",
			value:      []uint8("2024-03-10 02:30:00.123456"),
			expected:   typeutils.DateTime{Time: time.Date(2024, 3, 10, 2, 30, 0, 123456000, time.UTC)},
		},
		{
			name:       "timestamp text from the UTC session parses as UTC",
			columnType: "timestamp(6)",
			value:      []uint8("2024-03-10 02:30:00.123456"),
			expected:   time.Date(2024, 3, 10, 2, 30, 0, 123456000, time.UTC),
		},
		{
			name:       "datetime with five fraction digits keeps them",
			columnType: "datetime(5)",
			value:      []uint8("2024-03-10 02:30:00.12345"),
			expected:   typeutils.DateTime{Time: time.Date(2024, 3, 10, 2, 30, 0, 123450000, time.UTC)},
		},
		{
			name:       "timestamp with two fraction digits keeps them",
			columnType: "timestamp(2)",
			value:      []uint8("2024-03-10 02:30:00.12"),
			expected:   time.Date(2024, 3, 10, 2, 30, 0, 120000000, time.UTC),
		},
		{
			name:         "date at version 9 is a timestamp",
			columnType:   "date",
			value:        []uint8("2024-03-10"),
			stateVersion: new(9),
			expected:     time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC),
		},
		{
			name:         "datetime at version 9 is a timestamp",
			columnType:   "datetime",
			value:        []uint8("2024-03-10 02:30:00"),
			stateVersion: new(9),
			expected:     time.Date(2024, 3, 10, 2, 30, 0, 0, time.UTC),
		},
		// unmapped types fall through unchanged
		{
			name:       "unknown column type",
			columnType: "unknown_type",
			value:      "as-is",
			expected:   "as-is",
		},

		// ===== errors =====
		{
			name:        "nil value",
			columnType:  "unsigned bigint",
			value:       nil,
			expected:    nil,
			expectedErr: typeutils.ErrNullValue,
		},
		{
			name:       "non numeric value for int column",
			columnType: "int",
			value:      "not-a-number",
			wantErr:    true,
		},
	}

	old := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = old })

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = constants.LatestStateVersion
			if tc.stateVersion != nil {
				constants.LoadedStateVersion = *tc.stateVersion
			}

			m := &MySQL{typeMapping: mysqlTypeToDataTypes()}
			got, err := m.dataTypeConverter(tc.value, tc.columnType)
			switch {
			case tc.expectedErr != nil:
				if !errors.Is(err, tc.expectedErr) {
					t.Fatalf("expected error %v, got %v", tc.expectedErr, err)
				}
			case tc.wantErr:
				if err == nil {
					t.Fatalf("expected an error, got value %#v", got)
				}
				return
			default:
				if err != nil {
					t.Fatalf("unexpected error: %s", err)
				}
			}

			if !reflect.DeepEqual(got, tc.expected) {
				t.Fatalf("expected %#v (%T), got %#v (%T)", tc.expected, tc.expected, got, got)
			}
		})
	}
}

func TestMySQLGetStreamNames(t *testing.T) {
	testCases := []struct {
		name   string
		tables []string
		// discovered, when set, answers the discover query through sqlmock instead of a live MySQL.
		discovered *sqlmock.Rows
		want       []string
		wantErr    string
	}{
		{
			name: "lists the tables of the configured database",
			tables: []string{
				`CREATE TABLE users (id int PRIMARY KEY)`,
				`CREATE TABLE orders (id int PRIMARY KEY)`,
			},
			want: []string{"users", "orders"},
		},
		{
			name: "a database without tables has no streams",
		},
		{
			name:       "lists the tables the discover query returns",
			discovered: sqlmock.NewRows([]string{"TABLE_NAME", "TABLE_SCHEMA"}).AddRow("users", "olake").AddRow("orders", "olake"),
			want:       []string{"users", "orders"},
		},
		{
			name:       "a row error fails discovery instead of returning the tables read so far",
			discovered: sqlmock.NewRows([]string{"TABLE_NAME", "TABLE_SCHEMA"}).AddRow("users", "olake").AddRow("orders", "olake").RowError(1, errors.New("connection reset")),
			wantErr:    "failed to iterate tables: connection reset",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var m *MySQL
			if tc.discovered != nil {
				var mock sqlmock.Sqlmock
				m, mock = newMockMySQL(t)
				m.config = &Config{Database: "olake"}
				mock.ExpectQuery(jdbc.MySQLDiscoverTablesQuery()).WithArgs("olake").WillReturnRows(tc.discovered)
			} else {
				m = &MySQL{config: testConfig(testhandler.New(t))}
				require.NoError(t, m.Setup(t.Context()))
				t.Cleanup(func() { _ = m.Close() })
				for _, table := range tc.tables {
					_, err := m.client.ExecContext(t.Context(), table)
					require.NoError(t, err)
				}
			}

			got, err := m.GetStreamNames(t.Context())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			want := make([]types.StreamID, 0, len(tc.want))
			for _, name := range tc.want {
				want = append(want, types.StreamID{Namespace: m.config.Database, Name: name})
			}
			require.ElementsMatch(t, want, got)
		})
	}
}

// TestBinlogTimeZone pins the zone binlog TIMESTAMP values are formatted in: UTC from state version 10
// whatever the session asks for, the configured or server zone below it.
func TestBinlogTimeZone(t *testing.T) {
	t.Cleanup(func() { constants.LoadedStateVersion = constants.LatestStateVersion })
	testCases := []struct {
		name         string
		stateVersion int
		timeZone     string
		serverZone   string // set when the server is asked for its zone
		want         string
	}{
		{name: "version 10 is UTC without asking the server", stateVersion: 10, timeZone: "'+05:30'", want: "UTC"},
		{name: "version 9 keeps the configured zone", stateVersion: 9, timeZone: "'+05:30'", want: "+05:30"},
		{name: "version 9 asks the server", stateVersion: 9, serverZone: "+09:00", want: "+09:00"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = tc.stateVersion
			m, mock := newMockMySQL(t)
			m.config = &Config{JDBCURLParams: map[string]string{}}
			if tc.timeZone != "" {
				m.config.JDBCURLParams["time_zone"] = tc.timeZone
			}
			// no client unless the case expects a query, so an unexpected one panics
			var client *sqlx.DB
			if tc.serverZone != "" {
				client = m.client
				mock.ExpectQuery(jdbc.MySQLTimeZoneQuery()).WillReturnRows(
					sqlmock.NewRows([]string{"session", "global", "system"}).AddRow(tc.serverZone, "SYSTEM", "UTC"))
			}
			require.Equal(t, tc.want, m.binlogTimeZone(t.Context(), client).String())
		})
	}
}

func TestMySQLProduceSchema(t *testing.T) {
	testCases := []struct {
		name       string
		statements []string
		table      string
		cdc        bool
		canceled   bool
		// wantColumns holds each column's types, Null among them when the column is nullable.
		wantColumns      map[string][]types.DataType
		wantPrimaryKey   []string
		wantCursorFields []string
		wantSyncModes    []types.SyncMode
		wantErr          string
	}{
		{
			name: "maps each column type and keeps nullable columns nullable",
			statements: []string{
				`CREATE TABLE accounts (
					id int PRIMARY KEY,
					visits bigint NOT NULL,
					tiny tinyint,
					name varchar(50),
					bio text,
					score double,
					ratio float,
					balance decimal(10,2),
					token binary(16),
					blob_data varbinary(10),
					created datetime,
					updated timestamp NULL,
					born date,
					made year,
					alarm time,
					payload json,
					mood enum('calm', 'busy'),
					spot point
				)`,
			},
			table: "accounts",
			wantColumns: map[string][]types.DataType{
				"id":        {types.Int32},
				"visits":    {types.Int64},
				"tiny":      {types.Int32, types.Null},
				"name":      {types.String, types.Null},
				"bio":       {types.String, types.Null},
				"score":     {types.Float64, types.Null},
				"ratio":     {types.Float32, types.Null},
				"balance":   {types.Decimal.Of(10, 2), types.Null},
				"token":     {types.FixedBinaryOf(16), types.Null},
				"blob_data": {types.Binary, types.Null},
				"created":   {types.DateTime, types.Null},
				"updated":   {types.Timestamp, types.Null},
				"born":      {types.Date, types.Null},
				"made":      {types.Int64, types.Null},
				"alarm":     {types.String, types.Null},
				"payload":   {types.String, types.Null},
				"mood":      {types.String, types.Null},
				"spot":      {types.String, types.Null},
			},
			wantPrimaryKey: []string{"id"},
			wantCursorFields: []string{
				"id",
				"visits",
				"tiny",
				"name",
				"bio",
				"score",
				"ratio",
				"balance",
				"token",
				"blob_data",
				"created",
				"updated",
				"born",
				"made",
				"alarm",
				"payload",
				"mood",
				"spot",
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "lists every column of a composite primary key",
			statements: []string{
				`CREATE TABLE order_lines (order_id int, line int, note varchar(20), PRIMARY KEY (order_id, line))`,
			},
			table: "order_lines",
			wantColumns: map[string][]types.DataType{
				"order_id": {types.Int32},
				"line":     {types.Int32},
				"note":     {types.String, types.Null},
			},
			wantPrimaryKey:   []string{"order_id", "line"},
			wantCursorFields: []string{"order_id", "line", "note"},
			wantSyncModes:    []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "a cdc source adds the binlog position columns and the cdc sync modes",
			statements: []string{
				`CREATE TABLE events (id bigint PRIMARY KEY)`,
			},
			table: "events",
			cdc:   true,
			wantColumns: map[string][]types.DataType{
				"id":                     {types.Int64},
				binlog.CDCBinlogFileName: {types.String, types.Null},
				binlog.CDCBinlogFilePos:  {types.Int64, types.Null},
			},
			wantPrimaryKey:   []string{"id"},
			wantCursorFields: []string{"id"},
			wantSyncModes:    []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL, types.CDC, types.STRICTCDC},
		},
		{
			name: "a canceled discover fails",
			statements: []string{
				`CREATE TABLE events (id bigint PRIMARY KEY)`,
			},
			table:    "events",
			canceled: true,
			wantErr:  "failed to produce schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := &MySQL{config: testConfig(testhandler.New(t))}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close() })
			m.CDCSupport = tc.cdc
			for _, statement := range tc.statements {
				_, err := m.client.ExecContext(t.Context(), statement)
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := m.ProduceSchema(ctx, types.StreamID{Namespace: m.config.Database, Name: tc.table})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, slices.Collect(maps.Keys(tc.wantColumns)), stream.Schema.ColumnNames())
			for column, want := range tc.wantColumns {
				_, property := stream.Schema.GetProperty(column)
				require.ElementsMatch(t, want, property.Type.Array(), "column %s", column)
			}
			require.ElementsMatch(t, tc.wantPrimaryKey, stream.SourceDefinedPrimaryKey.Array())
			require.ElementsMatch(t, tc.wantCursorFields, stream.AvailableCursorFields.Array())
			require.ElementsMatch(t, tc.wantSyncModes, stream.SupportedSyncModes.Array())
		})
	}
}

func TestMySQLSetup(t *testing.T) {
	testCases := []struct {
		name string
		// configure edits this test's config before Setup
		configure func(config *Config)
		wantCDC   bool
		// wantWaitTime is the initial_wait_time a CDC config keeps
		wantWaitTime int
		// wantZoneOffset is the UTC offset, in seconds, of the zone TIMESTAMP values are read in
		wantZoneOffset int
		// wantTLS is whether the server sees an encrypted connection
		wantTLS bool
		wantErr string
	}{
		{
			name:      "connects for standard replication without cdc",
			configure: func(*Config) {},
		},
		{
			name: "a cdc config whose binlog prerequisites hold turns cdc on",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"initial_wait_time": 600}
			},
			wantCDC:      true,
			wantWaitTime: 600,
		},
		{
			name: "a cdc wait below the minimum is raised to the minimum",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"initial_wait_time": 10}
			},
			wantCDC:      true,
			wantWaitTime: minCDCInitialWaitTime,
		},
		{
			// from state version 10 TIMESTAMP values are read in UTC; TestBinlogTimeZone covers older state
			name: "a time_zone parameter leaves TIMESTAMP values read in UTC",
			configure: func(config *Config) {
				config.JDBCURLParams = map[string]string{"time_zone": "'+05:30'"}
			},
		},
		{
			name: "an ssh bastion tunnels the connection",
			configure: func(config *Config) {
				config.SSHConfig = sshtest.Bastion(t)
				config.Host = sshtest.PrivateHost
			},
		},
		{
			name: "ssl encrypts the connection",
			configure: func(config *Config) {
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeRequire}
			},
			wantTLS: true,
		},
		{
			name: "a server certificate that the given authority did not sign fails to connect",
			configure: func(config *Config) {
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeVerifyCA, ServerCA: testutils.GenerateTestCerts().CACert}
			},
			wantErr: "certificate signed by unknown authority",
		},
		{
			name: "a wrong password fails to connect",
			configure: func(config *Config) {
				config.Password = "not-the-password"
			},
			wantErr: "failed to ping database",
		},
		{
			name: "a config without a host fails validation",
			configure: func(config *Config) {
				config.Host = ""
			},
			wantErr: "failed to validate config",
		},
		{
			name: "a cdc config whose wait is not a number fails",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"initial_wait_time": "ten minutes"}
			},
			wantErr: "error unmarshalling from object",
		},
		{
			// Nothing listens on port 1, so the bastion refuses the connection.
			name: "a bastion that refuses the connection fails before the database is reached",
			configure: func(config *Config) {
				config.SSHConfig = &utils.SSHConfig{Host: testhandler.Host, Port: 1, Username: "olake", Password: "olake"}
			},
			wantErr: "failed to setup SSH connection",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			tc.configure(config)
			m := &MySQL{config: config}

			err := m.Setup(t.Context())
			t.Cleanup(func() { _ = m.Close() })
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantCDC, m.CDCSupported())
			require.Equal(t, tc.wantWaitTime, m.cdcConfig.InitialWaitTime)
			_, offset := time.Date(2024, 1, 1, 0, 0, 0, 0, m.effectiveTZ).Zone()
			require.Equal(t, tc.wantZoneOffset, offset)
			var tlsVersion string
			require.NoError(t, m.client.QueryRowContext(t.Context(), "SELECT VARIABLE_VALUE FROM performance_schema.session_status WHERE VARIABLE_NAME = 'Ssl_version'").Scan(&tlsVersion))
			require.Equal(t, tc.wantTLS, tlsVersion != "", "the connection's TLS version is %q", tlsVersion)
		})
	}
}
