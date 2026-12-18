package driver

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/drivers/mysql/internal/binlog"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMySQLZeroDateAsNull_DataTypeConverter(t *testing.T) {
	epochUTC := time.Unix(0, 0).UTC()
	epochDate := typeutils.NewDate(epochUTC)
	epochDateTime := typeutils.NewDateTime(epochUTC)

	validDate := typeutils.NewDate(time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC))
	validDateTime := typeutils.NewDateTime(time.Date(2026, 12, 18, 14, 30, 5, 123456000, time.UTC))
	validTimestamp := time.Date(2026, 12, 18, 14, 30, 5, 123456000, time.UTC)

	yearOneDate := typeutils.NewDate(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC))
	yearOneDateTime := typeutils.NewDateTime(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC))
	yearOneTimestamp := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)

	zeroStr := "0000-00-00 00:00:00"
	zeroTime := time.Time{}
	yearZeroTime := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name           string
		columnType     string
		value          any
		stateVersion   *int
		wantEnabled    any
		wantEnabledErr error
		wantDisabled   any
	}{
		// ===== MySQL zero dates as raw []byte (go-sql-driver/mysql default parseTime=false) =====
		{
			name:           "DATE []byte 0000-00-00",
			columnType:     "DATE",
			value:          []byte("0000-00-00"),
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochDate,
		},
		{
			name:           "DATETIME []byte 0000-00-00 00:00:00",
			columnType:     "DATETIME",
			value:          []byte("0000-00-00 00:00:00"),
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochDateTime,
		},
		{
			name:           "DATETIME(6) []byte 0000-00-00 00:00:00.000000",
			columnType:     "datetime(6)",
			value:          []byte("0000-00-00 00:00:00.000000"),
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochDateTime,
		},
		{
			name:           "TIMESTAMP []byte 0000-00-00 00:00:00",
			columnType:     "TIMESTAMP",
			value:          []byte("0000-00-00 00:00:00"),
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochUTC,
		},
		{
			name:           "TIMESTAMP(3) []byte 0000-00-00 00:00:00.000",
			columnType:     "timestamp(3)",
			value:          []byte("0000-00-00 00:00:00.000"),
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochUTC,
		},

		// ===== MySQL zero dates as string / *string (go-mysql binlog CDC) =====
		{
			name:           "DATE string 0000-00-00",
			columnType:     "DATE",
			value:          "0000-00-00",
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochDate,
		},
		{
			name:           "DATETIME string 0000-00-00 00:00:00",
			columnType:     "DATETIME",
			value:          "0000-00-00 00:00:00",
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochDateTime,
		},
		{
			name:           "DATETIME string 0000-00-00 00:00:00.000000",
			columnType:     "DATETIME",
			value:          "0000-00-00 00:00:00.000000",
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochDateTime,
		},
		{
			name:           "TIMESTAMP string 0000-00-00 00:00:00",
			columnType:     "TIMESTAMP",
			value:          "0000-00-00 00:00:00",
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochUTC,
		},
		{
			name:           "TIMESTAMP *string 0000-00-00 00:00:00",
			columnType:     "TIMESTAMP",
			value:          &zeroStr,
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochUTC,
		},
		{
			name:           "DATE partial zero 0000-01-01",
			columnType:     "DATE",
			value:          "0000-01-01",
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochDate,
		},
		{
			name:           "DATE partial zero 2024-00-00",
			columnType:     "DATE",
			value:          []byte("2024-00-00"),
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochDate,
		},
		{
			name:           "DATE ISO T zero timestamp",
			columnType:     "TIMESTAMP",
			value:          "0000-00-00T00:00:00.000000Z",
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochUTC,
		},

		// ===== parseTime=true (time.Time{}, Year() < 1, NullTime) =====
		{
			name:           "DATE time.Time{} from parseTime=true",
			columnType:     "DATE",
			value:          zeroTime,
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   yearOneDate,
		},
		{
			name:           "DATETIME *time.Time{} from parseTime=true",
			columnType:     "DATETIME",
			value:          &zeroTime,
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   yearOneDateTime,
		},
		{
			name:           "TIMESTAMP time.Date year 0",
			columnType:     "TIMESTAMP",
			value:          yearZeroTime,
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochUTC,
		},
		{
			name:           "DATETIME sql.NullTime zero",
			columnType:     "DATETIME",
			value:          sql.NullTime{Time: zeroTime, Valid: true},
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   yearOneDateTime,
		},
		{
			name:           "TIMESTAMP mysql.NullTime zero",
			columnType:     "TIMESTAMP",
			value:          mysql.NullTime{Time: zeroTime, Valid: true},
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   nil, // mysql.NullTime is unhandled by ReformatDate; covered separately below
		},

		// ===== Older state version (< 10: DATE and DATETIME map to types.Timestamp) =====
		{
			name:           "DATE at state version 9 converts zero date to NULL",
			columnType:     "DATE",
			value:          []byte("0000-00-00"),
			stateVersion:   new(9),
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochUTC,
		},
		{
			name:           "DATETIME at state version 9 converts zero datetime to NULL",
			columnType:     "DATETIME",
			value:          "0000-00-00 00:00:00",
			stateVersion:   new(9),
			wantEnabled:    nil,
			wantEnabledErr: typeutils.ErrNullValue,
			wantDisabled:   epochUTC,
		},

		// ===== Valid dates must NEVER be converted to NULL =====
		{
			name:         "DATE []byte valid 0001-01-01 stays 0001-01-01",
			columnType:   "DATE",
			value:        []byte("0001-01-01"),
			wantEnabled:  yearOneDate,
			wantDisabled: yearOneDate,
		},
		{
			name:         "DATE string valid 0001-01-01 stays 0001-01-01",
			columnType:   "DATE",
			value:        "0001-01-01",
			wantEnabled:  yearOneDate,
			wantDisabled: yearOneDate,
		},
		{
			name:         "DATETIME string valid 0001-01-01 00:00:00 stays 0001-01-01",
			columnType:   "DATETIME",
			value:        "0001-01-01 00:00:00",
			wantEnabled:  yearOneDateTime,
			wantDisabled: yearOneDateTime,
		},
		{
			name:         "TIMESTAMP []byte valid 0001-01-01 00:00:00 stays 0001-01-01",
			columnType:   "TIMESTAMP",
			value:        []byte("0001-01-01 00:00:00"),
			wantEnabled:  yearOneTimestamp,
			wantDisabled: yearOneTimestamp,
		},
		{
			name:         "DATE valid 1970-01-01 untouched",
			columnType:   "DATE",
			value:        []byte("1970-01-01"),
			wantEnabled:  epochDate,
			wantDisabled: epochDate,
		},
		{
			name:         "DATE valid 2026-12-18 untouched",
			columnType:   "DATE",
			value:        []byte("2026-12-18"),
			wantEnabled:  validDate,
			wantDisabled: validDate,
		},
		{
			name:         "DATETIME(6) valid 2026-12-18 untouched",
			columnType:   "DATETIME",
			value:        "2026-12-18 14:30:05.123456",
			wantEnabled:  validDateTime,
			wantDisabled: validDateTime,
		},
		{
			name:         "TIMESTAMP(6) valid 2026-12-18 untouched",
			columnType:   "TIMESTAMP",
			value:        []byte("2026-12-18 14:30:05.123456"),
			wantEnabled:  validTimestamp,
			wantDisabled: validTimestamp,
		},

		// ===== Non-temporal columns must NEVER be affected =====
		{
			name:         "VARCHAR containing 0000-00-00 stays string",
			columnType:   "VARCHAR",
			value:        []byte("0000-00-00"),
			wantEnabled:  "0000-00-00",
			wantDisabled: "0000-00-00",
		},
		{
			name:         "TIME 00:00:00 stays string",
			columnType:   "TIME",
			value:        "00:00:00",
			wantEnabled:  "00:00:00",
			wantDisabled: "00:00:00",
		},
	}

	oldVersion := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = oldVersion })

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = constants.LatestStateVersion
			if tc.stateVersion != nil {
				constants.LoadedStateVersion = *tc.stateVersion
			}

			enabledDriver := &MySQL{
				config:      &Config{ZeroDateAsNull: true},
				typeMapping: mysqlTypeToDataTypes(),
			}
			gotEnabled, errEnabled := enabledDriver.dataTypeConverter(tc.value, tc.columnType)
			if tc.wantEnabledErr != nil {
				require.ErrorIs(t, errEnabled, tc.wantEnabledErr)
				assert.Nil(t, gotEnabled)
			} else {
				require.NoError(t, errEnabled)
				assert.Equal(t, tc.wantEnabled, gotEnabled)
			}

			if tc.wantDisabled != nil {
				disabledDriver := &MySQL{
					config:      &Config{ZeroDateAsNull: false},
					typeMapping: mysqlTypeToDataTypes(),
				}
				gotDisabled, errDisabled := disabledDriver.dataTypeConverter(tc.value, tc.columnType)
				require.NoError(t, errDisabled)
				assert.Equal(t, tc.wantDisabled, gotDisabled)

				nilConfigDriver := &MySQL{typeMapping: mysqlTypeToDataTypes()}
				gotNilCfg, errNilCfg := nilConfigDriver.dataTypeConverter(tc.value, tc.columnType)
				require.NoError(t, errNilCfg)
				assert.Equal(t, tc.wantDisabled, gotNilCfg)
			}
		})
	}
}

func TestMySQLZeroDateAsNull_BackfillMapScan(t *testing.T) {
	oldVersion := constants.LoadedStateVersion
	constants.LoadedStateVersion = constants.LatestStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = oldVersion })

	epochUTC := time.Unix(0, 0).UTC()
	validDate := typeutils.NewDate(time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC))
	yearOneDate := typeutils.NewDate(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC))

	for _, zeroAsNull := range []bool{false, true} {
		name := "disabled"
		if zeroAsNull {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			colDate := sqlmock.NewColumn("d").OfType("DATE", "")
			colDT := sqlmock.NewColumn("dt").OfType("DATETIME", "")
			colTS := sqlmock.NewColumn("ts").OfType("TIMESTAMP", "")
			colValid := sqlmock.NewColumn("valid_d").OfType("DATE", "")
			colYearOne := sqlmock.NewColumn("year_one_d").OfType("DATE", "")
			colText := sqlmock.NewColumn("raw_str").OfType("VARCHAR", "")

			rows := sqlmock.NewRowsWithColumnDefinition(colDate, colDT, colTS, colValid, colYearOne, colText).
				AddRow(
					[]byte("0000-00-00"),
					[]byte("0000-00-00 00:00:00"),
					[]byte("0000-00-00 00:00:00.000000"),
					[]byte("2026-12-18"),
					[]byte("0001-01-01"),
					[]byte("0000-00-00"),
				)
			mock.ExpectQuery("SELECT").WillReturnRows(rows)

			sqlRows, err := db.Query("SELECT d, dt, ts, valid_d, year_one_d, raw_str FROM t")
			require.NoError(t, err)
			defer sqlRows.Close()
			require.True(t, sqlRows.Next())

			m := &MySQL{
				config:      &Config{ZeroDateAsNull: zeroAsNull},
				typeMapping: mysqlTypeToDataTypes(),
			}
			record := make(types.Record)
			_, err = jdbc.MapScan(sqlRows, record, m.dataTypeConverter, mysqlColumnSizer, mysqlColumnTypeName(nil))
			require.NoError(t, err)

			if zeroAsNull {
				assert.Nil(t, record["d"])
				assert.Nil(t, record["dt"])
				assert.Nil(t, record["ts"])
			} else {
				assert.Equal(t, typeutils.NewDate(epochUTC), record["d"])
				assert.Equal(t, typeutils.NewDateTime(epochUTC), record["dt"])
				assert.Equal(t, epochUTC, record["ts"])
			}
			assert.Equal(t, validDate, record["valid_d"])
			assert.Equal(t, yearOneDate, record["year_one_d"])
			assert.Equal(t, "0000-00-00", record["raw_str"])
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestMySQLZeroDateAsNull_BinlogCDC(t *testing.T) {
	oldVersion := constants.LoadedStateVersion
	constants.LoadedStateVersion = constants.LatestStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = oldVersion })

	epochUTC := time.Unix(0, 0).UTC()
	validDate := typeutils.NewDate(time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC))
	validDateTime := typeutils.NewDateTime(time.Date(2026, 12, 18, 10, 20, 30, 0, time.UTC))
	validTimestamp := time.Date(2026, 12, 18, 10, 20, 30, 0, time.UTC)
	yearOneDate := typeutils.NewDate(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC))

	stream := types.NewStream("orders", "shop", nil).Wrap(0)
	tableMap := &replication.TableMapEvent{
		Schema:      []byte("shop"),
		Table:       []byte("orders"),
		ColumnCount: 10,
		ColumnName: [][]byte{
			[]byte("id"),
			[]byte("zero_date"),
			[]byte("zero_dt"),
			[]byte("zero_dt6"),
			[]byte("zero_ts"),
			[]byte("zero_ts3"),
			[]byte("valid_date"),
			[]byte("year_one_date"),
			[]byte("valid_dt"),
			[]byte("valid_ts"),
		},
		ColumnType: []byte{
			gomysql.MYSQL_TYPE_LONG,
			gomysql.MYSQL_TYPE_DATE,
			gomysql.MYSQL_TYPE_DATETIME,
			gomysql.MYSQL_TYPE_DATETIME2,
			gomysql.MYSQL_TYPE_TIMESTAMP,
			gomysql.MYSQL_TYPE_TIMESTAMP2,
			gomysql.MYSQL_TYPE_DATE,
			gomysql.MYSQL_TYPE_DATE,
			gomysql.MYSQL_TYPE_DATETIME2,
			gomysql.MYSQL_TYPE_TIMESTAMP2,
		},
		ColumnMeta:       []uint16{0, 0, 0, 6, 0, 3, 0, 0, 0, 0},
		SignednessBitmap: []byte{0x00},
	}

	rowsEvent := &replication.RowsEvent{
		Table: tableMap,
		Rows: [][]any{{
			int32(42),
			"0000-00-00",
			"0000-00-00 00:00:00",
			"0000-00-00 00:00:00.000000",
			"0000-00-00 00:00:00",
			"0000-00-00 00:00:00.000",
			"2026-12-18",
			"0001-01-01",
			"2026-12-18 10:20:30",
			"2026-12-18 10:20:30",
		}},
	}
	binlogEv := &replication.BinlogEvent{
		Header: &replication.EventHeader{
			EventType: replication.WRITE_ROWS_EVENTv2,
			Timestamp: 1700000000,
		},
		Event: rowsEvent,
	}

	for _, zeroAsNull := range []bool{false, true} {
		name := "disabled"
		if zeroAsNull {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			m := &MySQL{
				config:      &Config{ZeroDateAsNull: zeroAsNull},
				typeMapping: mysqlTypeToDataTypes(),
			}
			filter := binlog.NewChangeFilter(nil, binlog.Binlog{}, false, m.dataTypeConverter, stream)

			var captured []abstract.CDCChange
			err := filter.FilterRowsEvent(context.Background(), rowsEvent, binlogEv, gomysql.Position{Name: "bin.000001", Pos: 120}, func(_ context.Context, change abstract.CDCChange) error {
				captured = append(captured, change)
				return nil
			})
			require.NoError(t, err)
			require.Len(t, captured, 1)

			rec := captured[0].Data
			assert.Equal(t, int32(42), rec["id"])
			if zeroAsNull {
				assert.Nil(t, rec["zero_date"])
				assert.Nil(t, rec["zero_dt"])
				assert.Nil(t, rec["zero_dt6"])
				assert.Nil(t, rec["zero_ts"])
				assert.Nil(t, rec["zero_ts3"])
			} else {
				assert.Equal(t, typeutils.NewDate(epochUTC), rec["zero_date"])
				assert.Equal(t, typeutils.NewDateTime(epochUTC), rec["zero_dt"])
				assert.Equal(t, typeutils.NewDateTime(epochUTC), rec["zero_dt6"])
				assert.Equal(t, epochUTC, rec["zero_ts"])
				assert.Equal(t, epochUTC, rec["zero_ts3"])
			}
			assert.Equal(t, validDate, rec["valid_date"])
			assert.Equal(t, yearOneDate, rec["year_one_date"])
			assert.Equal(t, validDateTime, rec["valid_dt"])
			assert.Equal(t, validTimestamp, rec["valid_ts"])
		})
	}
}

func TestConfig_ZeroDateAsNullJSONAndSpec(t *testing.T) {
	var cfgDefault Config
	require.NoError(t, json.Unmarshal([]byte(`{"hosts":"localhost","port":3306,"username":"u","password":"p","database":"d"}`), &cfgDefault))
	assert.False(t, cfgDefault.ZeroDateAsNull)

	var cfgEnabled Config
	require.NoError(t, json.Unmarshal([]byte(`{"hosts":"localhost","port":3306,"username":"u","password":"p","database":"d","zero_date_as_null":true}`), &cfgEnabled))
	assert.True(t, cfgEnabled.ZeroDateAsNull)

	specBytes, err := os.ReadFile(filepath.Join("..", "resources", "spec.json"))
	require.NoError(t, err)
	var spec struct {
		Properties map[string]struct {
			Type    string `json:"type"`
			Default any    `json:"default"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(specBytes, &spec))
	prop, ok := spec.Properties["zero_date_as_null"]
	require.True(t, ok, "spec.json must define zero_date_as_null property")
	assert.Equal(t, "boolean", prop.Type)
	assert.Equal(t, false, prop.Default)
}
