package binlog

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	utf8mb4GeneralCI = 45
	latin1SwedishCI  = 8
)

// identityConverter stands in for the driver's dataTypeConverter, so tests assert on this
// package's decoding rather than on type reformatting.
func identityConverter(value interface{}, _ string) (interface{}, error) {
	return value, nil
}

// baseTableMap is the mandatory half of a TableMapEvent, which every server writes:
//
//	id BIGINT UNSIGNED, name VARCHAR(32), status ENUM('active','inactive'), tags SET('a','b')
func baseTableMap() *replication.TableMapEvent {
	return &replication.TableMapEvent{
		Schema:      []byte("shop"),
		Table:       []byte("orders"),
		ColumnCount: 4,
		ColumnType: []byte{
			mysql.MYSQL_TYPE_LONGLONG,
			mysql.MYSQL_TYPE_VARCHAR,
			mysql.MYSQL_TYPE_STRING, // ENUM is a STRING whose meta high byte says ENUM
			mysql.MYSQL_TYPE_STRING, // ditto for SET
		},
		ColumnMeta: []uint16{
			0,
			32,
			uint16(mysql.MYSQL_TYPE_ENUM) << 8,
			uint16(mysql.MYSQL_TYPE_SET) << 8,
		},
	}
}

// fullTableMap adds the optional metadata a server emits with binlog_row_metadata=FULL.
func fullTableMap() *replication.TableMapEvent {
	e := baseTableMap()
	e.ColumnName = [][]byte{[]byte("id"), []byte("name"), []byte("status"), []byte("tags")}
	e.SignednessBitmap = []byte{0x80} // first numeric column is unsigned
	e.DefaultCharset = []uint64{utf8mb4GeneralCI}
	e.EnumSetDefaultCharset = []uint64{utf8mb4GeneralCI}
	e.EnumStrValue = [][][]byte{{[]byte("active"), []byte("inactive")}}
	e.SetStrValue = [][][]byte{{[]byte("a"), []byte("b")}}
	return e
}

// minimalTableMap adds what binlog_row_metadata=MINIMAL emits: signedness and charsets,
// but no column names and no ENUM/SET member lists.
func minimalTableMap() *replication.TableMapEvent {
	e := baseTableMap()
	e.SignednessBitmap = []byte{0x80}
	e.DefaultCharset = []uint64{utf8mb4GeneralCI}
	return e
}

// stringOnlyTableMap is a FULL-metadata table with no numeric column, the shape for which
// MySQL writes no SignednessBitmap.
func stringOnlyTableMap() *replication.TableMapEvent {
	return &replication.TableMapEvent{
		Schema:         []byte("shop"),
		Table:          []byte("notes"),
		ColumnCount:    2,
		ColumnType:     []byte{mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_DATETIME2},
		ColumnMeta:     []uint16{32, 0},
		ColumnName:     [][]byte{[]byte("body"), []byte("created_at")},
		DefaultCharset: []uint64{utf8mb4GeneralCI},
	}
}

// fixtureMeta is what loading the same table from information_schema produces.
func fixtureMeta() *tableMeta {
	return &tableMeta{Columns: []columnMeta{
		{Name: "id", Unsigned: true},
		{Name: "name", CollationID: utf8mb4GeneralCI},
		{Name: "status", EnumValues: []string{"active", "inactive"}},
		{Name: "tags", SetMembers: []string{"a", "b"}},
	}}
}

// filterWithCacheFor pre-populates the cache for one table, so resolveColumns exercises
// the fallback without a live server.
func filterWithCacheFor(key string, meta *tableMeta) ChangeFilter {
	f := NewChangeFilter(nil, Binlog{}, false, identityConverter)
	if meta != nil {
		f.schema.tables[key] = meta
	}
	return f
}

func filterWithCache(meta *tableMeta) ChangeFilter {
	return filterWithCacheFor("shop.orders", meta)
}

// TestResolveColumnsFallbackMatchesBinlogMetadata is the core guarantee: a row decodes
// identically whether its metadata came from the binlog or from information_schema.
func TestResolveColumnsFallbackMatchesBinlogMetadata(t *testing.T) {
	ctx := context.Background()
	row := []interface{}{int64(5), "héllo", int64(1), int64(3)}

	fromBinlog, err := filterWithCache(nil).resolveColumns(ctx, &replication.RowsEvent{Table: fullTableMap()})
	require.NoError(t, err)

	fromSchema, err := filterWithCache(fixtureMeta()).resolveColumns(ctx, &replication.RowsEvent{Table: baseTableMap()})
	require.NoError(t, err)

	assert.Equal(t, fromBinlog.names, fromSchema.names)
	assert.Equal(t, fromBinlog.types, fromSchema.types)
	assert.Equal(t, fromBinlog.enumValues, fromSchema.enumValues)
	assert.Equal(t, fromBinlog.setMembers, fromSchema.setMembers)
	assert.Equal(t, fromBinlog.collations, fromSchema.collations)

	binlogRecord, err := convertRowToMap(row, fromBinlog, identityConverter)
	require.NoError(t, err)
	schemaRecord, err := convertRowToMap(row, fromSchema, identityConverter)
	require.NoError(t, err)

	assert.Equal(t, map[string]interface{}{
		"id":     int64(5),
		"name":   "héllo",
		"status": "active",
		"tags":   "a,b",
	}, binlogRecord)
	assert.Equal(t, binlogRecord, schemaRecord)
}

func TestResolveColumnsUnsignedFromFallback(t *testing.T) {
	// UNSIGNED drives stripSignExtension in the driver; losing it corrupts large values
	// silently rather than failing.
	view, err := filterWithCache(fixtureMeta()).resolveColumns(context.Background(),
		&replication.RowsEvent{Table: baseTableMap()})
	require.NoError(t, err)
	assert.Equal(t, "UNSIGNED BIGINT", view.types[0])
}

// TestResolveColumnsSignednessOnlyFallback covers names logged but SignednessBitmap absent
// on a table that has a numeric column: the cache supplies signedness alone, and the
// binlog's own ENUM/SET members and collations must still win.
func TestResolveColumnsSignednessOnlyFallback(t *testing.T) {
	tableMap := fullTableMap()
	tableMap.SignednessBitmap = nil

	meta := fixtureMeta()
	meta.Columns[2].EnumValues = []string{"WRONG", "ALSO WRONG"}

	view, err := filterWithCache(meta).resolveColumns(context.Background(),
		&replication.RowsEvent{Table: tableMap})
	require.NoError(t, err)

	assert.Equal(t, []string{"active", "inactive"}, view.enumValues[2], "binlog members still win")
	assert.Equal(t, "UNSIGNED BIGINT", view.types[0], "signedness comes from information_schema")
}

// TestResolveColumnsMinimalPrefersBinlogCollations covers MINIMAL, where each field must
// come from whichever source carries it. The binlog's collations describe the table as of
// the event, information_schema only as it is now.
func TestResolveColumnsMinimalPrefersBinlogCollations(t *testing.T) {
	meta := fixtureMeta()
	meta.Columns[1].CollationID = latin1SwedishCI // stale; the binlog says utf8mb4

	view, err := filterWithCache(meta).resolveColumns(context.Background(),
		&replication.RowsEvent{Table: minimalTableMap()})
	require.NoError(t, err)

	assert.Equal(t, uint64(utf8mb4GeneralCI), view.collations[1], "binlog collation wins over information_schema")
	assert.Equal(t, "UNSIGNED BIGINT", view.types[0], "signedness comes from the binlog")
	assert.Equal(t, []string{"id", "name", "status", "tags"}, view.names, "names come from information_schema")
	assert.Equal(t, []string{"active", "inactive"}, view.enumValues[2], "ENUM members come from information_schema")
	assert.Equal(t, []string{"a", "b"}, view.setMembers[3], "SET members come from information_schema")
}

// TestResolveColumnsNoNumericColumnsSkipsSchemaLookup pins the other half: with no numeric
// column there is no signedness to be missing, so a FULL server must not touch
// information_schema. The filter has no client, so returning a view at all is the assertion.
func TestResolveColumnsNoNumericColumnsSkipsSchemaLookup(t *testing.T) {
	view, err := filterWithCacheFor("shop.notes", nil).resolveColumns(context.Background(),
		&replication.RowsEvent{Table: stringOnlyTableMap()})
	require.NoError(t, err)

	assert.Equal(t, []string{"body", "created_at"}, view.names)
	assert.Equal(t, []string{"VARCHAR", "DATETIME"}, view.types)
	assert.Equal(t, uint64(utf8mb4GeneralCI), view.collations[0])
}

func TestResolveColumnsRejectsSchemaDrift(t *testing.T) {
	meta := fixtureMeta()
	meta.Columns = meta.Columns[:3] // a column was added after our information_schema read

	_, err := filterWithCache(meta).resolveColumns(context.Background(),
		&replication.RowsEvent{Table: baseTableMap()})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "schema drift")
}

func TestResolveColumnsWithoutSchemaClient(t *testing.T) {
	// A bare TableMapEvent and no client must fail loudly, not emit missing columns.
	_, err := filterWithCache(nil).resolveColumns(context.Background(),
		&replication.RowsEvent{Table: baseTableMap()})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no schema client is configured")
}

func TestConvertRowToMapEnumAndSetEdgeCases(t *testing.T) {
	view, err := filterWithCache(fixtureMeta()).resolveColumns(context.Background(),
		&replication.RowsEvent{Table: baseTableMap()})
	require.NoError(t, err)

	tests := []struct {
		name       string
		row        []interface{}
		wantStatus interface{}
		wantTags   interface{}
	}{
		{"invalid enum stored as index 0", []interface{}{int64(1), "a", int64(0), int64(0)}, "", ""},
		{"out-of-range enum index", []interface{}{int64(1), "a", int64(99), int64(0)}, "", ""},
		{"last enum member", []interface{}{int64(1), "a", int64(2), int64(0)}, "inactive", ""},
		{"single set bit", []interface{}{int64(1), "a", int64(1), int64(2)}, "active", "b"},
		{"null enum and set", []interface{}{int64(1), "a", nil, nil}, nil, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record, err := convertRowToMap(tt.row, view, identityConverter)
			require.NoError(t, err)
			assert.Equal(t, tt.wantStatus, record["status"])
			assert.Equal(t, tt.wantTags, record["tags"])
		})
	}
}

func TestConvertRowToMapColumnCountMismatch(t *testing.T) {
	view, err := filterWithCache(fixtureMeta()).resolveColumns(context.Background(),
		&replication.RowsEvent{Table: baseTableMap()})
	require.NoError(t, err)

	_, err = convertRowToMap([]interface{}{int64(1), "a"}, view, identityConverter)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "column count mismatch")
}

func TestIsBinaryCollation(t *testing.T) {
	testCases := []struct {
		name        string
		collationID uint64
		binary      bool
	}{
		{
			name:        "the binary charset",
			collationID: 63,
			binary:      true,
		},
		{
			name:        "utf8mb4 general",
			collationID: 45,
			binary:      false,
		},
		{
			name:        "utf8mb4 0900",
			collationID: 255,
			binary:      false,
		},
		{
			name:        "latin1 swedish",
			collationID: 8,
			binary:      false,
		},
		{
			name:        "unset",
			collationID: 0,
			binary:      false,
		},
		{
			name:        "out of range ids are not binary",
			collationID: 1 << 40,
			binary:      false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.binary, isBinaryCollation(tc.collationID))
		})
	}
}

func TestBinaryTypeName(t *testing.T) {
	testCases := []struct {
		wireType string
		want     string
	}{
		{
			wireType: "CHAR",
			want:     "BINARY",
		},
		{
			wireType: "VARCHAR",
			want:     "VARBINARY",
		},
		{
			wireType: "BLOB",
			want:     "BLOB",
		},
		{
			wireType: "LONGBLOB",
			want:     "LONGBLOB",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.wireType, func(t *testing.T) {
			assert.Equal(t, tc.want, binaryTypeName(tc.wireType))
		})
	}
}

// TestFixedStringWidth pins the declared width unpacked from a CHAR or BINARY column's TableMapEvent
// meta the three ways it is packed: a bare width, the real type in the high byte with the width
// below it, and the width's high bits folded into the type byte once the width passes 255.
func TestFixedStringWidth(t *testing.T) {
	testCases := []struct {
		name string
		meta uint16
		want int
	}{
		{
			name: "binary(16)",
			meta: uint16(mysql.MYSQL_TYPE_STRING)<<8 | 16,
			want: 16,
		},
		{
			name: "binary(255)",
			meta: uint16(mysql.MYSQL_TYPE_STRING)<<8 | 255,
			want: 255,
		},
		{
			name: "char(255) utf8mb4 width folded into the type byte",
			meta: uint16(mysql.MYSQL_TYPE_STRING^((1020&0x300)>>4))<<8 | (1020 & 0xFF),
			want: 1020,
		},
		{
			name: "bare width",
			meta: 16,
			want: 16,
		},
		{
			name: "no width",
			want: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, fixedWidth(tc.meta))
		})
	}
}

func TestTextTypeName(t *testing.T) {
	testCases := []struct {
		wireType string
		want     string
	}{
		{
			wireType: "TINYBLOB",
			want:     "TINYTEXT",
		},
		{
			wireType: "BLOB",
			want:     "TEXT",
		},
		{
			wireType: "MEDIUMBLOB",
			want:     "MEDIUMTEXT",
		},
		{
			wireType: "LONGBLOB",
			want:     "LONGTEXT",
		},
		{
			wireType: "VARCHAR",
			want:     "VARCHAR",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.wireType, func(t *testing.T) {
			assert.Equal(t, tc.want, textTypeName(tc.wireType))
		})
	}
}

// TestDecodeCollatedValue checks what a collated column's value and wire type become on each side
// of state version 8.
func TestDecodeCollatedValue(t *testing.T) {
	defer func(version int) { constants.LoadedStateVersion = version }(constants.LoadedStateVersion)

	testCases := []struct {
		name         string
		stateVersion int
		val          any
		collationID  uint64
		width        int
		columnType   string
		want         any
		wantType     string
	}{
		{
			name:         "below v8 binary bytes decode as text under the wire type",
			stateVersion: 7,
			val:          []byte{0xFF, 0x05},
			collationID:  63,
			width:        16,
			columnType:   "CHAR",
			want:         string([]byte{0xFF, 0x05}),
			wantType:     "CHAR",
		},
		{
			name:         "below v8 latin1 decodes as text under the wire type",
			stateVersion: 7,
			val:          []byte{0xE9},
			collationID:  8,
			width:        0,
			columnType:   "BLOB",
			want:         "é",
			wantType:     "BLOB",
		},
		{
			name:         "binary CHAR pads to its width as BINARY",
			stateVersion: 8,
			val:          string([]byte{0xFF, 0x05}),
			collationID:  63,
			width:        16,
			columnType:   "CHAR",
			want:         append([]byte{0xFF, 0x05}, make([]byte, 14)...),
			wantType:     "BINARY",
		},
		{
			name:         "binary VARCHAR keeps its bytes as VARBINARY",
			stateVersion: 8,
			val:          string([]byte{0x10, 0x20}),
			collationID:  63,
			width:        0,
			columnType:   "VARCHAR",
			want:         []byte{0x10, 0x20},
			wantType:     "VARBINARY",
		},
		{
			name:         "binary BLOB keeps its bytes and type",
			stateVersion: 8,
			val:          []byte{0x00, 0x01, 0xFF},
			collationID:  63,
			width:        0,
			columnType:   "BLOB",
			want:         []byte{0x00, 0x01, 0xFF},
			wantType:     "BLOB",
		},
		{
			name:         "latin1 BLOB decodes as TEXT",
			stateVersion: 8,
			val:          []byte{0xE9},
			collationID:  8,
			width:        0,
			columnType:   "BLOB",
			want:         "é",
			wantType:     "TEXT",
		},
		{
			name:         "utf8mb4 CHAR stays text",
			stateVersion: 8,
			val:          "héllo",
			collationID:  45,
			width:        0,
			columnType:   "CHAR",
			want:         "héllo",
			wantType:     "CHAR",
		},
		{
			name:         "a value that is not bytes is left alone",
			stateVersion: 8,
			val:          int64(5),
			collationID:  63,
			width:        16,
			columnType:   "CHAR",
			want:         int64(5),
			wantType:     "CHAR",
		},
		{
			name:         "a nil byte slice is left alone",
			stateVersion: 8,
			val:          []byte(nil),
			collationID:  63,
			width:        16,
			columnType:   "CHAR",
			want:         []byte(nil),
			wantType:     "CHAR",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = tc.stateVersion
			got, gotType := decodeCollatedValue(tc.val, tc.collationID, tc.width, tc.columnType)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.wantType, gotType)
		})
	}
}

func TestChangeFilterFilterRowsEvent(t *testing.T) {
	defer func(version int) { constants.LoadedStateVersion = version }(constants.LoadedStateVersion)
	constants.LoadedStateVersion = constants.LatestStateVersion

	// code VARCHAR(16) and note BLOB under FULL metadata, each with its own binlog collation.
	collatedTable := func(code, note uint64) *replication.TableMapEvent {
		return &replication.TableMapEvent{
			Schema:        []byte("shop"),
			Table:         []byte("orders"),
			ColumnCount:   2,
			ColumnType:    []byte{mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_BLOB},
			ColumnMeta:    []uint16{16, 2},
			ColumnName:    [][]byte{[]byte("code"), []byte("note")},
			ColumnCharset: []uint64{code, note},
		}
	}
	// name VARCHAR(32) under MINIMAL metadata, which omits column names.
	namelessTable := func() *replication.TableMapEvent {
		return &replication.TableMapEvent{
			Schema:         []byte("shop"),
			Table:          []byte("orders"),
			ColumnCount:    1,
			ColumnType:     []byte{mysql.MYSQL_TYPE_VARCHAR},
			ColumnMeta:     []uint16{32},
			DefaultCharset: []uint64{utf8mb4GeneralCI},
		}
	}

	// varcharTable is two VARCHAR(16) columns a and b under FULL metadata, with the binlog collation of each.
	varcharTable := func(a, b uint64) *replication.TableMapEvent {
		return &replication.TableMapEvent{
			Schema:        []byte("shop"),
			Table:         []byte("orders"),
			ColumnCount:   2,
			ColumnType:    []byte{mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VARCHAR},
			ColumnMeta:    []uint16{16, 16},
			ColumnName:    [][]byte{[]byte("a"), []byte("b")},
			ColumnCharset: []uint64{a, b},
		}
	}
	// typeNameConverter hands back the SQL type each value was converted as.
	typeNameConverter := func(_ interface{}, columnType string) (interface{}, error) {
		return columnType, nil
	}
	errUnconvertible := errors.New("value does not fit its column")

	testCases := []struct {
		name     string
		tableMap *replication.TableMapEvent
		row      []interface{}
		// status answers the position read that anchors an information_schema load; nil when the binlog names the columns.
		status *sqlmock.Rows
		// eventType is the type in the event header; zero means a write.
		eventType replication.EventType
		// converter stands in for the driver's; nil means identityConverter.
		converter func(value interface{}, columnType string) (interface{}, error)
		want      []map[string]interface{}
		// wantBytes, when set, is the on-disk size of the row the change carries.
		wantBytes int64
		wantErr   error
	}{
		{
			name:      "an event that is not a row write, update or delete delivers nothing",
			tableMap:  collatedTable(binaryCollationID, latin1SwedishCI),
			row:       []interface{}{string([]byte{0x10, 0x20}), []byte{0xE9}},
			eventType: replication.TABLE_MAP_EVENT,
		},
		{
			name:      "a value the converter rejects fails the event",
			tableMap:  collatedTable(binaryCollationID, latin1SwedishCI),
			row:       []interface{}{string([]byte{0x10, 0x20}), []byte{0xE9}},
			converter: func(interface{}, string) (interface{}, error) { return nil, errUnconvertible },
			wantErr:   errUnconvertible,
		},
		{
			name: "names each binlog column type for the converter and sizes the row by its values",
			tableMap: &replication.TableMapEvent{
				Schema:      []byte("shop"),
				Table:       []byte("orders"),
				ColumnCount: 8,
				ColumnType: []byte{
					mysql.MYSQL_TYPE_DECIMAL,
					mysql.MYSQL_TYPE_NULL,
					mysql.MYSQL_TYPE_ENUM,
					mysql.MYSQL_TYPE_SET,
					mysql.MYSQL_TYPE_TINY_BLOB,
					mysql.MYSQL_TYPE_MEDIUM_BLOB,
					mysql.MYSQL_TYPE_LONG_BLOB,
					0xF0,
				},
				ColumnMeta:       make([]uint16, 8),
				ColumnName:       [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e"), []byte("f"), []byte("g"), []byte("h")},
				SignednessBitmap: []byte{0x00},
			},
			row:       []interface{}{1.5, nil, int64(1), int64(2), []byte("t"), []byte("m"), []byte("l"), "x"},
			converter: typeNameConverter,
			want: []map[string]interface{}{{
				"a": "DECIMAL",
				"b": "NULL",
				"c": "ENUM",
				"d": "SET",
				"e": "TINYBLOB",
				"f": "MEDIUMBLOB",
				"g": "LONGBLOB",
				"h": "UNKNOWN_TYPE: 240",
			}},
			// none is fixed-width: 3 for the text of 1.5, nothing for the null, 1 for every other value
			wantBytes: 9,
		},
		{
			name:     "an empty value and a collation the parser does not know pass through as text",
			tableMap: varcharTable(utf8mb4GeneralCI, 9999),
			row:      []interface{}{[]byte{}, []byte("raw")},
			want:     []map[string]interface{}{{"a": "", "b": "raw"}},
		},
		{
			name:     "binlog collations pick binary bytes and charset decoding",
			tableMap: collatedTable(binaryCollationID, latin1SwedishCI),
			row:      []interface{}{string([]byte{0x10, 0x20}), []byte{0xE9}},
			want:     []map[string]interface{}{{"code": []byte{0x10, 0x20}, "note": "é"}},
		},
		{
			// The low 32 bits name binary and latin1, so a truncating cast would misread them.
			name:     "collation ids past int32 are not binary and pass bytes through",
			tableMap: collatedTable(1<<32|binaryCollationID, 1<<32|latin1SwedishCI),
			row:      []interface{}{string([]byte{0x10, 0x20}), []byte{0xE9}},
			want:     []map[string]interface{}{{"code": string([]byte{0x10, 0x20}), "note": string([]byte{0xE9})}},
		},
		{
			name:     "omitted column names load from information_schema anchored at the binlog position",
			tableMap: namelessTable(),
			row:      []interface{}{"alice"},
			status:   sqlmock.NewRows(binlogStatusColumns).AddRow("binlog.000003", 157, "", "", ""),
			want:     []map[string]interface{}{{"name": "alice"}},
		},
		{
			name:     "omitted column names cannot be anchored with binary logging off",
			tableMap: namelessTable(),
			row:      []interface{}{"alice"},
			status:   sqlmock.NewRows(binlogStatusColumns),
			wantErr:  ErrNoBinlogPosition,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, mock := newMockDB(t)
			if tc.status != nil {
				mock.ExpectQuery(jdbc.MySQLCDCColumnMetadataQuery()).WithArgs("shop", "orders").
					WillReturnRows(sqlmock.NewRows([]string{"name", "type", "collation"}).AddRow("name", "varchar(32)", "utf8mb4_general_ci"))
				mock.ExpectQuery(jdbc.MySQLCDCTableCollationQuery()).WithArgs("shop", "orders").
					WillReturnRows(sqlmock.NewRows([]string{"collation"}).AddRow("utf8mb4_general_ci"))
				mock.ExpectQuery(jdbc.MySQLCDCSchemaCollationQuery()).WithArgs("shop").
					WillReturnRows(sqlmock.NewRows([]string{"collation"}).AddRow("utf8mb4_general_ci"))
				mock.ExpectQuery("SELECT @@version").WillReturnRows(sqlmock.NewRows([]string{"@@version"}).AddRow("8.4.2"))
				mock.ExpectQuery(jdbc.MySQLMasterStatusQueryNew()).WillReturnRows(tc.status)
			}
			converter := tc.converter
			if converter == nil {
				converter = identityConverter
			}
			eventType := tc.eventType
			if eventType == replication.UNKNOWN_EVENT {
				eventType = replication.WRITE_ROWS_EVENTv2
			}
			filter := NewChangeFilter(client, Binlog{}, false, converter, types.NewStream("orders", "shop", nil).Wrap(0))

			var got []map[string]interface{}
			var gotBytes int64
			err := filter.FilterRowsEvent(context.Background(),
				&replication.RowsEvent{Table: tc.tableMap, Rows: [][]interface{}{tc.row}},
				&replication.BinlogEvent{Header: &replication.EventHeader{EventType: eventType}},
				mysql.Position{Name: "binlog.000003", Pos: 300},
				func(_ context.Context, change abstract.CDCChange) error {
					got = append(got, change.Data)
					gotBytes += change.Bytes
					return nil
				})
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, got)
			if tc.wantBytes != 0 {
				require.Equal(t, tc.wantBytes, gotBytes)
			}
		})
	}
}
