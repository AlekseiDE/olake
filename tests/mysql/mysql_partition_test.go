package mysql

import (
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The MySQL partition suite syncs three tables, t1 to t3, each with its own partition regexes, through the common
// sync (full load, CDC and incremental, on both Iceberg writers and on Parquet; then CDC and incremental again on
// Iceberg with update_type pos and dv). The three tables are the fewest that reach every partition branch a MySQL
// sync can reach: the Parquet writer needs three whole-regex shapes (a full regex, an empty one and one whose every
// group is dropped), and the Iceberg transforms fit into those three tables. Normalization off is
// TestMySQLNormalizationOffSync (mysql_normalization_off_test.go).
//
// Each table holds the standard rows (1 to 5, the row 998 no filter drops here, and the inserted rows 6 and 999) and
// one seeded row per column its Iceberg regex partitions on (mysqlPartitionOverrides), keyed from
// integration.PartitionSeedID. The update step moves every seeded row to the next seeded row's partitions.
//
// MySQL has no zero time (its smallest DATETIME is 1000-01-01) and no boolean type, so no table holds either.

// mysqlPartitionSeed holds, for each column a partition regex names, the override of the seeded row that sets it
// (mysqlOverride: the SQL literal and the value the destination returns, nil when not checked). Every value differs from row 1's, so the seeded row lands in
// another partition; a column under truncate gets a value that truncates to another partition too. The timestamps
// lie after 1970 and before year 2200, so a mismatch is a transform that differs from Iceberg's, not the far or
// pre-epoch day and hour counts that state below version 10 keeps. A truncated text or bytes column gets a value no longer than the width, so the
// seeded row takes the "not cut" side of truncate while row 1's long value takes the "cut" side.
var mysqlPartitionSeed = map[string]mysqlOverride{
	// t3 only (use_source_column_names): row 1 holds 100
	"excludedColumn":       {sql: "7", expected: int32(7)},
	"id_integer":           {sql: "202", expected: int32(202)},
	"id_bigint":            {sql: "987654321098765", expected: int64(987654321098765)},
	"price_float_max":      {sql: "-3.4e38", expected: float32(-3.4e38)},
	"price_double":         {sql: "654.321", expected: float64(654.321)},
	"price_double_negzero": {sql: "1.5", expected: float64(1.5)},
	// 50, not PR #1506's 9: truncate[50] puts 9 in row 1's partition (0)
	"id_cursor_decimal":   {sql: "50", expected: nil},
	"name_varchar":        {sql: "'abc'", expected: "abc"},
	"name_text_empty":     {sql: "'x'", expected: "x"},
	"id_tinyint_edge":     {sql: "127", expected: int32(127)},
	"id_int_edge":         {sql: "2147483647", expected: int32(2147483647)},
	"id_bigint_edge":      {sql: "9223372036854775807", expected: int64(9223372036854775807)},
	"id_int_unsigned_max": {sql: "4294967294", expected: int64(4294967294)},
	// as wide as truncate[2], so it is not cut
	"data_varbinary":    {sql: "X'0102'", expected: []byte{0x01, 0x02}},
	"data_fixed_binary": {sql: "X'FFFE'", expected: []byte{0xff, 0xfe, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}}, // MySQL pads BINARY(16)
	"data_blob":         {sql: "X'00'", expected: []byte{0x00}},
	"col_tinyblob":      {sql: "X'FE02'", expected: []byte{0xfe, 0x02}},
	// 100, not PR #1506's 18446744073709551614: olake reads both maxima as negative int64s (-1 and -2), which
	// truncate[100] puts in one partition (-100)
	"id_bigint_unsigned_max": {sql: "100", expected: int64(100)},
	"amount_decimal_38_30":   {sql: "87654321.098765432109876543210987654321", expected: testutils.Decimal("87654321.098765432109876543210987654321")},
	"amount_decimal_9_2":     {sql: "1234567.89", expected: testutils.Decimal("1234567.89")},
	"name_text_special":      {sql: "'ab'", expected: "ab"},
	"col_null_double":        {sql: "1.5", expected: float64(1.5)},
	"col_null_decimal":       {sql: "-1.5", expected: testutils.Decimal("-1.5000")},
	// not PR #1506's '': an empty value names an empty Parquet folder
	"col_null_text":    {sql: "'ab'", expected: "ab"},
	"col_null_blob":    {sql: "X'00'", expected: []byte{0x00}},
	"col_null_tinyint": {sql: "127", expected: int32(127)},
	"created_timestamp": {sql: "'2024-07-01 15:30:00.573605'",
		expected: arrow.Timestamp(time.Date(2024, 7, 1, 10, 0, 0, 573605000, time.UTC).UnixMicro())},
	"col_datetime_edge": {sql: "'2000-02-29 23:59:59.999999'",
		expected: arrow.Timestamp(time.Date(2000, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro())},
	"col_null_datetime": {sql: "'2024-01-01 00:00:00'",
		expected: arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_val_to_null_datetime": {sql: "'2024-01-01 01:00:00'",
		expected: arrow.Timestamp(time.Date(2024, 1, 1, 1, 0, 0, 0, time.UTC).UnixMicro())},
	"col_timestamp_edge": {sql: "'2038-01-19 03:14:07.999999'",
		expected: arrow.Timestamp(time.Date(2038, 1, 18, 21, 44, 7, 999999000, time.UTC).UnixMicro())},
	"col_date_edge": {sql: "'2000-02-29'", expected: arrow.Date32FromTime(time.Date(2000, 2, 29, 0, 0, 0, 0, time.UTC))},
	// the seeded value of the void column is not checked (see t3)
	"col_null_date": {sql: "'2024-01-01'", expected: nil},
}

// mysqlPartitionCase is one table of the suite: its key and its settings beyond the shared ones.
type mysqlPartitionCase struct {
	key                  string
	icebergRegex         string
	parquetRegex         string
	useSourceColumnNames bool
}

// mysqlPartitionCases are the suite's tables. A column appears at most once in an Iceberg regex, because the update
// step sets every partition column once; each time unit therefore uses its own timestamp column (Iceberg also refuses
// two time transforms on one column).
var mysqlPartitionCases = []mysqlPartitionCase{
	{
		// identity on every type but timestamps (bytes and fixed bytes included), nulls under identity, bucket and
		// truncate, and the four time units; col_datetime_edge holds year 1000 in row 1 (under day: Iceberg's count,
		// -354285, which state below version 10 saturates). Its Parquet regex holds every Parquet branch but the two whole-regex ones: the five
		// granularities, a granularity the writer does not know (QQ), a granularity on a value that is not a
		// timestamp, a group with fewer than three parts, an empty default, a null with a default, a bytes value
		// (base64 in the folder name), and now().
		key: "t1",
		icebergRegex: "/{id_integer,identity}/{id_bigint,identity}" +
			"/{price_float_max,identity}/{price_double,identity}" +
			"/{price_double_negzero,identity}/{id_cursor_decimal,identity}" +
			"/{name_varchar,identity}/{name_text_empty,identity}" +
			"/{id_tinyint_edge,identity}/{id_int_edge,identity}" +
			"/{id_int_unsigned_max,identity}/{data_varbinary,identity}" +
			"/{data_fixed_binary,identity}/{col_null_double,identity}" +
			"/{col_null_decimal,bucket[4]}/{col_null_text,truncate[3]}" +
			"/{col_null_blob,bucket[4]}/{col_null_tinyint,truncate[10]}" +
			"/{created_timestamp,year}/{col_datetime_edge,day}" +
			"/{col_null_datetime,month}/{col_val_to_null_datetime,hour}",
		parquetRegex: "/{created_timestamp,null_created_timestamp,YYYY}/{created_timestamp,null_created_timestamp,MM}" +
			"/{created_timestamp,null_created_timestamp,HH}/{col_datetime_edge,null_col_datetime_edge,WW}" +
			"/{col_datetime_edge,null_col_datetime_edge,DD}/{created_timestamp,null_created_timestamp,QQ}" +
			"/{id_integer,null_id_integer,DD}/{name_varchar,x}/{col_null_double,,}" +
			"/{col_null_text,null_col_null_text,}/{data_varbinary,null_data_varbinary,}/{now(),null_now,DD}",
	},
	{
		// bucket and truncate, on different columns of each type. Columns whose row 1 value is the type minimum
		// (id_int_edge, id_bigint_edge) stay under bucket: truncate's formula wraps around for them. data_fixed_binary
		// stays under bucket too: truncate on a fixed type fails the sync. name_text_special, data_varbinary and
		// data_blob are cut on row 1 and not cut on their seeded row. Unpartitioned in Parquet (the empty regex).
		key: "t2",
		icebergRegex: "/{id_int_edge,bucket[4]}/{id_bigint_edge,bucket[8]}/{amount_decimal_38_30,bucket[4]}" +
			"/{name_varchar,bucket[8]}/{name_text_empty,bucket[8]}/{created_timestamp,bucket[4]}" +
			"/{data_fixed_binary,bucket[4]}/{col_tinyblob,bucket[4]}" +
			"/{id_integer,truncate[10]}/{id_bigint,truncate[100]}/{id_bigint_unsigned_max,truncate[100]}" +
			"/{id_cursor_decimal,truncate[50]}/{name_text_special,truncate[3]}" +
			"/{data_varbinary,truncate[2]}/{data_blob,truncate[4]}",
		parquetRegex: "",
	},
	{
		// identity on dates and timestamps (col_timestamp_edge holds the first second after the epoch, col_date_edge year 1000)
		// and on a decimal, void, now() and use_source_column_names. KNOWN BUG: the spec check expects
		// identity for void, and no row checks the void column. Its Parquet regex is one group with fewer than three
		// parts and no leading "/": the groups leave nothing, so the result is empty and the files land in the table
		// folder (parquet.go:736). use_source_column_names is tested on excludedColumn, the one column whose name has
		// a capital letter: with the setting on, the Iceberg field keeps the name as the source spells it
		// (types/stream_configured.go:132), and the spec check compares it as written, so a broken setting
		// (excludedcolumn) fails the test. excludedColumn is not excluded in this table.
		key: "t3",
		icebergRegex: "/{col_timestamp_edge,identity}/{col_date_edge,identity}" +
			"/{amount_decimal_9_2,identity}/{col_null_date,void}/{now(),day}/{excludedColumn,identity}",
		parquetRegex:         "{name_varchar,x}",
		useSourceColumnNames: true,
	},
}

// mysqlPartitionSettings are the complete settings of each partition case's table, by table key: the cursor of the
// incremental run, the excluded column and the case's regexes.
func mysqlPartitionSettings() map[string]testutils.StreamSettings {
	settings := make(map[string]testutils.StreamSettings, len(mysqlPartitionCases))
	for _, partitionCase := range mysqlPartitionCases {
		// t3 tests use_source_column_names on excludedColumn, so it keeps the column
		excludedColumns := []string{"excludedColumn"}
		if partitionCase.useSourceColumnNames {
			excludedColumns = nil
		}
		settings[partitionCase.key] = testutils.StreamSettings{
			CursorField:           "id_cursor:id_smallint",
			ExcludedColumns:       excludedColumns,
			IcebergPartitionRegex: partitionCase.icebergRegex,
			ParquetPartitionRegex: partitionCase.parquetRegex,
			UseSourceColumnNames:  partitionCase.useSourceColumnNames,
		}
	}
	return settings
}

// mysqlPartitionTables builds one complete table per case: its settings (no filter), the destination types and the
// rows of each operation. integration.PartitionAddOp writes rows 1 to 5, the row 998 and the seeded rows; "insert"
// writes rows 6 and 999, and the incremental sync reads row 6 alone (row 999's id_cursor, -1, is below the saved
// one); the update moves the seeded rows.
func mysqlPartitionTables(t *testing.T) map[string]*testutils.TableSpec {
	t.Helper()
	settings := mysqlPartitionSettings()
	tables := make(map[string]*testutils.TableSpec, len(settings))
	for key, tableSettings := range settings {
		// the seeded rows as the add step writes them, and as the update step leaves them
		seededAdd, seededMoved := mysqlPartitionExpectedRows(t, tableSettings)

		standardRows := testutils.RowsOf(ExpectedMySQLData, testutils.Keys(1, 5))
		filteredRow := testutils.RowsOf(ExpectedFilteredData, []any{998})
		expectedAdd := standardRows.Merge(filteredRow)
		expectedAdd = expectedAdd.Merge(seededAdd)

		insertedRow := testutils.RowsOf(ExpectedMySQLData, []any{6})
		insertedFilteredRow := testutils.RowsOf(ExpectedFilteredData, []any{999})
		expectedInsert := insertedRow.Merge(insertedFilteredRow)

		tables[key] = &testutils.TableSpec{
			RowKey:                           mysqlRowKey,
			DestinationDataTypeSchema:        MySQLToDestinationSchema,
			UpdatedDestinationDataTypeSchema: MySQLToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				integration.PartitionAddOp:               expectedAdd,
				"insert":                                 expectedInsert,
				integration.PartitionIncrementalInsertOp: insertedRow,
				integration.PartitionUpdateOp:            seededMoved,
				integration.PartitionCDCUpdateOp:         seededMoved,
			},
			StreamSettings: tableSettings,
		}
	}
	return tables
}

// mysqlPartitionOverrides gives the overrides of the seeded rows of a table: one row per column its Iceberg
// partition regex names (integration.PartitionSeedColumns), which overrides that column alone with its value in
// mysqlPartitionSeed, so every field of the regex has a row in another partition than row 1's. A column with no
// value in mysqlPartitionSeed fails the test: without a row that sets it, every row would sit in one partition and
// the partition check could not tell a wrong transform from a right one.
func mysqlPartitionOverrides(t *testing.T, settings testutils.StreamSettings) []map[string]mysqlOverride {
	t.Helper()
	columns := integration.PartitionSeedColumns(settings)
	require.NotEmpty(t, columns, "the partition suite needs an Iceberg partition regex")
	rows := make([]map[string]mysqlOverride, 0, len(columns))
	for _, column := range columns {
		override, ok := mysqlPartitionSeed[column]
		require.Truef(t, ok, "the partition regex %q partitions on %s, which has no seeded value", settings.IcebergPartitionRegex, column)
		rows = append(rows, map[string]mysqlOverride{column: override})
	}
	return rows
}

// mysqlPartitionMoveTarget is the overrides seeded row i moves to: the next seeded row's, and for the last one none,
// so it goes back to row 1's partitions. Each moved row leaves its own partition: the column it set goes back to row
// 1's value, and the next row's column, if any, takes that row's value.
func mysqlPartitionMoveTarget(rows []map[string]mysqlOverride, i int) map[string]mysqlOverride {
	if i+1 < len(rows) {
		return rows[i+1]
	}
	return nil
}

// mysqlPartitionExpectedRows gives the expected rows of a table's seeded rows, keyed by the seeded id: expectedAdd is
// what the add step writes (row 1's expected values with the row's own overrides on top), and expectedUpdate is what
// the update step leaves (row 1's expected values with the overrides of the row it moves to).
func mysqlPartitionExpectedRows(t *testing.T, settings testutils.StreamSettings) (expectedAdd, expectedUpdate testutils.ExpectedRows) {
	t.Helper()
	rows := mysqlPartitionOverrides(t, settings)
	expectedAdd = make(testutils.ExpectedRows, len(rows))
	expectedUpdate = make(testutils.ExpectedRows, len(rows))
	for i, overrides := range rows {
		key := integration.PartitionSeedKey(i)
		updateOverrides := mysqlPartitionMoveTarget(rows, i)
		_, expectedAdd[key] = mysqlOverriddenRow(overrides)
		_, expectedUpdate[key] = mysqlOverriddenRow(updateOverrides)
	}
	return expectedAdd, expectedUpdate
}

// mysqlPartitionConfig is the MySQL partition suite: the tables of mysqlPartitionCases, the standard ExecuteQuery and no
// schema evolution (the update step only moves rows).
func mysqlPartitionConfig(t *testing.T) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.MySQL, "olake_mysql_test", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, mysqlPartitionTables(t))
	cfg.TypeMapping = MySQLTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedMySQLDefaultCDCColumnsSchema
	return cfg
}

// TestMySQLPartitionSync syncs the partition tables t1 to t3 and checks every table's rows and partitions in Iceberg
// and Parquet, then the update type runs (pos, dv), whose updates move every seeded row to another partition.
func TestMySQLPartitionSync(t *testing.T) {
	t.Parallel()
	cfg := mysqlPartitionConfig(t)
	runs := cfg.PartitionRuns(true)
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
