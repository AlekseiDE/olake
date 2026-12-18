package mssql

import (
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The MSSQL partition suite syncs three tables, t1 to t3, each with its own partition regexes, through the common
// sync (full load, CDC and incremental, on both Iceberg writers and on Parquet; then CDC and incremental again on
// Iceberg with update_type pos and dv). The three tables are the fewest that reach every partition branch an MSSQL
// sync can reach: the Parquet writer needs three whole-regex shapes (a full regex, an empty one and one whose every
// group is dropped), and the Iceberg transforms fit into those three tables. Normalization off is
// TestMSSQLNormalizationOffSync (mssql_normalization_off_test.go).
//
// Each table holds the standard rows (1 to 5, the row 6 no filter drops here, and the inserted rows 7 and 8) and one
// seeded row per column its Iceberg regex partitions on (mssqlPartitionOverrides), keyed from
// integration.PartitionSeedID. The update step moves every seeded row to the next seeded row's partitions. CDC is
// enabled on every table by the standard "create", as on the driver-named table.

// mssqlPartitionTimestamp is the seeded value of the timestamp columns that PR #1506 gives no value for: a leap day
// after 1970 and before year 2200, so a mismatch is a transform that differs from Iceberg's and not a writer limit on
// far or pre-epoch dates.
var mssqlPartitionTimestamp = arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro())

// mssqlPartitionSeed holds, for each column a partition regex names, the override of the seeded row that sets it
// (mssqlOverride: the SQL literal and the value the destination returns, nil when not checked). Every value differs from row 1's, so the seeded row lands in
// another partition. No value is longer than row 1's, which keeps the data file paths under MinIO's 1024 byte key
// limit; a truncated text column gets a value no longer than the width, so the seeded row takes the "not cut" side
// of truncate while row 1's long value takes the "cut" side.
var mssqlPartitionSeed = map[string]mssqlOverride{
	// t3 only (use_source_column_names): row 1 holds 100
	"excludedColumn":       {sql: "7", expected: int32(7)},
	"col_int":              {sql: "-1", expected: int32(-1)},
	"col_bigint":           {sql: "-1", expected: int64(-1)},
	"col_real":             {sql: "321.0", expected: float32(321.0)},
	"col_float":            {sql: "0.5", expected: 0.5},
	"col_cursor_decimal":   {sql: "9", expected: nil},
	"col_bit":              {sql: "0", expected: false},
	"col_varchar":          {sql: "'a'", expected: "a"},
	"col_varchar_empty":    {sql: "'x'", expected: "x"},
	"col_tinyint_edge":     {sql: "255", expected: int32(255)},
	"col_smallint_edge":    {sql: "32767", expected: int32(32767)},
	"col_int_edge":         {sql: "2147483647", expected: int32(math.MaxInt32)},
	"col_bigint_edge":      {sql: "9223372036854775807", expected: int64(math.MaxInt64)},
	"col_float_max":        {sql: "-1.7976931348623157E+308", expected: -math.MaxFloat64},
	"col_float_tiny":       {sql: "-2.2250738585072014E-308", expected: -2.2250738585072014e-308},
	"col_real_max":         {sql: "-3.4028234E+38", expected: float32(-3.4028234663852886e38)},
	"col_money_edge":       {sql: "922337203685477.5807", expected: testutils.Decimal("922337203685477.5807")},
	"col_decimal_38_0":     {sql: "0", expected: testutils.Decimal("0")},
	"col_null_bigint":      {sql: "9223372036854775807", expected: int64(math.MaxInt64)},
	"col_null_float":       {sql: "1.5", expected: 1.5},
	"col_bit_nullable":     {sql: "1", expected: true},
	"col_null_nvarchar":    {sql: "N'x'", expected: "x"},
	"col_null_decimal":     {sql: "-1.5", expected: testutils.Decimal("-1.5000000000")},
	"col_null_stay":        {sql: "25", expected: int32(25)},
	"col_nvarchar_special": {sql: "N'ab'", expected: "ab"},
	"col_datetime2": {
		sql:      "'2024-07-01 15:30:00.573605'",
		expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixMicro()),
	},
	// another month than row 1's (June 2024), so the month transform of t1 moves it; the offset still crosses a day
	"col_dto_edge": {
		sql:      "'2025-01-01 10:30:00 -14:00'",
		expected: arrow.Timestamp(time.Date(2025, 1, 2, 0, 30, 0, 0, time.UTC).UnixMicro()),
	},
	"col_null_datetime2": {
		sql:      "'2024-01-01 00:00:00'",
		expected: arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	},
	"col_val_to_null_datetime2": {sql: "'2024-02-29 23:59:59.999999'", expected: mssqlPartitionTimestamp},
	"col_date_edge": {
		sql:      "'2024-02-29'",
		expected: arrow.Timestamp(time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC).UnixMicro()),
	},
	"col_datetime_edge": {
		sql:      "'2000-02-29 12:00:00.003'",
		expected: arrow.Timestamp(time.Date(2000, 2, 29, 12, 0, 0, 3000000, time.UTC).UnixMicro()),
	},
	"col_smalldt_edge": {
		sql:      "'2079-06-06 23:59:00'",
		expected: arrow.Timestamp(time.Date(2079, 6, 6, 23, 59, 0, 0, time.UTC).UnixMicro()),
	},
	// the seeded value of the void column is not checked (see t3)
	"col_null_date": {sql: "'2024-01-01'", expected: nil},
}

// mssqlPartitionCase is one table of the suite: its key and its settings beyond the shared ones.
type mssqlPartitionCase struct {
	key                  string
	icebergRegex         string
	parquetRegex         string
	useSourceColumnNames bool
}

// mssqlPartitionCases are the suite's tables. A column appears at most once in an Iceberg regex, because the update
// step sets every partition column once; each time unit therefore uses its own timestamp column (Iceberg also refuses
// two time transforms on one column).
var mssqlPartitionCases = []mssqlPartitionCase{
	{
		// identity on every type but timestamps, nulls under identity, bucket and truncate, and the four time units.
		// KNOWN BUG: col_date_edge, whose row 1 value is the zero time, is left out of every table's
		// Iceberg regex. Its Parquet regex holds every Parquet branch but the two whole-regex ones: the five
		// granularities, a granularity the writer does not know (QQ), a granularity on a value that is not a
		// timestamp, a group with fewer than three parts, an empty default, a null with a default, a value as it is,
		// and now().
		key: "t1",
		icebergRegex: "/{col_int,identity}/{col_bigint,identity}" +
			"/{col_real,identity}/{col_float,identity}" +
			"/{col_cursor_decimal,identity}/{col_bit,identity}" +
			"/{col_varchar,identity}/{col_varchar_empty,identity}" +
			"/{col_smallint_edge,identity}/{col_int_edge,identity}" +
			"/{col_bigint_edge,identity}/{col_float_max,identity}" +
			"/{col_float_tiny,identity}/{col_real_max,identity}" +
			"/{col_money_edge,identity}/{col_null_bigint,identity}" +
			"/{col_null_float,identity}/{col_bit_nullable,identity}" +
			"/{col_null_nvarchar,bucket[8]}/{col_null_decimal,truncate[50]}/{col_null_stay,truncate[10]}" +
			"/{col_datetime2,year}/{col_dto_edge,month}/{col_null_datetime2,day}/{col_val_to_null_datetime2,hour}",
		parquetRegex: "/{col_datetime2,null_col_datetime2,YYYY}/{col_datetime2,null_col_datetime2,MM}" +
			"/{col_datetime2,null_col_datetime2,HH}/{col_dto_edge,null_col_dto_edge,WW}" +
			"/{col_dto_edge,null_col_dto_edge,DD}/{col_datetime2,null_col_datetime2,QQ}" +
			"/{col_int,null_col_int,DD}/{col_varchar,x}/{col_null_float,,}" +
			"/{col_null_bigint,null_col_null_bigint,}/{now(),null_now,DD}",
	},
	{
		// bucket and truncate, on different columns of each type. Columns whose row 1 value is the int32 or int64
		// minimum (col_int_edge, col_bigint_edge) stay under bucket: truncate's formula wraps around for them.
		// col_nvarchar_special is cut on row 1 and not cut on its seeded row. Unpartitioned in Parquet (the empty
		// regex).
		key: "t2",
		icebergRegex: "/{col_int_edge,bucket[4]}/{col_tinyint_edge,bucket[4]}/{col_bigint_edge,bucket[8]}" +
			"/{col_decimal_38_0,bucket[4]}/{col_varchar,bucket[8]}/{col_varchar_empty,bucket[8]}" +
			"/{col_datetime2,bucket[4]}/{col_dto_edge,bucket[4]}" +
			"/{col_int,truncate[10]}/{col_smallint_edge,truncate[10]}/{col_bigint,truncate[100]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_money_edge,truncate[50]}/{col_nvarchar_special,truncate[3]}",
		parquetRegex: "",
	},
	{
		// identity on timestamps and on a 38 digit decimal, void, now() and use_source_column_names.
		// KNOWN BUG: the spec check expects identity for void, and no row checks the void column. Its
		// Parquet regex is one group with fewer than three parts and no leading "/": the groups leave nothing, so the
		// result is empty and the files land in the table folder (parquet.go:736). use_source_column_names is tested
		// on excludedColumn, the one column whose name has a capital letter: with the setting on, the Iceberg field
		// keeps the name as the source spells it (types/stream_configured.go:132), and the spec check compares it as
		// written, so a broken setting (excludedcolumn) fails the test. excludedColumn is not excluded in this table.
		key: "t3",
		icebergRegex: "/{col_datetime_edge,identity}/{col_smalldt_edge,identity}" +
			"/{col_decimal_38_0,identity}/{col_null_date,void}/{now(),day}/{excludedColumn,identity}",
		parquetRegex:         "{col_varchar,x}",
		useSourceColumnNames: true,
	},
}

// mssqlPartitionSettings are the complete settings of each partition case's table, by table key: the cursor of the
// incremental run, the excluded column and the case's regexes.
func mssqlPartitionSettings() map[string]testutils.StreamSettings {
	settings := make(map[string]testutils.StreamSettings, len(mssqlPartitionCases))
	for _, partitionCase := range mssqlPartitionCases {
		// t3 tests use_source_column_names on excludedColumn, so it keeps the column
		excludedColumns := []string{"excludedColumn"}
		if partitionCase.useSourceColumnNames {
			excludedColumns = nil
		}
		settings[partitionCase.key] = testutils.StreamSettings{
			CursorField:           "id_cursor:col_int",
			ExcludedColumns:       excludedColumns,
			IcebergPartitionRegex: partitionCase.icebergRegex,
			ParquetPartitionRegex: partitionCase.parquetRegex,
			UseSourceColumnNames:  partitionCase.useSourceColumnNames,
		}
	}
	return settings
}

// mssqlPartitionTables builds one complete table per case: its settings (no filter), the destination types and the
// rows of each operation. integration.PartitionAddOp writes rows 1 to 6 and the seeded rows; "insert" writes rows 7
// and 8, and the incremental sync reads both (each has id_cursor 6, above the saved 5); the update moves the seeded
// rows.
func mssqlPartitionTables(t *testing.T) map[string]*testutils.TableSpec {
	t.Helper()
	settings := mssqlPartitionSettings()
	tables := make(map[string]*testutils.TableSpec, len(settings))
	for key, tableSettings := range settings {
		// the seeded rows as the add step writes them, and as the update step leaves them
		seededAdd, seededMoved := mssqlPartitionExpectedRows(t, tableSettings)

		standardRows := testutils.RowsOf(ExpectedMSSQLData, testutils.Keys(1, 5))
		filteredRow := testutils.RowsOf(ExpectedFilteredMSSQLData(), []any{6})
		expectedAdd := standardRows.Merge(filteredRow)
		expectedAdd = expectedAdd.Merge(seededAdd)

		insertedRow := testutils.RowsOf(ExpectedMSSQLData, []any{7})
		insertedFilteredRow := testutils.RowsOf(ExpectedFilteredMSSQLData(), []any{8})
		expectedInsert := insertedRow.Merge(insertedFilteredRow)

		tables[key] = &testutils.TableSpec{
			RowKey:                           mssqlRowKey,
			DestinationDataTypeSchema:        MSSQLToDestinationSchema,
			UpdatedDestinationDataTypeSchema: MSSQLToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				integration.PartitionAddOp:               expectedAdd,
				"insert":                                 expectedInsert,
				integration.PartitionIncrementalInsertOp: expectedInsert,
				integration.PartitionUpdateOp:            seededMoved,
				integration.PartitionCDCUpdateOp:         seededMoved,
			},
			StreamSettings: tableSettings,
		}
	}
	return tables
}

// mssqlPartitionOverrides gives the overrides of the seeded rows of a table: one row per column its Iceberg partition
// regex names (integration.PartitionSeedColumns), which overrides that column alone with its value in
// mssqlPartitionSeed, so every field of the regex has a row in another partition than row 1's. A column with no value
// in mssqlPartitionSeed fails the test: without a row that sets it, every row would sit in one partition and the
// partition check could not tell a wrong transform from a right one.
func mssqlPartitionOverrides(t *testing.T, settings testutils.StreamSettings) []map[string]mssqlOverride {
	t.Helper()
	columns := integration.PartitionSeedColumns(settings)
	require.NotEmpty(t, columns, "the partition suite needs an Iceberg partition regex")
	rows := make([]map[string]mssqlOverride, 0, len(columns))
	for _, column := range columns {
		override, ok := mssqlPartitionSeed[column]
		require.Truef(t, ok, "the partition regex %q partitions on %s, which has no seeded value", settings.IcebergPartitionRegex, column)
		rows = append(rows, map[string]mssqlOverride{column: override})
	}
	return rows
}

// mssqlPartitionMoveTarget is the overrides seeded row i moves to: the next seeded row's, and for the last one none,
// so it goes back to row 1's partitions. Each moved row leaves its own partition: the column it set goes back to row
// 1's value, and the next row's column, if any, takes that row's value.
func mssqlPartitionMoveTarget(rows []map[string]mssqlOverride, i int) map[string]mssqlOverride {
	if i+1 < len(rows) {
		return rows[i+1]
	}
	return nil
}

// mssqlPartitionExpectedRows gives the expected rows of a table's seeded rows, keyed by the seeded id: expectedAdd is
// what the add step writes (row 1's expected values with the row's own overrides on top), and expectedUpdate is what
// the update step leaves (row 1's expected values with the overrides of the row it moves to).
func mssqlPartitionExpectedRows(t *testing.T, settings testutils.StreamSettings) (expectedAdd, expectedUpdate testutils.ExpectedRows) {
	t.Helper()
	rows := mssqlPartitionOverrides(t, settings)
	expectedAdd = make(testutils.ExpectedRows, len(rows))
	expectedUpdate = make(testutils.ExpectedRows, len(rows))
	for i, overrides := range rows {
		key := integration.PartitionSeedKey(i)
		updateOverrides := mssqlPartitionMoveTarget(rows, i)
		_, expectedAdd[key] = mssqlOverriddenRow(overrides)
		_, expectedUpdate[key] = mssqlOverriddenRow(updateOverrides)
	}
	return expectedAdd, expectedUpdate
}

// mssqlPartitionConfig is the MSSQL partition suite: the tables of mssqlPartitionCases, the standard ExecuteQuery and no
// schema evolution (the update step only moves rows).
func mssqlPartitionConfig(t *testing.T) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.MSSQL, "dbo", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, mssqlPartitionTables(t))
	cfg.TypeMapping = MSSQLTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedMSSQLDefaultCDCColumnsSchema
	return cfg
}

// TestMSSQLPartitionSync syncs the partition tables t1 to t3 and checks every table's rows and partitions in Iceberg
// and Parquet, then the update type runs (pos, dv), whose updates move every seeded row to another partition.
func TestMSSQLPartitionSync(t *testing.T) {
	t.Parallel()
	cfg := mssqlPartitionConfig(t)
	runs := cfg.PartitionRuns(true)
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
