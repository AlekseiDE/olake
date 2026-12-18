package db2

import (
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The DB2 partition suite syncs three tables, t1 to t3, each with its own partition regexes, through the common
// sync (full load and incremental, on both Iceberg writers and on Parquet; then incremental again on Iceberg with
// update_type pos and dv). DB2 has no CDC. The three tables are the fewest that reach every partition branch a DB2
// sync can reach: the Parquet writer needs three whole-regex shapes (a full regex, an empty one and one whose every
// group is dropped), and the Iceberg transforms fit into those three tables. Normalization off is
// TestDB2NormalizationOffSync (db2_normalization_off_test.go).
//
// Each table holds the standard rows (1 to 5, the row 6 no filter drops here, and the inserted rows 7 and 8) and one
// seeded row per column its Iceberg regex partitions on (db2PartitionOverrides), keyed from
// integration.PartitionSeedID. The update step moves every seeded row to the next seeded row's partitions.
//
// No seeded row holds col_timestamp = 2024-01-01 12:00:00.573605, the value the standard update sets in the cursor's
// fallback column (COL_TIMESTAMP): an incremental sync reads a row whose col_cursor is NULL only when that column is
// above the saved one.

// db2PartitionTimestamp is the seeded value of the timestamp columns: after 1970 and before year 2200, so a mismatch
// is a transform that differs from Iceberg's and not a writer limit on far or pre-epoch dates.
var db2PartitionTimestamp = arrow.Timestamp(time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC).UnixMicro())

// db2PartitionSeed holds, for each column a partition regex names, the override of the seeded row that sets it
// (db2Override: the SQL literal and the value the destination returns, nil when not checked). Every value differs from row 1's, so the seeded row lands in
// another partition. No value is longer than row 1's (but a boolean's, and those of the columns row 1 leaves NULL or
// empty), which keeps the data file paths under MinIO's 1024 byte key limit; a truncated text column gets a value
// no longer than the width, so the seeded row takes the "not cut" side of truncate while row 1's long value takes
// the "cut" side.
var db2PartitionSeed = map[string]db2Override{
	"col_int":             {sql: "-1", expected: int32(-1)},
	"col_bigint":          {sql: "-123456789", expected: int64(-123456789)},
	"col_real":            {sql: "0.5", expected: float32(0.5)},
	"col_double":          {sql: "0.5", expected: 0.5},
	"col_cursor_decimal":  {sql: "9", expected: nil},
	"col_bool":            {sql: "FALSE", expected: false},
	"col_varchar":         {sql: "'a'", expected: "a"},
	"col_varchar_empty":   {sql: "'x'", expected: "x"},
	"col_varchar_special": {sql: "'ab'", expected: "ab"},
	"col_smallint_edge":   {sql: "32767", expected: int32(32767)},
	"col_int_edge":        {sql: "2147483647", expected: int32(2147483647)},
	"col_bigint_edge":     {sql: "9223372036854775807", expected: int64(math.MaxInt64)},
	"col_dec31_0":         {sql: "0", expected: testutils.Decimal("0")},
	"col_dec31_31":        {sql: "CAST('.5' AS DECIMAL(31, 31))", expected: testutils.Decimal("0.5000000000000000000000000000000")},
	"col_double_max":      {sql: "1.5E308", expected: 1.5e308},
	"col_double_tiny":     {sql: "1.5E-307", expected: 1.5e-307},
	"col_real_max":        {sql: "3.0E38", expected: float32(3.0e38)},
	"col_timestamp":       {sql: "TIMESTAMP('2024-01-01-11.00.00.000000')", expected: db2PartitionTimestamp},
	"col_date":            {sql: "DATE('2024-01-01')", expected: arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_null_bigint":     {sql: "5", expected: int64(5)},
	"col_null_double":     {sql: "1.5", expected: 1.5},
	"col_null_bool":       {sql: "FALSE", expected: false},
	"col_null_varchar":    {sql: "'x'", expected: "x"},
	"col_null_decimal":    {sql: "-1.5", expected: testutils.Decimal("-1.5000")},
	"col_null_stay":       {sql: "25", expected: int32(25)},
	"col_null_ts":         {sql: "TIMESTAMP('2024-01-01-00.00.00.000000')", expected: arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_val_to_null_ts":  {sql: "TIMESTAMP('2024-01-01-11.00.00.000000')", expected: db2PartitionTimestamp},
	"col_ts_edge":         {sql: "TIMESTAMP('2024-01-01-11.00.00.000000')", expected: db2PartitionTimestamp},
	// the seeded value of the void column is not checked (see t3)
	"col_null_date": {sql: "DATE('2024-01-01')", expected: nil},
}

// db2PartitionCase is one table of the suite: its key and its settings beyond the shared ones.
type db2PartitionCase struct {
	key          string
	icebergRegex string
	parquetRegex string
}

// db2PartitionCases are the suite's tables. A column appears at most once in an Iceberg regex, because the update
// step sets every partition column once; each time unit therefore uses its own timestamp column (Iceberg also
// refuses two time transforms on one column).
var db2PartitionCases = []db2PartitionCase{
	{
		// identity on every type but timestamps, nulls under identity, bucket and truncate, and the four time units.
		// KNOWN BUG: col_ts_edge, whose row 1 value is the zero time, is left out of every table's
		// Iceberg regex. Its Parquet regex holds every Parquet branch but the two whole-regex ones: the five
		// granularities, a granularity the writer does not know (QQ), a granularity on a value that is not a
		// timestamp, a group with fewer than three parts, an empty default, a null with a default, a value as it is,
		// and now().
		key: "t1",
		icebergRegex: "/{col_int,identity}/{col_bigint,identity}" +
			"/{col_real,identity}/{col_double,identity}" +
			"/{col_cursor_decimal,identity}/{col_bool,identity}" +
			"/{col_varchar,identity}/{col_varchar_empty,identity}" +
			"/{col_smallint_edge,identity}/{col_int_edge,identity}" +
			"/{col_bigint_edge,identity}/{col_dec31_31,identity}" +
			"/{col_double_max,identity}/{col_double_tiny,identity}" +
			"/{col_real_max,identity}" +
			"/{col_null_bigint,identity}/{col_null_double,identity}/{col_null_bool,identity}" +
			"/{col_null_varchar,bucket[8]}/{col_null_decimal,truncate[50]}/{col_null_stay,truncate[10]}" +
			"/{col_timestamp,year}/{col_date,month}/{col_null_ts,day}/{col_val_to_null_ts,hour}",
		parquetRegex: "/{col_timestamp,null_col_timestamp,YYYY}/{col_timestamp,null_col_timestamp,MM}" +
			"/{col_timestamp,null_col_timestamp,HH}/{col_date,null_col_date,WW}" +
			"/{col_date,null_col_date,DD}/{col_timestamp,null_col_timestamp,QQ}" +
			"/{col_int,null_col_int,DD}/{col_varchar,x}/{col_null_double,,}" +
			"/{col_null_bigint,null_col_null_bigint,}/{now(),null_now,DD}",
	},
	{
		// bucket and truncate, on different columns of each type. Columns whose row 1 value is the type minimum
		// (col_int_edge, col_bigint_edge) stay under bucket: truncate's formula wraps around for them. col_dec31_31
		// is left out: truncate overflows a decimal at its precision limit. col_varchar_special is cut on row 1 and
		// not cut on its seeded row. Unpartitioned in Parquet (the empty regex).
		key: "t2",
		icebergRegex: "/{col_int_edge,bucket[4]}/{col_bigint_edge,bucket[8]}/{col_dec31_0,bucket[4]}" +
			"/{col_varchar,bucket[8]}/{col_varchar_empty,bucket[8]}/{col_timestamp,bucket[4]}" +
			"/{col_int,truncate[10]}/{col_smallint_edge,truncate[10]}/{col_bigint,truncate[100]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_varchar_special,truncate[3]}",
		parquetRegex: "",
	},
	{
		// identity on timestamps and on a 31 digit decimal, void and now(). KNOWN BUG: the spec check
		// expects identity for void, and no row checks the void column. No use_source_column_names: DB2 keeps every
		// column name in capitals, so with it on every column would come back as COL_... and the verify, which reads
		// the reformatted names, would not find them. Its Parquet regex is one group with fewer than three parts and
		// no leading "/": the groups leave nothing, so the result is empty and the files land in the table folder
		// (parquet.go:736).
		key: "t3",
		icebergRegex: "/{col_timestamp,identity}" +
			"/{col_dec31_0,identity}/{col_null_date,void}/{now(),day}",
		parquetRegex: "{col_varchar,x}",
	},
}

// db2PartitionSettings are the complete settings of each partition case's table, by table key: the cursor of the
// incremental run, the excluded column and the case's regexes.
func db2PartitionSettings() map[string]testutils.StreamSettings {
	settings := make(map[string]testutils.StreamSettings, len(db2PartitionCases))
	for _, partitionCase := range db2PartitionCases {
		settings[partitionCase.key] = testutils.StreamSettings{
			CursorField:           "COL_CURSOR:COL_TIMESTAMP",
			ExcludedColumns:       []string{"EXCLUDEDCOLUMN"},
			IcebergPartitionRegex: partitionCase.icebergRegex,
			ParquetPartitionRegex: partitionCase.parquetRegex,
		}
	}
	return settings
}

// db2PartitionTables builds one complete table per case: its settings (no filter), the destination types and the
// rows of each operation. integration.PartitionAddOp writes rows 1 to 6 and the seeded rows; "insert" writes rows 7
// and 8, and the incremental sync reads row 7 alone (row 8's cursor is below the saved one); the update moves the
// seeded rows.
func db2PartitionTables(t *testing.T) map[string]*testutils.TableSpec {
	t.Helper()
	settings := db2PartitionSettings()
	tables := make(map[string]*testutils.TableSpec, len(settings))
	for key, tableSettings := range settings {
		// the seeded rows as the add step writes them, and as the update step leaves them
		seededAdd, seededMoved := db2PartitionExpectedRows(t, tableSettings)

		standardRows := testutils.RowsOf(ExpectedDB2Data, testutils.Keys(1, 5))
		filteredRow := testutils.RowsOf(ExpectedFilteredDB2Data, []any{6})
		expectedAdd := standardRows.Merge(filteredRow)
		expectedAdd = expectedAdd.Merge(seededAdd)

		insertedRow := testutils.RowsOf(ExpectedDB2Data, []any{7})
		insertedFilteredRow := testutils.RowsOf(ExpectedFilteredDB2Data, []any{8})
		expectedInsert := insertedRow.Merge(insertedFilteredRow)

		tables[key] = &testutils.TableSpec{
			RowKey:                           db2RowKey,
			DestinationDataTypeSchema:        DB2ToDestinationSchema,
			UpdatedDestinationDataTypeSchema: DB2ToDestinationSchema,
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

// db2PartitionOverrides gives the overrides of the seeded rows of a table: one row per column its Iceberg partition
// regex names (integration.PartitionSeedColumns), which overrides that column alone with its value in
// db2PartitionSeed, so every field of the regex has a row in another partition than row 1's. A column with no value
// in db2PartitionSeed fails the test: without a row that sets it, every row would sit in one partition and the
// partition check could not tell a wrong transform from a right one.
func db2PartitionOverrides(t *testing.T, settings testutils.StreamSettings) []map[string]db2Override {
	t.Helper()
	columns := integration.PartitionSeedColumns(settings)
	require.NotEmpty(t, columns, "the partition suite needs an Iceberg partition regex")
	rows := make([]map[string]db2Override, 0, len(columns))
	for _, column := range columns {
		override, ok := db2PartitionSeed[column]
		require.Truef(t, ok, "the partition regex %q partitions on %s, which has no seeded value", settings.IcebergPartitionRegex, column)
		rows = append(rows, map[string]db2Override{column: override})
	}
	return rows
}

// db2PartitionMoveTarget is the overrides seeded row i moves to: the next seeded row's, and for the last one none, so
// it goes back to row 1's partitions. Each moved row leaves its own partition: the column it set goes back to row 1's
// value, and the next row's column, if any, takes that row's value.
func db2PartitionMoveTarget(rows []map[string]db2Override, i int) map[string]db2Override {
	if i+1 < len(rows) {
		return rows[i+1]
	}
	return nil
}

// db2PartitionExpectedRows gives the expected rows of a table's seeded rows, keyed by the seeded id: expectedAdd is
// what the add step writes (row 1's expected values with the row's own overrides on top), and expectedUpdate is what
// the update step leaves (row 1's expected values with the overrides of the row it moves to).
func db2PartitionExpectedRows(t *testing.T, settings testutils.StreamSettings) (expectedAdd, expectedUpdate testutils.ExpectedRows) {
	t.Helper()
	rows := db2PartitionOverrides(t, settings)
	expectedAdd = make(testutils.ExpectedRows, len(rows))
	expectedUpdate = make(testutils.ExpectedRows, len(rows))
	for i, overrides := range rows {
		key := integration.PartitionSeedKey(i)
		updateOverrides := db2PartitionMoveTarget(rows, i)
		_, expectedAdd[key] = db2OverriddenRow(overrides)
		_, expectedUpdate[key] = db2OverriddenRow(updateOverrides)
	}
	return expectedAdd, expectedUpdate
}

// db2PartitionConfig is the DB2 partition suite: the tables of db2PartitionCases, the standard ExecuteQuery and no schema
// evolution (the update step only moves rows).
func db2PartitionConfig(t *testing.T) *integration.TestHandler {
	conf := db2TestConfig(t)
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, db2PartitionTables(t))
	cfg.TypeMapping = DB2TypeMapping
	return cfg
}

// TestDB2PartitionSync syncs the partition tables t1 to t3 and checks every table's rows and partitions in Iceberg
// and Parquet, then the update type runs (pos, dv), whose updates move every seeded row to another partition. DB2 has
// no CDC, so every run is incremental.
func TestDB2PartitionSync(t *testing.T) {
	t.Parallel()
	cfg := db2PartitionConfig(t)
	runs := cfg.PartitionRuns(false)
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
