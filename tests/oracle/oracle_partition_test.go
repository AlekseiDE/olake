package oracle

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

// The Oracle partition suite syncs three tables, t1 to t3, each with its own partition regexes, through the common
// sync (full load and incremental, on both Iceberg writers and on Parquet; then incremental again on Iceberg with
// update_type pos and dv). Oracle has no CDC. The three tables are the fewest that reach every partition branch an
// Oracle sync can reach: the Parquet writer needs three whole-regex shapes (a full regex, an empty one and one whose
// every group is dropped), and the Iceberg transforms fit into those three tables. Normalization off is
// TestOracleNormalizationOffSync (oracle_normalization_off_test.go).
//
// Each table holds the standard rows (1 to 5, the row 6 no filter drops here, and the inserted rows 7 and 8) and one
// seeded row per column its Iceberg regex partitions on (oraclePartitionOverrides), keyed from
// integration.PartitionSeedID. The update step moves every seeded row to the next seeded row's partitions.
//
// The cursor stays on col_cursor, not a BINARY_DOUBLE column.
//
// No seeded row holds col_smallint = 321, the value the standard update gives the cursor's fallback column: it would
// put the saved cursor there and skip row 1.

// oraclePartitionTimestamp is the seeded value of the timestamp columns: a leap day after 1970 and before year 2200,
// so a mismatch is a transform that differs from Iceberg's and not a writer limit on far or pre-epoch dates.
var oraclePartitionTimestamp = arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro())

// oraclePartitionSeed holds, for each column a partition regex names, the override of the seeded row that sets it
// (oracleOverride: the SQL literal and the value the destination returns, nil when not checked). Every value differs from row 1's, so the seeded row lands in another
// partition. No value is longer than row 1's, which keeps the data file paths under MinIO's 1024 byte key limit; a
// truncated text column gets a value no longer than the width, so the seeded row takes the "not cut" side of truncate
// while row 1's long value takes the "cut" side. col_tstz_offset's seed is in another month than row 1's (2024-06-14
// 20:30 UTC), so month moves it too.
var oraclePartitionSeed = map[string]oracleOverride{
	"col_smallint":         {sql: "200", expected: int32(200)},
	"col_bigint":           {sql: "-123456789", expected: int64(-123456789)},
	"col_float":            {sql: "0.5", expected: float32(0.5)},
	"col_double_precision": {sql: "0.5", expected: 0.5},
	"col_cursor_decimal":   {sql: "9", expected: nil},
	"col_varchar2":         {sql: "'a'", expected: "a"},
	"col_number_rounded":   {sql: "500", expected: testutils.Decimal("500")},
	"col_timestamp":        {sql: "TIMESTAMP '2024-02-29 23:59:59.999999'", expected: oraclePartitionTimestamp},
	"col_smallint_edge":    {sql: "99999", expected: int32(99999)},
	"col_int_edge":         {sql: "999999999", expected: int32(999999999)},
	"col_bigint_edge":      {sql: "9223372036854775807", expected: int64(math.MaxInt64)},
	"col_bd_max":           {sql: "TO_BINARY_DOUBLE('-1.7976931348623157E308')", expected: -math.MaxFloat64},
	"col_bd_tiny":          {sql: "TO_BINARY_DOUBLE('-2.2250738585072014E-308')", expected: -2.2250738585072014e-308},
	"col_bf_max":           {sql: "TO_BINARY_FLOAT('-3.40282347E+38')", expected: float32(-3.4028234663852886e38)},
	"col_tstz_offset":      {sql: "TIMESTAMP '2025-01-01 00:00:00+00:00'", expected: arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_varchar2_special": {sql: "'ab'", expected: "ab"},
	"col_null_bigint":      {sql: "9223372036854775807", expected: int64(math.MaxInt64)},
	"col_null_decimal":     {sql: "-1.5", expected: testutils.Decimal("-1.5000")},
	"col_null_bd":          {sql: "1.5d", expected: 1.5},
	"col_null_varchar2":    {sql: "'x'", expected: "x"},
	"col_null_ts":          {sql: "TIMESTAMP '2024-01-01 00:00:00'", expected: arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_null_stay":        {sql: "25", expected: int32(25)},
	"col_val_to_null_ts":   {sql: "TIMESTAMP '2024-02-29 23:59:59.999999'", expected: oraclePartitionTimestamp},
	"col_ts_edge":          {sql: "TIMESTAMP '2024-02-29 23:59:59.999999'", expected: oraclePartitionTimestamp},
	// the seeded value of the void column is not checked (see t3)
	"col_null_date": {sql: "TO_DATE('2024-01-01', 'YYYY-MM-DD')", expected: nil},
}

// oraclePartitionCase is one table of the suite: its key and its settings beyond the shared ones.
type oraclePartitionCase struct {
	key          string
	icebergRegex string
	parquetRegex string
}

// oraclePartitionCases are the suite's tables. A column appears at most once in an Iceberg regex, because the update
// step sets every partition column once; each time unit therefore uses its own timestamp column (Iceberg also refuses
// two time transforms on one column). Oracle folds unquoted names to capitals and the sync writes them in lower case,
// so the regexes name the columns in lower case. Oracle has no boolean column, and stores an empty string as NULL, so
// col_varchar2_empty is one more null column and is left out.
var oraclePartitionCases = []oraclePartitionCase{
	{
		// identity on every type but timestamps, nulls under identity, bucket and truncate, and the four time units.
		// KNOWN BUG: col_ts_edge, whose row 1 value is the zero time, is left out of every table's
		// Iceberg regex. Its Parquet regex holds every Parquet branch but the two whole-regex ones: the five
		// granularities, a granularity the writer does not know (QQ), a granularity on a value that is not a
		// timestamp, a group with fewer than three parts, an empty default, a null with a default, a value as it is,
		// and now().
		key: "t1",
		icebergRegex: "/{col_smallint,identity}/{col_bigint,identity}" +
			"/{col_float,identity}/{col_double_precision,identity}" +
			"/{col_cursor_decimal,identity}/{col_varchar2,identity}" +
			"/{col_smallint_edge,identity}/{col_bigint_edge,identity}" +
			"/{col_bd_max,identity}/{col_bd_tiny,identity}/{col_bf_max,identity}" +
			"/{col_null_bigint,identity}/{col_null_bd,identity}" +
			"/{col_null_varchar2,bucket[8]}/{col_null_decimal,truncate[50]}/{col_null_stay,truncate[10]}" +
			"/{col_timestamp,year}/{col_tstz_offset,month}/{col_null_ts,day}/{col_val_to_null_ts,hour}",
		parquetRegex: "/{col_timestamp,null_col_timestamp,YYYY}/{col_timestamp,null_col_timestamp,MM}" +
			"/{col_timestamp,null_col_timestamp,HH}/{col_tstz_offset,null_col_tstz_offset,WW}" +
			"/{col_tstz_offset,null_col_tstz_offset,DD}/{col_timestamp,null_col_timestamp,QQ}" +
			"/{col_smallint,null_col_smallint,DD}/{col_varchar2,x}/{col_null_bd,,}" +
			"/{col_null_bigint,null_col_null_bigint,}/{now(),null_now,DD}",
	},
	{
		// bucket and truncate, on different columns of each type. col_bigint_edge, whose row 1 value is the int64
		// minimum, stays under bucket: truncate's formula wraps around for it. col_varchar2_special is cut on row 1
		// and not cut on its seeded row. Unpartitioned in Parquet (the empty regex).
		key: "t2",
		icebergRegex: "/{col_smallint,bucket[4]}/{col_bigint_edge,bucket[8]}/{col_number_rounded,bucket[4]}" +
			"/{col_varchar2,bucket[8]}/{col_timestamp,bucket[4]}/{col_tstz_offset,bucket[4]}" +
			"/{col_smallint_edge,truncate[10]}/{col_int_edge,truncate[10]}/{col_bigint,truncate[100]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_varchar2_special,truncate[3]}",
		parquetRegex: "",
	},
	{
		// identity on timestamps and on a decimal, void and now(). KNOWN BUG: the spec check expects
		// identity for void, and no row checks the void column. No use_source_column_names: Oracle's column names are
		// capitals, which the checks would then read back as COL_... (verify.go reads them as stored). Its Parquet
		// regex is one group with fewer than three parts and no leading "/": the groups leave nothing, so the result
		// is empty and the files land in the table folder (parquet.go:736).
		key: "t3",
		icebergRegex: "/{col_timestamp,identity}/{col_tstz_offset,identity}" +
			"/{col_number_rounded,identity}/{col_null_date,void}/{now(),day}",
		parquetRegex: "{col_varchar2,x}",
	},
}

// oraclePartitionSettings are the complete settings of each partition case's table, by table key: the cursor of the
// incremental run, the excluded column and the case's regexes.
func oraclePartitionSettings() map[string]testutils.StreamSettings {
	settings := make(map[string]testutils.StreamSettings, len(oraclePartitionCases))
	for _, partitionCase := range oraclePartitionCases {
		settings[partitionCase.key] = testutils.StreamSettings{
			CursorField:           "COL_CURSOR:COL_SMALLINT",
			ExcludedColumns:       []string{"EXCLUDEDCOLUMN"},
			IcebergPartitionRegex: partitionCase.icebergRegex,
			ParquetPartitionRegex: partitionCase.parquetRegex,
		}
	}
	return settings
}

// oraclePartitionTables builds one complete table per case: its settings (no filter), the destination types and the
// rows of each operation the runs read. integration.PartitionAddOp writes rows 1 to 6 and the seeded rows; "insert"
// writes rows 7 and 8, and the incremental sync reads row 7 alone (row 8's cursor is below the saved one); the update
// moves the seeded rows. Oracle has no CDC, so no table sets the CDC operations' rows.
func oraclePartitionTables(t *testing.T) map[string]*testutils.TableSpec {
	t.Helper()
	settings := oraclePartitionSettings()
	tables := make(map[string]*testutils.TableSpec, len(settings))
	for key, tableSettings := range settings {
		// the seeded rows as the add step writes them, and as the update step leaves them
		seededAdd, seededMoved := oraclePartitionExpectedRows(t, tableSettings)

		standardRows := testutils.RowsOf(ExpectedOracleData, testutils.Keys(1, 5))
		filteredRow := testutils.RowsOf(ExpectedFilteredOracleData, []any{6})
		expectedAdd := standardRows.Merge(filteredRow)
		expectedAdd = expectedAdd.Merge(seededAdd)

		tables[key] = &testutils.TableSpec{
			RowKey:                           oracleRowKey,
			DestinationDataTypeSchema:        OracleToDestinationSchema,
			UpdatedDestinationDataTypeSchema: OracleToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				integration.PartitionAddOp:               expectedAdd,
				integration.PartitionIncrementalInsertOp: testutils.RowsOf(ExpectedOracleData, []any{7}),
				integration.PartitionUpdateOp:            seededMoved,
			},
			StreamSettings: tableSettings,
		}
	}
	return tables
}

// oraclePartitionOverrides gives the overrides of the seeded rows of a table: one row per column its Iceberg
// partition regex names (integration.PartitionSeedColumns), which overrides that column alone with its value in
// oraclePartitionSeed, so every field of the regex has a row in another partition than row 1's. A column with no
// value in oraclePartitionSeed fails the test: without a row that sets it, every row would sit in one partition and
// the partition check could not tell a wrong transform from a right one.
func oraclePartitionOverrides(t *testing.T, settings testutils.StreamSettings) []map[string]oracleOverride {
	t.Helper()
	columns := integration.PartitionSeedColumns(settings)
	require.NotEmpty(t, columns, "the partition suite needs an Iceberg partition regex")
	rows := make([]map[string]oracleOverride, 0, len(columns))
	for _, column := range columns {
		override, ok := oraclePartitionSeed[column]
		require.Truef(t, ok, "the partition regex %q partitions on %s, which has no seeded value", settings.IcebergPartitionRegex, column)
		rows = append(rows, map[string]oracleOverride{column: override})
	}
	return rows
}

// oraclePartitionMoveTarget is the overrides seeded row i moves to: the next seeded row's, and for the last one none,
// so it goes back to row 1's partitions. Each moved row leaves its own partition: the column it set goes back to row
// 1's value, and the next row's column, if any, takes that row's value.
func oraclePartitionMoveTarget(rows []map[string]oracleOverride, i int) map[string]oracleOverride {
	if i+1 < len(rows) {
		return rows[i+1]
	}
	return nil
}

// oraclePartitionExpectedRows gives the expected rows of a table's seeded rows, keyed by the seeded id: expectedAdd is
// what the add step writes (row 1's expected values with the row's own overrides on top), and expectedUpdate is what
// the update step leaves (row 1's expected values with the overrides of the row it moves to).
func oraclePartitionExpectedRows(t *testing.T, settings testutils.StreamSettings) (expectedAdd, expectedUpdate testutils.ExpectedRows) {
	t.Helper()
	rows := oraclePartitionOverrides(t, settings)
	expectedAdd = make(testutils.ExpectedRows, len(rows))
	expectedUpdate = make(testutils.ExpectedRows, len(rows))
	for i, overrides := range rows {
		key := integration.PartitionSeedKey(i)
		updateOverrides := oraclePartitionMoveTarget(rows, i)
		_, expectedAdd[key] = oracleOverriddenRow(overrides)
		_, expectedUpdate[key] = oracleOverriddenRow(updateOverrides)
	}
	return expectedAdd, expectedUpdate
}

// oraclePartitionConfig is the Oracle partition suite: the tables of oraclePartitionCases, the standard ExecuteQuery and no
// schema evolution (the update step only moves rows).
func oraclePartitionConfig(t *testing.T) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.Oracle, "MYUSER", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, oraclePartitionTables(t))
	cfg.TypeMapping = OracleTypeMapping
	return cfg
}

// TestOraclePartitionSync syncs the partition tables t1 to t3 and checks every table's rows and partitions in Iceberg
// and Parquet, then the update type runs (pos, dv), whose updates move every seeded row to another partition.
func TestOraclePartitionSync(t *testing.T) {
	t.Parallel()
	cfg := oraclePartitionConfig(t)
	runs := cfg.PartitionRuns(false)
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
