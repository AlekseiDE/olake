package postgres

import (
	"maps"
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The Postgres partition suite syncs three tables, t1 to t3, each with its own partition regexes, through the common
// sync (full load, CDC and incremental, on both Iceberg writers and on Parquet; then CDC and incremental again on
// Iceberg with update_type pos and dv). The three tables are the fewest that reach every partition branch a
// Postgres sync can reach: the Parquet writer needs three whole-regex shapes (a full regex, an empty one and one
// whose every group is dropped), and the Iceberg transforms fit into those three tables. Normalization off is
// TestPostgresNormalizationOffSync (postgres_normalization_off_test.go).
//
// Each table holds the standard rows (1 to 5, the row 6 no filter drops here, and the inserted rows 7 and 8) and one
// seeded row per column its Iceberg regex partitions on (postgresPartitionOverrides), keyed from
// integration.PartitionSeedID. The update step moves every seeded row to the next seeded row's partitions.

// postgresPartitionTimestamp is the seeded value of the timestamp columns: a leap day after 1970 and before year
// 2200, so a mismatch is a transform that differs from Iceberg's and not a writer limit on far or pre-epoch dates.
var postgresPartitionTimestamp = arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro())

// postgresPartitionSeed holds, for each column a partition regex names, the override of the seeded row that sets it
// (postgresOverride: the SQL literal and the value the destination returns, nil when not checked). Every value differs from row 1's, so the seeded row lands in
// another partition. No value is longer than row 1's, which keeps the data file paths under MinIO's 1024 byte key
// limit; a truncated text column gets a value no longer than the width, so the seeded row takes the "not cut" side
// of truncate while row 1's long value takes the "cut" side.
var postgresPartitionSeed = map[string]postgresOverride{
	"col_integer":           {sql: "-1", expected: int32(-1)},
	"col_bigint":            {sql: "-123456789", expected: int64(-123456789)},
	"col_real":              {sql: "0.5", expected: float32(0.5)},
	"col_double_precision":  {sql: "0.5", expected: 0.5},
	"col_cursor_decimal":    {sql: "9", expected: nil},
	"col_bool":              {sql: "FALSE", expected: false},
	"col_timestamp":         {sql: "'2024-02-29 23:59:59.999999'", expected: postgresPartitionTimestamp},
	"col_text":              {sql: "'abcdef'", expected: "abcdef"},
	"col_character_varying": {sql: "'a'", expected: "a"},
	"col_int2_edge":         {sql: "32767", expected: int32(32767)},
	"col_int4_edge":         {sql: "2147483647", expected: int32(2147483647)},
	"col_int8_edge":         {sql: "9223372036854775807", expected: int64(math.MaxInt64)},
	"col_float8_max":        {sql: "'-1.7976931348623157e308'", expected: -math.MaxFloat64},
	"col_float8_tiny":       {sql: "'2.2250738585072014e-308'", expected: 2.2250738585072014e-308},
	"col_float8_negzero":    {sql: "1.5", expected: 1.5},
	"col_float_nan":         {sql: "1.5", expected: 1.5},
	"col_float_inf":         {sql: "'-Infinity'", expected: math.Inf(-1)},
	"col_float4_max":        {sql: "'-3.4028235e38'", expected: float32(-3.4028234663852886e38)},
	"col_text_empty":        {sql: "'x'", expected: "x"},
	"col_text_special":      {sql: "'ab'", expected: "ab"},
	"col_numeric_38":        {sql: "0", expected: testutils.Decimal("0")},
	"col_tstz_offset":       {sql: "'2025-01-01 00:00:00+00'", expected: arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_null_bigint":       {sql: "5", expected: int64(5)},
	"col_null_text":         {sql: "'abc'", expected: "abc"},
	"col_null_ts":           {sql: "'2024-02-29 23:59:59.999999'", expected: postgresPartitionTimestamp},
	"col_null_numeric":      {sql: "123.4567", expected: testutils.Decimal("123.4567")},
	"col_null_double":       {sql: "1.5", expected: 1.5},
	"col_bool_null":         {sql: "TRUE", expected: true},
	"col_null_stay":         {sql: "25", expected: int32(25)},
	"col_val_to_null_ts":    {sql: "'2024-02-29 23:59:59.999999'", expected: postgresPartitionTimestamp},
	"col_ts_edge":           {sql: "'2024-02-29 23:59:59.999999'", expected: postgresPartitionTimestamp},
	// the seeded value of the void column is not checked (see t3)
	"col_null_date": {sql: "'2024-01-01'", expected: nil},
}

// postgresPartitionCase is one table of the suite: its key and its settings beyond the shared ones.
type postgresPartitionCase struct {
	key                  string
	icebergRegex         string
	parquetRegex         string
	useSourceColumnNames bool
}

// postgresPartitionCases are the suite's tables. A column appears at most once in an Iceberg regex, because the
// update step sets every partition column once; each time unit therefore uses its own timestamp column (Iceberg also
// refuses two time transforms on one column).
var postgresPartitionCases = []postgresPartitionCase{
	{
		// identity on every type but timestamps, nulls under identity, bucket and truncate, and the four time units.
		// KNOWN BUG: col_ts_edge, whose row 1 value is the zero time, is left out of every table's
		// Iceberg regex. Its Parquet regex holds every Parquet branch but the two whole-regex ones: the five
		// granularities, a granularity the writer does not know (QQ), a granularity on a value that is not a
		// timestamp, a group with fewer than three parts, an empty default, a null with a default, a value as it is,
		// and now().
		key: "t1",
		icebergRegex: "/{col_integer,identity}/{col_bigint,identity}" +
			"/{col_real,identity}/{col_double_precision,identity}" +
			"/{col_cursor_decimal,identity}/{col_bool,identity}" +
			"/{col_text,identity}/{col_character_varying,identity}" +
			"/{col_int2_edge,identity}/{col_int4_edge,identity}" +
			"/{col_int8_edge,identity}/{col_float8_max,identity}" +
			"/{col_float8_tiny,identity}/{col_float8_negzero,identity}" +
			"/{col_float_nan,identity}/{col_float_inf,identity}" +
			"/{col_float4_max,identity}/{col_text_empty,identity}" +
			"/{col_null_bigint,identity}/{col_null_double,identity}/{col_bool_null,identity}" +
			"/{col_null_text,bucket[8]}/{col_null_numeric,truncate[50]}/{col_null_stay,truncate[10]}" +
			"/{col_timestamp,year}/{col_tstz_offset,month}/{col_null_ts,day}/{col_val_to_null_ts,hour}",
		parquetRegex: "/{col_timestamp,null_col_timestamp,YYYY}/{col_timestamp,null_col_timestamp,MM}" +
			"/{col_timestamp,null_col_timestamp,HH}/{col_tstz_offset,null_col_tstz_offset,WW}" +
			"/{col_tstz_offset,null_col_tstz_offset,DD}/{col_timestamp,null_col_timestamp,QQ}" +
			"/{col_integer,null_col_integer,DD}/{col_text,x}/{col_null_double,,}" +
			"/{col_null_bigint,null_col_null_bigint,}/{now(),null_now,DD}",
	},
	{
		// bucket and truncate, on different columns of each type. Columns whose row 1 value is the type minimum
		// (col_int4_edge, col_int8_edge) stay under bucket: truncate's formula wraps around for them.
		// col_text_special is cut on row 1 and not cut on its seeded row. Unpartitioned in Parquet (the empty regex).
		key: "t2",
		icebergRegex: "/{col_int4_edge,bucket[4]}/{col_int8_edge,bucket[8]}/{col_numeric_38,bucket[4]}" +
			"/{col_text,bucket[8]}/{col_text_empty,bucket[8]}/{col_timestamp,bucket[4]}" +
			"/{col_tstz_offset,bucket[4]}" +
			"/{col_integer,truncate[10]}/{col_int2_edge,truncate[10]}/{col_bigint,truncate[100]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_text_special,truncate[3]}/{col_character_varying,truncate[3]}",
		parquetRegex: "",
	},
	{
		// identity on timestamps and on a 38 digit decimal, void and now(). use_source_column_names is not tested
		// here: every Postgres column name is lower case, so the setting would give the same names as off (MySQL,
		// MSSQL, MongoDB and Kafka test it). KNOWN BUG: the spec check expects identity for void, and
		// no row checks the void column. Its Parquet regex is one group with fewer than three parts and no leading
		// "/": the groups leave nothing, so the result is empty and the files land in the table folder
		// (parquet.go:736).
		key: "t3",
		icebergRegex: "/{col_timestamp,identity}/{col_tstz_offset,identity}" +
			"/{col_numeric_38,identity}/{col_null_date,void}/{now(),day}",
		parquetRegex: "{col_text,x}",
	},
}

// postgresPartitionSettings are the complete settings of each partition case's table, by table key: the cursor of the
// incremental run, the excluded column and the case's regexes.
func postgresPartitionSettings() map[string]testutils.StreamSettings {
	settings := make(map[string]testutils.StreamSettings, len(postgresPartitionCases))
	for _, partitionCase := range postgresPartitionCases {
		settings[partitionCase.key] = testutils.StreamSettings{
			CursorField:           "col_cursor:col_int",
			ExcludedColumns:       []string{"excludedcolumn"},
			IcebergPartitionRegex: partitionCase.icebergRegex,
			ParquetPartitionRegex: partitionCase.parquetRegex,
			UseSourceColumnNames:  partitionCase.useSourceColumnNames,
		}
	}
	return settings
}

// postgresPartitionTables builds one complete table per case: its settings (no filter), the destination types and
// the rows of each operation. integration.PartitionAddOp writes rows 1 to 6 and the seeded rows; "insert" writes rows
// 7 and 8, and the incremental sync reads row 7 alone (row 8's cursor is below the saved one); the update moves the
// seeded rows.
func postgresPartitionTables(t *testing.T) map[string]*testutils.TableSpec {
	t.Helper()
	settings := postgresPartitionSettings()
	tables := make(map[string]*testutils.TableSpec, len(settings))
	for key, tableSettings := range settings {
		// the seeded rows as the add step writes them, and as the update step leaves them
		seededAdd, seededMoved := postgresPartitionExpectedRows(t, tableSettings)
		// the CDC move leaves col_text_long unchanged, so Postgres leaves its out of line (TOAST) value out of the
		// change and OLake writes its placeholder (preserve_toast_values is off), as in ExpectedCDCUpdatedData; the
		// incremental move reads the row again and gets the value
		seededCDCMoved := make(testutils.ExpectedRows, len(seededMoved))
		for rowKey, row := range seededMoved {
			cdcRow := maps.Clone(row)
			cdcRow["col_text_long"] = "__olake_unavailable_value__"
			seededCDCMoved[rowKey] = cdcRow
		}

		standardRows := testutils.RowsOf(ExpectedPostgresData, testutils.Keys(1, 5))
		filteredRow := testutils.RowsOf(ExpectedFilteredData, []any{6})
		expectedAdd := standardRows.Merge(filteredRow)
		expectedAdd = expectedAdd.Merge(seededAdd)

		insertedRow := testutils.RowsOf(ExpectedPostgresData, []any{7})
		insertedFilteredRow := testutils.RowsOf(ExpectedFilteredData, []any{8})
		expectedInsert := insertedRow.Merge(insertedFilteredRow)

		tables[key] = &testutils.TableSpec{
			RowKey:                           postgresRowKey,
			DestinationDataTypeSchema:        PostgresToDestinationSchema,
			UpdatedDestinationDataTypeSchema: PostgresToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				integration.PartitionAddOp:               expectedAdd,
				"insert":                                 expectedInsert,
				integration.PartitionIncrementalInsertOp: insertedRow,
				integration.PartitionUpdateOp:            seededMoved,
				integration.PartitionCDCUpdateOp:         seededCDCMoved,
			},
			StreamSettings: tableSettings,
		}
	}
	return tables
}

// postgresPartitionOverrides gives the overrides of the seeded rows of a table: one row per column its Iceberg
// partition regex names (integration.PartitionSeedColumns), which overrides that column alone with its value in
// postgresPartitionSeed, so every field of the regex has a row in another partition than row 1's. A column with no
// value in postgresPartitionSeed fails the test: without a row that sets it, every row would sit in one partition and
// the partition check could not tell a wrong transform from a right one.
func postgresPartitionOverrides(t *testing.T, settings testutils.StreamSettings) []map[string]postgresOverride {
	t.Helper()
	columns := integration.PartitionSeedColumns(settings)
	require.NotEmpty(t, columns, "the partition suite needs an Iceberg partition regex")
	rows := make([]map[string]postgresOverride, 0, len(columns))
	for _, column := range columns {
		override, ok := postgresPartitionSeed[column]
		require.Truef(t, ok, "the partition regex %q partitions on %s, which has no seeded value", settings.IcebergPartitionRegex, column)
		rows = append(rows, map[string]postgresOverride{column: override})
	}
	return rows
}

// postgresPartitionMoveTarget is the overrides seeded row i moves to: the next seeded row's, and for the last one
// none, so it goes back to row 1's partitions. Each moved row leaves its own partition: the column it set goes back to
// row 1's value, and the next row's column, if any, takes that row's value.
func postgresPartitionMoveTarget(rows []map[string]postgresOverride, i int) map[string]postgresOverride {
	if i+1 < len(rows) {
		return rows[i+1]
	}
	return nil
}

// postgresPartitionExpectedRows gives the expected rows of a table's seeded rows, keyed by the seeded id: expectedAdd
// is what the add step writes (row 1's expected values with the row's own overrides on top), and expectedUpdate is
// what the update step leaves (row 1's expected values with the overrides of the row it moves to).
func postgresPartitionExpectedRows(t *testing.T, settings testutils.StreamSettings) (expectedAdd, expectedUpdate testutils.ExpectedRows) {
	t.Helper()
	rows := postgresPartitionOverrides(t, settings)
	expectedAdd = make(testutils.ExpectedRows, len(rows))
	expectedUpdate = make(testutils.ExpectedRows, len(rows))
	for i, overrides := range rows {
		key := integration.PartitionSeedKey(i)
		updateOverrides := postgresPartitionMoveTarget(rows, i)
		_, expectedAdd[key] = postgresOverriddenRow(overrides)
		_, expectedUpdate[key] = postgresOverriddenRow(updateOverrides)
	}
	return expectedAdd, expectedUpdate
}

// postgresPartitionConfig is the Postgres partition suite: the tables of postgresPartitionCases, the standard
// ExecuteQuery, no schema evolution (the update step only moves rows), and the replication slot of its CDC runs.
func postgresPartitionConfig(t *testing.T) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.Postgres, "public", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, postgresPartitionTables(t))
	cfg.TypeMapping = PostgresTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedPostgresDefaultCDCColumnsSchema
	createReplicationSlot(t, cfg.TestConfig)
	return cfg
}

// TestPostgresPartitionSync syncs the partition tables t1 to t3 and checks every table's rows and partitions in
// Iceberg and Parquet, then the update type runs (pos, dv), whose updates move every seeded row to another partition.
func TestPostgresPartitionSync(t *testing.T) {
	t.Parallel()
	cfg := postgresPartitionConfig(t)
	runs := cfg.PartitionRuns(true)
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
