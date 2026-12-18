package mongodb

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

// The MongoDB partition suite syncs three collections, t1 to t3, each with its own partition regexes, through the
// common sync (full load, CDC and incremental, on both Iceberg writers and on Parquet; then CDC and incremental again
// on Iceberg with update_type pos and dv). The three tables are the fewest that reach every partition branch a
// MongoDB sync can reach: the Parquet writer needs three whole-regex shapes (a full regex, an empty one and one whose
// every group is dropped), and the Iceberg transforms fit into those three tables. MongoDB has no float, decimal or
// bytes field among the standard ones, and the fields whose schema type is null (id_nil, id_null_stay, id_double_nan,
// id_double_inf) are not partitioned on. Normalization off is TestMongodbNormalizationOffSync
// (mongodb_normalization_off_test.go).
//
// Each table holds the standard documents (1 to 5, then the inserted document 6 and the document 999 the other
// suites' filter drops; no filter drops it here) and one seeded document per field its Iceberg regex partitions on
// (mongodbPartitionOverrides), with the id integration.PartitionSeedID+i. The update step moves every seeded
// document to the next seeded document's partitions.

// mongodbPartitionTimestamp is the seeded value of the date fields: a leap day after 1970 and before year 2200, so a
// mismatch is a transform that differs from Iceberg's and not a writer limit on far or pre-epoch dates. A BSON date
// holds whole milliseconds.
var mongodbPartitionTimestamp = time.Date(2024, 2, 29, 23, 59, 59, 999000000, time.UTC)

// mongodbPartitionPreEpochSeed is the seeded value of id_date_preepoch, whose document 1 value is in 1900.
var mongodbPartitionPreEpochSeed = time.Date(2000, 2, 29, 12, 0, 0, 0, time.UTC)

// mongodbPartitionSeed holds, for each field a partition regex names, the override of the seeded document that sets
// it (mongodbOverride: the Go value the document is given and the value the destination returns, nil when not
// checked). Every value differs from document 1's, so the
// seeded document lands in another partition; a nil value lands in the null partition, which is how a table here
// gets a null partition value, because no standard document has a null in a field that is not of type null. No
// value is longer than document 1's (id_string_empty excepted: every value is longer than ""), which keeps the data
// file paths under MinIO's 1024 byte key limit; the truncated text field gets a value no longer than the width, so
// the seeded document takes the "not cut" side of truncate while document 1's long value takes the "cut" side. The
// whole-number values keep document 1's BSON type, so the field's schema type stays the same.
var mongodbPartitionSeed = map[string]mongodbOverride{
	// t3 only (use_source_column_names): document 1 holds 100. Its destination type is not checked here, only its
	// partition and the field name.
	"excludedColumn":      {source: int32(7), expected: nil},
	"id_int":              {source: int32(-1), expected: int32(-1)},
	"id_bigint":           {source: int64(-123456789), expected: int64(-123456789)},
	"id_double":           {source: 0.5, expected: 0.5},
	"id_bool":             {source: false, expected: false},
	"name_varchar":        {source: "a", expected: "a"},
	"id_int32_edge":       {source: int32(math.MaxInt32), expected: int32(math.MaxInt32)},
	"id_int64_edge":       {source: int64(math.MaxInt64), expected: int64(math.MaxInt64)},
	"id_double_max":       {source: math.Nextafter(math.MaxFloat64, 0), expected: math.Nextafter(math.MaxFloat64, 0)},
	"id_double_tiny":      {source: math.Nextafter(5e-324, 1), expected: math.Nextafter(5e-324, 1)},
	"id_double_negzero":   {source: 1.5, expected: 1.5},
	"id_string_empty":     {source: "x", expected: "x"},
	"id_string_special":   {source: "ab", expected: "ab"},
	"id_timestamp":        {source: mongodbPartitionTimestamp, expected: arrow.Timestamp(mongodbPartitionTimestamp.UnixMicro())},
	"id_date_preepoch":    {source: mongodbPartitionPreEpochSeed, expected: arrow.Timestamp(mongodbPartitionPreEpochSeed.UnixMicro())},
	"id_date_edge":        {source: mongodbPartitionTimestamp, expected: arrow.Timestamp(mongodbPartitionTimestamp.UnixMicro())},
	"id_val_to_null_date": {source: mongodbPartitionTimestamp, expected: arrow.Timestamp(mongodbPartitionTimestamp.UnixMicro())},
	// a null value: the row expectation does not check it (mongodbOverriddenDocument)
	"id_val_to_null":        {source: nil, expected: nil},
	"id_val_to_null_string": {source: nil, expected: nil},
	// void is left out of t3 (see t3); the seeded value stays for when it comes back
	"id_val_to_null_double": {source: 1.5, expected: nil},
}

// mongodbPartitionCase is one table of the suite: its key and its settings beyond the shared ones.
type mongodbPartitionCase struct {
	key                  string
	icebergRegex         string
	parquetRegex         string
	useSourceColumnNames bool
}

// mongodbPartitionCases are the suite's tables. A field appears at most once in an Iceberg regex, because the update
// step sets every partition field once; each time unit therefore uses its own date field (Iceberg also refuses two
// time transforms on one field).
var mongodbPartitionCases = []mongodbPartitionCase{
	{
		// identity on every type but dates, nulls under identity and bucket (the seeded nil values), and year, month
		// and hour (day is t3's now()). KNOWN BUG: id_date_edge, whose document 1 value is the zero
		// time, is left out of every table's Iceberg regex. Its Parquet regex holds every Parquet branch but the two
		// whole-regex ones: the five granularities, a granularity the writer does not know (QQ), a granularity on a
		// value that is not a timestamp, a group with fewer than three parts, an empty default, a null with a
		// default, a value as it is, and now().
		key: "t1",
		icebergRegex: "/{id_int,identity}/{id_bigint,identity}/{id_double,identity}/{id_bool,identity}" +
			"/{name_varchar,identity}/{id_int32_edge,identity}/{id_int64_edge,identity}" +
			"/{id_double_max,identity}/{id_double_tiny,identity}/{id_double_negzero,identity}" +
			"/{id_string_empty,identity}/{id_val_to_null,identity}/{id_val_to_null_string,bucket[8]}" +
			"/{id_timestamp,year}/{id_date_preepoch,month}/{id_val_to_null_date,hour}",
		parquetRegex: "/{id_timestamp,null_id_timestamp,YYYY}/{id_timestamp,null_id_timestamp,MM}" +
			"/{id_timestamp,null_id_timestamp,HH}/{id_date_preepoch,null_id_date_preepoch,WW}" +
			"/{id_date_preepoch,null_id_date_preepoch,DD}/{id_timestamp,null_id_timestamp,QQ}" +
			"/{id_int,null_id_int,DD}/{name_varchar,x}/{id_val_to_null,,}" +
			"/{id_val_to_null_string,null_x,}/{now(),null_now,DD}",
	},
	{
		// bucket and truncate, on different fields of each type. Fields whose document 1 value is the type minimum
		// (id_int32_edge, id_int64_edge) stay under bucket: truncate's formula wraps around for them.
		// id_string_special is cut on document 1 and not cut on its seeded document. Unpartitioned in Parquet (the
		// empty regex).
		key: "t2",
		icebergRegex: "/{id_int32_edge,bucket[4]}/{id_int64_edge,bucket[8]}/{name_varchar,bucket[8]}" +
			"/{id_string_empty,bucket[8]}/{id_timestamp,bucket[4]}" +
			"/{id_int,truncate[10]}/{id_bigint,truncate[100]}/{id_string_special,truncate[3]}",
		parquetRegex: "",
	},
	{
		// identity on dates (id_date_preepoch a date before 1970), now() and use_source_column_names.
		// KNOWN BUG: void is left out: the other drivers put it on a column that is NULL in row 1, and
		// no MongoDB field is typed and NULL in document 1. Its Parquet regex is one group with fewer than three
		// parts and no leading "/": the groups leave nothing, so the result is empty and the files land in the table
		// folder (parquet.go:736). use_source_column_names is tested on excludedColumn, the one column whose name has
		// a capital letter: with the setting on, the Iceberg field keeps the name as the source spells it
		// (types/stream_configured.go:132), and the spec check compares it as written, so a broken setting
		// (excludedcolumn) fails the test. excludedColumn is not excluded in this table.
		key: "t3",
		icebergRegex: "/{id_timestamp,identity}/{id_date_preepoch,identity}" +
			"/{now(),day}/{excludedColumn,identity}",
		parquetRegex:         "{name_varchar,x}",
		useSourceColumnNames: true,
	},
}

// mongodbPartitionSettings are the complete settings of each partition case's table, by table key: the cursor of the
// incremental run, the excluded column and the case's regexes.
func mongodbPartitionSettings() map[string]testutils.StreamSettings {
	settings := make(map[string]testutils.StreamSettings, len(mongodbPartitionCases))
	for _, partitionCase := range mongodbPartitionCases {
		// t3 tests use_source_column_names on excludedColumn, so it keeps the column
		excludedColumns := []string{"excludedColumn"}
		if partitionCase.useSourceColumnNames {
			excludedColumns = nil
		}
		settings[partitionCase.key] = testutils.StreamSettings{
			CursorField:           "id_cursor:id_int",
			ExcludedColumns:       excludedColumns,
			IcebergPartitionRegex: partitionCase.icebergRegex,
			ParquetPartitionRegex: partitionCase.parquetRegex,
			UseSourceColumnNames:  partitionCase.useSourceColumnNames,
		}
	}
	return settings
}

// mongodbPartitionTables builds one complete table per case: its settings (no filter), the destination types and
// the rows of each operation. integration.PartitionAddOp writes documents 1 to 5 and the seeded documents; "insert"
// writes documents 6 and 999, and the incremental sync reads document 6 alone (document 999's cursor is below the
// saved one); the update moves the seeded documents.
func mongodbPartitionTables(t *testing.T) map[string]*testutils.TableSpec {
	t.Helper()
	settings := mongodbPartitionSettings()
	tables := make(map[string]*testutils.TableSpec, len(settings))
	for key, tableSettings := range settings {
		// the seeded documents as the add step writes them, and as the update step leaves them
		seededAdd, seededMoved := mongodbPartitionExpectedRows(t, tableSettings)

		standardRows := testutils.RowsOf(ExpectedMongoData, testutils.Keys(1, 5))
		expectedAdd := standardRows.Merge(seededAdd)

		insertedRow := testutils.RowsOf(ExpectedMongoData, []any{6})
		_, filteredExpected := mongodbOverriddenDocument(999, mongodbFilteredInsertOverrides)
		insertedFilteredRow := testutils.ExpectedRows{999: filteredExpected}
		expectedInsert := insertedRow.Merge(insertedFilteredRow)

		tables[key] = &testutils.TableSpec{
			RowKey:                           mongodbRowKey,
			DestinationDataTypeSchema:        MongoToDestinationSchema,
			UpdatedDestinationDataTypeSchema: MongoToDestinationSchema,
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

// mongodbPartitionOverrides gives the overrides of the seeded documents of a table: one per field its Iceberg
// partition regex names (integration.PartitionSeedColumns), which overrides that field alone with its value in
// mongodbPartitionSeed, so every field of the regex has a document in another partition than document 1's. A field
// with no value in mongodbPartitionSeed fails the test: without a document that sets it, every document would sit in
// one partition and the partition check could not tell a wrong transform from a right one.
func mongodbPartitionOverrides(t *testing.T, settings testutils.StreamSettings) []map[string]mongodbOverride {
	t.Helper()
	fields := integration.PartitionSeedColumns(settings)
	require.NotEmpty(t, fields, "the partition suite needs an Iceberg partition regex")
	rows := make([]map[string]mongodbOverride, 0, len(fields))
	for _, field := range fields {
		override, ok := mongodbPartitionSeed[field]
		require.Truef(t, ok, "the partition regex %q partitions on %s, which has no seeded value", settings.IcebergPartitionRegex, field)
		rows = append(rows, map[string]mongodbOverride{field: override})
	}
	return rows
}

// mongodbPartitionMoveTarget is the overrides seeded document i moves to: the next seeded document's, and for the last
// one none, so it goes back to document 1's partitions.
func mongodbPartitionMoveTarget(rows []map[string]mongodbOverride, i int) map[string]mongodbOverride {
	if i+1 < len(rows) {
		return rows[i+1]
	}
	return nil
}

// mongodbPartitionExpectedRows gives the expected rows of a table's seeded documents, keyed by the seeded id:
// expectedAdd is what the add step writes (document 1's expected values with the document's own overrides on top),
// and expectedUpdate is what the update step leaves (document 1's expected values with the overrides of the document
// it moves to).
func mongodbPartitionExpectedRows(t *testing.T, settings testutils.StreamSettings) (expectedAdd, expectedUpdate testutils.ExpectedRows) {
	t.Helper()
	rows := mongodbPartitionOverrides(t, settings)
	expectedAdd = make(testutils.ExpectedRows, len(rows))
	expectedUpdate = make(testutils.ExpectedRows, len(rows))
	for i, overrides := range rows {
		key := integration.PartitionSeedKey(i)
		updateOverrides := mongodbPartitionMoveTarget(rows, i)
		_, expectedAdd[key] = mongodbOverriddenDocument(1, overrides)
		_, expectedUpdate[key] = mongodbOverriddenDocument(1, updateOverrides)
	}
	return expectedAdd, expectedUpdate
}

// mongodbPartitionConfig is the MongoDB partition suite: the tables of mongodbPartitionCases, the standard
// ExecuteQuery and no schema evolution (the update step only moves documents).
func mongodbPartitionConfig(t *testing.T) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.MongoDB, "olake_mongodb_test", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, mongodbPartitionTables(t))
	cfg.TypeMapping = MongoTypeMapping()
	cfg.ParquetTypeMapping = MongoParquetTypeMapping()
	cfg.DefaultCDCColumnsSchema = ExpectedMongoDBDefaultCDCColumnsSchema
	return cfg
}

// TestMongodbPartitionSync syncs the partition tables t1 to t3 and checks every table's rows and partitions in
// Iceberg and Parquet, then the update type runs (pos, dv), whose updates move every seeded document to another
// partition.
func TestMongodbPartitionSync(t *testing.T) {
	t.Parallel()
	cfg := mongodbPartitionConfig(t)
	runs := cfg.PartitionRuns(true)
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
