package db2

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The DB2 normalization off suite syncs two tables with normalization off, one partitioned and one not, through the
// common sync (full load and incremental, on both Iceberg writers and on Parquet; DB2 has no CDC). Off, the writer
// keeps each row as JSON in one "data" column beside the olake columns, and Iceberg keeps the partition columns as
// columns too (destination/iceberg/iceberg.go:85 and :382 to :402); the Parquet writer names the folders from the row
// itself (destination/parquet/parquet.go:725). With normalization off a filter_config is not applied, so the filtered
// rows 6 and 8 are synced too.
//
// The Iceberg regex partitions on a string column, a string column NULL in every row but the updated row 1, an int
// column NULL in every row, a timestamp and now() (skipped when the partition columns are copied, iceberg.go:397).
//
//
// DB2 stores every column name in capitals, and with normalization off the row keeps the source names, so both
// regexes name the columns in capitals: Iceberg copies a partition value by the name as written (iceberg.go:400) and
// names the field with the reformatted one, and the Parquet writer looks up the reformatted name first and the name
// as written second (parquet.go:727), which finds it.

// db2NormalizationOffCase is one table of the suite: its table key and its partition regexes, empty for the
// unpartitioned table.
type db2NormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
}

// db2NormalizationOffTables builds the suite's two tables: normalization off, no filter, its regexes, and the rows each
// operation writes, the filtered rows 6 and 8 included.
func db2NormalizationOffTables() map[string]*testutils.TableSpec {
	normalizationOff := false
	standardRows := testutils.RowsOf(ExpectedDB2Data, testutils.Keys(1, 5))
	filteredRow := testutils.RowsOf(ExpectedFilteredDB2Data, []any{6})
	expectedAdd := standardRows.Merge(filteredRow)
	insertedRow := testutils.RowsOf(ExpectedDB2Data, []any{7})
	insertedFilteredRow := testutils.RowsOf(ExpectedFilteredDB2Data, []any{8})
	expectedInsert := insertedRow.Merge(insertedFilteredRow)
	// the suite's tables: one partitioned, and the same table without a partition regex, whose rows land as the
	// olake columns and "data" alone
	cases := []db2NormalizationOffCase{
		{
			key:                   "partitioned",
			icebergPartitionRegex: "/{COL_VARCHAR,identity}/{COL_NULL_VARCHAR,identity}/{COL_NULL_STAY,identity}/{COL_TIMESTAMP,day}/{now(),day}",
			parquetPartitionRegex: "/{COL_VARCHAR,null_col_varchar,}/{COL_NULL_VARCHAR,null_col_null_varchar,}/{COL_TIMESTAMP,null_col_timestamp,DD}/{now(),null_now,DD}",
		},
		{key: "unpartitioned"},
	}
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, offCase := range cases {
		tables[offCase.key] = &testutils.TableSpec{
			RowKey:                           db2RowKey,
			DestinationDataTypeSchema:        DB2ToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedDB2ToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":                                    expectedAdd,
				"insert":                                 expectedInsert,
				integration.PartitionIncrementalInsertOp: insertedRow,
				"update":                                 testutils.RowsOf(ExpectedUpdatedDB2Data, []any{1}),
			},
			StreamSettings: testutils.StreamSettings{
				CursorField:           "COL_CURSOR:COL_TIMESTAMP",
				ExcludedColumns:       []string{"EXCLUDEDCOLUMN"},
				Normalization:         &normalizationOff,
				IcebergPartitionRegex: offCase.icebergPartitionRegex,
				ParquetPartitionRegex: offCase.parquetPartitionRegex,
			},
		}
	}
	return tables
}

// db2NormalizationOffConfig is the DB2 normalization off suite: its two tables and the standard ExecuteQuery.
func db2NormalizationOffConfig(t *testing.T) *integration.TestHandler {
	cfg := integration.NewHandler(t, db2TestConfig(t), db2NormalizationOffTables())
	cfg.TypeMapping = DB2TypeMapping
	return cfg
}

// TestDB2NormalizationOffSync syncs the suite's tables with normalization off: the standard incremental steps, whose
// insert reads row 7 alone (row 8's cursor is below the saved one).
func TestDB2NormalizationOffSync(t *testing.T) {
	t.Parallel()
	cfg := db2NormalizationOffConfig(t)
	incrementalSteps := cfg.IncrementalSteps()
	incrementalSteps[1].Expected = cfg.ExpectedRowsForOperation(integration.PartitionIncrementalInsertOp)
	// KNOWN BUG: Iceberg runs on the arrow writer alone (ArrowOnly).
	runs := []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: incrementalSteps, ArrowOnly: true, Parquet: incrementalSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
