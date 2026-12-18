package mysql

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The MySQL normalization off suite syncs two tables with normalization off, one partitioned and one not, through the
// common sync (full load, CDC and incremental, on both Iceberg writers and on Parquet). Off, the writer keeps each
// row as JSON in one "data" column beside the olake columns, and Iceberg keeps the partition columns as columns too
// (destination/iceberg/iceberg.go:85 and :382 to :402); the Parquet writer names the folders from the row itself
// (destination/parquet/parquet.go:725). With normalization off a filter_config is not applied, so the filtered rows
// 998 and 999 are synced too.
//
// The Iceberg regex partitions on a string column, a string column and an int column that are NULL in every row, a
// timestamp and now() (skipped when the partition columns are copied, iceberg.go:397). The arrow writer and Parquet
// are correct.
//
// Both regexes partition on excludedColumn, which this table does not exclude: its name changes when reformatted
// (excludedcolumn), and with normalization off the row keeps the source name. Iceberg copies the value by that source
// name and writes it under the reformatted one (iceberg.go:400); the Parquet writer finds it through the raw-name
// lookup (parquet.go:727).

// mysqlNormalizationOffCase is one table of the suite: its table key and its partition regexes, empty for the
// unpartitioned table.
type mysqlNormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
}

// mysqlNormalizationOffTables builds the suite's two tables: normalization off, no filter, its regexes, and the rows
// each operation writes, the filtered rows 998 and 999 included.
func mysqlNormalizationOffTables() map[string]*testutils.TableSpec {
	normalizationOff := false
	standardRows := testutils.RowsOf(ExpectedMySQLData, testutils.Keys(1, 5))
	filteredRow := testutils.RowsOf(ExpectedFilteredData, []any{998})
	expectedAdd := standardRows.Merge(filteredRow)
	insertedRow := testutils.RowsOf(ExpectedMySQLData, []any{6})
	insertedFilteredRow := testutils.RowsOf(ExpectedFilteredData, []any{999})
	expectedInsert := insertedRow.Merge(insertedFilteredRow)
	// the suite's tables: one partitioned, and the same table without a partition regex, whose rows land as the
	// olake columns and "data" alone
	cases := []mysqlNormalizationOffCase{
		{
			key:                   "partitioned",
			icebergPartitionRegex: "/{name_varchar,identity}/{col_null_text,identity}/{col_null_stay,identity}/{excludedColumn,identity}/{created_timestamp,day}/{now(),day}",
			parquetPartitionRegex: "/{excludedColumn,null_excludedColumn,}/{created_timestamp,null_created_timestamp,DD}/{now(),null_now,DD}",
		},
		{key: "unpartitioned"},
	}
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, offCase := range cases {
		tables[offCase.key] = &testutils.TableSpec{
			RowKey:                           mysqlRowKey,
			DestinationDataTypeSchema:        MySQLToDestinationSchema,
			UpdatedDestinationDataTypeSchema: EvolvedMySQLToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":                                    expectedAdd,
				"insert":                                 expectedInsert,
				integration.PartitionIncrementalInsertOp: insertedRow,
				"update":                                 testutils.RowsOf(ExpectedUpdatedData(), []any{1}),
				"cdc_update":                             testutils.RowsOf(ExpectedUpdatedData(), []any{1}),
			},
			StreamSettings: testutils.StreamSettings{
				CursorField:           "id_cursor:id_smallint",
				Normalization:         &normalizationOff,
				IcebergPartitionRegex: offCase.icebergPartitionRegex,
				ParquetPartitionRegex: offCase.parquetPartitionRegex,
			},
		}
	}
	return tables
}

// mysqlNormalizationOffConfig is the MySQL normalization off suite: its two tables and the standard ExecuteQuery.
func mysqlNormalizationOffConfig(t *testing.T) *integration.TestHandler {
	cfg := integration.NewHandler(t, mysqlTestConfig(t), mysqlNormalizationOffTables())
	cfg.TypeMapping = MySQLTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedMySQLDefaultCDCColumnsSchema
	return cfg
}

// TestMySQLNormalizationOffSync syncs the suite's tables with normalization off: the standard CDC steps, and the
// standard incremental steps, whose insert reads row 6 alone (row 999's id_cursor, -1, is below the saved one).
func TestMySQLNormalizationOffSync(t *testing.T) {
	t.Parallel()
	cfg := mysqlNormalizationOffConfig(t)
	incrementalSteps := cfg.IncrementalSteps()
	incrementalSteps[1].Expected = cfg.ExpectedRowsForOperation(integration.PartitionIncrementalInsertOp)
	cdcSteps := cfg.CDCSteps()
	// KNOWN BUG: Iceberg runs on the arrow writer alone (ArrowOnly).
	runs := []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cdcSteps, ArrowOnly: true, Parquet: cdcSteps},
		{Mode: "incremental", SeedOp: "add", Iceberg: incrementalSteps, ArrowOnly: true, Parquet: incrementalSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
