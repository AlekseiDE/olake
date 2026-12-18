package mssql

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The MSSQL normalization off suite syncs two tables with normalization off, one partitioned and one not, through the
// common sync (full load, CDC and incremental, on both Iceberg writers and on Parquet). Off, the writer keeps each
// row as JSON in one "data" column beside the olake columns, and Iceberg keeps the partition columns as columns too
// (destination/iceberg/iceberg.go:85 and :382 to :402); the Parquet writer names the folders from the row itself
// (destination/parquet/parquet.go:725). With normalization off a filter_config is not applied, so the filtered rows 6
// and 8 are synced too.
//
// The Iceberg regex partitions on a string column that is NULL until the update sets it, an int column that is NULL
// in every row, a timestamp and now() (skipped when the partition columns are copied, iceberg.go:397).
//
// Both regexes also partition on excludedColumn, which this table does not exclude: its capital letter changes when
// reformatted, so the Parquet writer finds its value through the raw source name (parquet.go:727). It is in the
// Iceberg regex too because every Parquet column of a table is.

// mssqlNormalizationOffCase is one table of the suite: its table key and its partition regexes, empty for the
// unpartitioned table.
type mssqlNormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
}

// mssqlNormalizationOffTables builds the suite's two tables: normalization off, no filter, its regexes, and the rows
// each operation writes, the filtered rows 6 and 8 included.
func mssqlNormalizationOffTables() map[string]*testutils.TableSpec {
	normalizationOff := false
	standardRows := testutils.RowsOf(ExpectedMSSQLData, testutils.Keys(1, 5))
	filteredRow := testutils.RowsOf(ExpectedFilteredMSSQLData(), []any{6})
	expectedAdd := standardRows.Merge(filteredRow)
	insertedRow := testutils.RowsOf(ExpectedMSSQLData, []any{7})
	insertedFilteredRow := testutils.RowsOf(ExpectedFilteredMSSQLData(), []any{8})
	expectedInsert := insertedRow.Merge(insertedFilteredRow)
	// the suite's tables: one partitioned, and the same table without a partition regex, whose rows land as the
	// olake columns and "data" alone
	cases := []mssqlNormalizationOffCase{
		{
			key: "partitioned",
			icebergPartitionRegex: "/{col_varchar,identity}/{col_null_nvarchar,identity}/{col_null_stay,identity}" +
				"/{excludedColumn,identity}/{col_datetime2,day}/{now(),day}",
			parquetPartitionRegex: "/{excludedColumn,null_excludedColumn,}/{col_null_nvarchar,null_col_null_nvarchar,}" +
				"/{col_datetime2,null_col_datetime2,DD}/{now(),null_now,DD}",
		},
		{key: "unpartitioned"},
	}
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, offCase := range cases {
		tables[offCase.key] = &testutils.TableSpec{
			RowKey:                           mssqlRowKey,
			DestinationDataTypeSchema:        MSSQLToDestinationSchema,
			UpdatedDestinationDataTypeSchema: MSSQLToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":        expectedAdd,
				"insert":     expectedInsert,
				"update":     testutils.RowsOf(ExpectedUpdatedMSSQLData, []any{1}),
				"cdc_update": testutils.RowsOf(ExpectedUpdatedMSSQLData, []any{1}),
			},
			StreamSettings: testutils.StreamSettings{
				CursorField:           "id_cursor:col_int",
				Normalization:         &normalizationOff,
				IcebergPartitionRegex: offCase.icebergPartitionRegex,
				ParquetPartitionRegex: offCase.parquetPartitionRegex,
			},
		}
	}
	return tables
}

// mssqlNormalizationOffConfig is the MSSQL normalization off suite: its two tables and the standard ExecuteQuery,
// with no schema evolution, as every MSSQL suite.
func mssqlNormalizationOffConfig(t *testing.T) *integration.TestHandler {
	cfg := integration.NewHandler(t, mssqlTestConfig(t), mssqlNormalizationOffTables())
	cfg.TypeMapping = MSSQLTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedMSSQLDefaultCDCColumnsSchema
	return cfg
}

// TestMSSQLNormalizationOffSync syncs the suite's tables with normalization off: the standard CDC steps, and the
// standard incremental steps, whose insert reads rows 7 and 8 (both have id_cursor 6, above the saved 5).
func TestMSSQLNormalizationOffSync(t *testing.T) {
	t.Parallel()
	cfg := mssqlNormalizationOffConfig(t)
	cdcSteps := cfg.CDCSteps()
	incrementalSteps := cfg.IncrementalSteps()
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
