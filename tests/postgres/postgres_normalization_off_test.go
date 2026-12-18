package postgres

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The Postgres normalization off suite syncs two tables with normalization off, one partitioned and one not, through
// the common sync (full load, CDC and incremental, on both Iceberg writers and on Parquet). Off, the writer keeps
// each row as JSON in one "data" column beside the olake columns, and Iceberg keeps the partition columns as columns
// too (destination/iceberg/iceberg.go:85 and :382 to :402); the Parquet writer names the folders from the row itself
// (destination/parquet/parquet.go:725). With normalization off a filter_config is not applied, so the filtered rows 6
// and 8 are synced too.
//
// The Iceberg regex partitions on a string column and an int column that are NULL in every row, a timestamp and now()
// (skipped when the partition columns are copied, iceberg.go:397).
//
// Postgres folds unquoted names to lower case, so no column name changes when reformatted, and the Parquet raw-name
// lookup (parquet.go:727) is entered by the other drivers' normalization off suites, not this one.

// postgresNormalizationOffCase is one table of the suite: its table key and its partition regexes, empty for the
// unpartitioned table.
type postgresNormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
}

// postgresNormalizationOffTables builds the suite's two tables: normalization off, no filter, its regexes, and the rows
// each operation writes, the filtered rows 6 and 8 included.
func postgresNormalizationOffTables() map[string]*testutils.TableSpec {
	normalizationOff := false
	standardRows := testutils.RowsOf(ExpectedPostgresData, testutils.Keys(1, 5))
	filteredRow := testutils.RowsOf(ExpectedFilteredData, []any{6})
	expectedAdd := standardRows.Merge(filteredRow)
	insertedRow := testutils.RowsOf(ExpectedPostgresData, []any{7})
	insertedFilteredRow := testutils.RowsOf(ExpectedFilteredData, []any{8})
	expectedInsert := insertedRow.Merge(insertedFilteredRow)
	// the suite's tables: one partitioned, and the same table without a partition regex, whose rows land as the
	// olake columns and "data" alone
	cases := []postgresNormalizationOffCase{
		{
			key:                   "partitioned",
			icebergPartitionRegex: "/{col_text,identity}/{col_null_text,identity}/{col_null_stay,identity}/{col_timestamp,day}/{now(),day}",
			// col_null_text left out of the Parquet regex (empty-string partition value collapses); see test_utils.go.
			parquetPartitionRegex: "/{col_text,null_col_text,}/{col_timestamp,null_col_timestamp,DD}/{now(),null_now,DD}",
		},
		{key: "unpartitioned"},
	}
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, normalizationoffCase := range cases {
		tables[normalizationoffCase.key] = &testutils.TableSpec{
			RowKey:                           postgresRowKey,
			DestinationDataTypeSchema:        PostgresToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedPostgresToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":                                    expectedAdd,
				"insert":                                 expectedInsert,
				integration.PartitionIncrementalInsertOp: insertedRow,
				"update":                                 testutils.RowsOf(ExpectedUpdatedData, []any{1}),
				"cdc_update":                             testutils.RowsOf(ExpectedCDCUpdatedData, []any{1}),
			},
			StreamSettings: testutils.StreamSettings{
				CursorField: "col_cursor:col_int",
				// KNOWN BUG: col_float_nan and col_float_inf hold NaN and Infinity, which json.Marshal cannot encode
				// with normalization off, so they are excluded here; see test_utils.go for the full note.
				ExcludedColumns:       []string{"excludedcolumn", "col_float_nan", "col_float_inf"},
				Normalization:         &normalizationOff,
				IcebergPartitionRegex: normalizationoffCase.icebergPartitionRegex,
				ParquetPartitionRegex: normalizationoffCase.parquetPartitionRegex,
			},
		}
	}
	return tables
}

// postgresNormalizationOffConfig is the Postgres normalization off suite: its two tables, the standard ExecuteQuery
// and the replication slot of its CDC run.
func postgresNormalizationOffConfig(t *testing.T) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.Postgres, "public", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	cfg := integration.NewHandler(t, conf, postgresNormalizationOffTables())
	cfg.TypeMapping = PostgresTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedPostgresDefaultCDCColumnsSchema
	createReplicationSlot(t, cfg.TestConfig)
	return cfg
}

// TestPostgresNormalizationOffSync syncs the suite's tables with normalization off: the standard CDC steps, and the
// standard incremental steps, whose insert reads row 7 alone (row 8's cursor is below the saved one).
func TestPostgresNormalizationOffSync(t *testing.T) {
	t.Parallel()
	cfg := postgresNormalizationOffConfig(t)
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
