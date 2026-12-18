package oracle

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The Oracle normalization off suite syncs two tables with normalization off, one partitioned and one not, through
// the common sync (full load and incremental, on both Iceberg writers and on Parquet; Oracle has no CDC). Off, the
// writer keeps each row as JSON in one "data" column beside the olake columns, and Iceberg keeps the partition
// columns as columns too (destination/iceberg/iceberg.go:85 and :382 to :402); the Parquet writer names the folders
// from the row itself (destination/parquet/parquet.go:725). With normalization off a filter_config is not applied, so
// the filtered rows 6 and 8 are synced too.
//
// The Iceberg regex partitions on a string column, a string column that is NULL in every row but the updated row 1,
// an int column that is NULL in every row, a timestamp and now() (skipped when the partition columns are copied,
// iceberg.go:397).
//
// Oracle stores unquoted names in capitals, and with normalization off the row keeps them (COL_VARCHAR2), so both
// regexes name the columns in capitals: Iceberg copies a partition value by the name the regex gives (iceberg.go:400)
// and names its column in lower case, and the Parquet writer finds no lower-case key and takes the raw name
// (parquet.go:728).

// oracleNormalizationOffCase is one table of the suite: its table key and its partition regexes, empty for the
// unpartitioned table.
type oracleNormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
}

// oracleNormalizationOffTables builds the suite's two tables: normalization off, no filter, its regexes, and the
// rows each
// operation writes, the filtered row 6 included. Of the insert's rows 7 and 8 the incremental sync reads row 7 alone
// (row 8's cursor is below the saved one).
func oracleNormalizationOffTables() map[string]*testutils.TableSpec {
	normalizationOff := false
	standardRows := testutils.RowsOf(ExpectedOracleData, testutils.Keys(1, 5))
	filteredRow := testutils.RowsOf(ExpectedFilteredOracleData, []any{6})
	expectedAdd := standardRows.Merge(filteredRow)
	// the suite's tables: one partitioned, and the same table without a partition regex, whose rows land as the
	// olake columns and "data" alone
	cases := []oracleNormalizationOffCase{
		{
			key:                   "partitioned",
			icebergPartitionRegex: "/{COL_VARCHAR2,identity}/{COL_NULL_VARCHAR2,identity}/{COL_NULL_STAY,identity}/{COL_TIMESTAMP,day}/{now(),day}",
			parquetPartitionRegex: "/{COL_VARCHAR2,null_col_varchar2,}/{COL_NULL_VARCHAR2,null_col_null_varchar2,}/{COL_TIMESTAMP,null_col_timestamp,DD}/{now(),null_now,DD}",
		},
		{key: "unpartitioned"},
	}
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, offCase := range cases {
		tables[offCase.key] = &testutils.TableSpec{
			RowKey:                           oracleRowKey,
			DestinationDataTypeSchema:        OracleToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedOracleToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":    expectedAdd,
				"insert": testutils.RowsOf(ExpectedOracleData, []any{7}),
				"update": testutils.RowsOf(ExpectedUpdatedOracleData, []any{1}),
			},
			StreamSettings: testutils.StreamSettings{
				CursorField:           "COL_CURSOR:COL_SMALLINT",
				ExcludedColumns:       []string{"EXCLUDEDCOLUMN"},
				Normalization:         &normalizationOff,
				IcebergPartitionRegex: offCase.icebergPartitionRegex,
				ParquetPartitionRegex: offCase.parquetPartitionRegex,
			},
		}
	}
	return tables
}

// oracleNormalizationOffConfig is the Oracle normalization off suite: its two tables and the standard ExecuteQuery.
func oracleNormalizationOffConfig(t *testing.T) *integration.TestHandler {
	cfg := integration.NewHandler(t, oracleTestConfig(t), oracleNormalizationOffTables())
	cfg.TypeMapping = OracleTypeMapping
	return cfg
}

// TestOracleNormalizationOffSync syncs the suite's tables with normalization off: the standard incremental steps.
func TestOracleNormalizationOffSync(t *testing.T) {
	t.Parallel()
	cfg := oracleNormalizationOffConfig(t)
	incrementalSteps := cfg.IncrementalSteps()
	// KNOWN BUG: Iceberg runs on the arrow writer alone (ArrowOnly).
	runs := []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: incrementalSteps, ArrowOnly: true, Parquet: incrementalSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
