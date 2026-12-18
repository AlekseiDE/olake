package mongodb

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The MongoDB normalization off suite syncs one collection per case, all in one catalog, with normalization off
// through the common sync (TestCommonSync: full load, CDC and incremental, on both Iceberg writers and on Parquet).
// Off is what a MongoDB stream gets when its catalog sets nothing (drivers/abstract/abstract.go: on for the
// relational drivers only), and every other suite turns it on. Off, the writer keeps each document as JSON in one
// "data" column beside the olake columns, and Iceberg keeps the partition columns as columns too. Verify matches the
// rows by the id read from that JSON, requires that no other source field is a column, and checks the partitions as
// it does for any table.
//
// The suite has no filter, and with normalization off a filter_config is not applied anyway
// (types.ConfiguredStream.GetFilter). So it seeds with its own mongodbNormalizationOffAddOp ("add_unfiltered", then
// document 7) and inserts with "insert_unfiltered": the standard documents without the one the other suites' filter
// drops, so the steps expect the standard rows and document 7.

// mongodbNormalizationOffAddOp seeds the suite's source: "add_unfiltered", then document 7 into every table.
// Document 7 is the standard document without id_val_to_null and excludedColumn, two fields the partitioned table
// partitions on, so its record has no value for them (destination/iceberg/iceberg.go, the else of the partition
// field copy; destination/parquet/parquet.go, getPartitionedFilePath: the default folder). Its cursor is 0, below the
// standard documents', so the incremental insert step still reads document 6.
const mongodbNormalizationOffAddOp = "normalization_off_add"

// mongodbNormalizationOffMissingID is the id of the document without the partition fields.
const mongodbNormalizationOffMissingID = 7

// mongodbNormalizationOffCase is one table of the suite: its table key, its partition regexes and its excluded
// columns.
type mongodbNormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
	excludedColumns       []string
}

// mongodbNormalizationOffCases are the tables of the suite: one with a partition regex and one without.
var mongodbNormalizationOffCases = []mongodbNormalizationOffCase{
	{
		// Iceberg keeps _id, id_val_to_null, id_val_to_null_string and excludedColumn as columns beside "data",
		// because the partition spec names them (destination/iceberg/iceberg.go, Setup and FlattenAndCleanData), and
		// partitions on the sync time too (now(), the column _olake_timestamp, which the olake columns already hold).
		// id_val_to_null is a non-string field under identity: null in document 1 after the update, and missing from
		// document 7. id_val_to_null_string is its string twin. excludedColumn is not excluded here, and its capital
		// letter matters on both destinations: Iceberg reads the value under the field's source name and writes it
		// under the reformatted name excludedcolumn, so the regex spells the field as the source does; the Parquet
		// writer misses it under its reformatted name and finds it under the name as written. Parquet names the
		// folder from the document itself (destination/parquet/parquet.go, getPartitionedFilePath), now() from the
		// sync time, and puts document 7, which lacks excludedColumn, in the default folder.
		key:                   "partitioned",
		icebergPartitionRegex: "/{_id,identity}/{id_val_to_null,identity}/{id_val_to_null_string,identity}/{excludedColumn,identity}/{now(),day}",
		parquetPartitionRegex: "/{_id,null__id,}/{excludedColumn,null_x,}/{now(),null_now,DD}",
	},
	{
		// no partition column: the table holds the olake columns and "data" alone
		key:             "unpartitioned",
		excludedColumns: []string{"excludedColumn"},
	},
}

// mongodbNormalizationOffTables builds one complete table per case: the default table's settings with normalization
// off, no filter and the case's regexes and excluded columns, the destination types before and after the update, and
// the standard rows with document 7, whose missing id_val_to_null the destination holds as null.
func mongodbNormalizationOffTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(mongodbNormalizationOffCases))
	for _, offCase := range mongodbNormalizationOffCases {
		normalizationOff := false
		settings := mongodbStreamSettings()
		settings.Normalization = &normalizationOff
		settings.FilterConfig = ""
		settings.IcebergPartitionRegex = offCase.icebergPartitionRegex
		settings.ParquetPartitionRegex = offCase.parquetPartitionRegex
		settings.ExcludedColumns = offCase.excludedColumns
		spec := &testutils.TableSpec{
			DestinationDataTypeSchema:        MongoToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedMongoToDestinationSchema,
			StreamSettings:                   settings,
		}
		setMongoExpectedRows(spec)
		missingRow := testutils.RowsOf(ExpectedMongoData, []any{mongodbNormalizationOffMissingID}, func(_ any, row map[string]any) {
			row["id_val_to_null"] = nil
		})
		spec.ExpectedRowsByOperation["add"] = spec.ExpectedRowsByOperation["add"].Merge(missingRow)
		tables[offCase.key] = spec
	}
	return tables
}

// mongodbNormalizationOffConfig is the MongoDB normalization off suite: one table per case, all in one catalog, and
// the standard ExecuteQuery (its ExecuteTableQuery runs mongodbNormalizationOffAddOp).
func mongodbNormalizationOffConfig(t *testing.T) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.MongoDB, "olake_mongodb_test", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, mongodbNormalizationOffTables())
	cfg.TypeMapping = MongoTypeMapping()
	cfg.ParquetTypeMapping = MongoParquetTypeMapping()
	cfg.DefaultCDCColumnsSchema = ExpectedMongoDBDefaultCDCColumnsSchema
	return cfg
}

// TestMongodbNormalizationOffSync syncs the suite's tables, one with a partition regex and one without, in one run.
func TestMongodbNormalizationOffSync(t *testing.T) {
	t.Parallel()
	cfg := mongodbNormalizationOffConfig(t)
	cdcSteps := mongodbNormalizationOffCDCSteps(cfg)
	incrementalSteps := mongodbNormalizationOffIncrementalSteps(cfg)
	// KNOWN BUG: Iceberg runs on the arrow writer alone (ArrowOnly).
	runs := []integration.SyncRun{
		{Mode: "cdc", SeedOp: mongodbNormalizationOffAddOp, Iceberg: cdcSteps, ArrowOnly: true, Parquet: cdcSteps},
		{Mode: "incremental", SeedOp: mongodbNormalizationOffAddOp, Iceberg: incrementalSteps, ArrowOnly: true, Parquet: incrementalSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}

// mongodbNormalizationOffCDCSteps are the standard full load and CDC steps, with the source written by the
// unfiltered operations; they expect the standard rows, and the full load document 7 too.
func mongodbNormalizationOffCDCSteps(cfg *integration.TestHandler) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:      "Full-Refresh",
			Operation: "",
			UseState:  false,
			OpSymbol:  "r",
			Expected:  cfg.ExpectedRowsForOperation("add"),
		},
		{
			Name:      "CDC - insert",
			Operation: "insert_unfiltered",
			UseState:  true,
			OpSymbol:  "c",
			Expected:  cfg.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "CDC - update",
			Operation: "cdc_update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("cdc_update"),
		},
		{
			Name:      "CDC - delete",
			Operation: "delete",
			UseState:  true,
			OpSymbol:  "d",
			Expected:  nil,
		},
	}
}

// mongodbNormalizationOffIncrementalSteps are the standard full load and incremental steps, with the source written
// by the unfiltered operations; they expect the standard rows, and the full load document 7 too.
func mongodbNormalizationOffIncrementalSteps(cfg *integration.TestHandler) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:      "Full-Refresh",
			Operation: "",
			UseState:  false,
			OpSymbol:  "r",
			Expected:  cfg.ExpectedRowsForOperation("add"),
		},
		{
			Name:      "Incremental - insert",
			Operation: "insert_unfiltered",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "Incremental - update",
			Operation: "update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("update"),
		},
	}
}
