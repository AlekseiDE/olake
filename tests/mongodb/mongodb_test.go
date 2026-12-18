package mongodb

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/memory"
	"github.com/datazip-inc/olake/tests/testutils/performance"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// mongodbDefaultTableKey is the key of the mongodb suite's default table: its entry in cfg.Tables and the
// tableKey every ExecuteQuery call names. It is a table key, not the driver name, even though the
// value is the same.
const mongodbDefaultTableKey = "mongodb"

// mongodbTestConfig builds the config every mongodb suite shares: the source, the namespace and the stream settings.
func mongodbTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.MongoDB, "olake_mongodb_test", ExecuteQuery, opts...)
	require.NoError(t, err, "failed to build the test config")
	cfg.SkipSchemaEvolution = true

	return cfg
}

// mongodbStreamSettings are the stream settings of the driver-named table: its cursor, partition regex,
// excluded column and filter. It builds a new value on every call, so a suite can change its own copy.
func mongodbStreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		CursorField:           "id_cursor:id_int",
		IcebergPartitionRegex: "/{_id,identity}",
		ParquetPartitionRegex: "/{_id,null__id,}",
		ExcludedColumns:       []string{"excludedColumn"},
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{
					"column": "id_double",
					"operator": "<",
					"value": 239834.89
				},
				{
					"column": "id_timestamp",
					"operator": ">=",
					"value": "2022-07-01T15:30:00.000+00:00"
				}
			]
		}`,
	}
}

// mongodbTables lists the tables of the mongodb catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func mongodbTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		mongodbDefaultTableKey: {StreamSettings: mongodbStreamSettings()},
	}
}

// mongodbBaseConfig is mongodbTestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func mongodbBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, mongodbTestConfig(t, opts...), mongodbTables())
	cfg.TypeMapping = MongoTypeMapping()
	cfg.ParquetTypeMapping = MongoParquetTypeMapping()
	cfg.DefaultCDCColumnsSchema = ExpectedMongoDBDefaultCDCColumnsSchema
	return cfg
}

func TestMongodbDiscover(t *testing.T) {
	mongodbBaseConfig(t).TestDiscover(t)
}

// mongodbSyncConfig adds to mongodbBaseConfig what the sync suites verify: the rows before and after the
// update sync, and their destination types.
func mongodbSyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := mongodbBaseConfig(t, opts...)
	setMongoExpectedRows(cfg.Tables[mongodbDefaultTableKey])
	cfg.Tables[mongodbDefaultTableKey].DestinationDataTypeSchema = MongoToDestinationSchema
	cfg.Tables[mongodbDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedMongoToDestinationSchema
	return cfg
}

func TestMongodbSync(t *testing.T) {
	t.Parallel()
	cfg := mongodbSyncConfig(t)
	cfg.TestSync(t, []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cfg.CDCSteps(), Parquet: cfg.CDCSteps()},
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
	})
}

func TestMongodb2PC(t *testing.T) {
	t.Parallel()
	cfg := mongodbBaseConfig(t)
	setMongo2PCExpectedRows(cfg.Tables[mongodbDefaultTableKey])
	cfg.Tables[mongodbDefaultTableKey].DestinationDataTypeSchema = MongoToDestinationSchema
	cfg.Test2PCIntegration(t, []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cfg.TwoPCCDCSteps()},
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.TwoPCIncrementalSteps(), KeepIcebergTables: true},
	})
}

func TestMongodbPerformance(t *testing.T) {
	cfg, err := testutils.NewTestConfig(t, constants.MongoDB, "twitter_data", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	// the default table, so the config lists its tables like every other suite
	cfg.Tables = map[string]*testutils.TableSpec{mongodbDefaultTableKey: {}}

	perf := &performance.TestHandler{
		TestConfig:      cfg,
		BackfillStreams: performance.GetBackfillStreamsFromCDC(performanceCDCStreams),
		CDCStreams:      performanceCDCStreams,
	}

	perf.TestPerformance(t)
}

// TestMongodbMemory runs every memory case, one after another on its own freshly seeded collection.
func TestMongodbMemory(t *testing.T) {
	testCases := map[string]struct {
		seed string
		memory.TestHandler
	}{
		"legacy_normal_cdc": {"memory_seed", memory.TestHandler{SyncMode: "cdc",
			BackfillMemoryLimitMiB: 2000, BackfillGoMiB: 450, ChangesMemoryLimitMiB: 1500, ChangesGoMiB: 450}},
		"legacy_normal_incremental": {"memory_seed", memory.TestHandler{SyncMode: "incremental",
			BackfillMemoryLimitMiB: 2000, BackfillGoMiB: 450, ChangesMemoryLimitMiB: 1400, ChangesGoMiB: 450}},
		"arrow_normal_cdc": {"memory_seed", memory.TestHandler{SyncMode: "cdc", UseArrowWriter: true,
			BackfillMemoryLimitMiB: 2700, BackfillGoMiB: 1400, ChangesMemoryLimitMiB: 1600, ChangesGoMiB: 800}},
		"arrow_normal_incremental": {"memory_seed", memory.TestHandler{SyncMode: "incremental", UseArrowWriter: true,
			BackfillMemoryLimitMiB: 2500, BackfillGoMiB: 1400, ChangesMemoryLimitMiB: 1400, ChangesGoMiB: 700}},
		"legacy_nested_full_refresh": {"memory_nested_seed", memory.TestHandler{SyncMode: "full_refresh",
			BackfillMemoryLimitMiB: 2400, BackfillGoMiB: 650}},
		"arrow_nested_full_refresh": {"memory_nested_seed", memory.TestHandler{SyncMode: "full_refresh", UseArrowWriter: true,
			BackfillMemoryLimitMiB: 3700, BackfillGoMiB: 2200}},
		// A 128 MiB batch fills at about 800 large or 9 bigdocs documents, so the legacy large and bigdocs Go peaks depend on
		// whether both threads hold a full batch at once, and swing more than DefaultGoBand allows.
		"legacy_large_full_refresh": {"memory_large_seed", memory.TestHandler{SyncMode: "full_refresh", GoBand: 0.30,
			BackfillMemoryLimitMiB: 3700, BackfillGoMiB: 1400}},
		"legacy_bigdocs_full_refresh": {"memory_bigdocs_seed", memory.TestHandler{SyncMode: "full_refresh", GoBand: 0.30,
			BackfillMemoryLimitMiB: 4500, BackfillGoMiB: 1350}},
		"arrow_large_full_refresh": {"memory_large_seed", memory.TestHandler{SyncMode: "full_refresh", UseArrowWriter: true,
			BackfillMemoryLimitMiB: 3900, BackfillGoMiB: 2550}},
	}
	for _, name := range slices.Sorted(maps.Keys(testCases)) {
		t.Run(name, func(t *testing.T) {
			memoryTest := testCases[name]
			cfg, err := testutils.NewTestConfig(t, constants.MongoDB, "olake_mongodb_test", ExecuteQuery)
			require.NoError(t, err, "failed to build the test config")
			// The cursor is read by the incremental cases only.
			cfg.Tables = map[string]*testutils.TableSpec{mongodbDefaultTableKey: {StreamSettings: testutils.StreamSettings{CursorField: "col_ts"}}}

			cfg.ExecuteQuery(t.Context(), t, cfg, "drop")
			cfg.ExecuteQuery(t.Context(), t, cfg, memoryTest.seed)
			if !testutils.KeepTestData() {
				t.Cleanup(func() { cfg.ExecuteQuery(context.WithoutCancel(t.Context()), t, cfg, "drop") })
			}

			memoryTest.TestConfig = cfg
			memoryTest.TestMemory(t)
		})
	}
}

// TestMongodbCompatibility pins the backward-compatibility contract for the driver owning the v5 gate
// (BSON DateTime decoded as UTC time.Time at any depth, constants/state_version.go). v0.6.1 is
// the newest release still on state version 4, so it is the one that exercises it.
func TestMongodbCompatibility(t *testing.T) {
	t.Parallel()
	testHandler := &compatibility.TestHandler{
		NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
			cfg := mongodbTestConfig(t, testutils.WithDriverVersion(version))
			cfg.Tables = map[string]*testutils.TableSpec{mongodbDefaultTableKey: {StreamSettings: mongodbStreamSettings()}}
			return cfg
		},
		DestinationSchema: MongoToDestinationSchema,
		ColumnTypes:       seedColumnTypes(),
		CDCColumnsSchema:  ExpectedMongoDBDefaultCDCColumnsSchema,
	}
	testHandler.RunBackwardCompatibility(t)
}

// TestMongodbClearDestination runs clear-destination on three streams whose destination tables the suite writes
// itself, on Iceberg and on Parquet, and checks the destination and the state after it clears one stream and after it
// clears all three (integration.TestClearDestination). MongoDB keeps its change stream position per stream, so the state has stream entries only.
func TestMongodbClearDestination(t *testing.T) {
	t.Parallel()
	conf := mongodbTestConfig(t)
	tables := integration.ClearDestinationTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TestClearDestination(t, nil)
}
