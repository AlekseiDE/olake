package postgres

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
	_ "github.com/lib/pq"
)

// postgresDefaultTableKey is the key of the postgres suite's default table: its entry in cfg.Tables and the
// tableKey every ExecuteQuery call names. It is a table key, not the driver name, even though the
// value is the same.
const postgresDefaultTableKey = "postgres"

// postgresTestConfig builds the config every postgres suite shares: the source, the namespace and the stream settings.
func postgresTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.Postgres, "public", ExecuteQuery, opts...)
	require.NoError(t, err, "failed to build the test config")
	return cfg
}

// postgresStreamSettings are the stream settings of the driver-named table: its cursor, partition regex,
// excluded column and filter. It builds a new value on every call, so a suite can change its own copy.
func postgresStreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		CursorField:           "col_cursor:col_int",
		IcebergPartitionRegex: "/{col_bigserial,identity}",
		ParquetPartitionRegex: "/{col_bigserial,null_col_bigserial,}",
		ExcludedColumns:       []string{"excludedcolumn"},
		FilterConfig: `{
                    "logical_operator": "And",
                    "conditions": [
                        {
                            "column": "col_double_precision",
                            "operator": "<",
                            "value": 239834.89
                        },
                        {
                            "column": "col_timestamp",
                            "operator": ">=",
                            "value": "2022-07-01T15:30:00.000+00:00"
                        }
                    ]
                }`,
	}
}

// postgresTables lists the tables of the postgres catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func postgresTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		postgresDefaultTableKey: {StreamSettings: postgresStreamSettings()},
	}
}

// postgresBaseConfig is postgresTestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func postgresBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, postgresTestConfig(t, opts...), postgresTables())
	cfg.TypeMapping = PostgresTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedPostgresDefaultCDCColumnsSchema
	return cfg
}

func createReplicationSlot(t *testing.T, cfg *testutils.TestConfig) {
	t.Helper()
	ctx := t.Context()
	ExecuteQuery(ctx, t, cfg, "create-slot")
	t.Cleanup(func() {
		ExecuteQuery(context.WithoutCancel(ctx), t, cfg, "drop-slot")
	})
}

func TestPostgresDiscover(t *testing.T) {
	cfg := postgresBaseConfig(t)
	createReplicationSlot(t, cfg.TestConfig)
	cfg.TestDiscover(t)
}

func TestPostgresUnchangedToastRecovery(t *testing.T) {
	t.Parallel()
	cfg := postgresBaseConfig(t)
	setPostgresExpectedRows(cfg.Tables[postgresDefaultTableKey])
	cfg.Tables[postgresDefaultTableKey].DestinationDataTypeSchema = PostgresToDestinationSchema
	cfg.Tables[postgresDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedPostgresToDestinationSchema
	createReplicationSlot(t, cfg.TestConfig)
	cfg.TestUnchangedToastRecovery(t)
}

// postgresSyncConfig adds to postgresBaseConfig what the sync suites verify: the expected rows setRows sets, and the
// destination types before and after the update sync, and the replication slot the suite's source config points at.
func postgresSyncConfig(t *testing.T, setRows func(*testutils.TableSpec), opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := postgresBaseConfig(t, opts...)
	setRows(cfg.Tables[postgresDefaultTableKey])
	cfg.Tables[postgresDefaultTableKey].DestinationDataTypeSchema = PostgresToDestinationSchema
	cfg.Tables[postgresDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedPostgresToDestinationSchema
	createReplicationSlot(t, cfg.TestConfig)
	return cfg
}

func TestPostgresSync(t *testing.T) {
	t.Parallel()
	cfg := postgresSyncConfig(t, setPostgresExpectedRows)
	cfg.TestSync(t, []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cfg.CDCSteps(), Parquet: cfg.CDCSteps()},
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
	})
}

// TestPostgresDecimalSync partitions and filters on a NUMERIC(18,4) column that evolve-schema widens to NUMERIC(20,4).
// The filter cases use the decimal cursor so incremental reads the filtered insert row too; the 18 digit filter value is a string.
func TestPostgresDecimalSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
		setRows   func(*testutils.TableSpec)
	}{
		{
			name:    "partition",
			setRows: setPostgresExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[postgresDefaultTableKey].IcebergPartitionRegex = "/{col_decimal,identity}"
				cfg.Tables[postgresDefaultTableKey].ParquetPartitionRegex = "/{col_decimal,null_col_decimal,}"
			},
		},
		{
			// keeps only the filtered rows and the updated row the update phase asserts; each bound sits a
			// ten-thousandth from a kept value
			name:    "filter_inclusive",
			setRows: setPostgresFilteredExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[postgresDefaultTableKey].CursorField = "col_cursor_decimal:col_int"
				cfg.Tables[postgresDefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "col_decimal",
                            "operator": "<",
                            "value": 50.1231
                        },
                        {
                            "column": "col_decimal",
                            "operator": ">",
                            "value": 543.2099
                        }
                    ]
                }`
			},
		},
		{
			// drops the filtered rows; the 18 digit updated row drops out too if its filter value rounds
			// through a double
			name:    "filter_exclusive",
			setRows: setPostgresExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[postgresDefaultTableKey].CursorField = "col_cursor_decimal:col_int"
				cfg.Tables[postgresDefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "col_decimal",
                            "operator": "=",
                            "value": "123.4500"
                        },
                        {
                            "column": "col_decimal",
                            "operator": "=",
                            "value": "12345678901234.5678"
                        }
                    ]
                }`
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := postgresSyncConfig(t, tc.setRows)
			tc.configure(cfg)
			cfg.TestCommonSync(t, []integration.SyncRun{
				{Mode: "cdc", SeedOp: "add", Iceberg: cfg.CDCSteps(), Parquet: cfg.CDCSteps()},
				{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
			})
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}

func TestPostgres2PC(t *testing.T) {
	t.Parallel()
	cfg := postgresBaseConfig(t)
	setPostgres2PCExpectedRows(cfg.Tables[postgresDefaultTableKey])
	cfg.Tables[postgresDefaultTableKey].DestinationDataTypeSchema = PostgresToDestinationSchema
	createReplicationSlot(t, cfg.TestConfig)
	cfg.Test2PCIntegration(t, []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cfg.TwoPCCDCSteps()},
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.TwoPCIncrementalSteps(), KeepIcebergTables: true},
	})
}

// TestPostgres2PCMultiTable runs one CDC sync over several tables, so every run ends in several
// commits closed concurrently: all tables changing, max_threads 1 and above the table count, some
// tables changing, one commit failing, the recovery after it, and a crash between the commits.
func TestPostgres2PCMultiTable(t *testing.T) {
	t.Parallel()
	cfg := postgresBaseConfig(t)
	cfg.MultiTableSource = multiTableSource
	createReplicationSlot(t, cfg.TestConfig)
	cfg.TestMultiTableCDC(t)
}

func TestPostgresIcebergPosIncremental(t *testing.T) {
	t.Parallel()
	cfg := postgresBaseConfig(t)
	setPostgresExpectedRows(cfg.Tables[postgresDefaultTableKey])
	cfg.Tables[postgresDefaultTableKey].DestinationDataTypeSchema = PostgresToDestinationSchema
	createReplicationSlot(t, cfg.TestConfig)
	cfg.TestIcebergPosIncremental(t)
}

func TestPostgresPerformance(t *testing.T) {
	cfg, err := testutils.NewTestConfig(t, constants.Postgres, "public", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	// the default table, so the config lists its tables like every other suite
	cfg.Tables = map[string]*testutils.TableSpec{postgresDefaultTableKey: {}}

	perf := &performance.TestHandler{
		TestConfig:      cfg,
		BackfillStreams: performance.GetBackfillStreamsFromCDC(performanceCDCStreams),
		CDCStreams:      performanceCDCStreams,
	}

	perf.TestPerformance(t)
}

// TestPostgresMemory runs every memory case, one after another on its own freshly seeded table: a sync beside
// another would measure the contention. Each runs as a miniature sync, so its limits hold for that size.
// The Go peak checks catch growth or savings of about 20% in the Go process. An overall container limit is also
// set to catch java side memory overflows.
func TestPostgresMemory(t *testing.T) {
	testCases := map[string]memory.TestHandler{
		"legacy_normal_cdc": {SyncMode: "cdc",
			BackfillMemoryLimitMiB: 2000, BackfillGoMiB: 450, ChangesMemoryLimitMiB: 1400, ChangesGoMiB: 450},
		"legacy_normal_incremental": {SyncMode: "incremental",
			BackfillMemoryLimitMiB: 2000, BackfillGoMiB: 450, ChangesMemoryLimitMiB: 1300, ChangesGoMiB: 450},
		"arrow_normal_cdc": {SyncMode: "cdc", UseArrowWriter: true,
			BackfillMemoryLimitMiB: 2200, BackfillGoMiB: 1300, ChangesMemoryLimitMiB: 1400, ChangesGoMiB: 750},
		"arrow_normal_incremental": {SyncMode: "incremental", UseArrowWriter: true,
			BackfillMemoryLimitMiB: 2200, BackfillGoMiB: 1300, ChangesMemoryLimitMiB: 1300, ChangesGoMiB: 750},
		// The TOAST case moves memory in 128 MiB batches, so its peaks swing more and need more room: a looser
		// MinPeakShare, and a wider GoBand, since its Go peaks differ by up to ±38% between runs, as the Go GC frees those batches earlier or later.
		"legacy_toast_cdc": {SyncMode: "cdc", Toast: true, MinPeakShare: 0.40, GoBand: 0.40,
			BackfillMemoryLimitMiB: 5000, BackfillGoMiB: 1600, ChangesMemoryLimitMiB: 5000, ChangesGoMiB: 1500},
	}
	for _, name := range slices.Sorted(maps.Keys(testCases)) {
		t.Run(name, func(t *testing.T) {
			memoryTest := testCases[name]
			cfg, err := testutils.NewTestConfig(t, constants.Postgres, "public", ExecuteQuery)
			require.NoError(t, err, "failed to build the test config")
			// The cursor is read by the incremental case only.
			cfg.Tables = map[string]*testutils.TableSpec{postgresDefaultTableKey: {StreamSettings: testutils.StreamSettings{CursorField: "col_ts"}}}

			seed := "memory_seed"
			if memoryTest.Toast {
				seed = "memory_toast_seed"
				require.NoError(t, integration.EnablePreserveToastValues(cfg), "failed to turn on preserve_toast_values")
			}
			// A table kept or left by an earlier run would fail the seed's CREATE TABLE.
			cfg.ExecuteQuery(t.Context(), t, cfg, "drop")
			cfg.ExecuteQuery(t.Context(), t, cfg, seed)
			// Cleanups run last first: the WAL is released after the table and the slot are dropped.
			t.Cleanup(func() {
				cfg.ExecuteQuery(context.WithoutCancel(t.Context()), t, cfg, "release-wal")
			})
			if !testutils.KeepTestData() {
				t.Cleanup(func() {
					cfg.ExecuteQuery(context.WithoutCancel(t.Context()), t, cfg, "drop")
				})
			}
			// Every case needs the slot, since source.json selects CDC. It is made after the seed, so that the cdc
			// case's slot advance does not decode the seed's WAL.
			createReplicationSlot(t, cfg)

			memoryTest.TestConfig = cfg
			memoryTest.TestMemory(t)
		})
	}
}

// TestPostgresCompatibility pins the backward-compatibility contract: the same scenarios run twice in
// parallel -- once entirely on a released baseline image, once handing off to this build after the
// initial load -- and the two destinations must match. The baseline defaults to the newest
// release; OLAKE_COMPATIBILITY_BASELINE picks another tag, image or commit. See tests/testutils/compatibility.go.
func TestPostgresCompatibility(t *testing.T) {
	t.Parallel()
	// No column rules: postgres compares clean on every reachable baseline (COMPAT_RESULTS_v2.md).
	testHandler := &compatibility.TestHandler{
		NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
			cfg := postgresTestConfig(t, testutils.WithDriverVersion(version))
			cfg.Tables = map[string]*testutils.TableSpec{postgresDefaultTableKey: {StreamSettings: postgresStreamSettings()}}
			createReplicationSlot(t, cfg)
			return cfg
		},
		DestinationSchema: PostgresToDestinationSchema,
		CDCColumnsSchema:  ExpectedPostgresDefaultCDCColumnsSchema,
	}
	testHandler.RunBackwardCompatibility(t)
}

// TestPostgresClearDestination runs clear-destination on three streams whose destination tables the suite writes
// itself, on Iceberg and on Parquet, and checks the destination and the state after it clears one stream and after it
// clears all three (integration.TestClearDestination). Postgres keeps a global state, the WAL position (waljs.WALState), with the IDs of the streams it holds.
func TestPostgresClearDestination(t *testing.T) {
	t.Parallel()
	conf := postgresTestConfig(t)
	tables := integration.ClearDestinationTables()
	cfg := integration.NewHandler(t, conf, tables)
	globalState := map[string]any{"lsn": "0/16B3748"}
	cfg.TestClearDestination(t, globalState)
}
