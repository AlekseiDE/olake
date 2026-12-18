package db2

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// db2DefaultTableKey is the key of the db2 suite's default table: its entry in cfg.Tables and the
// tableKey every ExecuteQuery call names. It is a table key, not the driver name, even though the
// value is the same.
const db2DefaultTableKey = "db2"

// db2TestConfig builds the config every db2 suite shares: the source, the namespace and the stream settings.
func db2TestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.DB2, "DB2INST1", ExecuteQuery,
		append([]testutils.TestConfigOption{testutils.WithImagePlatform("linux/amd64")}, opts...)...)
	require.NoError(t, err, "failed to build the test config")
	return cfg
}

// db2StreamSettings are the stream settings of the driver-named table: its cursor, partition regex,
// excluded column and filter. It builds a new value on every call, so a suite can change its own copy.
func db2StreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		CursorField:           "COL_CURSOR:COL_TIMESTAMP",
		IcebergPartitionRegex: "/{id, identity}",
		ParquetPartitionRegex: "/{id,null_id,}",
		ExcludedColumns:       []string{"EXCLUDEDCOLUMN"},
		FilterConfig: `{
                    "logical_operator": "And",
                    "conditions": [
                        {
                            "column": "COL_DOUBLE",
                            "operator": "<",
                            "value": 239834.89
                        },
                        {
                            "column": "COL_TIMESTAMP",
                            "operator": ">=",
                            "value": "2022-07-01T15:30:00.000+00:00"
                        }
                    ]
                }`,
	}
}

// db2Tables lists the tables of the db2 catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func db2Tables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		db2DefaultTableKey: {StreamSettings: db2StreamSettings()},
	}
}

// db2BaseConfig is db2TestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func db2BaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, db2TestConfig(t, opts...), db2Tables())
	cfg.TypeMapping = DB2TypeMapping
	return cfg
}

func TestDB2Discover(t *testing.T) {
	db2BaseConfig(t).TestDiscover(t)
}

// db2SyncConfig adds to db2BaseConfig what the sync suites verify: the expected rows setRows sets, and the
// destination types before and after the update sync.
func db2SyncConfig(t *testing.T, setRows func(*testutils.TableSpec), opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := db2BaseConfig(t, opts...)
	setRows(cfg.Tables[db2DefaultTableKey])
	cfg.Tables[db2DefaultTableKey].DestinationDataTypeSchema = DB2ToDestinationSchema
	cfg.Tables[db2DefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedDB2ToDestinationSchema
	return cfg
}

func TestDB2Sync(t *testing.T) {
	t.Parallel()
	cfg := db2SyncConfig(t, setDB2ExpectedRows)
	cfg.TestSync(t, []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
	})
}

// TestDB2DecimalSync partitions and filters on a DECIMAL(18,4) column. The filter cases use the decimal
// cursor so incremental reads the filtered insert row too; the 18 digit filter value is a string.
func TestDB2DecimalSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
		setRows   func(*testutils.TableSpec)
	}{
		{
			name:    "partition",
			setRows: setDB2ExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[db2DefaultTableKey].IcebergPartitionRegex = "/{col_decimal, identity}"
				cfg.Tables[db2DefaultTableKey].ParquetPartitionRegex = "/{col_decimal,null_col_decimal,}"
			},
		},
		{
			// keeps only the filtered rows and the updated row the update phase asserts; each bound sits a
			// ten-thousandth from a kept value
			name:    "filter_inclusive",
			setRows: setDB2FilteredExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[db2DefaultTableKey].CursorField = "COL_CURSOR_DECIMAL:COL_TIMESTAMP"
				cfg.Tables[db2DefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "COL_DECIMAL",
                            "operator": "<",
                            "value": 50.1231
                        },
                        {
                            "column": "COL_DECIMAL",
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
			setRows: setDB2ExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[db2DefaultTableKey].CursorField = "COL_CURSOR_DECIMAL:COL_TIMESTAMP"
				cfg.Tables[db2DefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "COL_DECIMAL",
                            "operator": "=",
                            "value": "123.4500"
                        },
                        {
                            "column": "COL_DECIMAL",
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
			cfg := db2SyncConfig(t, tc.setRows)
			tc.configure(cfg)
			cfg.TestCommonSync(t, []integration.SyncRun{
				{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
			})
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}

func TestDB22PC(t *testing.T) {
	t.Parallel()
	cfg := db2BaseConfig(t)
	setDB22PCExpectedRows(cfg.Tables[db2DefaultTableKey])
	cfg.Tables[db2DefaultTableKey].DestinationDataTypeSchema = DB2ToDestinationSchema
	cfg.Test2PCIntegration(t, []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.TwoPCIncrementalSteps(), KeepIcebergTables: true},
	})
}

// TestDB2Compatibility pins the backward-compatibility contract: the same scenarios run on a released
// baseline image and on this build after the initial load, and the destinations must match.
// See tests/testutils/compatibility.go.
func TestDB2Compatibility(t *testing.T) {
	t.Parallel()
	testHandler := &compatibility.TestHandler{
		NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
			cfg := db2TestConfig(t, testutils.WithDriverVersion(version))
			cfg.Tables = map[string]*testutils.TableSpec{db2DefaultTableKey: {StreamSettings: db2StreamSettings()}}
			return cfg
		},
		DestinationSchema: DB2ToDestinationSchema,
		ColumnTypes:       seedColumnTypes(),
	}
	testHandler.RunBackwardCompatibility(t)
}

// TestDB2ClearDestination runs clear-destination on three streams whose destination tables the suite writes
// itself, on Iceberg and on Parquet, and checks the destination and the state after it clears one stream and after it
// clears all three (integration.TestClearDestination). DB2 has no CDC and keeps its cursor per stream (types.StreamType), so the state has stream entries only.
func TestDB2ClearDestination(t *testing.T) {
	t.Parallel()
	conf := db2TestConfig(t)
	tables := integration.ClearDestinationTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TestClearDestination(t, nil)
}
