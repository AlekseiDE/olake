package oracle

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// oracleDefaultTableKey is the key of the oracle suite's default table: its entry in cfg.Tables and the
// tableKey every ExecuteQuery call names. It is a table key, not the driver name, even though the
// value is the same.
const oracleDefaultTableKey = "oracle"

// oracleTestConfig builds the config every oracle suite shares: the source, the namespace and the stream settings.
func oracleTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.Oracle, "MYUSER", ExecuteQuery, opts...)
	require.NoError(t, err, "failed to build the test config")
	return cfg
}

// oracleStreamSettings are the stream settings of the driver-named table: its cursor, partition regex,
// excluded column and filter. It builds a new value on every call, so a suite can change its own copy.
func oracleStreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		CursorField:           "COL_CURSOR:COL_SMALLINT",
		IcebergPartitionRegex: "/{id, identity}",
		ParquetPartitionRegex: "/{id,null_id,}",
		ExcludedColumns:       []string{"EXCLUDEDCOLUMN"},
		FilterConfig: `{
                    "logical_operator": "And",
                    "conditions": [
                        {
                            "column": "COL_DOUBLE_PRECISION",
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

// oracleTables lists the tables of the oracle catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func oracleTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		oracleDefaultTableKey: {StreamSettings: oracleStreamSettings()},
	}
}

// oracleBaseConfig is oracleTestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func oracleBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, oracleTestConfig(t, opts...), oracleTables())
	cfg.TypeMapping = OracleTypeMapping
	return cfg
}

func TestOracleDiscover(t *testing.T) {
	oracleBaseConfig(t).TestDiscover(t)
}

// oracleSyncConfig adds to oracleBaseConfig what the sync suites verify: the expected rows setRows sets, and the
// destination types before and after the update sync.
func oracleSyncConfig(t *testing.T, setRows func(*testutils.TableSpec), opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := oracleBaseConfig(t, opts...)
	setRows(cfg.Tables[oracleDefaultTableKey])
	cfg.Tables[oracleDefaultTableKey].DestinationDataTypeSchema = OracleToDestinationSchema
	cfg.Tables[oracleDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedOracleToDestinationSchema
	return cfg
}

func TestOracleSync(t *testing.T) {
	t.Parallel()
	cfg := oracleSyncConfig(t, setOracleExpectedRows)
	cfg.TestSync(t, []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
	})
}

// TestOracleDecimalSync partitions and filters on a NUMBER(18,4) column. The filter cases use the decimal
// cursor so incremental reads the filtered insert row too; the 18 digit filter value is a string.
func TestOracleDecimalSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
		setRows   func(*testutils.TableSpec)
	}{
		{
			name:    "partition",
			setRows: setOracleExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[oracleDefaultTableKey].IcebergPartitionRegex = "/{col_decimal, identity}"
				cfg.Tables[oracleDefaultTableKey].ParquetPartitionRegex = "/{col_decimal,null_col_decimal,}"
			},
		},
		{
			// keeps only the filtered rows and the updated row the update phase asserts; each bound sits a
			// ten-thousandth from a kept value
			name:    "filter_inclusive",
			setRows: setOracleFilteredExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[oracleDefaultTableKey].CursorField = "COL_CURSOR_DECIMAL:COL_SMALLINT"
				cfg.Tables[oracleDefaultTableKey].FilterConfig = `{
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
			setRows: setOracleExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[oracleDefaultTableKey].CursorField = "COL_CURSOR_DECIMAL:COL_SMALLINT"
				cfg.Tables[oracleDefaultTableKey].FilterConfig = `{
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
			cfg := oracleSyncConfig(t, tc.setRows)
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

func TestOracle2PC(t *testing.T) {
	t.Parallel()
	cfg := oracleBaseConfig(t)
	setOracle2PCExpectedRows(cfg.Tables[oracleDefaultTableKey])
	cfg.Tables[oracleDefaultTableKey].DestinationDataTypeSchema = OracleToDestinationSchema
	cfg.Test2PCIntegration(t, []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.TwoPCIncrementalSteps(), KeepIcebergTables: true},
	})
}

// TestOracleCompatibility pins the backward-compatibility contract: the same scenarios run on a released
// baseline image and on this build after the initial load, and the destinations must match.
// See tests/testutils/compatibility.go.
func TestOracleCompatibility(t *testing.T) {
	t.Parallel()
	testHandler := &compatibility.TestHandler{
		NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
			cfg := oracleTestConfig(t, testutils.WithDriverVersion(version))
			cfg.Tables = map[string]*testutils.TableSpec{oracleDefaultTableKey: {StreamSettings: oracleStreamSettings()}}
			return cfg
		},
		DestinationSchema: OracleToDestinationSchema,
	}
	testHandler.RunBackwardCompatibility(t)
}

// TestOracleClearDestination runs clear-destination on three streams whose destination tables the suite writes
// itself, on Iceberg and on Parquet, and checks the destination and the state after it clears one stream and after it
// clears all three (integration.TestClearDestination). Oracle has no CDC and keeps its cursor per stream, so the state has stream entries only.
func TestOracleClearDestination(t *testing.T) {
	t.Parallel()
	conf := oracleTestConfig(t)
	tables := integration.ClearDestinationTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TestClearDestination(t, nil)
}
