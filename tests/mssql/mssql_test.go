package mssql

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// mssqlDefaultTableKey is the key of the mssql suite's default table: its entry in cfg.Tables and the
// tableKey every ExecuteQuery call names. It is a table key, not the driver name, even though the
// value is the same.
const mssqlDefaultTableKey = "mssql"

// mssqlTestConfig builds the config every mssql suite shares: the source, the namespace and the stream settings.
func mssqlTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.MSSQL, "dbo", ExecuteQuery, opts...)
	require.NoError(t, err, "failed to build the test config")
	cfg.SkipSchemaEvolution = true

	return cfg
}

// mssqlStreamSettings are the stream settings of the driver-named table: its cursor, partition regex,
// excluded column and filter. It builds a new value on every call, so a suite can change its own copy.
func mssqlStreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		CursorField:           "id_cursor:col_int",
		IcebergPartitionRegex: "/{id,identity}",
		ParquetPartitionRegex: "/{id,null_id,}",
		ExcludedColumns:       []string{"excludedColumn"},
		FilterConfig: `{
                    "logical_operator": "And",
                    "conditions": [
                        {
                            "column": "col_decimal",
                            "operator": "<",
                            "value": 239834.89
                        },
                        {
                            "column": "created_at",
                            "operator": ">=",
                            "value": "2022-07-01T15:30:00.000+00:00"
                        }
                    ]
                }`,
	}
}

// mssqlTables lists the tables of the mssql catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func mssqlTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		mssqlDefaultTableKey: {StreamSettings: mssqlStreamSettings()},
	}
}

// mssqlBaseConfig is mssqlTestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func mssqlBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, mssqlTestConfig(t, opts...), mssqlTables())
	cfg.TypeMapping = MSSQLTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedMSSQLDefaultCDCColumnsSchema
	return cfg
}

func TestMSSQLDiscover(t *testing.T) {
	mssqlBaseConfig(t).TestDiscover(t)
}

// mssqlSyncConfig adds to mssqlBaseConfig what the sync suites verify: the expected rows setRows sets, and the
// destination types before and after the update sync.
func mssqlSyncConfig(t *testing.T, setRows func(*testutils.TableSpec), opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := mssqlBaseConfig(t, opts...)
	setRows(cfg.Tables[mssqlDefaultTableKey])
	cfg.Tables[mssqlDefaultTableKey].DestinationDataTypeSchema = MSSQLToDestinationSchema
	cfg.Tables[mssqlDefaultTableKey].UpdatedDestinationDataTypeSchema = MSSQLToDestinationSchema
	return cfg
}

func TestMSSQLSync(t *testing.T) {
	t.Parallel()
	cfg := mssqlSyncConfig(t, setMSSQLExpectedRows)
	cfg.TestSync(t, []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cfg.CDCSteps(), Parquet: cfg.CDCSteps()},
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
	})
}

// TestMSSQLDecimalSync partitions and filters on DECIMAL(18,2) and MONEY columns. The filter cases use the
// decimal cursor; the 19 digit MONEY filter value is a string.
func TestMSSQLDecimalSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
		setRows   func(*testutils.TableSpec)
	}{
		{
			name:    "partition",
			setRows: setMSSQLExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mssqlDefaultTableKey].IcebergPartitionRegex = "/{col_decimal,identity}"
				cfg.Tables[mssqlDefaultTableKey].ParquetPartitionRegex = "/{col_decimal,null_col_decimal,}"
			},
		},
		{
			// keeps only the filtered rows and the updated row the update phase asserts; the bound sits a
			// ten-thousandth below the filtered value
			name:    "filter_inclusive",
			setRows: setMSSQLFilteredExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mssqlDefaultTableKey].CursorField = "col_cursor_decimal:id_cursor"
				cfg.Tables[mssqlDefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "col_decimal",
                            "operator": ">",
                            "value": 239835.8899
                        },
                        {
                            "column": "col_decimal",
                            "operator": "=",
                            "value": 543.25
                        }
                    ]
                }`
			},
		},
		{
			// drops the filtered rows; the updated row drops out too if its 19 digit MONEY filter value rounds
			// through a double
			name:    "filter_exclusive",
			setRows: setMSSQLExpectedRows,
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mssqlDefaultTableKey].CursorField = "col_cursor_decimal:id_cursor"
				cfg.Tables[mssqlDefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "col_decimal",
                            "operator": "=",
                            "value": "123.50"
                        },
                        {
                            "column": "col_money",
                            "operator": "=",
                            "value": "922337203685477.5807"
                        }
                    ]
                }`
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := mssqlSyncConfig(t, tc.setRows)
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

func TestMSSQL2PC(t *testing.T) {
	t.Parallel()
	cfg := mssqlBaseConfig(t)
	setMSSQL2PCExpectedRows(cfg.Tables[mssqlDefaultTableKey])
	cfg.Tables[mssqlDefaultTableKey].DestinationDataTypeSchema = MSSQLToDestinationSchema
	cfg.Test2PCIntegration(t, []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cfg.TwoPCCDCSteps()},
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.TwoPCIncrementalSteps(), KeepIcebergTables: true},
	})
}

// TestMSSQLCompatibility pins the backward-compatibility contract: the same scenarios run on a released
// baseline image and on this build after the initial load, and the destinations must match.
// See tests/testutils/compatibility.go.
func TestMSSQLCompatibility(t *testing.T) {
	t.Parallel()

	testHandler := &compatibility.TestHandler{
		NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
			cfg := mssqlTestConfig(t, testutils.WithDriverVersion(version))
			cfg.Tables = map[string]*testutils.TableSpec{mssqlDefaultTableKey: {StreamSettings: mssqlStreamSettings()}}
			return cfg
		},
		DestinationSchema: MSSQLToDestinationSchema,
		CDCColumnsSchema:  ExpectedMSSQLDefaultCDCColumnsSchema,
	}

	testHandler.RunBackwardCompatibility(t)
}

// TestMSSQLClearDestination runs clear-destination on three streams whose destination tables the suite writes
// itself, on Iceberg and on Parquet, and checks the destination and the state after it clears one stream and after it
// clears all three (integration.TestClearDestination). MSSQL keeps its CDC position per stream, so the state has stream entries only.
func TestMSSQLClearDestination(t *testing.T) {
	t.Parallel()
	conf := mssqlTestConfig(t)
	tables := integration.ClearDestinationTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TestClearDestination(t, nil)
}
