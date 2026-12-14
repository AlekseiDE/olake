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
		CursorField:     "id_cursor:col_int",
		PartitionRegex:  "/{id,identity}",
		ExcludedColumns: []string{"excludedColumn"},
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

// mssqlSyncConfig adds to mssqlBaseConfig what the sync suites verify: the rows before and after the
// update sync, and their destination types.
func mssqlSyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := mssqlBaseConfig(t, opts...)
	cfg.Tables[mssqlDefaultTableKey].ExpectedData = ExpectedMSSQLData
	cfg.Tables[mssqlDefaultTableKey].DestinationDataTypeSchema = MSSQLToDestinationSchema
	cfg.Tables[mssqlDefaultTableKey].ExpectedUpdatedData = ExpectedUpdatedMSSQLData
	cfg.Tables[mssqlDefaultTableKey].UpdatedDestinationDataTypeSchema = MSSQLToDestinationSchema
	return cfg
}

func TestMSSQLSync(t *testing.T) {
	t.Parallel()
	mssqlSyncConfig(t).TestSync(t)
}

// TestMSSQLDecimalSync partitions and filters on DECIMAL(18,2) and MONEY columns. The filter cases use the
// decimal cursor; the 19 digit MONEY filter value is a string.
func TestMSSQLDecimalSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
	}{
		{
			name: "partition",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mssqlDefaultTableKey].PartitionRegex = "/{col_decimal,identity}"
			},
		},
		{
			// keeps only the filtered rows and the updated row the update phase asserts; the bound sits a
			// ten-thousandth below the filtered value
			name: "filter_inclusive",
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
				cfg.Tables[mssqlDefaultTableKey].ExpectedData = ExpectedFilteredMSSQLData()
			},
		},
		{
			// drops the filtered rows; the updated row drops out too if its 19 digit MONEY filter value rounds
			// through a double
			name: "filter_exclusive",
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
			cfg := mssqlSyncConfig(t)
			tc.configure(cfg)
			cfg.TestCommonSync(t)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}

func TestMSSQL2PC(t *testing.T) {
	t.Parallel()
	cfg := mssqlBaseConfig(t)
	cfg.Tables[mssqlDefaultTableKey].ExpectedData = ExpectedMSSQLData
	cfg.Tables[mssqlDefaultTableKey].DestinationDataTypeSchema = MSSQLToDestinationSchema
	cfg.Test2PCIntegration(t)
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
