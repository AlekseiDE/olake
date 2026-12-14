package mysql

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/performance"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// mysqlDefaultTableKey is the key of the mysql suite's default table: its entry in cfg.Tables and the
// tableKey every ExecuteQuery call names. It is a table key, not the driver name, even though the
// value is the same.
const mysqlDefaultTableKey = "mysql"

// mysqlTestConfig builds the config every mysql suite shares: the source, the namespace and the stream settings.
func mysqlTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.MySQL, "olake_mysql_test", ExecuteQuery, opts...)
	require.NoError(t, err, "failed to build the test config")
	return cfg
}

// mysqlStreamSettings are the stream settings of the driver-named table: its cursor, partition regex,
// excluded column and filter. It builds a new value on every call, so a suite can change its own copy.
func mysqlStreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		CursorField:     "id_cursor:id_smallint",
		PartitionRegex:  "/{id,identity}",
		ExcludedColumns: []string{"excludedColumn"},
		FilterConfig: `{
                    "logical_operator": "And",
                    "conditions": [
                        {
                            "column": "price_double",
                            "operator": "<",
                            "value": 239834.89
                        },
                        {
                            "column": "created_timestamp",
                            "operator": ">=",
                            "value": "2022-07-01T15:30:00.000+00:00"
                        }
                    ]
                }`,
	}
}

// mysqlTables lists the tables of the mysql catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func mysqlTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		mysqlDefaultTableKey: {StreamSettings: mysqlStreamSettings()},
	}
}

// mysqlBaseConfig is mysqlTestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func mysqlBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, mysqlTestConfig(t, opts...), mysqlTables())
	cfg.TypeMapping = MySQLTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedMySQLDefaultCDCColumnsSchema
	return cfg
}

func TestMySQLDiscover(t *testing.T) {
	mysqlBaseConfig(t).TestDiscover(t)
}

// mysqlSyncConfig adds to mysqlBaseConfig what the sync suites verify: the rows before and after the
// update sync, and their destination types.
func mysqlSyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := mysqlBaseConfig(t, opts...)
	cfg.Tables[mysqlDefaultTableKey].ExpectedData = ExpectedMySQLData
	cfg.Tables[mysqlDefaultTableKey].DestinationDataTypeSchema = MySQLToDestinationSchema
	cfg.Tables[mysqlDefaultTableKey].CursorField = "id_cursor_binary:id_smallint"
	cfg.Tables[mysqlDefaultTableKey].ExpectedUpdatedData = ExpectedUpdatedData()
	cfg.Tables[mysqlDefaultTableKey].UpdatedDestinationDataTypeSchema = EvolvedMySQLToDestinationSchema
	return cfg
}

func TestMySQLSync(t *testing.T) {
	t.Parallel()
	mysqlSyncConfig(t).TestSync(t)
}

// TestMySQLBinarySync keys, partitions and filters on binary columns. The filter cases use the binary cursor so
// incremental reads the filtered insert row too; their filter values are hex.
func TestMySQLBinarySync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
	}{
		{
			// a binary primary key and partition column
			name: "partition",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mysqlDefaultTableKey].PrimaryKey = "id_cursor_binary"
				cfg.Tables[mysqlDefaultTableKey].PartitionRegex = "/{data_fixed_binary,identity}"
				cfg.Tables[mysqlDefaultTableKey].ExpectedUpdatedData["_olake_id"] = binaryCursorOlakeID(1)
			},
		},
		{
			// keeps only the filtered rows (X'00' padded to BINARY(16)) and the updated row the update phase
			// asserts, whose X'FFFE' is not valid UTF-8
			name: "filter_inclusive",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mysqlDefaultTableKey].CursorField = "id_cursor_binary:id_smallint"
				cfg.Tables[mysqlDefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "data_fixed_binary",
                            "operator": "=",
                            "value": "00000000000000000000000000000000"
                        },
                        {
                            "column": "data_fixed_binary",
                            "operator": "=",
                            "value": "fffe0000000000000000000000000000"
                        }
                    ]
                }`
				cfg.Tables[mysqlDefaultTableKey].ExpectedData = ExpectedFilteredData
			},
		},
		{
			// drops the filtered rows; they come through if "!=" breaks or the unpadded X'00' matches
			name: "filter_exclusive",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mysqlDefaultTableKey].CursorField = "id_cursor_binary:id_smallint"
				cfg.Tables[mysqlDefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "data_varbinary",
                            "operator": "!=",
                            "value": "01"
                        },
                        {
                            "column": "data_fixed_binary",
                            "operator": "=",
                            "value": "00"
                        }
                    ]
                }`
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := mysqlBaseConfig(t)
			cfg.Tables[mysqlDefaultTableKey].ExpectedData = ExpectedMySQLData
			cfg.Tables[mysqlDefaultTableKey].DestinationDataTypeSchema = MySQLToDestinationSchema
			cfg.Tables[mysqlDefaultTableKey].ExpectedUpdatedData = ExpectedUpdatedData()
			cfg.Tables[mysqlDefaultTableKey].UpdatedDestinationDataTypeSchema = EvolvedMySQLToDestinationSchema
			tc.configure(cfg)
			cfg.TestCommonSync(t)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}

// TestMySQLDecimalSync partitions and filters on a DECIMAL(18,4) column that evolve-schema widens to DECIMAL(20,4).
// The filter cases use the decimal cursor so incremental reads the filtered insert row too; the 18 digit filter value is a string.
func TestMySQLDecimalSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
	}{
		{
			name: "partition",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mysqlDefaultTableKey].PartitionRegex = "/{price_decimal,identity}"
			},
		},
		{
			// keeps only the filtered rows (998 and 999) and the updated row the update phase asserts; each
			// bound sits a ten-thousandth from a kept value
			name: "filter_inclusive",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mysqlDefaultTableKey].CursorField = "id_cursor_decimal:id_smallint"
				cfg.Tables[mysqlDefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "price_decimal",
                            "operator": "<",
                            "value": 50.1231
                        },
                        {
                            "column": "price_decimal",
                            "operator": ">",
                            "value": 543.2099
                        }
                    ]
                }`
				cfg.Tables[mysqlDefaultTableKey].ExpectedData = ExpectedFilteredData
			},
		},
		{
			// drops the filtered rows; the 18 digit updated row drops out too if its filter value rounds
			// through a double
			name: "filter_exclusive",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[mysqlDefaultTableKey].CursorField = "id_cursor_decimal:id_smallint"
				cfg.Tables[mysqlDefaultTableKey].FilterConfig = `{
                    "logical_operator": "Or",
                    "conditions": [
                        {
                            "column": "price_decimal",
                            "operator": "=",
                            "value": "123.4500"
                        },
                        {
                            "column": "price_decimal",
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
			cfg := mysqlBaseConfig(t)
			cfg.Tables[mysqlDefaultTableKey].ExpectedData = ExpectedMySQLData
			cfg.Tables[mysqlDefaultTableKey].DestinationDataTypeSchema = MySQLToDestinationSchema
			cfg.Tables[mysqlDefaultTableKey].ExpectedUpdatedData = ExpectedUpdatedData()
			cfg.Tables[mysqlDefaultTableKey].UpdatedDestinationDataTypeSchema = EvolvedMySQLToDestinationSchema
			tc.configure(cfg)
			cfg.TestCommonSync(t)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}

func TestMySQL2PC(t *testing.T) {
	t.Parallel()
	cfg := mysqlBaseConfig(t)
	cfg.Tables[mysqlDefaultTableKey].ExpectedData = ExpectedMySQLData
	cfg.Tables[mysqlDefaultTableKey].DestinationDataTypeSchema = MySQLToDestinationSchema
	cfg.Test2PCIntegration(t)
}

// TestMySQL2PCMultiTable runs one CDC sync over several tables, so every run ends in several
// commits closed concurrently: all tables changing, max_threads 1 and above the table count, some
// tables changing, one commit failing, the recovery after it, and a crash between the commits.
func TestMySQL2PCMultiTable(t *testing.T) {
	t.Parallel()
	cfg := mysqlBaseConfig(t)
	cfg.MultiTableSource = multiTableSource
	cfg.TestMultiTableCDC(t)
}

func TestMySQLIcebergDV(t *testing.T) {
	t.Parallel()
	mysqlBaseConfig(t).TestIcebergDV(t)
}

func TestMySQLDDL(t *testing.T) {
	t.Parallel()
	mysqlBaseConfig(t).TestDDL(t)
}

func TestMySQLPerformance(t *testing.T) {
	cfg, err := testutils.NewTestConfig(t, constants.MySQL, "benchmark", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	// the default table, so the config lists its tables like every other suite
	cfg.Tables = map[string]*testutils.TableSpec{mysqlDefaultTableKey: {}}

	perf := &performance.TestHandler{
		TestConfig:      cfg,
		BackfillStreams: performance.GetBackfillStreamsFromCDC(performanceCDCStreams),
		CDCStreams:      performanceCDCStreams,
	}

	perf.TestPerformance(t)
}

// TestMySQLCompatibility pins the backward-compatibility contract for the driver that owns three of the
// six version gates -- the binlog timestamp location (v2), the timezone offset (v3) and the
// UNSIGNED widening (v4), see constants/state_version.go.
func TestMySQLCompatibility(t *testing.T) {
	t.Parallel()
	testHandler := &compatibility.TestHandler{
		DestinationSchema: MySQLToDestinationSchema,
		CDCColumnsSchema:  ExpectedMySQLDefaultCDCColumnsSchema,
		ColumnTypes:       seedColumnTypes(),
	}
	testHandler.NewConfig = func(t *testing.T, version string) *testutils.TestConfig {
		cfg := mysqlTestConfig(t, testutils.WithDriverVersion(version))
		cfg.Tables = map[string]*testutils.TableSpec{mysqlDefaultTableKey: {StreamSettings: mysqlStreamSettings()}}
		return cfg
	}
	testHandler.RunBackwardCompatibility(t)
}
