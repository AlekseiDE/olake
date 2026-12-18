package s3

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// s3DefaultTableKey is the key of the s3 suite's default table: its entry in cfg.Tables and the
// tableKey every ExecuteQuery call names. It is a table key, not the driver name, even though the
// value is the same.
const s3DefaultTableKey = "s3"

// s3TestConfig builds the config every s3 suite shares for one source format variant. Each variant
// owns a testdata/<DataFormat>/ directory, which is what DataFormat selects.
func s3TestConfig(t *testing.T, variant S3TestVariant, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	config, err := testutils.NewTestConfig(t, constants.S3, "s3", nil,
		append([]testutils.TestConfigOption{testutils.WithDataFormat(variant.DataFormat)}, opts...)...)
	require.NoError(t, err, "failed to build the test config")
	config.SetExecuteQuery(ExecuteQueryFactory(variant))
	return config
}

// s3StreamSettings are the stream settings of one variant's driver-named table: its cursor,
// partition regex, excluded column and the variant's filter. It builds a new value on every call.
func s3StreamSettings(variant S3TestVariant) testutils.StreamSettings {
	return testutils.StreamSettings{
		CursorField:           S3CursorField,
		IcebergPartitionRegex: S3IcebergPartitionRegex,
		ParquetPartitionRegex: S3ParquetPartitionRegex,
		ExcludedColumns:       []string{excludedColumn},
		FilterConfig:          variant.FilterConfig,
	}
}

// s3Tables lists the tables of the s3 catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func s3Tables(variant S3TestVariant) map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		s3DefaultTableKey: {StreamSettings: s3StreamSettings(variant)},
	}
}

// s3BaseConfig is s3TestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func s3BaseConfig(t *testing.T, variant S3TestVariant, opts ...testutils.TestConfigOption) *integration.TestHandler {
	config := s3TestConfig(t, variant, opts...)
	cfg := integration.NewHandler(t, config, s3Tables(variant))
	cfg.TypeMapping = S3TypeMapping
	return cfg
}

func TestS3Discover(t *testing.T) {
	for _, variant := range S3TestVariants {
		t.Run(variant.Name, func(t *testing.T) {
			s3BaseConfig(t, variant).TestDiscover(t)
		})
	}
}

// s3SyncConfig adds to s3BaseConfig what the sync suites verify: the rows before and after the
// update sync, and their destination types.
func s3SyncConfig(t *testing.T, variant S3TestVariant, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := s3BaseConfig(t, variant, opts...)
	variant.setExpectedRows(cfg.Tables[s3DefaultTableKey])
	cfg.Tables[s3DefaultTableKey].DestinationDataTypeSchema = variant.DestinationSchema
	// The "evolve-schema" operation ships a file carrying a column discover has not
	// seen (see S3TestVariant.BuildEvolvedFile), so the update sync must land it in
	// the destination as a string column.
	cfg.Tables[s3DefaultTableKey].UpdatedDestinationDataTypeSchema = variant.UpdatedDestinationSchema
	return cfg
}

func TestS3Sync(t *testing.T) {
	t.Parallel()
	for _, variant := range S3TestVariants {
		t.Run(variant.Name, func(t *testing.T) {
			t.Parallel()
			cfg := s3SyncConfig(t, variant)
			cfg.TestSync(t, []integration.SyncRun{
				{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
			})
		})
	}
}

// TestS3DecimalSync partitions and filters on the parquet DECIMAL(18,4) column. S3 seeds no filtered rows, so
// the filters keep every row and fail when a decimal comparison is inexact.
func TestS3DecimalSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		configure func(cfg *integration.TestHandler)
	}{
		{
			name: "partition",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[s3DefaultTableKey].IcebergPartitionRegex = "/{dec64_col, identity}"
				cfg.Tables[s3DefaultTableKey].ParquetPartitionRegex = "/{dec64_col,null_dec64_col,}"
			},
		},
		{
			// each bound is a row's exact value, so the rows drop out if >= or <= compares inexactly
			name: "filter_inclusive",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[s3DefaultTableKey].FilterConfig = `{
	"logical_operator": "Or",
	"conditions": [
		{
			"column": "dec64_col",
			"operator": ">=",
			"value": 123.4567
		},
		{
			"column": "dec64_col",
			"operator": "<=",
			"value": -765.4321
		}
	]
}`
			},
		},
		{
			// each excluded value is a ten-thousandth off a row's, so the rows drop out if != rounds
			name: "filter_exclusive",
			configure: func(cfg *integration.TestHandler) {
				cfg.Tables[s3DefaultTableKey].FilterConfig = `{
	"logical_operator": "And",
	"conditions": [
		{
			"column": "dec64_col",
			"operator": "!=",
			"value": 123.4568
		},
		{
			"column": "dec64_col",
			"operator": "!=",
			"value": -765.4322
		}
	]
}`
			},
		},
	}
	for _, variant := range S3TestVariants {
		if variant.DataFormat != "parquet" {
			continue
		}
		for _, tc := range testCases {
			t.Run(variant.Name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				cfg := s3SyncConfig(t, variant)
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
}

// TestS3Compatibility runs every source format. Each variant owns its testdata directory, source prefix
// and stream name, so the three share one destination namespace without colliding.
func TestS3Compatibility(t *testing.T) {
	t.Parallel()
	for _, variant := range S3TestVariants {
		t.Run(variant.Name, func(t *testing.T) {
			t.Parallel()
			testHandler := &compatibility.TestHandler{
				DestinationSchema: variant.DestinationSchema,
			}
			testHandler.NewConfig = func(t *testing.T, version string) *testutils.TestConfig {
				cfg := s3TestConfig(t, variant, testutils.WithDriverVersion(version))
				cfg.Tables = map[string]*testutils.TableSpec{s3DefaultTableKey: {StreamSettings: s3StreamSettings(variant)}}
				return cfg
			}
			testHandler.RunBackwardCompatibility(t)
		})
	}
}

// TestS3ClearDestination runs clear-destination, for each source format variant, on three streams whose destination
// tables the suite writes itself, on Iceberg and on Parquet, and checks the destination and the state after it clears
// one stream and after it clears all three (integration.TestClearDestination). S3 has no CDC and keeps its cursor per
// stream, so the state has stream entries only.
func TestS3ClearDestination(t *testing.T) {
	t.Parallel()
	for _, variant := range S3TestVariants {
		t.Run(variant.Name, func(t *testing.T) {
			t.Parallel()
			conf := s3TestConfig(t, variant)
			tables := integration.ClearDestinationTables()
			cfg := integration.NewHandler(t, conf, tables)
			cfg.TestClearDestination(t, nil)
		})
	}
}
