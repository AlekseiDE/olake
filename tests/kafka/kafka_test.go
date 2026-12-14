package kafka

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/compatibility"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// kafkaDefaultTableKey is the key of the kafka suite's default table: its entry in cfg.Tables and the
// tableKey every ExecuteQuery call names. It is a table key, not the driver name, even though the
// value is the same.
const kafkaDefaultTableKey = "kafka"

type kafkaFormat struct {
	name string
	// newTestHandler runs inside the subtest, not beside it: every name a suite owns is derived from
	// t.Name(), so both formats built against the parent would answer to the same one.
	newTestHandler func(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler
	// newSyncTestHandler is newTestHandler with the expected rows the sync suite verifies.
	newSyncTestHandler func(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler
	// destinationSchema is the format's destination column types, which the compatibility suite
	// resolves its type-keyed rules against.
	destinationSchema map[string]string
}

var kafkaFormats = []kafkaFormat{
	{name: "JSON-Format", newTestHandler: kafkaJSONBaseConfig, newSyncTestHandler: kafkaJSONSyncConfig, destinationSchema: KafkaToDestinationJSONSchema},
	{name: "AVRO-Format", newTestHandler: kafkaAvroBaseConfig, newSyncTestHandler: kafkaAvroSyncConfig, destinationSchema: KafkaToDestinationAvroSchema},
}

// kafkaJSONTestConfig builds the config every kafka JSON suite shares: the source and the namespace.
func kafkaJSONTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.Kafka, "topics", ExecuteQueryJSON,
		append([]testutils.TestConfigOption{testutils.WithDataFormat("json")}, opts...)...)
	require.NoError(t, err, "failed to build the test config")
	cfg.SkipSchemaEvolution = true

	return cfg
}

// kafkaJSONStreamSettings are the stream settings of the driver-named topic: its partition regex,
// excluded column and filter. Kafka has no cursor. It builds a new value on every call.
func kafkaJSONStreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		PartitionRegex:  "/{int_value,identity}",
		ExcludedColumns: []string{"col_excluded"},
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{
					"column": "string_value",
					"operator": "!=",
					"value": ""
				},
				{
					"column": "float_value",
					"operator": "<",
					"value": 100.00
				}
			]
		}`,
	}
}

// kafkaJSONTables lists the tables of the Kafka JSON catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func kafkaJSONTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		kafkaDefaultTableKey: {StreamSettings: kafkaJSONStreamSettings()},
	}
}

// kafkaJSONBaseConfig is kafkaJSONTestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func kafkaJSONBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, kafkaJSONTestConfig(t, opts...), kafkaJSONTables())
	cfg.TypeMapping = KafkaTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedKafkaDefaultCDCColumnsSchema
	return cfg
}

// kafkaJSONSyncConfig adds to kafkaJSONBaseConfig what the sync and upsert suites verify: the rows
// before and after the update, and their destination types.
func kafkaJSONSyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := kafkaJSONBaseConfig(t, opts...)
	cfg.Tables[kafkaDefaultTableKey].ExpectedData = ExpectedKafkaJSONData
	cfg.Tables[kafkaDefaultTableKey].DestinationDataTypeSchema = KafkaToDestinationJSONSchema
	cfg.Tables[kafkaDefaultTableKey].ExpectedUpdatedData = ExpectedKafkaUpdatedJSONData
	cfg.Tables[kafkaDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedKafkaToDestinationJSONSchema
	return cfg
}

// kafkaAvroTestConfig builds the config every kafka Avro suite shares: the source and the namespace.
func kafkaAvroTestConfig(t *testing.T, opts ...testutils.TestConfigOption) *testutils.TestConfig {
	cfg, err := testutils.NewTestConfig(t, constants.Kafka, "topics", ExecuteQueryAvro,
		append([]testutils.TestConfigOption{testutils.WithDataFormat("avro")}, opts...)...)
	require.NoError(t, err, "failed to build the test config")
	cfg.SkipSchemaEvolution = true

	return cfg
}

// kafkaAvroStreamSettings are the stream settings of the driver-named topic: its partition regex,
// excluded column and filter. Kafka has no cursor. It builds a new value on every call.
func kafkaAvroStreamSettings() testutils.StreamSettings {
	return testutils.StreamSettings{
		PartitionRegex:  "/{int64_value,identity}",
		ExcludedColumns: []string{"col_excluded"},
		FilterConfig: `{
			"logical_operator": "And",
			"conditions": [
				{
					"column": "string_value",
					"operator": "!=",
					"value": ""
				},
				{
					"column": "float64_value",
					"operator": "<",
					"value": 100.00
				}
			]
		}`,
	}
}

// kafkaAvroTables lists the tables of the Kafka Avro catalog templates. Each entry is one table; add a
// table by adding an entry here, keyed by its table key. It builds a new map on every call, because a suite assigns into
// the handler's tables and parallel suites must not share them.
func kafkaAvroTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		kafkaDefaultTableKey: {StreamSettings: kafkaAvroStreamSettings()},
	}
}

// kafkaAvroBaseConfig is kafkaAvroTestConfig with its tables, which hold only their stream settings; a suite
// that verifies rows sets their expected data.
func kafkaAvroBaseConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := integration.NewHandler(t, kafkaAvroTestConfig(t, opts...), kafkaAvroTables())
	cfg.TypeMapping = KafkaTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedKafkaDefaultCDCColumnsSchema
	return cfg
}

// kafkaAvroSyncConfig adds to kafkaAvroBaseConfig what the sync and upsert suites verify: the rows
// before and after the update, and their destination types.
func kafkaAvroSyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := kafkaAvroBaseConfig(t, opts...)
	cfg.Tables[kafkaDefaultTableKey].ExpectedData = ExpectedKafkaAvroData
	cfg.Tables[kafkaDefaultTableKey].DestinationDataTypeSchema = KafkaToDestinationAvroSchema
	cfg.Tables[kafkaDefaultTableKey].ExpectedUpdatedData = ExpectedKafkaUpdatedAvroData
	cfg.Tables[kafkaDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedKafkaToDestinationAvroSchema
	return cfg
}

func TestKafkaDiscover(t *testing.T) {
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			format.newTestHandler(t).TestDiscover(t)
		})
	}
}

func TestKafkaSync(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			format.newSyncTestHandler(t).TestSync(t)
		})
	}
}

func TestKafka2PC(t *testing.T) {
	t.Parallel()
	cfg := kafkaJSONBaseConfig(t)
	cfg.Tables[kafkaDefaultTableKey].ExpectedData = ExpectedKafkaJSONData
	cfg.Tables[kafkaDefaultTableKey].DestinationDataTypeSchema = KafkaToDestinationJSONSchema
	cfg.Test2PCIntegration(t)
}

func TestKafkaRebalance(t *testing.T) {
	t.Parallel()
	testRebalance(t, kafkaJSONBaseConfig(t))
}

// TestKafkaCompatibility runs every source format. Each format owns its broker, its testdata
// directory and its topic name, so the two formats' runs share one destination namespace without colliding.
func TestKafkaCompatibility(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			testHandler := &compatibility.TestHandler{
				NewConfig: func(t *testing.T, version string) *testutils.TestConfig {
					return format.newTestHandler(t, testutils.WithDriverVersion(version)).TestConfig
				},
				DestinationSchema: format.destinationSchema,
				CDCColumnsSchema:  ExpectedKafkaDefaultCDCColumnsSchema,
			}
			testHandler.RunBackwardCompatibility(t)
		})
	}
}

func TestKafkaUpsert(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name          string
		json          bool
		dedup         []string
		add           string
		update        string
		skipTombstone bool
	}{
		{"kafka_key_json", true, []string{"_kafka_key"}, "", "", false},
		{"kafka_key_avro", false, []string{"_kafka_key"}, "", "", false},
		{"record_key_field", true, []string{"key"}, "", "", true},
		{"single_body_column", true, []string{"customer_id"}, "upsert_column_add", "upsert_column_update", true},
		{"composite_body_columns", true, []string{"customer_id", "order_id"}, "upsert_column_add", "upsert_column_update", true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			newTestHandler := kafkaAvroSyncConfig
			if tc.json {
				newTestHandler = kafkaJSONSyncConfig
			}
			cfg := newTestHandler(t)
			// The upsert operations write the same messages to every topic and carry no per-table
			// values, so upsert runs on the first table only; the Sync tests cover several tables.
			cfg.Tables = map[string]*testutils.TableSpec{kafkaDefaultTableKey: cfg.Tables[kafkaDefaultTableKey]}
			cfg.DedupKeys = tc.dedup
			cfg.UpsertAddOp = tc.add
			cfg.UpsertUpdateOp = tc.update
			cfg.SkipTombstone = tc.skipTombstone
			cfg.TestSync(t)
		})
	}

	icebergTestCases := []struct {
		name       string
		seed       string
		dedup      []string
		expectFail bool
		wantErr    string
		syncs      []integration.Upsert
	}{
		{
			name:  "update_dropped_by_filter",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: map[string]map[string]interface{}{kafkaDefaultTableKey: ExpectedKafkaJSONData},
				},
				{
					Name:      "update-out-of-filter",
					Operation: "upsert_update_out_of_filter",
					UseState:  true,
					OpSymbol:  "c",
					Expected:  map[string]map[string]interface{}{kafkaDefaultTableKey: ExpectedKafkaJSONData},
				},
			},
		},
		{
			name:  "update_changes_partition",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: map[string]map[string]interface{}{kafkaDefaultTableKey: ExpectedKafkaJSONData},
				},
				{
					Name:      "update-repartition",
					Operation: "upsert_update_repartition",
					UseState:  true,
					OpSymbol:  "u",
					Expected:  map[string]map[string]interface{}{kafkaDefaultTableKey: ExpectedKafkaRepartitionJSONData},
				},
			},
		},
		{
			name:  "same_key_same_partition",
			seed:  "upsert_same_key_batch",
			dedup: []string{"_kafka_key"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "u",
					Expected: map[string]map[string]interface{}{kafkaDefaultTableKey: ExpectedKafkaUpdatedJSONData},
				},
			},
		},
		{
			name:  "same_key_cross_partition",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: map[string]map[string]interface{}{kafkaDefaultTableKey: ExpectedKafkaJSONData},
				},
				{
					Name:      "update-other-partition",
					Operation: "upsert_update_partition_1",
					UseState:  true,
					OpSymbol:  "u",
					Expected:  map[string]map[string]interface{}{kafkaDefaultTableKey: ExpectedKafkaUpdatedJSONData},
				},
			},
		},
		{
			name:       "dedup_field_absent",
			seed:       "upsert_add",
			dedup:      []string{"customer_id"},
			expectFail: true,
			wantErr:    "encountered null values for the dedup keys",
		},
		{
			name:  "dedup_value_empty",
			seed:  "upsert_empty",
			dedup: []string{"customer_id"},
			syncs: []integration.Upsert{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: map[string]map[string]interface{}{kafkaDefaultTableKey: ExpectedKafkaJSONData},
				},
			},
		},
		{
			name:       "dedup_value_null",
			seed:       "upsert_null",
			dedup:      []string{"customer_id"},
			expectFail: true,
			wantErr:    "encountered null values for the dedup keys",
		},
	}
	for _, tc := range icebergTestCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := kafkaJSONSyncConfig(t)
			cfg.DedupKeys = tc.dedup
			if tc.expectFail {
				cfg.RunUpsertIcebergExpectFail(t, tc.seed, tc.wantErr)
				return
			}
			cfg.RunUpsertIceberg(t, tc.seed, tc.syncs)
		})
	}
}
