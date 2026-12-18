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
		IcebergPartitionRegex: "/{int_value,identity}",
		ParquetPartitionRegex: "/{int_value,null_int_value,}",
		ExcludedColumns:       []string{"col_excluded"},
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

// kafkaJSONSyncConfig adds to kafkaJSONBaseConfig what the JSON sync suites verify: the rows before and after the
// update, and their destination types.
func kafkaJSONSyncConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := kafkaJSONBaseConfig(t, opts...)
	setKafkaJSONExpectedRows(cfg.Tables[kafkaDefaultTableKey])
	cfg.Tables[kafkaDefaultTableKey].DestinationDataTypeSchema = KafkaToDestinationJSONSchema
	cfg.Tables[kafkaDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedKafkaToDestinationJSONSchema
	return cfg
}

// kafkaJSONUpsertConfig adds to kafkaJSONBaseConfig what the JSON upsert suites verify. An upsert run seeds one
// message ("upsert_add" or "upsert_column_add") and keeps one row per Kafka key, so each verify reads one row: the
// rows are keyed by kafkaSingleRowKey, not by the partitions and offsets the sync suites' "add" writes.
func kafkaJSONUpsertConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := kafkaJSONBaseConfig(t, opts...)
	setKafkaSingleRowKey(cfg.Tables[kafkaDefaultTableKey], map[testutils.Operation]map[string]interface{}{
		"upsert_add":           ExpectedKafkaJSONData,
		"upsert_update":        ExpectedKafkaUpdatedJSONData,
		"upsert_column_add":    ExpectedKafkaJSONData,
		"upsert_column_update": ExpectedKafkaUpdatedJSONData,
	})
	cfg.Tables[kafkaDefaultTableKey].DestinationDataTypeSchema = KafkaToDestinationJSONSchema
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
		IcebergPartitionRegex: "/{int64_value,identity}",
		ParquetPartitionRegex: "/{int64_value,null_int64_value,}",
		ExcludedColumns:       []string{"col_excluded"},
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
	setKafkaSingleRowKey(cfg.Tables[kafkaDefaultTableKey], map[testutils.Operation]map[string]interface{}{
		"add":    ExpectedKafkaAvroData,
		"update": ExpectedKafkaUpdatedAvroData,
	})
	cfg.Tables[kafkaDefaultTableKey].DestinationDataTypeSchema = KafkaToDestinationAvroSchema
	cfg.Tables[kafkaDefaultTableKey].UpdatedDestinationDataTypeSchema = UpdatedKafkaToDestinationAvroSchema
	return cfg
}

// kafkaAvroUpsertConfig adds to kafkaAvroBaseConfig what the Avro upsert suite verifies: one row after each upsert
// operation, as upsert keeps one row per Kafka key.
func kafkaAvroUpsertConfig(t *testing.T, opts ...testutils.TestConfigOption) *integration.TestHandler {
	cfg := kafkaAvroBaseConfig(t, opts...)
	setKafkaSingleRowKey(cfg.Tables[kafkaDefaultTableKey], map[testutils.Operation]map[string]interface{}{
		"upsert_add":    ExpectedKafkaAvroData,
		"upsert_update": ExpectedKafkaUpdatedAvroData,
	})
	cfg.Tables[kafkaDefaultTableKey].DestinationDataTypeSchema = KafkaToDestinationAvroSchema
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
			cfg := format.newSyncTestHandler(t)
			cfg.TestSync(t, []integration.SyncRun{
				{Mode: "strict_cdc", SeedOp: "add", Iceberg: cfg.KafkaCDCSteps(), Parquet: cfg.KafkaCDCSteps()},
			})
		})
	}
}

func TestKafka2PC(t *testing.T) {
	t.Parallel()
	cfg := kafkaJSONBaseConfig(t)
	setKafka2PCExpectedRows(cfg.Tables[kafkaDefaultTableKey])
	cfg.Tables[kafkaDefaultTableKey].DestinationDataTypeSchema = KafkaToDestinationJSONSchema
	cfg.Test2PCIntegration(t, []integration.SyncRun{
		{Mode: "strict_cdc", SeedOp: "add", Iceberg: cfg.KafkaTwoPCSteps()},
	})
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
		{"kafka_key_json", true, []string{"_kafka_key"}, "upsert_add", "upsert_update", false},
		{"kafka_key_avro", false, []string{"_kafka_key"}, "upsert_add", "upsert_update", false},
		{"record_key_field", true, []string{"key"}, "upsert_add", "upsert_update", true},
		{"single_body_column", true, []string{"customer_id"}, "upsert_column_add", "upsert_column_update", true},
		{"composite_body_columns", true, []string{"customer_id", "order_id"}, "upsert_column_add", "upsert_column_update", true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			newTestHandler := kafkaAvroUpsertConfig
			if tc.json {
				newTestHandler = kafkaJSONUpsertConfig
			}
			cfg := newTestHandler(t)
			// The upsert operations write the same messages to every topic and carry no per-table
			// values, so upsert runs on the first table only; the Sync tests cover several tables.
			cfg.Tables = map[string]*testutils.TableSpec{kafkaDefaultTableKey: cfg.Tables[kafkaDefaultTableKey]}
			cfg.DedupKeys = tc.dedup
			cfg.UpsertAddOp = tc.add
			cfg.TestSync(t, []integration.SyncRun{
				{
					Mode:    "strict_cdc",
					SeedOp:  tc.add,
					Iceberg: cfg.UpsertSteps("c", tc.update, !tc.skipTombstone),
					Parquet: cfg.UpsertSteps("u", tc.update, !tc.skipTombstone),
				},
			})
		})
	}

	icebergTestCases := []struct {
		name       string
		seed       string
		dedup      []string
		expectFail bool
		wantErr    string
		syncs      []integration.SyncStep
	}{
		{
			name:  "update_dropped_by_filter",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.SyncStep{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: map[string]testutils.ExpectedRows{kafkaDefaultTableKey: testutils.RowsOf(ExpectedKafkaJSONData, []any{ExpectedKafkaJSONData[kafkaSingleRowKey]})},
				},
				{
					Name:      "update-out-of-filter",
					Operation: "upsert_update_out_of_filter",
					UseState:  true,
					OpSymbol:  "c",
					Expected:  map[string]testutils.ExpectedRows{kafkaDefaultTableKey: testutils.RowsOf(ExpectedKafkaJSONData, []any{ExpectedKafkaJSONData[kafkaSingleRowKey]})},
				},
			},
		},
		{
			name:  "update_changes_partition",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.SyncStep{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: map[string]testutils.ExpectedRows{kafkaDefaultTableKey: testutils.RowsOf(ExpectedKafkaJSONData, []any{ExpectedKafkaJSONData[kafkaSingleRowKey]})},
				},
				{
					Name:      "update-repartition",
					Operation: "upsert_update_repartition",
					UseState:  true,
					OpSymbol:  "u",
					Expected:  map[string]testutils.ExpectedRows{kafkaDefaultTableKey: testutils.RowsOf(ExpectedKafkaRepartitionJSONData, []any{ExpectedKafkaRepartitionJSONData[kafkaSingleRowKey]})},
				},
			},
		},
		{
			name:  "same_key_same_partition",
			seed:  "upsert_same_key_batch",
			dedup: []string{"_kafka_key"},
			syncs: []integration.SyncStep{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "u",
					Expected: map[string]testutils.ExpectedRows{kafkaDefaultTableKey: testutils.RowsOf(ExpectedKafkaUpdatedJSONData, []any{ExpectedKafkaUpdatedJSONData[kafkaSingleRowKey]})},
				},
			},
		},
		{
			name:  "same_key_cross_partition",
			seed:  "upsert_add",
			dedup: []string{"_kafka_key"},
			syncs: []integration.SyncStep{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: map[string]testutils.ExpectedRows{kafkaDefaultTableKey: testutils.RowsOf(ExpectedKafkaJSONData, []any{ExpectedKafkaJSONData[kafkaSingleRowKey]})},
				},
				{
					Name:      "update-other-partition",
					Operation: "upsert_update_partition_1",
					UseState:  true,
					OpSymbol:  "u",
					Expected:  map[string]testutils.ExpectedRows{kafkaDefaultTableKey: testutils.RowsOf(ExpectedKafkaUpdatedJSONData, []any{ExpectedKafkaUpdatedJSONData[kafkaSingleRowKey]})},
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
			syncs: []integration.SyncStep{
				{
					Name:     "insert",
					UseState: false,
					OpSymbol: "c",
					Expected: map[string]testutils.ExpectedRows{kafkaDefaultTableKey: testutils.RowsOf(ExpectedKafkaJSONData, []any{ExpectedKafkaJSONData[kafkaSingleRowKey]})},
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
			cfg := kafkaJSONUpsertConfig(t)
			cfg.DedupKeys = tc.dedup
			if tc.expectFail {
				cfg.RunUpsertIcebergExpectFail(t, tc.seed, tc.wantErr)
				return
			}
			cfg.TestCommonSync(t, []integration.SyncRun{
				{Mode: "strict_cdc", SeedOp: tc.seed, Iceberg: tc.syncs, ArrowOnly: true},
			})
		})
	}
}

// TestKafkaClearDestination runs clear-destination, for each message format, on three streams whose destination tables
// the suite writes itself, on Iceberg and on Parquet, and checks the destination and the state after it clears one
// stream and after it clears all three (integration.TestClearDestination). Kafka keeps a global state, the consumer
// group (drivers/kafka/internal/cdc.go SetGlobal), with the IDs of the streams it holds.
func TestKafkaClearDestination(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			newTestConfig := testutils.Ternary(format.name == "AVRO-Format", kafkaAvroTestConfig, kafkaJSONTestConfig).(func(*testing.T, ...testutils.TestConfigOption) *testutils.TestConfig)
			conf := newTestConfig(t)
			tables := integration.ClearDestinationTables()
			cfg := integration.NewHandler(t, conf, tables)
			globalState := map[string]any{"consumer_group_id": "olake-consumer-group-cleardestination"}
			cfg.TestClearDestination(t, globalState)
		})
	}
}
