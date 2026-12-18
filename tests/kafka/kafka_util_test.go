package kafka

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // G501: md5 mirrors how OLake builds _olake_id, not a security use
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/linkedin/goavro/v2"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	partitionCount             = 5
	rebalanceBulkMessageCount  = 100_000
	rebalanceBulkPartition     = int32(0)
	rebalanceBulkBatchSize     = 500
	kafkaJSONIntegrationBroker = "127.0.0.1:29092"
	kafkaAvroIntegrationBroker = "127.0.0.1:29192"
	avroSchemaRegistryURL      = "http://127.0.0.1:8081"
	schemaRegistryTopic        = "_schemas"
	topicDeletionAttempts      = 8
	topicDeletionBackoff       = 200 * time.Millisecond

	// Base Avro schema
	avroSchema = `{
		"type":"record",
		"name":"test",
		"fields":[
			{"name":"int32_value","type":"int"},
			{"name":"int64_value","type":"long"},
			{"name":"float32_value","type":"float"},
			{"name":"float64_value","type":"double"},
			{"name":"boolean","type":"boolean"},
			{"name":"timestamp_value","type":{"type":"long","logicalType":"timestamp-micros"}},
			{"name":"string_value","type":"string"},
			{"name":"int_value","type":"int"},
			{"name":"float_value","type":"float"},
			{"name":"decimal_value","type":{"type":"bytes","logicalType":"decimal","precision":20,"scale":4}},
			{"name":"col_excluded","type":"int"},
			{"name":"int32_edge","type":"int"},
			{"name":"int64_edge","type":"long"},
			{"name":"float32_max","type":"float"},
			{"name":"float32_tiny","type":"float"},
			{"name":"float64_max","type":"double"},
			{"name":"float64_tiny","type":"double"},
			{"name":"float64_negzero","type":"double"},
			{"name":"string_empty","type":"string"},
			{"name":"string_special","type":"string"},
			{"name":"union_val_to_null_int","type":["null","int"]},
			{"name":"union_val_to_null_string","type":["null","string"]},
			{"name":"record_value","type":{"type":"record","name":"nested_rec","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}},
			{"name":"array_value","type":{"type":"array","items":"int"}},
			{"name":"map_value","type":{"type":"map","values":"string"}},
			{"name":"enum_value","type":{"type":"enum","name":"color","symbols":["RED","GREEN","BLUE"]}}
		]
	}`

	// Updated Avro schema
	updatedAvroSchema = `{
		"type":"record",
		"name":"test",
		"fields":[
			{"name":"int32_value","type":"int"},
			{"name":"int64_value","type":"long"},
			{"name":"float32_value","type":"float"},
			{"name":"float64_value","type":"double"},
			{"name":"boolean","type":"boolean"},
			{"name":"timestamp_value","type":{"type":"long","logicalType":"timestamp-micros"}},
			{"name":"string_value","type":"string"},
			{"name":"int_value","type":"long"},
			{"name":"float_value","type":"double"},
			{"name":"decimal_value","type":{"type":"bytes","logicalType":"decimal","precision":20,"scale":4}},
			{"name":"col_excluded","type":"int"},
			{"name":"col_included","type":"int","default": 102},
			{"name":"int32_edge","type":"int"},
			{"name":"int64_edge","type":"long"},
			{"name":"float32_max","type":"float"},
			{"name":"float32_tiny","type":"float"},
			{"name":"float64_max","type":"double"},
			{"name":"float64_tiny","type":"double"},
			{"name":"float64_negzero","type":"double"},
			{"name":"string_empty","type":"string"},
			{"name":"string_special","type":"string"},
			{"name":"union_val_to_null_int","type":["null","int"]},
			{"name":"union_val_to_null_string","type":["null","string"]},
			{"name":"record_value","type":{"type":"record","name":"nested_rec","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}},
			{"name":"array_value","type":{"type":"array","items":"int"}},
			{"name":"map_value","type":{"type":"map","values":"string"}},
			{"name":"enum_value","type":{"type":"enum","name":"color","symbols":["RED","GREEN","BLUE"]}}
		]
	}`
)

var (
	// rebalance trigger
	rebalanceTriggerCancel context.CancelFunc
	rebalanceTriggerDone   chan struct{} // closed when the trigger goroutine has fully exited

	// JSON
	jsonKey          = []byte(`{"key":"json-key"}`)
	jsonValue        = []byte(`{"int_value": 100,"float_value": 99.99,"boolean": true,"timestamp_value": "2026-03-22T14:30:00Z","timestamp_micro_value": "2026-03-22T14:30:00.573605Z","string_value": "test_string", "col_excluded": 101, "int_edge": 9223372036854775807, "int_zero": 0, "int_over": 9223372036854775808, "float_max": 1.7976931348623157e308, "float_tiny": 5e-324, "float_negzero": -0.0, "float_prec": 0.12345678901234567, "string_empty": "", "string_special": "line1\nline2\ttab \"q\" 's' \\ back 世界🎉", "bool_val_to_null": true, "int_val_to_null": 5, "float_val_to_null": 2.5, "ts_far": "9999-12-31T23:59:59Z", "ts_offset": "2026-03-22T14:30:00+05:30", "ts_val_to_null": "2023-01-01T00:00:00Z"}`)
	jsonUpdatedValue = []byte(`{"int_value": 100,"float_value": 99.99,"boolean": true,"timestamp_value": "2026-03-22T14:30:00Z","timestamp_micro_value": "2026-03-22T14:30:00.573605Z","string_value": "test_string", "col_excluded": 101, "col_included": 102, "int_edge": -9223372036854775808, "int_zero": -1, "int_over": 18446744073709551616, "float_max": -1.7976931348623157e308, "float_tiny": -5e-324, "float_negzero": 0.0, "float_prec": 1e-10, "string_empty": null, "string_special": "", "bool_val_to_null": null, "int_val_to_null": null, "float_val_to_null": null, "ts_far": "1969-12-31T23:59:59Z", "ts_offset": "2026-03-22T14:30:00-08:00", "ts_val_to_null": null}`)
	jsonFilterValue  = []byte(`{"string_value": "","float_value": 99.99,"col_excluded": 101}`)

	upsertKey          = []byte(`{"key":"upsert-key"}`)
	upsertAdd          = jsonValue
	upsertUpdate       = jsonUpdatedValue
	upsertColumnAdd    = []byte(`{"customer_id":"c1","order_id":"o1","int_value": 100,"float_value": 99.99,"boolean": true,"timestamp_value": "2026-03-22T14:30:00Z","timestamp_micro_value": "2026-03-22T14:30:00.573605Z","string_value": "test_string", "col_excluded": 101, "int_edge": 9223372036854775807, "int_zero": 0, "int_over": 9223372036854775808, "float_max": 1.7976931348623157e308, "float_tiny": 5e-324, "float_negzero": -0.0, "float_prec": 0.12345678901234567, "string_empty": "", "string_special": "line1\nline2\ttab \"q\" 's' \\ back 世界🎉", "bool_val_to_null": true, "int_val_to_null": 5, "float_val_to_null": 2.5, "ts_far": "9999-12-31T23:59:59Z", "ts_offset": "2026-03-22T14:30:00+05:30", "ts_val_to_null": "2023-01-01T00:00:00Z"}`)
	upsertColumnUpdate = []byte(`{"customer_id":"c1","order_id":"o1","int_value": 100,"float_value": 99.99,"boolean": true,"timestamp_value": "2026-03-22T14:30:00Z","timestamp_micro_value": "2026-03-22T14:30:00.573605Z","string_value": "test_string", "col_excluded": 101, "col_included": 102, "int_edge": -9223372036854775808, "int_zero": -1, "int_over": 18446744073709551616, "float_max": -1.7976931348623157e308, "float_tiny": -5e-324, "float_negzero": 0.0, "float_prec": 1e-10, "string_empty": null, "string_special": "", "bool_val_to_null": null, "int_val_to_null": null, "float_val_to_null": null, "ts_far": "1969-12-31T23:59:59Z", "ts_offset": "2026-03-22T14:30:00-08:00", "ts_val_to_null": null}`)
	upsertOutOfFilter  = []byte(`{"int_value": 100,"float_value": 150.0,"boolean": true,"timestamp_value": "2026-03-22T14:30:00Z","timestamp_micro_value": "2026-03-22T14:30:00.573605Z","string_value": "test_string", "col_excluded": 101, "col_included": 102}`)
	upsertRepartition  = []byte(`{"int_value": 200,"float_value": 99.99,"boolean": true,"timestamp_value": "2026-03-22T14:30:00Z","timestamp_micro_value": "2026-03-22T14:30:00.573605Z","string_value": "test_string", "col_excluded": 101, "col_included": 102, "int_edge": -9223372036854775808, "int_zero": -1, "int_over": 18446744073709551616, "float_max": -1.7976931348623157e308, "float_tiny": -5e-324, "float_negzero": 0.0, "float_prec": 1e-10, "string_empty": null, "string_special": "", "bool_val_to_null": null, "int_val_to_null": null, "float_val_to_null": null, "ts_far": "1969-12-31T23:59:59Z", "ts_offset": "2026-03-22T14:30:00-08:00", "ts_val_to_null": null}`)

	// Avro
	avroKey   = []byte(`{"key":"avro-key"}`)
	avroValue = map[string]interface{}{
		"int32_value":              int32(132),
		"int64_value":              int64(6400000000),
		"float32_value":            float32(32.5),
		"float64_value":            float64(64.6464),
		"boolean":                  true,
		"timestamp_value":          int64(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
		"string_value":             "test_string",
		"int_value":                int32(100),
		"float_value":              float32(64.6464),
		"decimal_value":            big.NewRat(123456789012345678, 10_000),
		"col_excluded":             int32(101),
		"int32_edge":               int32(-2147483648),
		"int64_edge":               int64(-9223372036854775808),
		"float32_max":              float32(math.MaxFloat32),
		"float32_tiny":             float32(1.4e-45),
		"float64_max":              float64(1.7976931348623157e308),
		"float64_tiny":             float64(5e-324),
		"float64_negzero":          math.Copysign(0, -1),
		"string_empty":             "",
		"string_special":           "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
		"union_val_to_null_int":    map[string]interface{}{"int": int32(5)},
		"union_val_to_null_string": map[string]interface{}{"string": "x"},
		"record_value":             map[string]interface{}{"a": int32(1), "b": "x"},
		"array_value":              []interface{}{int32(1), int32(2)},
		"map_value":                map[string]interface{}{"k": "v"},
		"enum_value":               "GREEN",
	}

	avroFilterValue = map[string]interface{}{
		"int32_value":              int32(132),
		"int64_value":              int64(6400000000),
		"float32_value":            float32(32.5),
		"float64_value":            float64(64.6464),
		"boolean":                  true,
		"timestamp_value":          int64(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
		"string_value":             "",
		"int_value":                int32(100),
		"float_value":              float32(64.6464),
		"decimal_value":            big.NewRat(123456789012345678, 10_000),
		"col_excluded":             int32(101),
		"int32_edge":               int32(-2147483648),
		"int64_edge":               int64(-9223372036854775808),
		"float32_max":              float32(math.MaxFloat32),
		"float32_tiny":             float32(1.4e-45),
		"float64_max":              float64(1.7976931348623157e308),
		"float64_tiny":             float64(5e-324),
		"float64_negzero":          math.Copysign(0, -1),
		"string_empty":             "",
		"string_special":           "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
		"union_val_to_null_int":    map[string]interface{}{"int": int32(5)},
		"union_val_to_null_string": map[string]interface{}{"string": "x"},
		"record_value":             map[string]interface{}{"a": int32(1), "b": "x"},
		"array_value":              []interface{}{int32(1), int32(2)},
		"map_value":                map[string]interface{}{"k": "v"},
		"enum_value":               "GREEN",
	}

	avroUpdatedValue = map[string]interface{}{
		"int32_value":              int32(132),
		"int64_value":              int64(6400000000),
		"float32_value":            float32(32.5),
		"float64_value":            float64(64.6464),
		"boolean":                  true,
		"timestamp_value":          int64(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
		"string_value":             "test_string",
		"int_value":                int64(100),
		"float_value":              float64(64.6464),
		"decimal_value":            big.NewRat(-987654321098765432, 10_000),
		"col_excluded":             int32(101),
		"col_included":             int32(102),
		"int32_edge":               int32(2147483647),
		"int64_edge":               int64(9223372036854775807),
		"float32_max":              float32(-math.MaxFloat32),
		"float32_tiny":             float32(-1.4e-45),
		"float64_max":              float64(-1.7976931348623157e308),
		"float64_tiny":             float64(-5e-324),
		"float64_negzero":          float64(0),
		"string_empty":             "x",
		"string_special":           "",
		"union_val_to_null_int":    nil,
		"union_val_to_null_string": nil,
		"record_value":             map[string]interface{}{"a": int32(2), "b": "y"},
		"array_value":              []interface{}{int32(3)},
		"map_value":                map[string]interface{}{"k2": "v2"},
		"enum_value":               "BLUE",
	}
)

// kafkaExecuteQuery is the standard ExecuteQuery of a message format: ExecuteQueryAvro for "avro",
// ExecuteQueryJSON otherwise.
func kafkaExecuteQuery(dataFormat string) testutils.ExecuteQueryFn {
	if dataFormat == "avro" {
		return ExecuteQueryAvro
	}
	return ExecuteQueryJSON
}

// ExecuteQueryJSON runs operation on the JSON topics. A source-wide operation (the cases below) runs
// once; any other operation is a topic operation and runs on every table in conf.Tables, in key
// order, through ExecuteTableQueryJSON.
func ExecuteQueryJSON(ctx context.Context, t *testing.T, conf *testutils.TestConfig, operation string) {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers(kafkaJSONIntegrationBroker))
	require.NoError(t, err)
	defer client.Close()

	switch operation {
	case "drop-all":
		deleteAllKafkaTopics(ctx, t, client)

	case "stop_rebalance":
		stopRebalanceTrigger()
		t.Logf("stopped rebalance trigger consumer")

	default:
		for _, tableKey := range conf.TableKeys(t) {
			ExecuteTableQueryJSON(ctx, t, conf, tableKey, operation)
		}
		return
	}
}

// ExecuteTableQueryJSON runs a topic operation on the one topic keyed by tableKey, named with
// conf.TableName(tableKey).
func ExecuteTableQueryJSON(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()

	topic := conf.TableName(tableKey)
	kafkaJSONBroker := kafkaJSONIntegrationBroker

	// kafka client
	client, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaJSONBroker),
		kgo.DefaultProduceTopic(topic),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	require.NoError(t, err)
	defer client.Close()

	switch operation {
	case "create":
		createKafkaTopic(ctx, t, client, topic)

	case "clean":
		deleteKafkaTopic(ctx, t, client, topic)
		createKafkaTopic(ctx, t, client, topic)

	case "drop":
		deleteKafkaTopic(ctx, t, client, topic)

	case "add", "insert":
		addJSONMessages(ctx, t, client, topic, jsonValue)

	case "post_recovery":
		// the 2PC suite's sync after recovery reads what is already on the topic

	case "update":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: jsonKey, Value: jsonUpdatedValue})
		t.Logf("Added 1 updated message to topic '%s'", topic)

	case "insert_2pc":
		// Simulate a 2PC failure after destination commit: the consumer offset on partition 0 lags
		// at 1. Roll back the suite's own group.
		commitConsumerGroupOffset(ctx, t, client, suiteConsumerGroup(t, conf), topic, 0, 1)
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: jsonKey, Value: jsonValue, Partition: 0})
		// add a new partition with one message to simulate evolution of schema map in destination metadata
		addKafkaPartitions(ctx, t, client, topic, 1)
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: jsonKey, Value: jsonValue, Partition: 5})
		t.Logf("Rolled back partition %d, added partition %d with 1 message, and added 1 message on partition %d for topic '%s'", 0, 5, 0, topic)

	case "insert_rebalance":
		addRebalanceBulkMessages(ctx, t, client, topic)
		startRebalanceTrigger(ctx, t, suiteConsumerGroup(t, conf), topic, conf.GetFilePath("stats.json"))

	case "upsert_add":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertAdd, Partition: 0})
		t.Logf("Added 1 message to topic '%s' on partition %d", topic, 0)

	case "upsert_update":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertUpdate, Partition: 0})
		t.Logf("Added 1 updated message to topic '%s' on partition %d", topic, 0)

	case "upsert_tombstone":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: nil, Partition: 0})
		t.Logf("Deleted 1 message from topic '%s' on partition %d", topic, 0)

	case "upsert_column_add":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertColumnAdd, Partition: 0})
		t.Logf("Added 1 message to topic '%s' on partition %d", topic, 0)

	case "upsert_column_update":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertColumnUpdate, Partition: 0})
		t.Logf("Added 1 updated message to topic '%s' on partition %d", topic, 0)

	case "upsert_update_out_of_filter":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertOutOfFilter, Partition: 0})
		t.Logf("Added 1 message to topic '%s' on partition %d", topic, 0)

	case "upsert_update_repartition":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertRepartition, Partition: 0})
		t.Logf("Added 1 message to topic '%s' on partition %d", topic, 0)

	case "upsert_same_key_batch":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertAdd, Partition: 0})
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertUpdate, Partition: 0})
		t.Logf("Added 2 messages for the same key on topic '%s'", topic)

	case "upsert_update_partition_1":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: upsertKey, Value: upsertUpdate, Partition: 1})
		t.Logf("Added 1 updated message to topic '%s' on partition %d", topic, 1)

	case "upsert_empty":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{
			Key:       upsertKey,
			Value:     []byte(`{"customer_id":"","int_value": 100,"float_value": 99.99,"boolean": true,"timestamp_value": "2026-03-22T14:30:00Z","timestamp_micro_value": "2026-03-22T14:30:00.573605Z","string_value": "test_string", "col_excluded": 101, "int_edge": 9223372036854775807, "int_zero": 0, "int_over": 9223372036854775808, "float_max": 1.7976931348623157e308, "float_tiny": 5e-324, "float_negzero": -0.0, "float_prec": 0.12345678901234567, "string_empty": "", "string_special": "line1\nline2\ttab \"q\" 's' \\ back 世界🎉", "bool_val_to_null": true, "int_val_to_null": 5, "float_val_to_null": 2.5, "ts_far": "9999-12-31T23:59:59Z", "ts_offset": "2026-03-22T14:30:00+05:30", "ts_val_to_null": "2023-01-01T00:00:00Z"}`),
			Partition: 0,
		})
		t.Logf("Added 1 message to topic '%s' on partition %d", topic, 0)

	case "upsert_null":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{
			Key:       upsertKey,
			Value:     []byte(`{"customer_id":null,"int_value": 100,"float_value": 99.99,"boolean": true,"timestamp_value": "2026-03-22T14:30:00Z","timestamp_micro_value": "2026-03-22T14:30:00.573605Z","string_value": "test_string", "col_excluded": 101}`),
			Partition: 0,
		})
		t.Logf("Added 1 message to topic '%s' on partition %d", topic, 0)

	// The partition and normalization off suites' operations (kafka_partition_test.go and
	// kafka_normalization_off_test.go, topicQuery), with the format's own messages.
	case integration.PartitionAddOp, integration.PartitionUpdateOp, kafkaPartitionUpsertUpdateOp:
		kafkaPartitionFormatOf(t, conf.DataFormat).topicQuery(ctx, t, conf, tableKey, operation)

	case kafkaNormalizationOffAddOp, kafkaNormalizationOffUpdateOp:
		kafkaNormalizationOffFormatOf(t, conf.DataFormat).topicQuery(ctx, t, conf, tableKey, operation)

	// The filter suite's seed (kafka_filter_test.go, topicQuery), with the format's own messages.
	case kafkaFilterAddOp:
		findKafkaFilterFormat(t, conf.DataFormat).topicQuery(ctx, t, conf, tableKey)

	default:
		t.Fatalf("unsupported operation: %s", operation)
	}
}

// addAvroMessages seeds an Avro topic with the base schema: one message of value and one message the filter drops.
func addAvroMessages(ctx context.Context, t *testing.T, client *kgo.Client, topic string, value map[string]interface{}) {
	t.Helper()
	codec, err := goavro.NewCodec(avroSchema)
	require.NoError(t, err)
	schemaID := registerSchemaWithRetry(t, avroSchemaRegistryURL, topic, avroSchema)

	encodeAndWriteAvro(ctx, t, client, codec, schemaID, avroKey, value, topic)
	encodeAndWriteAvro(ctx, t, client, codec, schemaID, avroKey, avroFilterValue, topic)
	t.Logf("Added 2 messages to topic '%s' (one valid for sync and one filtered out)", topic)
}

// updateAvroMessage writes one message of value with the updated schema, which evolves the topic's schema.
func updateAvroMessage(ctx context.Context, t *testing.T, client *kgo.Client, topic string, value map[string]interface{}) {
	t.Helper()
	codec, err := goavro.NewCodec(updatedAvroSchema)
	require.NoError(t, err)
	schemaID := registerSchemaWithRetry(t, avroSchemaRegistryURL, topic, updatedAvroSchema)

	encodeAndWriteAvro(ctx, t, client, codec, schemaID, avroKey, value, topic)
	t.Logf("Added 1 updated message to topic '%s'", topic)
}

// addJSONMessages seeds a topic: one message of value on each partition and one message the filter drops.
func addJSONMessages(ctx context.Context, t *testing.T, client *kgo.Client, topic string, value []byte) {
	t.Helper()
	for partition := range int32(partitionCount) {
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: jsonKey, Value: value, Partition: partition})
	}
	writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: jsonKey, Value: jsonFilterValue})
	t.Logf("Added 6 messages to topic '%s' (one per partition and one for filters)", topic)
}

// addRebalanceBulkMessages writes a large batch of messages to a single partition for rebalance tests.
func addRebalanceBulkMessages(ctx context.Context, t *testing.T, client *kgo.Client, topic string) {
	t.Helper()

	for written := 0; written < rebalanceBulkMessageCount; written += rebalanceBulkBatchSize {
		batchCount := min(rebalanceBulkBatchSize, rebalanceBulkMessageCount-written)
		records := make([]*kgo.Record, batchCount)
		for i := range records {
			offset := int64(written + i)
			records[i] = &kgo.Record{
				Key:       jsonKey,
				Value:     jsonValue,
				Partition: rebalanceBulkPartition,
				Offset:    offset,
			}
		}
		for _, record := range records {
			writeMessagesWithRetry(ctx, t, client, record)
		}
	}
	t.Logf("Added %d messages to topic '%s' on partition %d", rebalanceBulkMessageCount, topic, rebalanceBulkPartition)
}

func suiteConsumerGroup(t *testing.T, conf *testutils.TestConfig) string {
	t.Helper()
	consumerGroupID := conf.SourceBaseConfig.String("consumer_group_id")
	require.NotEmpty(t, consumerGroupID, "no consumer_group_id in the source config of suite %q", conf.Suite)
	return consumerGroupID
}

// startRebalanceTrigger waits for sync progress, then joins a competing consumer group member in the
// background to force a rebalance while olake is still syncing.
func startRebalanceTrigger(ctx context.Context, t *testing.T, consumerGroupID, topic, statsPath string) {
	t.Helper()

	rebalanceCtx, cancel := context.WithCancel(ctx)
	rebalanceTriggerCancel = cancel
	instanceID := fmt.Sprintf("rebalance-trigger-%d", time.Now().UnixNano())
	done := make(chan struct{})
	rebalanceTriggerDone = done
	go func() {
		var client *kgo.Client
		defer func() {
			if client != nil {
				client.Close()
				t.Logf("rebalance trigger consumer exited (consumerGroupID=%s instanceID=%s)", consumerGroupID, instanceID)
			}
			close(done)
		}()

		testutils.WaitForSyncProgress(rebalanceCtx, t, statsPath)
		if rebalanceCtx.Err() != nil {
			return
		}

		var err error
		client, err = kgo.NewClient(
			kgo.SeedBrokers(kafkaJSONIntegrationBroker),
			// Same group the suite's sync joined, which is what makes this consumer's
			// arrival trigger a rebalance for it.
			kgo.ConsumerGroup(consumerGroupID),
			kgo.ClientID(instanceID),
			kgo.InstanceID(instanceID),
			kgo.ConsumeTopics(topic),
			kgo.Balancers(newTriggerBalancer(topic, rebalanceBulkPartition)),
			kgo.DisableAutoCommit(),
		)
		require.NoError(t, err)

		t.Logf("joined rebalance trigger consumer (consumerGroupID=%s topic=%s)", consumerGroupID, topic)
		for rebalanceCtx.Err() == nil {
			client.PollFetches(rebalanceCtx)
		}
	}()
}

// stopRebalanceTrigger stops the rebalance trigger consumer.
func stopRebalanceTrigger() {
	if rebalanceTriggerCancel != nil {
		rebalanceTriggerCancel()
		rebalanceTriggerCancel = nil
	}
	// Wait for the goroutine to fully exit and the explicit LeaveGroup to be sent.
	// Without this, the static member lingers in the broker (kgo.InstanceID skips LeaveGroup
	// on Close) and may still hold a partition assignment when the next sync starts.
	if rebalanceTriggerDone != nil {
		<-rebalanceTriggerDone
		rebalanceTriggerDone = nil
	}
}

// ExecuteQueryAvro runs operation on the Avro topics. A source-wide operation (the cases below) runs
// once; any other operation is a topic operation and runs on every table in conf.Tables, in key
// order, through ExecuteTableQueryAvro.
func ExecuteQueryAvro(ctx context.Context, t *testing.T, conf *testutils.TestConfig, operation string) {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers(kafkaAvroIntegrationBroker))
	require.NoError(t, err)
	defer client.Close()

	switch operation {
	case "drop-all":
		deleteAllKafkaTopics(ctx, t, client)

	default:
		for _, tableKey := range conf.TableKeys(t) {
			ExecuteTableQueryAvro(ctx, t, conf, tableKey, operation)
		}
		return
	}
}

// ExecuteTableQueryAvro runs a topic operation on the one topic keyed by tableKey, named with
// conf.TableName(tableKey).
func ExecuteTableQueryAvro(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()

	topic := conf.TableName(tableKey)
	kafkaAvroBroker := kafkaAvroIntegrationBroker
	// kafka client
	client, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaAvroBroker),
		kgo.DefaultProduceTopic(topic),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()),
	)
	require.NoError(t, err)
	defer client.Close()

	switch operation {
	case "create":
		createKafkaTopic(ctx, t, client, topic)

	case "clean":
		deleteKafkaTopic(ctx, t, client, topic)
		createKafkaTopic(ctx, t, client, topic)

	case "drop":
		deleteKafkaTopic(ctx, t, client, topic)

	case "add":
		addAvroMessages(ctx, t, client, topic, avroValue)

	case "update":
		updateAvroMessage(ctx, t, client, topic, avroUpdatedValue)

	case "upsert_add":
		codec, err := goavro.NewCodec(avroSchema)
		require.NoError(t, err)
		schemaID := registerSchemaWithRetry(t, avroSchemaRegistryURL, topic, avroSchema)

		encodeAndWriteAvro(ctx, t, client, codec, schemaID, avroKey, avroValue, topic)
		t.Logf("Added 1 message to topic '%s'", topic)

	case "upsert_update":
		codec, err := goavro.NewCodec(updatedAvroSchema)
		require.NoError(t, err)
		schemaID := registerSchemaWithRetry(t, avroSchemaRegistryURL, topic, updatedAvroSchema)

		encodeAndWriteAvro(ctx, t, client, codec, schemaID, avroKey, avroUpdatedValue, topic)
		t.Logf("Added 1 updated message to topic '%s'", topic)

	case "upsert_tombstone":
		writeMessagesWithRetry(ctx, t, client, &kgo.Record{Key: avroKey, Value: nil})
		t.Logf("Deleted 1 message from topic '%s'", topic)

	// The partition and normalization off suites' operations (kafka_partition_test.go and
	// kafka_normalization_off_test.go, topicQuery), with the format's own messages.
	case integration.PartitionAddOp, integration.PartitionUpdateOp, kafkaPartitionUpsertUpdateOp:
		kafkaPartitionFormatOf(t, conf.DataFormat).topicQuery(ctx, t, conf, tableKey, operation)

	case kafkaNormalizationOffAddOp, kafkaNormalizationOffUpdateOp:
		kafkaNormalizationOffFormatOf(t, conf.DataFormat).topicQuery(ctx, t, conf, tableKey, operation)

	// The filter suite's seed (kafka_filter_test.go, topicQuery), with the format's own messages.
	case kafkaFilterAddOp:
		findKafkaFilterFormat(t, conf.DataFormat).topicQuery(ctx, t, conf, tableKey)

	default:
		t.Fatalf("unsupported operation: %s", operation)
	}
}

// deleteTopic deletes the topic and waits briefly so the broker can settle (matches prior test harness behavior).
func deleteKafkaTopic(ctx context.Context, t *testing.T, client *kgo.Client, topic string) {
	t.Helper()

	res, err := kadm.NewClient(client).DeleteTopics(ctx, topic)
	if err == nil && res[topic].Err != nil && !errors.Is(res[topic].Err, kerr.UnknownTopicOrPartition) {
		err = res[topic].Err
	}
	require.NoError(t, err, "failed to delete topic '%s'", topic)

	ensureTopicDeletion(ctx, t, client, topic)
}

// deleteKafkaTopics runs deleteKafkaTopic on each named topic.
func deleteKafkaTopics(ctx context.Context, t *testing.T, client *kgo.Client, topics []string) {
	t.Helper()
	for _, topic := range topics {
		deleteKafkaTopic(ctx, t, client, topic)
	}
}

// deleteAllKafkaTopics deletes every topic kafka discover would enumerate. Kafka has no delete-all,
// but DeleteTopics takes the whole set at once. kadm.ListTopics already hides kafka's own internal
// topics; _schemas is the schema registry's own and the driver skips it too (InternalKafkaTopics).
func deleteAllKafkaTopics(ctx context.Context, t *testing.T, client *kgo.Client) {
	t.Helper()

	adm := kadm.NewClient(client)
	topics, err := adm.ListTopics(ctx)
	require.NoError(t, err, "failed to list kafka topics")
	// _schemas is a regular topic, so it survives ListTopics' internal-topic filter.
	names := slices.DeleteFunc(topics.Names(), func(topic string) bool { return topic == schemaRegistryTopic })
	if len(names) == 0 {
		return
	}

	res, err := adm.DeleteTopics(ctx, names...)
	require.NoError(t, err, "failed to delete kafka topics")
	require.NoError(t, res.Error(), "kafka topic deletion returned errors")
	ensureTopicDeletion(ctx, t, client, names...)
}

// createTopic creates the test topic with a fixed partition count and replication factor 1.
func createKafkaTopic(ctx context.Context, t *testing.T, client *kgo.Client, topic string) {
	t.Helper()

	res, err := kadm.NewClient(client).CreateTopics(ctx, int32(partitionCount), 1, nil, topic)
	if err == nil && res[topic].Err != nil && !errors.Is(res[topic].Err, kerr.TopicAlreadyExists) {
		err = res[topic].Err
	}
	require.NoError(t, err, "failed to create topic '%s'", topic)
}

// addKafkaPartitions adds Kafka partitions to a topic for 2PC recovery tests.
func addKafkaPartitions(ctx context.Context, t *testing.T, client *kgo.Client, topic string, add int) {
	t.Helper()

	res, err := kadm.NewClient(client).CreatePartitions(ctx, add, topic)
	require.NoError(t, err, "failed to add partitions to topic '%s'", topic)
	require.NoError(t, res.Error(), "partition expansion returned errors for topic '%s'", topic)
	topicRes, topicErr := res.On(topic, nil)
	require.NoError(t, topicErr, "no partition expansion response for topic '%s'", topic)
	require.NoError(t, topicRes.Err, "failed to add %d partition(s) to topic '%s'", add, topic)

	// Without this, a produce to a new partition blocks inside ProduceSync until the periodic
	// metadata refresh (franz-go default 5 min) notices the expansion.
	client.ForceMetadataRefresh()

	t.Logf("Added %d partition(s) to topic '%s' (forced metadata refresh)", add, topic)
}

// commitConsumerGroupOffset rolls back a consumer group offset for 2PC recovery tests.
// nextOffset is the next consumable offset (e.g. 1 means re-read from offset 1).
func commitConsumerGroupOffset(ctx context.Context, t *testing.T, client *kgo.Client, consumerGroupID, topic string, partition int32, nextOffset int64) {
	t.Helper()

	adm := kadm.NewClient(client)

	// Olake uses multiple static group members; force-leave any lingering members, then wait until empty.
	require.NoError(t, testutils.RetryOnBackoff(ctx, 60, 2*time.Second, func(ctx context.Context) error {
		groups, describeErr := adm.DescribeGroups(ctx, consumerGroupID)
		if describeErr != nil {
			return describeErr
		}
		consumerGroup := groups[consumerGroupID]
		if consumerGroup.Err != nil && !errors.Is(consumerGroup.Err, kerr.GroupIDNotFound) {
			return consumerGroup.Err
		}
		if len(consumerGroup.Members) == 0 {
			return nil
		}

		leaveReq := kmsg.NewPtrLeaveGroupRequest()
		leaveReq.Group = consumerGroupID
		for _, member := range consumerGroup.Members {
			leaveReq.Members = append(leaveReq.Members, kmsg.LeaveGroupRequestMember{
				MemberID:   member.MemberID,
				InstanceID: member.InstanceID,
			})
		}
		leaveResp, leaveErr := leaveReq.RequestWith(ctx, client)
		if leaveErr != nil {
			return fmt.Errorf("leave group %s: %v", consumerGroupID, leaveErr)
		}
		if leaveResp.ErrorCode != 0 {
			return fmt.Errorf("leave group %s error code %d", consumerGroupID, leaveResp.ErrorCode)
		}
		return fmt.Errorf("consumer group %s still has %d active member(s)", consumerGroupID, len(consumerGroup.Members))
	}), "force-leave consumer group %q", consumerGroupID)

	fetched, err := adm.FetchOffsets(ctx, consumerGroupID)
	require.NoError(t, err, "fetch offsets for consumer group %q", consumerGroupID)

	toCommit := fetched.Offsets()
	toCommit.Delete(topic, partition)
	toCommit.AddOffset(topic, partition, nextOffset, -1)

	// Delete and re-seed offsets admin-side; avoids joining Olake's multi-member consumer group.
	_, err = adm.DeleteGroup(ctx, consumerGroupID)
	require.NoError(t, err, "delete consumer group %q", consumerGroupID)

	committed, err := adm.CommitOffsets(ctx, consumerGroupID, toCommit)
	require.NoError(t, err, "commit offsets for consumer group %q", consumerGroupID)
	require.NoError(t, committed.Error(), "commit offsets for consumer group %q", consumerGroupID)
	t.Logf("committed consumer group %s on %s:%d at offset %d", consumerGroupID, topic, partition, nextOffset)
}

// Writes a Kafka message with retries until success or context timeout.
func writeMessagesWithRetry(ctx context.Context, t *testing.T, writer *kgo.Client, msg *kgo.Record) {
	t.Helper()

	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	for {
		// write message
		err := writer.ProduceSync(ctx, msg).FirstErr()
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			require.NoError(t, err, "timed out writing kafka message after retries (topic=%q partition=%d)", msg.Topic, msg.Partition)
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// Registers a schema with retries and returns its schema ID.
func registerSchemaWithRetry(t *testing.T, url, topic, schema string) uint32 {
	t.Helper()

	body, err := json.Marshal(map[string]string{"schema": schema})
	require.NoError(t, err)

	client := &http.Client{Timeout: 10 * time.Second}
	var schemaID uint32

	// retry for schema registration
	err = testutils.RetryOnBackoff(t.Context(), 5, 2*time.Second, func(_ context.Context) error {
		// get schema response
		response, err := client.Post(
			fmt.Sprintf("%s/subjects/%s-value/versions", url, topic),
			"application/vnd.schemaregistry.v1+json",
			bytes.NewReader(body),
		)
		if err != nil {
			return err
		}
		defer response.Body.Close()

		if response.StatusCode != http.StatusOK {
			return fmt.Errorf("unexpected status: %d", response.StatusCode)
		}

		var schema struct {
			ID uint32 `json:"id"`
		}
		if err := json.NewDecoder(response.Body).Decode(&schema); err != nil {
			return err
		}

		schemaID = schema.ID
		return nil
	})

	require.NoError(t, err, "failed to register schema")
	return schemaID
}

// encodeAndWriteAvro encodes the Avro value and writes it to the Kafka topic
func encodeAndWriteAvro(ctx context.Context, t *testing.T, writer *kgo.Client, codec *goavro.Codec, schemaID uint32, key []byte, value map[string]interface{}, topic string) {
	t.Helper()
	binaryData, err := codec.BinaryFromNative(nil, value)
	require.NoError(t, err, "encode Avro value to binary (topic=%q, schema_id=%d)", topic, schemaID)

	// Confluent wire format: 1-byte magic (0x00) + 4-byte big-endian schema ID + Avro binary payload.
	msg := make([]byte, 5+len(binaryData))
	msg[0] = 0x00
	binary.BigEndian.PutUint32(msg[1:5], schemaID)
	copy(msg[5:], binaryData)

	// write message
	writeMessagesWithRetry(ctx, t, writer, &kgo.Record{Key: key, Value: msg})
}

func ensureTopicDeletion(ctx context.Context, t *testing.T, client *kgo.Client, topics ...string) {
	t.Helper()

	adm := kadm.NewClient(client)
	start := time.Now()
	err := testutils.RetryOnBackoff(ctx, topicDeletionAttempts, topicDeletionBackoff, func(ctx context.Context) error {
		res, err := adm.ValidateCreateTopics(ctx, int32(partitionCount), 1, nil, topics...)
		if err != nil {
			return err
		}
		return res.Error()
	})
	require.NoError(t, err, "deletion of topic(s) %v did not complete", topics)
	t.Logf("deletion of %d topic(s) completed after %s", len(topics), time.Since(start).Round(time.Millisecond))
}

// JSON data format resources
// kafkaJSONRowKey is the column the JSON sync and 2PC rows are keyed by. Every message body is the same, so only
// where a message sits tells the rows apart, and an append row's _olake_id is exactly that (see kafkaOlakeID).
const kafkaJSONRowKey = "_olake_id"

// kafkaOlakeID is the _olake_id of the append row of the message at offset on partition. The stream's primary key is
// _kafka_offset and _kafka_partition (drivers/kafka/internal/kafka.go, and the catalog template), and an id over more
// than one key is the md5 of each value followed by "|", in key-name order (utils.GetKeysHash).
func kafkaOlakeID(partition, offset int) string {
	//nolint:gosec // G401: md5 mirrors how OLake builds _olake_id, not a security use
	return fmt.Sprintf("%x", md5.Sum([]byte(fmt.Sprintf("%d|%d|", offset, partition))))
}

// kafkaMessageKeys lists the _olake_ids of the messages at the given offset on each of the partitions first..last.
func kafkaMessageKeys(first, last int, offset int) []any {
	keys := make([]any, 0, last-first+1)
	for partition := first; partition <= last; partition++ {
		keys = append(keys, kafkaOlakeID(partition, offset))
	}
	return keys
}

// setKafkaJSONExpectedRows sets the rows each step of the JSON sync suites writes, keyed by the _olake_id of each
// message's partition and offset.
// "add" writes one message at offset 0 of each partition 0..4, then a message the filter drops at partition 0 offset
// 1. "update" writes partition 0 offset 2; the verify reads only its row, the one with col_included.
func setKafkaJSONExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = kafkaJSONRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":    testutils.RowsOf(ExpectedKafkaJSONData, kafkaMessageKeys(0, partitionCount-1, 0)),
		"update": testutils.RowsOf(ExpectedKafkaUpdatedJSONData, []any{kafkaOlakeID(0, 2)}),
	}
}

// setKafka2PCExpectedRows sets the rows each step of the 2PC suite writes (tests/testutils/integration/2pc.go), keyed
// by the _olake_id of each message's partition and offset. The first read is the "add" of setKafkaJSONExpectedRows. "insert" sends the messages of
// "add" again (partition 0 offset 2, partitions 1..4 offset 1, the dropped one at partition 0 offset 3), then "insert_2pc" writes
// partition 0 offset 4 and partition 5 offset 0 after rolling partition 0 back. Only partitions 0 and 5 then have
// unread messages, so each gets its own reader; the reader of partition 0 commits the destination's offset and skips
// (drivers/kafka/internal/cdc.go), so the recovery sync writes only partition 5 offset 0, and the sync after it only
// partition 0 offset 4. TestKafka2PCRecoveryReadsOnlyNewPartition (drivers/kafka/internal) and
// TestBalanceAssignsActivePartitionsRoundRobin (pkg/kafka) pin this. The 2PC suite runs no update.
func setKafka2PCExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = kafkaJSONRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add": testutils.RowsOf(ExpectedKafkaJSONData, kafkaMessageKeys(0, partitionCount-1, 0)),
		"insert": testutils.RowsOf(ExpectedKafkaJSONData,
			append([]any{kafkaOlakeID(0, 2)}, kafkaMessageKeys(1, partitionCount-1, 1)...)),
		"insert_2pc":    testutils.RowsOf(ExpectedKafkaJSONData, []any{kafkaOlakeID(partitionCount, 0)}),
		"post_recovery": testutils.RowsOf(ExpectedKafkaJSONData, []any{kafkaOlakeID(0, 4)}),
	}
}

// kafkaSingleRowKey is the column the rows of a suite that writes one row per verify are keyed by: Avro, whose
// round-robin partitioner leaves partition and offset unknown, and upsert, which keeps one row per Kafka key. Every
// message the filter keeps carries the same string_value, so each verify must find exactly one row.
const kafkaSingleRowKey = "string_value"

// setKafkaSingleRowKey keys the table's rows by kafkaSingleRowKey: the sync after each operation of rowByOp writes its
// one row. Used by the suites that write one row per verify: the Avro sync suite (kafkaAvroSyncConfig), and the JSON
// and Avro upsert suites (kafkaJSONUpsertConfig, kafkaAvroUpsertConfig).
func setKafkaSingleRowKey(spec *testutils.TableSpec, rowByOp map[testutils.Operation]map[string]interface{}) {
	spec.RowKey = kafkaSingleRowKey
	spec.ExpectedRowsByOperation = make(map[testutils.Operation]testutils.ExpectedRows, len(rowByOp))
	for operation, row := range rowByOp {
		spec.ExpectedRowsByOperation[operation] = testutils.RowsOf(row, []any{row[kafkaSingleRowKey]})
	}
}

// ExpectedKafkaJSONData is the base row: what every JSON message the filter keeps holds.
var ExpectedKafkaJSONData = map[string]interface{}{
	"int_value":             int64(100),
	"float_value":           float64(99.99),
	"boolean":               true,
	"timestamp_value":       arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"timestamp_micro_value": arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"string_value":          "test_string",
	"int_edge":              int64(9223372036854775807),
	"int_zero":              int64(0),
	"int_over":              float64(9223372036854775808),
	"float_max":             float64(1.7976931348623157e308),
	"float_tiny":            float64(5e-324),
	"float_negzero":         float64(0),
	"float_prec":            float64(0.12345678901234567),
	"string_empty":          "",
	"string_special":        "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
	"bool_val_to_null":      true,
	"int_val_to_null":       int64(5),
	"float_val_to_null":     float64(2.5),
	"ts_far":                arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC).UnixMicro()),
	"ts_offset":             arrow.Timestamp(time.Date(2026, 3, 22, 9, 0, 0, 0, time.UTC).UnixMicro()),
	"ts_val_to_null":        arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
}

var KafkaToDestinationJSONSchema = map[string]string{
	"int_value":             "bigint",
	"float_value":           "double",
	"boolean":               "boolean",
	"timestamp_value":       "timestamp",
	"timestamp_micro_value": "timestamp",
	"string_value":          "string",
	"int_edge":              "bigint",
	"int_zero":              "bigint",
	"int_over":              "double",
	"float_max":             "double",
	"float_tiny":            "double",
	"float_negzero":         "double",
	"float_prec":            "double",
	"string_empty":          "string",
	"string_special":        "string",
	"bool_val_to_null":      "boolean",
	"int_val_to_null":       "bigint",
	"float_val_to_null":     "double",
	"ts_far":                "timestamp",
	"ts_offset":             "timestamp",
	"ts_val_to_null":        "timestamp",
}

var ExpectedKafkaUpdatedJSONData = map[string]interface{}{
	"int_value":             int64(100),
	"float_value":           float64(99.99),
	"boolean":               true,
	"timestamp_value":       arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"timestamp_micro_value": arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"string_value":          "test_string",
	"col_included":          int64(102),
	"int_edge":              int64(-9223372036854775808),
	"int_zero":              int64(-1),
	"int_over":              float64(18446744073709551616),
	"float_max":             float64(-1.7976931348623157e308),
	"float_tiny":            float64(-5e-324),
	"float_negzero":         float64(0),
	"float_prec":            float64(1e-10),
	"string_empty":          nil,
	"string_special":        "",
	"bool_val_to_null":      nil,
	"int_val_to_null":       nil,
	"float_val_to_null":     nil,
	"ts_far":                arrow.Timestamp(time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC).UnixMicro()),
	"ts_offset":             arrow.Timestamp(time.Date(2026, 3, 22, 22, 30, 0, 0, time.UTC).UnixMicro()),
	"ts_val_to_null":        nil,
}

var ExpectedKafkaRepartitionJSONData = map[string]interface{}{
	"int_value":             int64(200),
	"float_value":           float64(99.99),
	"boolean":               true,
	"timestamp_value":       arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"timestamp_micro_value": arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"string_value":          "test_string",
	"col_included":          int64(102),
	"int_edge":              int64(-9223372036854775808),
	"int_zero":              int64(-1),
	"int_over":              float64(18446744073709551616),
	"float_max":             float64(-1.7976931348623157e308),
	"float_tiny":            float64(-5e-324),
	"float_negzero":         float64(0),
	"float_prec":            float64(1e-10),
	"string_empty":          nil,
	"string_special":        "",
	"bool_val_to_null":      nil,
	"int_val_to_null":       nil,
	"float_val_to_null":     nil,
	"ts_far":                arrow.Timestamp(time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC).UnixMicro()),
	"ts_offset":             arrow.Timestamp(time.Date(2026, 3, 22, 22, 30, 0, 0, time.UTC).UnixMicro()),
	"ts_val_to_null":        nil,
}

var UpdatedKafkaToDestinationJSONSchema = map[string]string{
	"int_value":             "bigint",
	"float_value":           "double",
	"boolean":               "boolean",
	"timestamp_value":       "timestamp",
	"timestamp_micro_value": "timestamp",
	"string_value":          "string",
	"col_included":          "bigint",
	"int_edge":              "bigint",
	"int_zero":              "bigint",
	"int_over":              "double",
	"float_max":             "double",
	"float_tiny":            "double",
	"float_negzero":         "double",
	"float_prec":            "double",
	"string_empty":          "string",
	"string_special":        "string",
	"bool_val_to_null":      "boolean",
	"int_val_to_null":       "bigint",
	"float_val_to_null":     "double",
	"ts_far":                "timestamp",
	"ts_offset":             "timestamp",
	"ts_val_to_null":        "timestamp",
}

// AVRO data format resources
var ExpectedKafkaAvroData = map[string]interface{}{
	"int32_value":     int32(132),
	"int64_value":     int64(6400000000),
	"float32_value":   float32(32.5),
	"float64_value":   float64(64.6464),
	"boolean":         true,
	"timestamp_value": arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"string_value":    "test_string",
	"int_value":       int32(100),
	"float_value":     float32(64.6464),
	// the avro decimal is expected as a rounded double
	"decimal_value":            float64(12345678901234.5678),
	"int32_edge":               int32(-2147483648),
	"int64_edge":               int64(-9223372036854775808),
	"float32_max":              float32(math.MaxFloat32),
	"float32_tiny":             float32(1.4e-45),
	"float64_max":              float64(1.7976931348623157e308),
	"float64_tiny":             float64(5e-324),
	"float64_negzero":          float64(0),
	"string_empty":             "",
	"string_special":           "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
	"union_val_to_null_int":    int32(5),
	"union_val_to_null_string": "x",
	"record_value":             `{"a":1,"b":"x"}`,
	"array_value":              "[1,2]",
	"map_value":                "v",
	"enum_value":               "GREEN",
}

var ExpectedKafkaUpdatedAvroData = map[string]interface{}{
	"int32_value":              int32(132),
	"int64_value":              int64(6400000000),
	"float32_value":            float32(32.5),
	"float64_value":            float64(64.6464),
	"boolean":                  true,
	"timestamp_value":          arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"string_value":             "test_string",
	"int_value":                int64(100),       // promoted from int → long
	"float_value":              float64(64.6464), // promoted from float → double
	"decimal_value":            float64(-98765432109876.5432),
	"col_included":             int32(102), // new field
	"int32_edge":               int32(2147483647),
	"int64_edge":               int64(9223372036854775807),
	"float32_max":              float32(-math.MaxFloat32),
	"float32_tiny":             float32(-1.4e-45),
	"float64_max":              float64(-1.7976931348623157e308),
	"float64_tiny":             float64(-5e-324),
	"float64_negzero":          float64(0),
	"string_empty":             "x",
	"string_special":           "",
	"union_val_to_null_int":    nil,
	"union_val_to_null_string": nil,
	"record_value":             `{"a":2,"b":"y"}`,
	"array_value":              "[3]",
	"map_value":                "v2",
	"enum_value":               "BLUE",
}

var KafkaToDestinationAvroSchema = map[string]string{
	"int32_value":              "int",
	"int64_value":              "bigint",
	"float32_value":            "float",
	"float64_value":            "double",
	"boolean":                  "boolean",
	"timestamp_value":          "timestamp",
	"int_value":                "int",
	"float_value":              "float",
	"decimal_value":            "double",
	"string_value":             "string",
	"int32_edge":               "int",
	"int64_edge":               "bigint",
	"float32_max":              "float",
	"float32_tiny":             "float",
	"float64_max":              "double",
	"float64_tiny":             "double",
	"float64_negzero":          "double",
	"string_empty":             "string",
	"string_special":           "string",
	"union_val_to_null_int":    "int",
	"union_val_to_null_string": "string",
	"record_value":             "string",
	"array_value":              "string",
	"map_value":                "string",
	"enum_value":               "string",
}

var UpdatedKafkaToDestinationAvroSchema = map[string]string{
	"int32_value":              "int",
	"int64_value":              "bigint",
	"float32_value":            "float",
	"float64_value":            "double",
	"boolean":                  "boolean",
	"timestamp_value":          "timestamp",
	"string_value":             "string",
	"int_value":                "bigint",
	"float_value":              "double",
	"decimal_value":            "double",
	"col_included":             "int",
	"int32_edge":               "int",
	"int64_edge":               "bigint",
	"float32_max":              "float",
	"float32_tiny":             "float",
	"float64_max":              "double",
	"float64_tiny":             "double",
	"float64_negzero":          "double",
	"string_empty":             "string",
	"string_special":           "string",
	"union_val_to_null_int":    "int",
	"union_val_to_null_string": "string",
	"record_value":             "string",
	"array_value":              "string",
	"map_value":                "string",
	"enum_value":               "string",
}

var ExpectedKafkaDefaultCDCColumnsSchema = map[string]string{
	"_kafka_key":       "string",
	"_kafka_offset":    "bigint",
	"_kafka_partition": "int",
	"_kafka_timestamp": "timestamp",
	"_op_type":         "string",
	"_cdc_timestamp":   "timestamp",
	"_olake_id":        "string",
	"_olake_timestamp": "timestamp",
}

// KafkaTypeMapping maps the source types the Kafka JSON and Avro schemas declare to the type they land as in
// the destination. A declared type missing here fails the suite with "No mapping defined".
var KafkaTypeMapping = map[string]string{
	"bigint":    "bigint",
	"boolean":   "boolean",
	"double":    "double",
	"float":     "float",
	"int":       "int",
	"string":    "string",
	"timestamp": "timestamp",
}
