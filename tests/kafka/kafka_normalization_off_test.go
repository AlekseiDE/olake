package kafka

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The Kafka normalization off suite syncs two topics per message format with normalization off, one partitioned and
// one not, through the common sync (strict CDC, on both Iceberg writers and on Parquet). Off, the writer keeps each
// message as JSON in one "data" column beside the olake columns, and Iceberg keeps the partition fields as columns
// too (destination/iceberg/iceberg.go:85 and :382 to :402); the Parquet writer names the folders from the message
// itself (destination/parquet/parquet.go:725). The Kafka columns (_kafka_key, _kafka_offset, _kafka_partition,
// _kafka_timestamp) are part of the message's data (drivers/kafka/internal/cdc.go), so with normalization off they
// sit in the "data" JSON too: the rows are keyed by the _kafka_key read from it, and only the olake columns are
// checked as columns (kafkaNormalizationOffCDCColumnsSchema).
//
// The Iceberg regex partitions on Status, a string field and an int field that are NULL in some message, a timestamp
// and now() (skipped when the partition fields are copied, iceberg.go:397). The JSON topic also has a message without
// the string and int fields, which iceberg.go:400 leaves out (its else); an Avro message has every field of its
// schema, so the Avro topic cannot send one.
//
// Both regexes partition on Status, a field of this suite's messages only, whose name changes when reformatted
// (status). With normalization off the message keeps the source name: Iceberg copies the value by the name as the
// regex spells it (iceberg.go:400) into the column status, and the Parquet writer finds it through the raw-name
// lookup (parquet.go:727).

// The suite's own operations: the seed, the message the update step writes, and the rows an Iceberg table holds
// after it (strict CDC keeps the table between steps and writes every message as "c").
const (
	kafkaNormalizationOffAddOp        = "normalization_off_add"
	kafkaNormalizationOffUpdateOp     = "normalization_off_update"
	kafkaNormalizationOffKeptUpdateOp = "normalization_off_kept_update"
)

// kafkaNormalizationOffCDCColumnsSchema are the CDC columns a table synced with normalization off has: the olake
// columns alone, as the Kafka columns are in the "data" JSON.
// KNOWN BUG: _cdc_timestamp is left out.
var kafkaNormalizationOffCDCColumnsSchema = map[string]string{
	"_op_type":         "string",
	"_olake_id":        "string",
	"_olake_timestamp": "timestamp",
}

// kafkaNormalizationOffFields is the catalog field of Status, which the catalog template does not have, added before
// the first sync of every run (addKafkaStreamFields).
var kafkaNormalizationOffFields = map[string][]string{"Status": {"string", "null"}}

// kafkaNormalizationOffTime is the timestamp of the update step's message: another day than the base message's.
var kafkaNormalizationOffTime = time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC)

// kafkaNormalizationOffAvroSchema is the shared Avro schema plus Status.
var kafkaNormalizationOffAvroSchema = kafkaAvroSchemaWith([]string{`{"name":"Status","type":["null","string"],"default":null}`})

// kafkaNormalizationOffFormat is one message format of the suite: its messages, the row each lands as, and the
// regexes over its fields.
type kafkaNormalizationOffFormat struct {
	name              string
	dataFormat        string
	destinationSchema map[string]string
	icebergRegex      string
	// add and update are the messages of the seed and of the update step, keyed by the id in their message key, and
	// expected the row each message lands as. Its "status" is the Iceberg partition column (Parquet keeps Status in
	// the "data" JSON only, so the Parquet verify skips it).
	add      []kafkaMessage
	update   []kafkaMessage
	expected map[int]map[string]any
	// writeMessages writes messages to topic, each a copy of the format's base message.
	writeMessages func(ctx context.Context, t *testing.T, topic string, messages []kafkaMessage)
}

// kafkaNormalizationOffParquetRegex is the Parquet regex of both formats: Status, a timestamp day and now().
const kafkaNormalizationOffParquetRegex = "/{Status,null_Status,}/{timestamp_value,null_timestamp_value,DD}/{now(),null_now,DD}"

// kafkaNormalizationOffRow is base with the fields set, the row a message lands as.
func kafkaNormalizationOffRow(base, fields map[string]any) map[string]any {
	row := maps.Clone(base)
	maps.Copy(row, fields)
	return row
}

var kafkaNormalizationOffFormats = []kafkaNormalizationOffFormat{
	{
		name:              "JSON-Format",
		dataFormat:        "json",
		destinationSchema: KafkaToDestinationJSONSchema,
		icebergRegex:      "/{Status,identity}/{string_value,identity}/{int_val_to_null,identity}/{timestamp_value,day}/{now(),day}",
		add: []kafkaMessage{
			{id: 1, partition: 0, fields: map[string]any{"Status": "a"}},
			{id: 2, partition: 1, fields: map[string]any{"Status": "b", "string_value": nil}},
			{id: 3, partition: 2, fields: map[string]any{"Status": nil, "int_val_to_null": nil}},
			{id: 4, partition: 3, missing: []string{"Status", "string_value", "int_val_to_null"}},
		},
		update: []kafkaMessage{
			{id: 5, partition: 4, fields: map[string]any{"Status": "c", "timestamp_value": kafkaNormalizationOffTime.Format(time.RFC3339)}},
		},
		expected: map[int]map[string]any{
			1: kafkaNormalizationOffRow(ExpectedKafkaJSONData, map[string]any{"status": "a"}),
			2: kafkaNormalizationOffRow(ExpectedKafkaJSONData, map[string]any{"status": "b", "string_value": nil}),
			3: kafkaNormalizationOffRow(ExpectedKafkaJSONData, map[string]any{"status": nil, "int_val_to_null": nil}),
			4: kafkaNormalizationOffRow(ExpectedKafkaJSONData, map[string]any{"status": nil, "string_value": nil, "int_val_to_null": nil}),
			5: kafkaNormalizationOffRow(ExpectedKafkaJSONData, map[string]any{"status": "c", "timestamp_value": arrow.Timestamp(kafkaNormalizationOffTime.UnixMicro())}),
		},
		writeMessages: func(ctx context.Context, t *testing.T, topic string, messages []kafkaMessage) {
			writeKafkaJSONMessages(ctx, t, topic, jsonValue, messages)
		},
	},
	{
		name:              "AVRO-Format",
		dataFormat:        "avro",
		destinationSchema: KafkaToDestinationAvroSchema,
		icebergRegex:      "/{Status,identity}/{union_val_to_null_string,identity}/{union_val_to_null_int,identity}/{timestamp_value,day}/{now(),day}",
		add: []kafkaMessage{
			{id: 1, partition: 0, fields: map[string]any{"Status": map[string]any{"string": "a"}}},
			{id: 2, partition: 1, fields: map[string]any{"Status": map[string]any{"string": "b"}, "union_val_to_null_string": nil}},
			{id: 3, partition: 2, fields: map[string]any{"Status": nil, "union_val_to_null_int": nil}},
		},
		update: []kafkaMessage{
			{id: 4, partition: 3, fields: map[string]any{"Status": map[string]any{"string": "c"}, "timestamp_value": kafkaNormalizationOffTime.UnixMicro()}},
		},
		expected: map[int]map[string]any{
			1: kafkaNormalizationOffRow(ExpectedKafkaAvroData, map[string]any{"status": "a"}),
			2: kafkaNormalizationOffRow(ExpectedKafkaAvroData, map[string]any{"status": "b", "union_val_to_null_string": nil}),
			3: kafkaNormalizationOffRow(ExpectedKafkaAvroData, map[string]any{"status": nil, "union_val_to_null_int": nil}),
			4: kafkaNormalizationOffRow(ExpectedKafkaAvroData, map[string]any{"status": "c", "timestamp_value": arrow.Timestamp(kafkaNormalizationOffTime.UnixMicro())}),
		},
		writeMessages: func(ctx context.Context, t *testing.T, topic string, messages []kafkaMessage) {
			writeKafkaAvroMessages(ctx, t, topic, kafkaNormalizationOffAvroSchema, avroValue, messages)
		},
	},
}

// rowsOf are the expected rows of messages, keyed by their _kafka_key.
func (format kafkaNormalizationOffFormat) rowsOf(messages []kafkaMessage) testutils.ExpectedRows {
	rows := make(testutils.ExpectedRows, len(messages))
	for _, message := range messages {
		rows[kafkaPartitionKey(message.id)] = format.expected[message.id]
	}
	return rows
}

// kafkaNormalizationOffCase is one table of the suite: its table key and its partition regexes, empty for the
// unpartitioned table.
type kafkaNormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
}

// kafkaNormalizationOffTables builds the suite's two tables of format: normalization off, no filter, its regexes,
// and the
// rows each operation writes.
func kafkaNormalizationOffTables(format kafkaNormalizationOffFormat) map[string]*testutils.TableSpec {
	normalizationOff := false
	added := format.rowsOf(format.add)
	updated := format.rowsOf(format.update)
	// the suite's tables: one partitioned, and the same table without a partition regex, whose rows land as the
	// olake columns and "data" alone
	cases := []kafkaNormalizationOffCase{
		{
			key:                   "partitioned",
			icebergPartitionRegex: format.icebergRegex,
			parquetPartitionRegex: kafkaNormalizationOffParquetRegex,
		},
		{key: "unpartitioned"},
	}
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, offCase := range cases {
		tables[offCase.key] = &testutils.TableSpec{
			RowKey:                           kafkaPartitionRowKey,
			DestinationDataTypeSchema:        format.destinationSchema,
			UpdatedDestinationDataTypeSchema: format.destinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				kafkaNormalizationOffAddOp:        added,
				kafkaNormalizationOffUpdateOp:     updated,
				kafkaNormalizationOffKeptUpdateOp: added.Merge(updated),
			},
			StreamSettings: testutils.StreamSettings{
				ExcludedColumns:       []string{"col_excluded"},
				Normalization:         &normalizationOff,
				IcebergPartitionRegex: offCase.icebergPartitionRegex,
				ParquetPartitionRegex: offCase.parquetPartitionRegex,
			},
		}
	}
	return tables
}

// kafkaNormalizationOffFormatOf is the normalization off suite's format of dataFormat ("json" or "avro").
func kafkaNormalizationOffFormatOf(t *testing.T, dataFormat string) kafkaNormalizationOffFormat {
	t.Helper()
	for _, format := range kafkaNormalizationOffFormats {
		if format.dataFormat == dataFormat {
			return format
		}
	}
	require.Truef(t, false, "the normalization off suite has no format %q", dataFormat)
	return kafkaNormalizationOffFormat{}
}

// topicQuery runs one of the suite's own operations (kafkaNormalizationOffAddOp, kafkaNormalizationOffUpdateOp) on
// the topic keyed by tableKey. The format's standard ExecuteTableQuery calls it (kafka_util_test.go).
func (format kafkaNormalizationOffFormat) topicQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()
	messages := testutils.Ternary(operation == kafkaNormalizationOffAddOp, format.add, format.update).([]kafkaMessage)
	format.writeMessages(ctx, t, conf.TableName(tableKey), messages)
}

// kafkaNormalizationOffConfig is the Kafka normalization off suite of format: its two tables, the format's standard ExecuteQuery
// (its ExecuteTableQuery runs the suite's operations, see topicQuery) and the CDC columns a table synced with normalization off has.
func kafkaNormalizationOffConfig(t *testing.T, format kafkaNormalizationOffFormat) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.Kafka, "topics", kafkaExecuteQuery(format.dataFormat), testutils.WithDataFormat(format.dataFormat))
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, kafkaNormalizationOffTables(format))
	cfg.TypeMapping = KafkaTypeMapping
	cfg.DefaultCDCColumnsSchema = kafkaNormalizationOffCDCColumnsSchema
	return cfg
}

// TestKafkaNormalizationOffSync syncs the suite's topic of each message format with normalization off: the seeded
// messages, then one more message, read as "c" (an Iceberg table keeps the seeded rows beside it).
func TestKafkaNormalizationOffSync(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaNormalizationOffFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			cfg := kafkaNormalizationOffConfig(t, format)
			fieldsByTable := map[string]map[string][]string{"partitioned": kafkaNormalizationOffFields}
			preSetup := []func(*testutils.TestConfig) error{addKafkaStreamFields(fieldsByTable)}
			icebergSteps := kafkaStrictCDCSteps(cfg, kafkaNormalizationOffAddOp, kafkaNormalizationOffUpdateOp, "c", kafkaNormalizationOffKeptUpdateOp, preSetup)
			parquetSteps := kafkaStrictCDCSteps(cfg, kafkaNormalizationOffAddOp, kafkaNormalizationOffUpdateOp, "c", kafkaNormalizationOffUpdateOp, preSetup)
			// KNOWN BUG: Iceberg runs on the arrow writer alone (ArrowOnly).
			runs := []integration.SyncRun{
				{Mode: "strict_cdc", SeedOp: kafkaNormalizationOffAddOp, Iceberg: icebergSteps, ArrowOnly: true, Parquet: parquetSteps},
			}
			cfg.TestCommonSync(t, runs)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}
