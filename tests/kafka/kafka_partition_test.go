package kafka

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/linkedin/goavro/v2"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The Kafka partition suite syncs three topics per message format, t1 to t3, each with its own partition regexes,
// through the common sync: strict CDC in append mode on both Iceberg writers and on Parquet, then strict CDC in upsert
// mode (dedup key _kafka_key) on Iceberg, once with update_type dv and once with the default, positional deletes
// (Kafka has no equality upsert: drivers/kafka/internal/kafka.go, SupportedUpdateTypes). The three tables are the
// fewest that reach every partition branch a Kafka sync can reach: the Parquet writer needs three whole-regex shapes
// (a full regex, an empty one and one whose every group is dropped), and the Iceberg transforms fit into those three
// tables. Normalization off is TestKafkaNormalizationOffSync (kafka_normalization_off_test.go).
//
// A Kafka message cannot be changed or deleted, and every message of a topic carries the same body unless a test
// gives it another, so each message carries a key of its own, {"id":N}, which the driver stores as that same JSON
// text in _kafka_key (cdc.go, canonicalizeKafkaKey), and the rows are keyed by it. Each topic holds the base message
// (the format's standard message, key 1) and one seeded message per field its Iceberg regex partitions on
// (integration.PartitionRows), keyed from integration.PartitionSeedID and spread over the topic's partitions. The
// update step writes one new message per seeded message carrying the next seeded message's values (a move,
// integration.PartitionMoveTarget): in append mode under a new key (integration.PartitionMovedCursor onwards), read
// as "c" beside the seeded rows; in upsert mode under the seeded message's own key, so each move replaces its row in
// another partition.

// kafkaPartitionRowKey is the column the partition suites' rows are keyed by, and the upsert runs' dedup key.
const kafkaPartitionRowKey = "_kafka_key"

// kafkaPartitionBaseID is the id in the key of the base message, the one every seeded message is a copy of.
const kafkaPartitionBaseID = 1

// The partition suites' own operations beside integration.PartitionAddOp and integration.PartitionUpdateOp (the
// append move, under new keys).
const (
	// kafkaPartitionUpsertUpdateOp is the upsert move: the same messages as integration.PartitionUpdateOp, under the
	// seeded messages' own keys.
	kafkaPartitionUpsertUpdateOp = "partition_upsert_update"
	// kafkaPartitionKeptUpdateOp names the rows an Iceberg table holds after the append move: strict CDC keeps the
	// table between steps and writes every message as "c", so the verify reads the seeded rows and the moved rows.
	kafkaPartitionKeptUpdateOp = "partition_kept_update"
)

// kafkaPartitionKey is the message key, and the _kafka_key, of the message with the given id.
func kafkaPartitionKey(id int) string {
	return fmt.Sprintf(`{"id":%d}`, id)
}

// kafkaPartitionSeedKey is the row key of seeded message i.
func kafkaPartitionSeedKey(i int) any {
	return kafkaPartitionKey(integration.PartitionSeedID + i)
}

// kafkaPartitionMovedKey is the row key of the append move of seeded message i.
func kafkaPartitionMovedKey(i int) any {
	return kafkaPartitionKey(integration.PartitionMovedCursor + i)
}

// kafkaPartitionOf is the Kafka partition of seeded message i and of its moves: the base message is on partition 0,
// and the seeded messages go round the topic's partitions after it, so every partition holds messages.
func kafkaPartitionOf(i int) int32 {
	return int32((i + 1) % partitionCount)
}

// kafkaPartitionTime is the seeded value of the timestamp fields: a leap day after 1970 and before year 2200, so a
// mismatch is a transform that differs from Iceberg's and not a writer limit on far or pre-epoch dates.
var kafkaPartitionTime = time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC)

// KNOWN BUG: no message holds the zero time.

// kafkaJSONPartitionSeed holds, for each field a JSON partition regex names, its seeded value: the value the message
// carries and the value the destination returns (nil when not checked). Every value differs from the base message's,
// so the seeded row lands in another partition, and none is longer than the base value (MinIO's 1024 byte key limit);
// the truncated string_special gets a value no longer than the width, so the seeded row takes the "not cut" side of
// truncate while the base message's long value takes the "cut" side. ts_val_to_null and int_val_to_null are seeded
// NULL (a nil Source writes JSON null), so the Parquet groups with a default have a NULL to name.
var kafkaJSONPartitionSeed = map[string]integration.PartitionValue{
	"int_value":             {Source: 7, Expected: int64(7)},
	"int_edge":              {Source: -1, Expected: int64(-1)},
	"int_zero":              {Source: 150, Expected: int64(150)},
	"float_value":           {Source: 1.5, Expected: 1.5},
	"float_max":             {Source: -math.MaxFloat64, Expected: -math.MaxFloat64},
	"float_tiny":            {Source: 2.2250738585072014e-308, Expected: 2.2250738585072014e-308},
	"float_negzero":         {Source: 1.5, Expected: 1.5},
	"boolean":               {Source: false, Expected: false},
	"string_value":          {Source: "abc", Expected: "abc"},
	"string_empty":          {Source: "x", Expected: "x"},
	"string_special":        {Source: "ab", Expected: "ab"},
	"timestamp_value":       {Source: kafkaPartitionTime.Format(time.RFC3339), Expected: arrow.Timestamp(kafkaPartitionTime.UnixMicro())},
	"timestamp_micro_value": {Source: "2024-02-29T23:59:59.999999Z", Expected: arrow.Timestamp(kafkaPartitionTime.Add(999999 * time.Microsecond).UnixMicro())},
	// the offset field is spelled with a zone, like the base message's
	"ts_offset":       {Source: "2025-01-01T00:00:00+00:00", Expected: arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"ts_val_to_null":  {Source: nil, Expected: nil},
	"int_val_to_null": {Source: nil, Expected: nil},
	// the seeded value of the void field is not checked (see t3)
	"bool_val_to_null": {Source: false, Expected: nil},
	// t3's own field (kafkaStatusField)
	"Status": {Source: "b", Expected: "b"},
}

// kafkaAvroPartitionSchema is the shared Avro schema plus three nullable timestamp fields, ts_a, ts_b and ts_c, so
// each time unit has a timestamp field of its own. The partition topics register it from their first message: the
// partition spec is built when the table is created, so a field that appears only in a later sync cannot be a
// partition field ("Cannot find source column").
var kafkaAvroPartitionSchema = kafkaAvroSchemaWith([]string{
	`{"name":"ts_a","type":["null",{"type":"long","logicalType":"timestamp-micros"}],"default":null}`,
	`{"name":"ts_b","type":["null",{"type":"long","logicalType":"timestamp-micros"}],"default":null}`,
	`{"name":"ts_c","type":["null",{"type":"long","logicalType":"timestamp-micros"}],"default":null}`,
})

// kafkaAvroPartitionFields are the catalog fields of the timestamps kafkaAvroPartitionSchema adds: the catalog is
// rendered from the committed template, which does not have them, and the table is created from the catalog's schema
// (destination/iceberg/iceberg.go, Setup), so they are added before the first sync (addKafkaStreamFields).
var kafkaAvroPartitionFields = map[string][]string{
	"ts_a": {"timestamp", "null"},
	"ts_b": {"timestamp", "null"},
	"ts_c": {"timestamp", "null"},
}

// kafkaAvroTimestampUnion is a value of a nullable timestamp field of kafkaAvroPartitionSchema as the codec takes it:
// a union holds its value under its branch's name.
func kafkaAvroTimestampUnion(ts time.Time) map[string]any {
	return map[string]any{"long.timestamp-micros": ts.UnixMicro()}
}

// kafkaAvroPartitionBase is the base Avro message: the shared message with the three added timestamps.
var kafkaAvroPartitionBase = func() map[string]any {
	value := maps.Clone(avroValue)
	base := time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC)
	for field := range kafkaAvroPartitionFields {
		value[field] = kafkaAvroTimestampUnion(base)
	}
	return value
}()

// kafkaAvroPartitionExpected is the row the base Avro message lands as.
var kafkaAvroPartitionExpected = func() map[string]any {
	row := maps.Clone(ExpectedKafkaAvroData)
	for field := range kafkaAvroPartitionFields {
		row[field] = arrow.Timestamp(time.Date(2026, 3, 22, 14, 30, 0, 0, time.UTC).UnixMicro())
	}
	return row
}()

// kafkaAvroPartitionDestinationSchema is the destination types of the Avro partition topics.
var kafkaAvroPartitionDestinationSchema = func() map[string]string {
	schema := maps.Clone(KafkaToDestinationAvroSchema)
	for field := range kafkaAvroPartitionFields {
		schema[field] = "timestamp"
	}
	return schema
}()

// kafkaAvroPartitionSeed is kafkaJSONPartitionSeed for the Avro schema: the sources are the Go values the codec
// encodes. ts_c and union_val_to_null_int are seeded NULL, for the Parquet groups with a default.
var kafkaAvroPartitionSeed = map[string]integration.PartitionValue{
	"int32_value":     {Source: int32(7), Expected: int32(7)},
	"int64_value":     {Source: int64(7), Expected: int64(7)},
	"int32_edge":      {Source: int32(-1), Expected: int32(-1)},
	"int64_edge":      {Source: int64(-1), Expected: int64(-1)},
	"float32_value":   {Source: float32(1.5), Expected: float32(1.5)},
	"float32_max":     {Source: float32(-math.MaxFloat32), Expected: float32(-math.MaxFloat32)},
	"float32_tiny":    {Source: float32(1.17549435e-38), Expected: float32(1.17549435e-38)},
	"float64_value":   {Source: 1.5, Expected: 1.5},
	"float64_max":     {Source: -math.MaxFloat64, Expected: -math.MaxFloat64},
	"float64_tiny":    {Source: 2.2250738585072014e-308, Expected: 2.2250738585072014e-308},
	"float64_negzero": {Source: 1.5, Expected: 1.5},
	"boolean":         {Source: false, Expected: false},
	"string_value":    {Source: "abc", Expected: "abc"},
	"string_empty":    {Source: "x", Expected: "x"},
	"string_special":  {Source: "ab", Expected: "ab"},
	"timestamp_value": {Source: kafkaPartitionTime.UnixMicro(), Expected: arrow.Timestamp(kafkaPartitionTime.UnixMicro())},
	"ts_a":            {Source: kafkaAvroTimestampUnion(kafkaPartitionTime), Expected: arrow.Timestamp(kafkaPartitionTime.UnixMicro())},
	"ts_b":            {Source: kafkaAvroTimestampUnion(kafkaPartitionTime), Expected: arrow.Timestamp(kafkaPartitionTime.UnixMicro())},
	"ts_c":            {Source: nil, Expected: nil},
	// the seeded value of the void field is not checked (see t3)
	"union_val_to_null_int": {Source: nil, Expected: nil},
	// t3's own field (kafkaStatusField)
	"Status": {Source: map[string]any{"string": "b"}, Expected: "b"},
}

// kafkaStatusField is a string field of t3's messages only, whose name has a capital letter: with
// use_source_column_names on, the destination keeps it as Status (types/stream_configured.go:132) instead of the
// reformatted status, so t3 partitions on it and its rows name it so. It is t3's alone, so t1 and t2 keep the shared
// message and catalog.
const kafkaStatusField = "Status"

// kafkaStatusCatalogField is the catalog field of Status, which the catalog template does not have.
var kafkaStatusCatalogField = map[string][]string{kafkaStatusField: {"string", "null"}}

// kafkaAvroPartitionStatusSchema is kafkaAvroPartitionSchema plus Status, the schema of the Avro t3 topic.
var kafkaAvroPartitionStatusSchema = kafkaAvroSchemaWith([]string{
	`{"name":"ts_a","type":["null",{"type":"long","logicalType":"timestamp-micros"}],"default":null}`,
	`{"name":"ts_b","type":["null",{"type":"long","logicalType":"timestamp-micros"}],"default":null}`,
	`{"name":"ts_c","type":["null",{"type":"long","logicalType":"timestamp-micros"}],"default":null}`,
	`{"name":"Status","type":["null","string"],"default":null}`,
})

// kafkaPartitionCase is one topic of the suite: its key and its settings beyond the shared ones.
type kafkaPartitionCase struct {
	key                  string
	icebergRegex         string
	parquetRegex         string
	useSourceColumnNames bool
	// unchecked are the fields no row of the table checks: the void field (see t3).
	unchecked []string
	// baseFields are fields every message of this table carries beyond the format's base message, each with the
	// value the destination returns; catalogFields are their catalog types, added before the first sync; avroSchema,
	// when set, is the Avro schema of this table's topic, which must have them.
	baseFields    map[string]integration.PartitionValue
	catalogFields map[string][]string
	avroSchema    string
}

// kafkaJSONPartitionCases are the JSON suite's tables. A field appears at most once in an Iceberg regex, because the
// update step sets every partition field once; each time unit therefore uses its own timestamp field (Iceberg also
// refuses two time transforms on one field).
var kafkaJSONPartitionCases = []kafkaPartitionCase{
	{
		// identity on every type but timestamps, a NULL under identity (int_val_to_null), and the four time units. Its
		// Parquet regex holds every Parquet branch but the two
		// whole-regex ones: the five granularities, a granularity the writer does not know (QQ), a granularity on a
		// value that is not a timestamp, a group with fewer than three parts, an empty default, a NULL with a default,
		// a value as it is, and now().
		key: "t1",
		icebergRegex: "/{int_value,identity}/{int_edge,identity}/{float_value,identity}/{float_max,identity}" +
			"/{float_tiny,identity}/{float_negzero,identity}/{boolean,identity}" +
			"/{string_value,identity}/{string_empty,identity}/{int_val_to_null,identity}" +
			"/{timestamp_value,year}/{timestamp_micro_value,month}/{ts_offset,day}/{ts_val_to_null,hour}",
		parquetRegex: "/{timestamp_value,null_timestamp_value,YYYY}/{timestamp_value,null_timestamp_value,MM}" +
			"/{timestamp_value,null_timestamp_value,HH}/{ts_offset,null_ts_offset,WW}" +
			"/{ts_offset,null_ts_offset,DD}/{timestamp_value,null_timestamp_value,QQ}" +
			"/{int_value,null_int_value,DD}/{string_value,x}/{ts_val_to_null,,}" +
			"/{int_val_to_null,null_int_val_to_null,}/{now(),null_now,DD}",
	},
	{
		// bucket and truncate, on different fields of each type. int_zero's seed (150) truncates to another value
		// than the base message's 0; string_special is cut on the base message and not cut on its seeded message.
		// Unpartitioned in Parquet (the empty regex).
		key: "t2",
		icebergRegex: "/{int_value,bucket[4]}/{int_edge,bucket[8]}/{string_value,bucket[8]}" +
			"/{string_empty,bucket[8]}/{timestamp_value,bucket[4]}" +
			"/{int_zero,truncate[100]}/{string_special,truncate[3]}",
		parquetRegex: "",
	},
	{
		// identity on timestamps and on Status, void, now() and use_source_column_names, which keeps the partition
		// field and column Status as they are (kafkaStatusField). KNOWN BUG: the spec check expects
		// identity for void, and no row checks the void column. Its Parquet regex is one group with fewer than three
		// parts and no leading "/": the groups leave nothing, so the result is empty and the files land in the table
		// folder (parquet.go:736).
		key: "t3",
		icebergRegex: "/{ts_offset,identity}/{timestamp_micro_value,identity}/{Status,identity}" +
			"/{bool_val_to_null,void}/{now(),day}",
		parquetRegex:         "{string_value,x}",
		useSourceColumnNames: true,
		unchecked:            []string{"bool_val_to_null"},
		baseFields:           map[string]integration.PartitionValue{kafkaStatusField: {Source: "a", Expected: "a"}},
		catalogFields:        kafkaStatusCatalogField,
	},
}

// kafkaAvroPartitionCases are the Avro suite's tables, with the layout of kafkaJSONPartitionCases. int32_edge and
// int64_edge hold the type minimum in the base message, so they stay under bucket: truncate's formula wraps around
// for them (transforms.go:260 and :269).
var kafkaAvroPartitionCases = []kafkaPartitionCase{
	{
		key: "t1",
		icebergRegex: "/{int32_value,identity}/{int64_value,identity}/{float32_value,identity}" +
			"/{float32_max,identity}/{float32_tiny,identity}/{float64_value,identity}" +
			"/{float64_max,identity}/{float64_tiny,identity}/{float64_negzero,identity}" +
			"/{boolean,identity}/{string_value,identity}/{string_empty,identity}" +
			"/{union_val_to_null_int,identity}" +
			"/{timestamp_value,year}/{ts_a,month}/{ts_b,day}/{ts_c,hour}",
		parquetRegex: "/{timestamp_value,null_timestamp_value,YYYY}/{timestamp_value,null_timestamp_value,MM}" +
			"/{timestamp_value,null_timestamp_value,HH}/{ts_b,null_ts_b,WW}" +
			"/{ts_b,null_ts_b,DD}/{timestamp_value,null_timestamp_value,QQ}" +
			"/{int32_value,null_int32_value,DD}/{string_value,x}/{ts_c,,}" +
			"/{union_val_to_null_int,null_union_val_to_null_int,}/{now(),null_now,DD}",
	},
	{
		key: "t2",
		icebergRegex: "/{int32_edge,bucket[4]}/{int64_edge,bucket[8]}/{string_value,bucket[8]}" +
			"/{string_empty,bucket[8]}/{timestamp_value,bucket[4]}" +
			"/{int32_value,truncate[10]}/{int64_value,truncate[100]}/{string_special,truncate[3]}",
		parquetRegex: "",
	},
	{
		key: "t3",
		icebergRegex: "/{timestamp_value,identity}/{ts_a,identity}/{Status,identity}" +
			"/{union_val_to_null_int,void}/{now(),day}",
		parquetRegex:         "{string_value,x}",
		useSourceColumnNames: true,
		unchecked:            []string{"union_val_to_null_int"},
		baseFields:           map[string]integration.PartitionValue{kafkaStatusField: {Source: map[string]any{"string": "a"}, Expected: "a"}},
		catalogFields:        kafkaStatusCatalogField,
		avroSchema:           kafkaAvroPartitionStatusSchema,
	},
}

// kafkaMessage is one message a suite's own operation writes: the id of its key, its Kafka partition, the fields it
// sets beyond the format's base message (a nil value writes NULL) and, for JSON, the fields it leaves out.
type kafkaMessage struct {
	id        int
	partition int32
	fields    map[string]any
	missing   []string
}

// kafkaPartitionFormat is one message format of the suite.
type kafkaPartitionFormat struct {
	name       string
	dataFormat string
	cases      []kafkaPartitionCase
	seed       map[string]integration.PartitionValue
	// expected is the row the base message lands as, and destinationSchema the destination types.
	expected          map[string]any
	destinationSchema map[string]string
	// catalogFields are the fields the catalog template does not have, added to every table before the first sync of
	// every run.
	catalogFields map[string][]string
	// writeMessages writes the messages of a partition operation to the topic of partitionCase, each a copy of the
	// base message.
	writeMessages func(ctx context.Context, t *testing.T, topic string, partitionCase kafkaPartitionCase, messages []kafkaMessage)
}

var kafkaPartitionFormats = []kafkaPartitionFormat{
	{
		name:              "JSON-Format",
		dataFormat:        "json",
		cases:             kafkaJSONPartitionCases,
		seed:              kafkaJSONPartitionSeed,
		expected:          ExpectedKafkaJSONData,
		destinationSchema: KafkaToDestinationJSONSchema,
		writeMessages:     writeKafkaJSONPartitionMessages,
	},
	{
		name:              "AVRO-Format",
		dataFormat:        "avro",
		cases:             kafkaAvroPartitionCases,
		seed:              kafkaAvroPartitionSeed,
		expected:          kafkaAvroPartitionExpected,
		destinationSchema: kafkaAvroPartitionDestinationSchema,
		catalogFields:     kafkaAvroPartitionFields,
		writeMessages:     writeKafkaAvroPartitionMessages,
	},
}

// caseOf is the format's table with the given key.
func (format kafkaPartitionFormat) caseOf(t *testing.T, tableKey string) kafkaPartitionCase {
	t.Helper()
	for _, partitionCase := range format.cases {
		if partitionCase.key == tableKey {
			return partitionCase
		}
	}
	require.Truef(t, false, "the %s partition suite has no table %q", format.name, tableKey)
	return kafkaPartitionCase{}
}

// kafkaPartitionTables builds one complete table per case of format: its settings (no filter), the destination types
// and the rows of each operation. integration.PartitionAddOp writes the base message and the seeded messages;
// integration.PartitionUpdateOp writes the append moves under new keys, which an Iceberg table holds beside the
// seeded rows (kafkaPartitionKeptUpdateOp); kafkaPartitionUpsertUpdateOp writes the upsert moves.
func kafkaPartitionTables(t *testing.T, format kafkaPartitionFormat) map[string]*testutils.TableSpec {
	t.Helper()
	tables := make(map[string]*testutils.TableSpec, len(format.cases))
	for _, partitionCase := range format.cases {
		settings := testutils.StreamSettings{
			ExcludedColumns:       []string{"col_excluded"},
			IcebergPartitionRegex: partitionCase.icebergRegex,
			ParquetPartitionRegex: partitionCase.parquetRegex,
			UseSourceColumnNames:  partitionCase.useSourceColumnNames,
		}
		base := maps.Clone(format.expected)
		for field, value := range partitionCase.baseFields {
			base[field] = value.Expected
		}
		for _, field := range partitionCase.unchecked {
			delete(base, field)
		}
		seed := format.seed
		seededRows := integration.PartitionRows(t, settings, seed)
		seededAdd, upsertMoved := integration.PartitionExpectedRows(base, seededRows, kafkaPartitionSeedKey)
		_, appendMoved := integration.PartitionExpectedRows(base, seededRows, kafkaPartitionMovedKey)

		baseKey := kafkaPartitionKey(kafkaPartitionBaseID)
		baseRow := testutils.RowsOf(base, []any{baseKey})
		expectedAdd := baseRow.Merge(seededAdd)

		tables[partitionCase.key] = &testutils.TableSpec{
			RowKey:                           kafkaPartitionRowKey,
			DestinationDataTypeSchema:        format.destinationSchema,
			UpdatedDestinationDataTypeSchema: format.destinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				integration.PartitionAddOp:    expectedAdd,
				integration.PartitionUpdateOp: appendMoved,
				kafkaPartitionKeptUpdateOp:    expectedAdd.Merge(appendMoved),
				kafkaPartitionUpsertUpdateOp:  upsertMoved,
			},
			StreamSettings: settings,
		}
	}
	return tables
}

// kafkaPartitionFormatOf is the partition suite's format of dataFormat ("json" or "avro").
func kafkaPartitionFormatOf(t *testing.T, dataFormat string) kafkaPartitionFormat {
	t.Helper()
	for _, format := range kafkaPartitionFormats {
		if format.dataFormat == dataFormat {
			return format
		}
	}
	require.Truef(t, false, "the partition suite has no format %q", dataFormat)
	return kafkaPartitionFormat{}
}

// topicQuery runs one of the partition suite's own operations (integration.PartitionAddOp,
// integration.PartitionUpdateOp, kafkaPartitionUpsertUpdateOp) on the topic keyed by tableKey. The format's standard
// ExecuteTableQuery calls it (kafka_util_test.go).
func (format kafkaPartitionFormat) topicQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()
	partitionCase := format.caseOf(t, tableKey)
	seed := format.seed
	rows := integration.PartitionRows(t, conf.Tables[tableKey].StreamSettings, seed)
	var messages []kafkaMessage
	switch operation {
	case integration.PartitionAddOp:
		baseFields := kafkaRowSources(partitionCase.baseFields)
		messages = append(messages, kafkaMessage{id: kafkaPartitionBaseID, partition: 0, fields: baseFields})
		for i, row := range rows {
			fields := kafkaRowSources(partitionCase.baseFields)
			maps.Copy(fields, kafkaRowSources(row))
			messages = append(messages, kafkaMessage{id: integration.PartitionSeedID + i, partition: kafkaPartitionOf(i), fields: fields})
		}
	default:
		firstID := testutils.Ternary(operation == integration.PartitionUpdateOp, integration.PartitionMovedCursor, integration.PartitionSeedID).(int)
		for i := range rows {
			target := integration.PartitionMoveTarget(rows, i)
			fields := kafkaRowSources(partitionCase.baseFields)
			maps.Copy(fields, kafkaRowSources(target))
			messages = append(messages, kafkaMessage{id: firstID + i, partition: kafkaPartitionOf(i), fields: fields})
		}
	}
	topic := conf.TableName(tableKey)
	format.writeMessages(ctx, t, topic, partitionCase, messages)
}

// writeKafkaRecords writes records to topic in order, each to its own Kafka partition, on the broker.
func writeKafkaRecords(ctx context.Context, t *testing.T, broker, topic string, records []*kgo.Record) {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.DefaultProduceTopic(topic),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	require.NoError(t, err)
	defer client.Close()
	for _, record := range records {
		writeMessagesWithRetry(ctx, t, client, record)
	}
	t.Logf("Added %d messages to topic '%s'", len(records), topic)
}

// kafkaRowSources are the values row gives its fields in the message.
func kafkaRowSources(row integration.PartitionRow) map[string]any {
	sources := make(map[string]any, len(row))
	for field, value := range row {
		sources[field] = value.Source
	}
	return sources
}

// kafkaJSONMessage is the JSON message base with fields set (a nil value writes JSON null) and the missing fields
// left out. Numbers keep the digits they have in base, so a value past int64 does not round.
func kafkaJSONMessage(t *testing.T, base []byte, fields map[string]any, missing []string) []byte {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(base))
	decoder.UseNumber()
	message := map[string]any{}
	require.NoError(t, decoder.Decode(&message), "failed to decode the base message")
	maps.Copy(message, fields)
	for _, field := range missing {
		delete(message, field)
	}
	encoded, err := json.Marshal(message)
	require.NoError(t, err, "failed to encode the message")
	return encoded
}

// writeKafkaJSONMessages writes each message as base with its fields, under its own key, to its partition.
func writeKafkaJSONMessages(ctx context.Context, t *testing.T, topic string, base []byte, messages []kafkaMessage) {
	t.Helper()
	records := make([]*kgo.Record, 0, len(messages))
	for _, message := range messages {
		value := kafkaJSONMessage(t, base, message.fields, message.missing)
		key := kafkaPartitionKey(message.id)
		records = append(records, &kgo.Record{Key: []byte(key), Value: value, Partition: message.partition})
	}
	writeKafkaRecords(ctx, t, kafkaJSONIntegrationBroker, topic, records)
}

// writeKafkaJSONPartitionMessages writes the partition messages as copies of jsonValue.
func writeKafkaJSONPartitionMessages(ctx context.Context, t *testing.T, topic string, _ kafkaPartitionCase, messages []kafkaMessage) {
	t.Helper()
	writeKafkaJSONMessages(ctx, t, topic, jsonValue, messages)
}

// kafkaAvroSchemaWith is the shared Avro schema (avroSchema) with fields added after its own.
func kafkaAvroSchemaWith(fields []string) string {
	var schema map[string]any
	if err := json.Unmarshal([]byte(avroSchema), &schema); err != nil {
		panic(fmt.Sprintf("failed to decode the shared Avro schema: %s", err))
	}
	schemaFields, ok := schema["fields"].([]any)
	if !ok {
		panic("the shared Avro schema has no fields")
	}
	for _, field := range fields {
		var decoded any
		if err := json.Unmarshal([]byte(field), &decoded); err != nil {
			panic(fmt.Sprintf("failed to decode the Avro field %s: %s", field, err))
		}
		schemaFields = append(schemaFields, decoded)
	}
	schema["fields"] = schemaFields
	encoded, err := json.Marshal(schema)
	if err != nil {
		panic(fmt.Sprintf("failed to encode the Avro schema: %s", err))
	}
	return string(encoded)
}

// kafkaAvroMessage is the Avro message base with fields set, in the Confluent wire format: a 0 byte, the 4 byte
// big-endian schema id, then the Avro binary body.
func kafkaAvroMessage(t *testing.T, codec *goavro.Codec, schemaID uint32, base, fields map[string]any) []byte {
	t.Helper()
	value := maps.Clone(base)
	maps.Copy(value, fields)
	body, err := codec.BinaryFromNative(nil, value)
	require.NoError(t, err, "failed to encode the Avro message (schema_id=%d)", schemaID)
	message := make([]byte, 5+len(body))
	binary.BigEndian.PutUint32(message[1:5], schemaID)
	copy(message[5:], body)
	return message
}

// writeKafkaAvroMessages registers schema for topic and writes each message as base with its fields, under its own
// key, to its partition. An Avro message has every field of its schema, so a message's missing fields are not used.
func writeKafkaAvroMessages(ctx context.Context, t *testing.T, topic, schema string, base map[string]any, messages []kafkaMessage) {
	t.Helper()
	codec, err := goavro.NewCodec(schema)
	require.NoError(t, err)
	schemaID := registerSchemaWithRetry(t, avroSchemaRegistryURL, topic, schema)
	records := make([]*kgo.Record, 0, len(messages))
	for _, message := range messages {
		value := kafkaAvroMessage(t, codec, schemaID, base, message.fields)
		key := kafkaPartitionKey(message.id)
		records = append(records, &kgo.Record{Key: []byte(key), Value: value, Partition: message.partition})
	}
	writeKafkaRecords(ctx, t, kafkaAvroIntegrationBroker, topic, records)
}

// writeKafkaAvroPartitionMessages writes the partition messages as copies of kafkaAvroPartitionBase, with the table's
// own schema when it has one and kafkaAvroPartitionSchema otherwise.
func writeKafkaAvroPartitionMessages(ctx context.Context, t *testing.T, topic string, partitionCase kafkaPartitionCase, messages []kafkaMessage) {
	t.Helper()
	schema := testutils.Ternary(partitionCase.avroSchema != "", partitionCase.avroSchema, kafkaAvroPartitionSchema).(string)
	writeKafkaAvroMessages(ctx, t, topic, schema, kafkaAvroPartitionBase, messages)
}

// addKafkaStreamFields adds fieldsByTable's fields, each with its catalog types, to the schema of its table's stream
// (keyed by table key): a PreSetup of a run's first step, after the catalog is rendered from the templates and before
// the first sync creates the table. Each field also joins the stream's selectable_columns and, when the selected entry
// lists its columns, that list: the list is written before this runs (excludeColumns), and with sync_new_columns a
// schema field it does not name counts as unselected (types/stream_configured.go:155), so the table would lose it
// and its partition field would name no column.
func addKafkaStreamFields(fieldsByTable map[string]map[string][]string) func(*testutils.TestConfig) error {
	return func(cfg *testutils.TestConfig) error {
		return cfg.Catalog().Edit(func(doc map[string]interface{}) error {
			for tableKey, fields := range fieldsByTable {
				name := testutils.NormalizeStreamName(cfg.Driver, cfg.TableName(tableKey))
				stream := testutils.AvailableStreamEntry(doc, cfg.Namespace, name)
				if stream == nil {
					return fmt.Errorf("the catalog has no stream %s.%s", cfg.Namespace, name)
				}
				typeSchema, _ := stream["type_schema"].(map[string]interface{})
				properties, ok := typeSchema["properties"].(map[string]interface{})
				if !ok {
					return fmt.Errorf("the stream %s.%s has no type_schema properties", cfg.Namespace, name)
				}
				selectable, _ := stream["selectable_columns"].([]interface{})
				var selectedColumns map[string]interface{}
				if selected := testutils.SelectedStreamEntry(doc, cfg.Namespace, name); selected != nil {
					selectedColumns, _ = selected["selected_columns"].(map[string]interface{})
				}
				for field, fieldTypes := range fields {
					properties[field] = map[string]interface{}{"type": fieldTypes, "destination_column_name": field}
					selectable = append(selectable, field)
					if columns, ok := selectedColumns["columns"].([]interface{}); ok {
						selectedColumns["columns"] = append(columns, field)
					}
				}
				stream["selectable_columns"] = selectable
			}
			return nil
		})
	}
}

// kafkaStrictCDCSteps are the strict CDC steps of a suite whose seed and update write messages of their own: the first
// read of the seeded topic (seedOp's rows), then updateOp's messages, read as updateOpSymbol with the rows of
// expectedOp. preSetup, when given, runs before the first sync. A move that replaces rows checks for duplicates.
func kafkaStrictCDCSteps(cfg *integration.TestHandler, seedOp, updateOp, updateOpSymbol, expectedOp string, preSetup []func(*testutils.TestConfig) error) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:     "CDC - strict - insert",
			OpSymbol: "c",
			Expected: cfg.ExpectedRowsForOperation(seedOp),
			PreSetup: preSetup,
		},
		{
			Name:               "CDC - strict - update",
			Operation:          updateOp,
			UseState:           true,
			OpSymbol:           updateOpSymbol,
			Expected:           cfg.ExpectedRowsForOperation(expectedOp),
			VerifyNoDuplicates: updateOpSymbol == "u",
		},
	}
}

// kafkaPartitionConfig is the Kafka partition suite of format: the tables of its cases, the format's standard ExecuteQuery
// (its ExecuteTableQuery runs the partition operations, see topicQuery) and no schema evolution (the update step only moves rows).
func kafkaPartitionConfig(t *testing.T, format kafkaPartitionFormat) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.Kafka, "topics", kafkaExecuteQuery(format.dataFormat), testutils.WithDataFormat(format.dataFormat))
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, kafkaPartitionTables(t, format))
	cfg.TypeMapping = KafkaTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedKafkaDefaultCDCColumnsSchema
	return cfg
}

// kafkaPartitionUpsertConfig is kafkaPartitionConfig in upsert mode: every move replaces its seeded row, in whatever
// partition that row sits.
func kafkaPartitionUpsertConfig(t *testing.T, format kafkaPartitionFormat) *integration.TestHandler {
	cfg := kafkaPartitionConfig(t, format)
	cfg.DedupKeys = []string{kafkaPartitionRowKey}
	return cfg
}

// streamFields are the catalog fields of each table of format, keyed by table key: the format's fields and the
// table's own. A table with no fields is left out.
func (format kafkaPartitionFormat) streamFields() map[string]map[string][]string {
	fieldsByTable := map[string]map[string][]string{}
	for _, partitionCase := range format.cases {
		fields := map[string][]string{}
		maps.Copy(fields, format.catalogFields)
		maps.Copy(fields, partitionCase.catalogFields)
		if len(fields) > 0 {
			fieldsByTable[partitionCase.key] = fields
		}
	}
	return fieldsByTable
}

// kafkaPartitionAppendRuns is the append run of format's partition suite, on Iceberg and Parquet. Strict CDC keeps the
// seeded rows in Iceberg beside the moved rows (kafkaPartitionKeptUpdateOp); Parquet checks the moved rows alone.
func kafkaPartitionAppendRuns(cfg *integration.TestHandler, format kafkaPartitionFormat) []integration.SyncRun {
	fieldsByTable := format.streamFields()
	preSetup := []func(*testutils.TestConfig) error{addKafkaStreamFields(fieldsByTable)}
	icebergSteps := kafkaStrictCDCSteps(cfg, integration.PartitionAddOp, integration.PartitionUpdateOp, "c", kafkaPartitionKeptUpdateOp, preSetup)
	parquetSteps := kafkaStrictCDCSteps(cfg, integration.PartitionAddOp, integration.PartitionUpdateOp, "c", integration.PartitionUpdateOp, preSetup)
	return []integration.SyncRun{
		{Mode: "strict_cdc", SeedOp: integration.PartitionAddOp, Iceberg: icebergSteps, Parquet: parquetSteps},
	}
}

// kafkaPartitionUpsertRuns are the upsert runs of format's partition suite, on Iceberg only: with update_type dv and
// with the default (positional deletes).
func kafkaPartitionUpsertRuns(cfg *integration.TestHandler, format kafkaPartitionFormat) []integration.SyncRun {
	fieldsByTable := format.streamFields()
	preSetup := []func(*testutils.TestConfig) error{addKafkaStreamFields(fieldsByTable)}
	upsertSteps := kafkaStrictCDCSteps(cfg, integration.PartitionAddOp, kafkaPartitionUpsertUpdateOp, "u", kafkaPartitionUpsertUpdateOp, preSetup)
	return []integration.SyncRun{
		{Mode: "strict_cdc", SeedOp: integration.PartitionAddOp, UpdateType: "dv", Iceberg: upsertSteps},
		{Mode: "strict_cdc", SeedOp: integration.PartitionAddOp, Iceberg: upsertSteps},
	}
}

// TestKafkaPartitionSync syncs the partition topics t1 to t3 of each message format in append mode, in Iceberg and
// Parquet, and checks every table's rows and partitions.
func TestKafkaPartitionSync(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaPartitionFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			cfg := kafkaPartitionConfig(t, format)
			runs := kafkaPartitionAppendRuns(cfg, format)
			cfg.TestCommonSync(t, runs)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}

// TestKafkaPartitionUpsertSync syncs the partition topics t1 to t3 of each message format in upsert mode on Iceberg,
// with update_type dv and with the default (positional deletes), whose updates move every seeded row to another
// partition, and checks every table's rows and partitions.
func TestKafkaPartitionUpsertSync(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaPartitionFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			cfg := kafkaPartitionUpsertConfig(t, format)
			runs := kafkaPartitionUpsertRuns(cfg, format)
			cfg.TestCommonSync(t, runs)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}
