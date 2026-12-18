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

// The Kafka filter suite syncs one topic per filter and message format, all of a format in one catalog, so one sync
// covers every table: strict CDC in append mode, on the Iceberg arrow writer and on Parquet. Kafka has no SQL to push
// a filter down to, so the destination filters every message it reads (typeutils.FilterRecords, applied in the Kafka
// full load too: constants.FullRefreshPostReadFilterDrivers).
//
// Every topic holds the same messages, each under a key of its own, {"id":N}, which the driver stores as that same
// JSON text in _kafka_key, so the rows are keyed by it (kafkaPartitionRowKey):
//
//   - the base messages: copies of the format's standard message (jsonValue, avroValue), ids 1 to 5 on partitions 0
//     to 4 for JSON and id 1 for Avro;
//   - the filter message, id 6 (kafkaFilterMessageID): the format's message the standard filter drops (jsonFilterValue,
//     which holds string_value "", float_value 99.99 and nothing else; avroFilterValue, the Avro message with
//     string_value "");
//   - the table's own seeded messages, ids 10 and up: copies of the base message with the fields the table's filter
//     needs set to other values.
//
// The update step writes the standard updated message (the "update" operation: jsonUpdatedValue, or avroUpdatedValue
// under the updated Avro schema) under the standard key, and every table keeps it. Its verify reads that row alone:
// it is the one row with col_included (VerifyIcebergSync), and Parquet deletes its files before every step.
//
// A table has one of three kinds of filter:
//
//   - a structured filter (filter_config): applied in the destination to every message. Iceberg filters the records as
//     the driver read them (iceberg.go:422), so a JSON number is a json.Number and a JSON timestamp is still text;
//     Parquet filters them after ReformatRecord, on typed values. The two writers disagree on JSON timestamps (KNOWN
//     BUG, JSON table t4).
//   - a text filter (the selected stream's "filter" field): Kafka has no pushdown and the destination skips every
//     text filter (filter.go:28), so every message lands (JSON suite only, it covers the Kafka driver).
//   - a filter the sync refuses (protocol/sync.go:260-286): the stream is skipped with a warning, the sync exits 0 and
//     syncs the other tables, and the table never reaches the destination (testutils.TableSpec.ExpectSkipped; JSON
//     suite, as the format does not change protocol/sync.go, apart from the Avro t6 table, the one bad bytes value).
//
// The suite runs Iceberg on the arrow writer only: the legacy writer gets the records after the filter, which runs
// before the writer is chosen (destination/iceberg/iceberg.go:422).
//
// The Avro suite also holds an Avro bytes field: goavro decodes bytes to
// []byte, which the catalog types as binary, so a filter value on it is hex, a value that is not hex skips the
// stream, and the destination compares it with bytes.Compare. Only the Avro t5 and t6 topics have it,
// under their own schema, so every other Kafka suite keeps the shared schema.
const (
	// kafkaFilterAddOp is the suite's seed: every topic's base messages, its filter message and its own seeded messages.
	// Its rows are the rows Parquet holds after the first sync.
	kafkaFilterAddOp = "filter_add"

	// kafkaFilterIcebergAddOp names the rows Iceberg holds after the first sync. They are the rows of kafkaFilterAddOp
	// except where the writers disagree (KNOWN BUG, JSON table t4).
	kafkaFilterIcebergAddOp = "filter_iceberg_add"

	// kafkaFilterMessageID is the id in the key of every topic's filter message.
	kafkaFilterMessageID = 6
)

var (
	// kafkaFilterMixedField is the catalog field "mixed" of the JSON t1 and Avro t4 topics, a field that holds a number
	// in one message and text in another. Its common type is string, so the destination column is a string and a filter value
	// on it stays text (ParseFilterValue).
	kafkaFilterMixedField = map[string][]string{"mixed": {"integer", "string", "null"}}

	// kafkaFilterAvroMixedSchema is the shared Avro schema plus the field mixed, a union of int and string, the schema
	// of the Avro t4 topic.
	kafkaFilterAvroMixedSchema = kafkaAvroSchemaWith([]string{`{"name":"mixed","type":["null","int","string"],"default":null}`})

	// kafkaFilterBytesField is the catalog field "bytes_col" of the Avro t5 and t6 topics: Avro bytes, typed binary.
	kafkaFilterBytesField = map[string][]string{"bytes_col": {"binary"}}

	// kafkaFilterAvroBytesSchema is the shared Avro schema plus the field bytes_col, the schema of the Avro t5 and t6
	// topics.
	kafkaFilterAvroBytesSchema = kafkaAvroSchemaWith([]string{`{"name":"bytes_col","type":"bytes"}`})

	// kafkaFilterBytesBase is the bytes_col of every message of the Avro t5 and t6 topics: the byte 01.
	kafkaFilterBytesBase = integration.PartitionRow{"bytes_col": {Source: []byte{0x01}, Expected: []byte{0x01}}}

	// kafkaJSONFilteredExpected is the row the JSON filter message lands as: string_value "" and float_value 99.99, every
	// other field missing, so NULL.
	kafkaJSONFilteredExpected = map[string]any{
		"string_value":    "",
		"float_value":     float64(99.99),
		"int_value":       nil,
		"boolean":         nil,
		"timestamp_value": nil,
		"int_zero":        nil,
		"float_prec":      nil,
		"int_val_to_null": nil,
	}

	// kafkaAvroFilteredExpected is the row the Avro filter message lands as: the base row with string_value "".
	kafkaAvroFilteredExpected = func() map[string]any {
		row := maps.Clone(ExpectedKafkaAvroData)
		row["string_value"] = ""
		return row
	}()
)

// kafkaFilterSeed is one seeded message of a table: the id of its key, its Kafka partition, the fields it sets beyond
// the base message (each with the value the destination returns) and whether the filter keeps it.
type kafkaFilterSeed struct {
	id        int
	partition int32
	fields    integration.PartitionRow
	kept      bool
}

// kafkaFilterCase is one table of the suite: its table key, its filter (a structured filter as filter_config JSON,
// or a text filter), which of the topic's messages it keeps, and whether the sync skips its stream.
type kafkaFilterCase struct {
	key           string
	filter        string
	textFilter    string
	expectSkipped bool
	// keepsBase and keepsFiltered say whether the filter keeps the base messages and the filter message.
	// icebergKeepsBase says Iceberg also keeps the base messages Parquet drops (KNOWN BUG:).
	keepsBase        bool
	keepsFiltered    bool
	icebergKeepsBase bool
	seeds            []kafkaFilterSeed
	// baseFields are fields every message of this table carries beyond the format's message, each with the value the
	// destination returns; catalogFields are their catalog types, added before the first sync; avroSchema, when set,
	// is the Avro schema of this table's topic, which must have them.
	baseFields    integration.PartitionRow
	catalogFields map[string][]string
	avroSchema    string
}

// kafkaJSONFilterCases are the JSON suite's tables. The base message holds int_zero
// 0, float_prec 0.12345678901234567, boolean true, timestamp_value 2026-03-22T14:30:00Z, int_val_to_null 5 and no
// field mixed; the updated message holds int_zero -1, float_prec 1e-10, boolean true and int_val_to_null null.
var kafkaJSONFilterCases = []kafkaFilterCase{
	{
		// t1: And of an int <= 0 and a mixed field != text. The int is below 0 on the updated message, 0 on the base
		// and above 0 on seed 11; on Iceberg the int is a json.Number, and seed 10's mixed 42 is a json.Number against a
		// text value, compared as text. The filter message has no int_zero (nil <= 0 is false), the
		// base has no mixed (nil != "zzz" is true). Seed 11 is dropped by the And.
		key: "t1",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_zero", "operator": "<=", "value": 0},
				{"column": "mixed", "operator": "!=", "value": "zzz"}
			]
		}`,
		keepsBase: true,
		seeds: []kafkaFilterSeed{
			{id: 10, partition: 1, fields: integration.PartitionRow{"mixed": {Source: 42, Expected: "42"}}, kept: true},
			{id: 11, partition: 2, fields: integration.PartitionRow{"int_zero": {Source: 1, Expected: int64(1)}, "mixed": {Source: "text", Expected: "text"}}},
		},
		catalogFields: kafkaFilterMixedField,
	},
	{
		// t2: And of a float >= a bound equal to the updated message's value and a bool != false. The float
		// equals the bound on the updated message and is above it on the base; on Iceberg it is a json.Number.
		// The filter message has neither field and is dropped.
		key: "t2",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "float_prec", "operator": ">=", "value": 1e-10},
				{"column": "boolean", "operator": "!=", "value": false}
			]
		}`,
		keepsBase: true,
	},
	{
		// t3: one condition, bool = true. The base holds true, seed 10 false; the filter message has no
		// boolean and is dropped.
		key: "t3",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "boolean", "operator": "=", "value": true}
			]
		}`,
		keepsBase: true,
		seeds: []kafkaFilterSeed{
			{id: 10, partition: 1, fields: integration.PartitionRow{"boolean": {Source: false, Expected: false}}},
		},
	},
	{
		// t4: Or of a timestamp >= the base message's day at 23:59:59 and a null value with =. On
		// Parquet the timestamp is typed: the base is below the bound, seed 10 equal and seed 11 above; the base's int_val_to_null 5
		// is not null, so Parquet drops the base messages. The filter message has neither field (nil
		// = null), and the updated message's int_val_to_null is null, so both are kept.
		// KNOWN BUG: on Iceberg the JSON timestamp reaches the filter as text and is compared as text with the
		// bound's Go form ("2026-03-22 23:59:59 +0000 UTC"): "2026-03-22T14:30:00Z" is greater at the 'T', so
		// Iceberg keeps the base messages that Parquet drops. The expected rows pin today's output.
		key: "t4",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "timestamp_value", "operator": ">=", "value": "2026-03-22T23:59:59Z"},
				{"column": "int_val_to_null", "operator": "=", "value": null}
			]
		}`,
		keepsFiltered:    true,
		icebergKeepsBase: true,
		seeds: []kafkaFilterSeed{
			{id: 10, partition: 1, fields: integration.PartitionRow{"timestamp_value": {
				Source:   "2026-03-22T23:59:59Z",
				Expected: arrow.Timestamp(time.Date(2026, 3, 22, 23, 59, 59, 0, time.UTC).UnixMicro()),
			}}, kept: true},
			{id: 11, partition: 2, fields: integration.PartitionRow{"timestamp_value": {
				Source:   "2027-01-01T00:00:00Z",
				Expected: arrow.Timestamp(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
			}}, kept: true},
		},
	},
	{
		// t5: text filter, one condition with a plain word; the destination does not apply it,
		// so every message lands
		key:           "t5",
		textFilter:    `string_value != x`,
		keepsBase:     true,
		keepsFiltered: true,
	},
	{
		// t6: text filter, a quoted column name and an and; not applied, every message lands
		key:           "t6",
		textFilter:    `"string_value" != "" and float_value < 100`,
		keepsBase:     true,
		keepsFiltered: true,
	},
	{
		// t7: a text filter that does not parse
		key:           "t7",
		textFilter:    `string_value >`,
		expectSkipped: true,
	},
	{
		// t8: more than 2 conditions
		key: "t8",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int_value", "operator": ">=", "value": 10},
				{"column": "string_value", "operator": "!=", "value": "x"},
				{"column": "boolean", "operator": "=", "value": true}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t9: a condition with an empty column
		key: "t9",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "", "operator": "=", "value": 1}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t10: a column missing from the schema
		key: "t10",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "no_such_column", "operator": "=", "value": 1}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t11: a value the timestamp column does not take
		key: "t11",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "timestamp_value", "operator": "=", "value": "not-a-time"}
			]
		}`,
		expectSkipped: true,
	},
}

// kafkaAvroFilterCases are the Avro suite's tables. The base message holds
// int32_edge -2147483648, timestamp_value 2026-03-22T14:30:00Z, union_val_to_null_int 5, boolean true, string_value
// "test_string" and float32_max the float32 maximum; the filter message is the base with string_value ""; the
// updated message holds int32_edge 2147483647, union_val_to_null_int null, float32_max minus the float32 maximum and
// no field mixed.
var kafkaAvroFilterCases = []kafkaFilterCase{
	{
		// t1: And of an int >= its minimum (equal on the base, above on the updated message) and a timestamp >=
		// the base's value (equal on the base, above on seed 10, below on seed 11). The And drops seed 11.
		key: "t1",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "int32_edge", "operator": ">=", "value": -2147483648},
				{"column": "timestamp_value", "operator": ">=", "value": "2026-03-22T14:30:00Z"}
			]
		}`,
		keepsBase:     true,
		keepsFiltered: true,
		seeds: []kafkaFilterSeed{
			{id: 10, partition: 1, fields: integration.PartitionRow{"timestamp_value": {
				Source:   time.Date(2030, 3, 22, 14, 30, 0, 0, time.UTC).UnixMicro(),
				Expected: arrow.Timestamp(time.Date(2030, 3, 22, 14, 30, 0, 0, time.UTC).UnixMicro()),
			}}, kept: true},
			{id: 11, partition: 2, fields: integration.PartitionRow{"timestamp_value": {
				Source:   time.Date(2020, 3, 22, 14, 30, 0, 0, time.UTC).UnixMicro(),
				Expected: arrow.Timestamp(time.Date(2020, 3, 22, 14, 30, 0, 0, time.UTC).UnixMicro()),
			}}},
		},
	},
	{
		// t2: Or of a null value with = and a bool = true. The base and the filter message hold 5 and true;
		// seed 10 holds 5 and false, so the Or drops it; the updated message's null keeps it.
		key: "t2",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "union_val_to_null_int", "operator": "=", "value": null},
				{"column": "boolean", "operator": "=", "value": true}
			]
		}`,
		keepsBase:     true,
		keepsFiltered: true,
		seeds: []kafkaFilterSeed{
			{id: 10, partition: 1, fields: integration.PartitionRow{"boolean": {Source: false, Expected: false}}},
		},
	},
	{
		// t3: Or of an int > 200 (5 fails it, and the updated message's int is null) and a string
		// equal to the base's. The filter message's "" fails both, so the Or drops it.
		key: "t3",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "union_val_to_null_int", "operator": ">", "value": 200},
				{"column": "string_value", "operator": "=", "value": "test_string"}
			]
		}`,
		keepsBase: true,
	},
	{
		// t4: And of the mixed field != text and a bool != false. The base, the filter message and
		// the updated message have no mixed value (nil != "zzz" is true); seed 10's int 42 against the text
		// value is compared as text, seed 11's "text" as a string. Every message is kept.
		key: "t4",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "mixed", "operator": "!=", "value": "zzz"},
				{"column": "boolean", "operator": "!=", "value": false}
			]
		}`,
		keepsBase:     true,
		keepsFiltered: true,
		seeds: []kafkaFilterSeed{
			{id: 10, partition: 1, fields: integration.PartitionRow{"mixed": {Source: map[string]any{"int": int32(42)}, Expected: "42"}}, kept: true},
			{id: 11, partition: 2, fields: integration.PartitionRow{"mixed": {Source: map[string]any{"string": "text"}, Expected: "text"}}, kept: true},
		},
		baseFields:    integration.PartitionRow{"mixed": {Source: nil, Expected: nil}},
		catalogFields: kafkaFilterMixedField,
		avroSchema:    kafkaFilterAvroMixedSchema,
	},
	{
		// t5: And of a float >= minus the float32 maximum (above it on the base
		// and the filter message, equal on the updated message) and a bytes value != the hex "00". The base's
		// 01 is not 00, seed 10's 00 is equal, so the And drops it. The updated message has no bytes_col
		// (nil != a value is true).
		key: "t5",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "float32_max", "operator": ">=", "value": -3.4028234663852886e38},
				{"column": "bytes_col", "operator": "!=", "value": "00"}
			]
		}`,
		keepsBase:     true,
		keepsFiltered: true,
		seeds: []kafkaFilterSeed{
			{id: 10, partition: 1, fields: integration.PartitionRow{"bytes_col": {Source: []byte{0x00}, Expected: []byte{0x00}}}},
		},
		baseFields:    kafkaFilterBytesBase,
		catalogFields: kafkaFilterBytesField,
		avroSchema:    kafkaFilterAvroBytesSchema,
	},
	{
		// t6: a bytes value that is not hex. The JSON suite's skip tables cover the other skip branches.
		key: "t6",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "bytes_col", "operator": "=", "value": "zz"}
			]
		}`,
		expectSkipped: true,
		baseFields:    kafkaFilterBytesBase,
		catalogFields: kafkaFilterBytesField,
		avroSchema:    kafkaFilterAvroBytesSchema,
	},
}

// kafkaFilterFormat is one message format of the suite: its tables, its messages and the rows they land as.
type kafkaFilterFormat struct {
	name       string
	dataFormat string
	cases      []kafkaFilterCase
	// baseCount is the number of base messages, ids 1 to baseCount on partitions 0 to baseCount-1.
	baseCount int
	// expected, filteredExpected and updatedExpected are the rows the base message, the filter message and the
	// updated message land as; updatedKey is the updated message's _kafka_key.
	expected          map[string]any
	filteredExpected  map[string]any
	updatedExpected   map[string]any
	updatedKey        string
	destinationSchema map[string]string
	updatedSchema     map[string]string
	// streamSettings are the format's standard stream settings, which every table takes with its own filter.
	streamSettings func() testutils.StreamSettings
	// writeMessages writes a table's messages, each a copy of the format's message, and its filter message, a copy
	// of the format's filter message, to topic.
	writeMessages func(ctx context.Context, t *testing.T, topic string, filterCase kafkaFilterCase, messages []kafkaMessage, filterMessage kafkaMessage)
}

var kafkaFilterFormats = []kafkaFilterFormat{
	{
		name:              "JSON-Format",
		dataFormat:        "json",
		cases:             kafkaJSONFilterCases,
		baseCount:         partitionCount,
		expected:          ExpectedKafkaJSONData,
		filteredExpected:  kafkaJSONFilteredExpected,
		updatedExpected:   ExpectedKafkaUpdatedJSONData,
		updatedKey:        string(jsonKey),
		destinationSchema: KafkaToDestinationJSONSchema,
		updatedSchema:     UpdatedKafkaToDestinationJSONSchema,
		streamSettings:    kafkaJSONStreamSettings,
		writeMessages: func(ctx context.Context, t *testing.T, topic string, _ kafkaFilterCase, messages []kafkaMessage, filterMessage kafkaMessage) {
			writeKafkaJSONMessages(ctx, t, topic, jsonValue, messages)
			filterMessages := []kafkaMessage{filterMessage}
			writeKafkaJSONMessages(ctx, t, topic, jsonFilterValue, filterMessages)
		},
	},
	{
		name:              "AVRO-Format",
		dataFormat:        "avro",
		cases:             kafkaAvroFilterCases,
		baseCount:         1,
		expected:          ExpectedKafkaAvroData,
		filteredExpected:  kafkaAvroFilteredExpected,
		updatedExpected:   ExpectedKafkaUpdatedAvroData,
		updatedKey:        string(avroKey),
		destinationSchema: KafkaToDestinationAvroSchema,
		updatedSchema:     UpdatedKafkaToDestinationAvroSchema,
		streamSettings:    kafkaAvroStreamSettings,
		writeMessages: func(ctx context.Context, t *testing.T, topic string, filterCase kafkaFilterCase, messages []kafkaMessage, filterMessage kafkaMessage) {
			schema := testutils.Ternary(filterCase.avroSchema != "", filterCase.avroSchema, avroSchema).(string)
			writeKafkaAvroMessages(ctx, t, topic, schema, avroValue, messages)
			filterMessages := []kafkaMessage{filterMessage}
			writeKafkaAvroMessages(ctx, t, topic, schema, avroFilterValue, filterMessages)
		},
	},
}

// findKafkaFilterFormat returns the filter suite's format of dataFormat ("json" or "avro").
func findKafkaFilterFormat(t *testing.T, dataFormat string) kafkaFilterFormat {
	t.Helper()
	for _, format := range kafkaFilterFormats {
		if format.dataFormat == dataFormat {
			return format
		}
	}
	require.Truef(t, false, "the filter suite has no format %q", dataFormat)
	return kafkaFilterFormat{}
}

// findCase returns the format's table with the given key.
func (format kafkaFilterFormat) findCase(t *testing.T, tableKey string) kafkaFilterCase {
	t.Helper()
	for _, filterCase := range format.cases {
		if filterCase.key == tableKey {
			return filterCase
		}
	}
	require.Truef(t, false, "the %s filter suite has no table %q", format.name, tableKey)
	return kafkaFilterCase{}
}

// topicQuery runs the suite's seed (kafkaFilterAddOp) on the topic keyed by tableKey: the base messages, the table's
// seeded messages and the filter message. The format's standard ExecuteTableQuery calls it (kafka_util_test.go).
func (format kafkaFilterFormat) topicQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey string) {
	t.Helper()
	filterCase := format.findCase(t, tableKey)
	baseFields := kafkaRowSources(filterCase.baseFields)
	messages := make([]kafkaMessage, 0, format.baseCount+len(filterCase.seeds))
	for id := 1; id <= format.baseCount; id++ {
		messages = append(messages, kafkaMessage{id: id, partition: int32(id - 1), fields: baseFields})
	}
	for _, seed := range filterCase.seeds {
		fields := kafkaRowSources(filterCase.baseFields)
		seedFields := kafkaRowSources(seed.fields)
		maps.Copy(fields, seedFields)
		messages = append(messages, kafkaMessage{id: seed.id, partition: seed.partition, fields: fields})
	}
	filterMessage := kafkaMessage{id: kafkaFilterMessageID, partition: 0, fields: baseFields}
	topic := conf.TableName(tableKey)
	format.writeMessages(ctx, t, topic, filterCase, messages, filterMessage)
}

// kafkaFilterTables builds one complete table per filter case of format: the format's standard settings with the
// case's filter, and either the destination types and the rows each step expects, or, for a table the sync skips,
// only ExpectSkipped.
func kafkaFilterTables(format kafkaFilterFormat) map[string]*testutils.TableSpec {
	baseKeys := make([]any, 0, format.baseCount)
	for id := 1; id <= format.baseCount; id++ {
		baseKeys = append(baseKeys, kafkaPartitionKey(id))
	}
	filterKey := []any{kafkaPartitionKey(kafkaFilterMessageID)}
	updatedKey := []any{format.updatedKey}
	updatedRows := testutils.RowsOf(format.updatedExpected, updatedKey)
	tables := make(map[string]*testutils.TableSpec, len(format.cases))
	for _, filterCase := range format.cases {
		settings := format.streamSettings()
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		if filterCase.expectSkipped {
			tables[filterCase.key] = &testutils.TableSpec{ExpectSkipped: true, StreamSettings: settings}
			continue
		}
		// every message of the table carries the table's own fields
		baseOverride := func(_ any, row map[string]any) {
			for field, value := range filterCase.baseFields {
				row[field] = value.Expected
			}
		}
		var parquetAddedRows testutils.ExpectedRows
		for _, seed := range filterCase.seeds {
			if !seed.kept {
				continue
			}
			seedOverride := func(_ any, row map[string]any) {
				for field, value := range seed.fields {
					row[field] = value.Expected
				}
			}
			seedKey := []any{kafkaPartitionKey(seed.id)}
			seedRow := testutils.RowsOf(format.expected, seedKey, baseOverride, seedOverride)
			parquetAddedRows = parquetAddedRows.Merge(seedRow)
		}
		if filterCase.keepsFiltered {
			filteredRow := testutils.RowsOf(format.filteredExpected, filterKey, baseOverride)
			parquetAddedRows = parquetAddedRows.Merge(filteredRow)
		}
		baseRows := testutils.RowsOf(format.expected, baseKeys, baseOverride)
		icebergAddedRows := parquetAddedRows
		if filterCase.keepsBase {
			parquetAddedRows = parquetAddedRows.Merge(baseRows)
		}
		if filterCase.keepsBase || filterCase.icebergKeepsBase {
			icebergAddedRows = icebergAddedRows.Merge(baseRows)
		}
		tables[filterCase.key] = &testutils.TableSpec{
			RowKey:                           kafkaPartitionRowKey,
			DestinationDataTypeSchema:        format.destinationSchema,
			UpdatedDestinationDataTypeSchema: format.updatedSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				kafkaFilterAddOp:        parquetAddedRows,
				kafkaFilterIcebergAddOp: icebergAddedRows,
				"update":                updatedRows,
			},
			StreamSettings: settings,
		}
	}
	return tables
}

// streamFields are the catalog fields of each table of format that adds fields, keyed by table key.
func (format kafkaFilterFormat) streamFields() map[string]map[string][]string {
	fieldsByTable := map[string]map[string][]string{}
	for _, filterCase := range format.cases {
		if len(filterCase.catalogFields) > 0 {
			fieldsByTable[filterCase.key] = filterCase.catalogFields
		}
	}
	return fieldsByTable
}

// kafkaFilterConfig is the Kafka filter suite of format: one table per filter case and the format's standard
// ExecuteQuery (its ExecuteTableQuery runs the suite's seed, see topicQuery). The update step only adds the updated
// message's columns, so there is no schema evolution step.
func kafkaFilterConfig(t *testing.T, format kafkaFilterFormat) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.Kafka, "topics", kafkaExecuteQuery(format.dataFormat), testutils.WithDataFormat(format.dataFormat))
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	tables := kafkaFilterTables(format)
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TypeMapping = KafkaTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedKafkaDefaultCDCColumnsSchema
	return cfg
}

// TestKafkaFilterSync syncs every filter table of each message format in one catalog through strict CDC, on the
// Iceberg arrow writer and on Parquet: the seeded messages, then the updated message. It checks each table's rows,
// or, for a table whose filter the sync refuses, that it is not in the destination.
func TestKafkaFilterSync(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaFilterFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			cfg := kafkaFilterConfig(t, format)
			fieldsByTable := format.streamFields()
			preSetup := []func(*testutils.TestConfig) error{addKafkaStreamFields(fieldsByTable)}
			// the first step's rows differ per writer (kafkaFilterIcebergAddOp); kafkaStrictCDCSteps only names them
			icebergSteps := kafkaStrictCDCSteps(cfg, kafkaFilterIcebergAddOp, "update", "c", "update", preSetup)
			parquetSteps := kafkaStrictCDCSteps(cfg, kafkaFilterAddOp, "update", "c", "update", preSetup)
			runs := []integration.SyncRun{
				{Mode: "strict_cdc", SeedOp: kafkaFilterAddOp, Iceberg: icebergSteps, ArrowOnly: true, Parquet: parquetSteps},
			}
			cfg.TestCommonSync(t, runs)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}
