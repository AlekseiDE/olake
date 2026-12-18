package driver

import (
	"encoding/binary"
	"testing"

	"github.com/linkedin/goavro/v2"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/kafka/internal/kafkatest"
	kafkapkg "github.com/datazip-inc/olake/pkg/kafka"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// testConfig reads this test's own topic with a consumer group of the same name; cleanup deletes both.
func testConfig(h *testhandler.Handler) *Config {
	return &Config{
		BootstrapServers: kafkatest.Source.Service().Addr(),
		ConsumerGroupID:  h.Database(kafkatest.Source),
		Protocol:         ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
		MaxThreads:       1,
	}
}

// userAvroSchema is an Avro record of a user whose score may be missing.
const userAvroSchema = `{"type":"record","name":"user","fields":[` +
	`{"name":"id","type":"long"},{"name":"name","type":"string"},{"name":"score","type":["null","double"]}]}`

// registeredMessages registers schema, of the registry's schemaType, for the test's topic and points config at the
// registry. It returns each value framed with the schema's id; an Avro value is given in Avro's JSON encoding.
func registeredMessages(t *testing.T, h *testhandler.Handler, config *Config, schemaType, schema string, values [][]byte) [][]byte {
	t.Helper()
	subject := h.Database(kafkatest.SchemaRegistry)
	config.SchemaRegistry = &kafkapkg.SchemaRegistryClient{Endpoint: "http://" + kafkatest.SchemaRegistry.Service().Addr()}
	schemaID, err := kafkatest.RegisterSchema(t.Context(), subject, schemaType, schema)
	require.NoError(t, err)
	var codec *goavro.Codec
	if schemaType == "AVRO" {
		codec, err = goavro.NewCodec(schema)
		require.NoError(t, err)
	}
	messages := make([][]byte, 0, len(values))
	for _, value := range values {
		if codec != nil {
			native, _, err := codec.NativeFromTextual(value)
			require.NoError(t, err)
			value, err = codec.BinaryFromNative(nil, native)
			require.NoError(t, err)
		}
		// The Confluent wire format is the magic byte 0, the schema id in four big-endian bytes, then the value.
		messages = append(messages, append(binary.BigEndian.AppendUint32([]byte{0}, schemaID), value...))
	}
	return messages
}
