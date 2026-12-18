package driver

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/datazip-inc/olake/drivers/kafka/internal/kafkatest"
	kafkapkg "github.com/datazip-inc/olake/pkg/kafka"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestKafkaProduceSampledSchema(t *testing.T) {
	// The broker keeps the time a message was produced at, whose milliseconds make the kafka timestamp a millisecond one.
	producedAt := time.Date(2024, 1, 1, 0, 0, 0, int(123*time.Millisecond), time.UTC)
	// sampled adds the columns every sampled message brings to columns.
	sampled := func(columns map[string][]types.DataType) map[string][]types.DataType {
		columns[Partition] = []types.DataType{types.Int32}
		columns[Offset] = []types.DataType{types.Int64}
		columns[KafkaTimestamp] = []types.DataType{types.TimestampMilli}
		return columns
	}
	testCases := []struct {
		name string
		// messages go to the test's topic in this order.
		messages [][]byte
		// key, when set, keys every message.
		key []byte
		// avro, when set, are Avro JSON values that follow messages, encoded with userAvroSchema registered for the topic.
		avro     [][]byte
		limit    int
		canceled bool
		// missingTopic samples a topic that does not exist.
		missingTopic bool
		wantColumns  map[string][]types.DataType
		wantErr      string
	}{
		{
			name:     "infers each field's type from the JSON messages",
			messages: [][]byte{[]byte(`{"id":1,"name":"alice","score":1.5,"active":true,"tags":["a"],"address":{"city":"x"},"note":null}`)},
			limit:    10,
			wantColumns: sampled(map[string][]types.DataType{
				"id":      {types.Int64},
				"name":    {types.String},
				"score":   {types.Float64},
				"active":  {types.Bool},
				"tags":    {types.Array},
				"address": {types.Object},
				"note":    {types.Null},
			}),
		},
		{
			name:     "a field seen with two types holds both",
			messages: [][]byte{[]byte(`{"n":1}`), []byte(`{"n":1.5}`)},
			limit:    10,
			wantColumns: sampled(map[string][]types.DataType{
				"n": {types.Int64, types.Float64},
			}),
		},
		{
			name:     "a keyed message adds the key column",
			messages: [][]byte{[]byte(`{"id":1}`)},
			key:      []byte("user-1"),
			limit:    10,
			wantColumns: sampled(map[string][]types.DataType{
				"id": {types.Int64},
				Key:  {types.String},
			}),
		},
		{
			name:     "samples only the first limit messages of a partition",
			messages: [][]byte{[]byte(`{"a":1}`), []byte(`{"b":"x"}`)},
			limit:    1,
			wantColumns: sampled(map[string][]types.DataType{
				"a": {types.Int64},
			}),
		},
		{
			name:        "an empty topic has no columns",
			limit:       10,
			wantColumns: map[string][]types.DataType{},
		},
		{
			name: "decodes Avro messages by their registered schema",
			avro: [][]byte{
				[]byte(`{"id":1,"name":"alice","score":{"double":1.5}}`),
				[]byte(`{"id":2,"name":"bob","score":null}`),
			},
			limit: 10,
			wantColumns: sampled(map[string][]types.DataType{
				"id":    {types.Int64},
				"name":  {types.String},
				"score": {types.Float64, types.Null},
			}),
		},
		{
			name:         "a topic that does not exist fails",
			limit:        10,
			missingTopic: true,
			wantErr:      "UNKNOWN_TOPIC_OR_PARTITION",
		},
		{
			name:     "a canceled discovery fails",
			limit:    10,
			canceled: true,
			wantErr:  "failed to fetch topic metadata",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := testhandler.New(t)
			config := testConfig(h)
			topic := h.Database(kafkatest.Source)
			messages := tc.messages
			if tc.avro != nil {
				messages = append(slices.Clone(messages), registeredMessages(t, h, config, "AVRO", userAvroSchema, tc.avro)...)
			}
			k := &Kafka{config: config}
			require.NoError(t, k.Setup(t.Context()))
			t.Cleanup(func() { _ = k.Close() })
			for _, message := range messages {
				record := &kgo.Record{Topic: topic, Key: tc.key, Value: message, Timestamp: producedAt}
				require.NoError(t, k.client.ProduceSync(t.Context(), record).FirstErr())
			}
			if tc.missingTopic {
				topic += "_missing"
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := k.ProduceSampledSchema(ctx, types.StreamID{Namespace: "topics", Name: topic}, tc.limit)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, slices.Collect(maps.Keys(tc.wantColumns)), stream.Schema.ColumnNames())
			for column, want := range tc.wantColumns {
				_, property := stream.Schema.GetProperty(column)
				require.ElementsMatch(t, want, property.Type.Array(), "column %s", column)
			}
			require.ElementsMatch(t, []string{Offset, Partition}, stream.SourceDefinedPrimaryKey.Array())
			require.Equal(t, []types.SyncMode{types.STRICTCDC}, stream.SupportedSyncModes.Array())
		})
	}
}

func TestKafkaSetup(t *testing.T) {
	certs := testutils.GenerateTestCerts()
	plainLogin := `org.apache.kafka.common.security.plain.PlainLoginModule required username="olake" password="secret";`
	testCases := []struct {
		name         string
		protocol     ProtocolConfig
		topicPattern string
		// registryURL, when set, formats the address of the schema registry into the endpoint to use.
		registryURL string
		wantErr     string
	}{
		{
			name:         "connects to a plaintext broker with a topic pattern",
			protocol:     ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
			topicPattern: "^olake_ut_",
		},
		{
			name:         "fails on a topic pattern it cannot compile",
			protocol:     ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
			topicPattern: "(",
			wantErr:      "failed to compile topic_pattern regex",
		},
		{
			name:        "connects to a schema registry",
			protocol:    ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
			registryURL: "http://%s",
		},
		{
			name:        "fails on a schema registry path that has no registry",
			protocol:    ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
			registryURL: "http://%s/missing",
			wantErr:     "schema registry returned unexpected status: 404",
		},
		{
			name:        "fails on a schema registry that speaks no tls",
			protocol:    ProtocolConfig{SecurityProtocol: "PLAINTEXT"},
			registryURL: "https://%s",
			wantErr:     "failed to connect to schema registry",
		},
		{
			name:     "fails on an unsupported security protocol",
			protocol: ProtocolConfig{SecurityProtocol: "KERBEROS"},
			wantErr:  "unsupported security protocol: KERBEROS",
		},
		{
			name:     "fails on a jaas config without a username and password",
			protocol: ProtocolConfig{SecurityProtocol: "SASL_PLAINTEXT", SASLMechanism: "PLAIN", SASLJAASConfig: "PlainLoginModule required;"},
			wantErr:  "invalid sasl_jaas_config for PLAIN",
		},
		{
			name:     "fails on an unsupported sasl mechanism",
			protocol: ProtocolConfig{SecurityProtocol: "SASL_PLAINTEXT", SASLMechanism: "GSSAPI", SASLJAASConfig: plainLogin},
			wantErr:  "unsupported SASL mechanism: GSSAPI",
		},
		{
			name: "fails on an unsupported sasl mechanism over tls",
			protocol: ProtocolConfig{
				SecurityProtocol: "SASL_SSL",
				SASLMechanism:    "GSSAPI",
				SASLJAASConfig:   plainLogin,
				SSL:              &utils.SSLConfig{ServerCA: certs.CACert},
			},
			wantErr: "unsupported SASL mechanism: GSSAPI",
		},
		{
			name:     "fails on a server ca it cannot parse",
			protocol: ProtocolConfig{SecurityProtocol: "SSL", SSL: &utils.SSLConfig{ServerCA: "not a certificate"}},
			wantErr:  "failed to parse CA certificate",
		},
		{
			name: "fails on a server ca it cannot parse over sasl",
			protocol: ProtocolConfig{
				SecurityProtocol: "SASL_SSL",
				SASLMechanism:    "PLAIN",
				SASLJAASConfig:   plainLogin,
				SSL:              &utils.SSLConfig{ServerCA: "not a certificate"},
			},
			wantErr: "failed to parse CA certificate",
		},
		{
			name: "fails on a client key pair it cannot load",
			protocol: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL:              &utils.SSLConfig{ServerCA: certs.CACert, ClientCert: "not a certificate", ClientKey: "not a key"},
			},
			wantErr: "failed to load client certificate/key",
		},
		{
			name: "fails to reach a plaintext broker over mutual tls",
			protocol: ProtocolConfig{
				SecurityProtocol: "SSL",
				SSL:              &utils.SSLConfig{ServerCA: certs.CACert, ClientCert: certs.ClientCert, ClientKey: certs.ClientKey},
			},
			wantErr: "failed to ping kafka brokers",
		},
		{
			name:     "fails to log in with plain to a broker without sasl",
			protocol: ProtocolConfig{SecurityProtocol: "SASL_PLAINTEXT", SASLMechanism: "PLAIN", SASLJAASConfig: plainLogin},
			wantErr:  "failed to ping kafka brokers",
		},
		{
			name:     "fails to log in with scram to a broker without sasl",
			protocol: ProtocolConfig{SecurityProtocol: "SASL_PLAINTEXT", SASLMechanism: "SCRAM-SHA-512", SASLJAASConfig: plainLogin},
			wantErr:  "failed to ping kafka brokers",
		},
		{
			name: "fails to log in with plain over tls to a plaintext broker",
			protocol: ProtocolConfig{
				SecurityProtocol: "SASL_SSL",
				SASLMechanism:    "PLAIN",
				SASLJAASConfig:   plainLogin,
				SSL:              &utils.SSLConfig{ServerCA: certs.CACert},
			},
			wantErr: "failed to ping kafka brokers",
		},
		{
			name: "fails to log in with scram over tls to a plaintext broker",
			protocol: ProtocolConfig{
				SecurityProtocol: "SASL_SSL",
				SASLMechanism:    "SCRAM-SHA-512",
				SASLJAASConfig:   plainLogin,
				SSL:              &utils.SSLConfig{ServerCA: certs.CACert},
			},
			wantErr: "failed to ping kafka brokers",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			h := testhandler.New(t)
			config := testConfig(h)
			config.Protocol = tc.protocol
			config.TopicPattern = tc.topicPattern
			if tc.registryURL != "" {
				h.Database(kafkatest.SchemaRegistry)
				config.SchemaRegistry = &kafkapkg.SchemaRegistryClient{Endpoint: fmt.Sprintf(tc.registryURL, kafkatest.SchemaRegistry.Service().Addr())}
			}
			k := &Kafka{config: config}
			t.Cleanup(func() { _ = k.Close() })
			// A broker that refuses the login fails the ping long before this.
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			err := k.Setup(ctx)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestKafkaGetStreamNames(t *testing.T) {
	testCases := []struct {
		name string
		// topicPattern is a format of the test's topic name.
		topicPattern string
		canceled     bool
		// wantTopic lists the test's topic, under the topics namespace.
		wantTopic bool
		wantErr   string
	}{
		{
			name:         "lists a topic its pattern matches under the topics namespace",
			topicPattern: "^%s$",
			wantTopic:    true,
		},
		{
			name:         "skips a topic its pattern does not match",
			topicPattern: "^%s_other$",
		},
		{
			name:         "fails when the broker cannot be asked",
			topicPattern: "^%s$",
			canceled:     true,
			wantErr:      "failed to list topics",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			topic := config.ConsumerGroupID
			config.TopicPattern = fmt.Sprintf(tc.topicPattern, topic)
			k := &Kafka{config: config}
			require.NoError(t, k.Setup(t.Context()))
			t.Cleanup(func() { _ = k.Close() })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			got, err := k.GetStreamNames(ctx)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			var want []types.StreamID
			if tc.wantTopic {
				want = []types.StreamID{{Namespace: "topics", Name: topic}}
			}
			require.Equal(t, want, got)
		})
	}
}

func TestKafkaProduceSchema(t *testing.T) {
	testCases := []struct {
		name        string
		messages    [][]byte
		wantColumns []string
	}{
		{
			name:        "infers the columns from the topic's messages",
			messages:    [][]byte{[]byte(`{"id":1,"name":"alice"}`)},
			wantColumns: []string{"id", "name", Partition, Offset, KafkaTimestamp},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			h := testhandler.New(t)
			k := &Kafka{config: testConfig(h)}
			require.NoError(t, k.Setup(t.Context()))
			t.Cleanup(func() { _ = k.Close() })
			topic := h.Database(kafkatest.Source)
			for _, message := range tc.messages {
				require.NoError(t, k.client.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: message}).FirstErr())
			}

			stream, err := k.ProduceSchema(t.Context(), types.StreamID{Namespace: "topics", Name: topic})
			require.NoError(t, err)
			require.ElementsMatch(t, tc.wantColumns, stream.Schema.ColumnNames())
		})
	}
}

func TestKafkaGetConfigRef(t *testing.T) {
	testCases := []struct {
		name string
		want *Config
	}{
		{
			name: "hands out the empty config the driver reads its settings from",
			want: &Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			k := &Kafka{config: &Config{BootstrapServers: "stale"}}
			got := k.GetConfigRef()
			require.Equal(t, tc.want, got)
			require.Same(t, k.config, got)
		})
	}
}

func TestKafkaSpec(t *testing.T) {
	testCases := []struct {
		name string
		want any
	}{
		{
			name: "describes the fields of the config",
			want: Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Kafka{}).Spec())
		})
	}
}

func TestKafkaType(t *testing.T) {
	testCases := []struct {
		name string
		want string
	}{
		{
			name: "names the driver kafka",
			want: "kafka",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Kafka{}).Type())
		})
	}
}

func TestKafkaSupportedUpdateTypes(t *testing.T) {
	testCases := []struct {
		name string
		want []types.UpdateType
	}{
		{
			name: "upserts only by row position, never by equality deletes",
			want: []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Kafka{}).SupportedUpdateTypes())
		})
	}
}

func TestKafkaMaxConnections(t *testing.T) {
	testCases := []struct {
		name string
		// readers creates the CDC readers first, one per partition of the test's topic.
		readers bool
		// readToEnd lets the consumer group commit the topic's only message before that.
		readToEnd bool
		want      int
	}{
		{
			name: "before cdc starts, opens as many connections as max_threads allows",
			want: 3,
		},
		{
			name:    "once cdc starts, opens one connection per reader",
			readers: true,
			want:    1,
		},
		{
			name:      "opens none for a topic the consumer group has read to its end",
			readers:   true,
			readToEnd: true,
			want:      0,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			h := testhandler.New(t)
			config := testConfig(h)
			config.MaxThreads = 3
			k := &Kafka{config: config}
			if tc.readers {
				require.NoError(t, k.Setup(t.Context()))
				t.Cleanup(func() { _ = k.Close() })
				topic := h.Database(kafkatest.Source)
				require.NoError(t, k.client.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: []byte(`{"id":1}`)}).FirstErr())
				if tc.readToEnd {
					end := kadm.Offsets{}
					end.AddOffset(topic, 0, 1, -1)
					require.NoError(t, k.adminClient.CommitAllOffsets(t.Context(), config.ConsumerGroupID, end))
				}
				k.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType})
				require.NoError(t, k.PreCDC(t.Context(), []types.StreamInterface{types.NewStream(topic, "topics", nil).Wrap(0)}))
			}

			require.Equal(t, tc.want, k.MaxConnections())
		})
	}
}

func TestKafkaMaxRetries(t *testing.T) {
	testCases := []struct {
		name   string
		config *Config
		want   int
	}{
		{
			name: "retries as often as retry_count allows",
			config: &Config{
				RetryCount: 2,
			},
			want: 2,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Kafka{config: tc.config}).MaxRetries())
		})
	}
}

func TestKafkaCDCSupported(t *testing.T) {
	testCases := []struct {
		name string
		want bool
	}{
		{
			name: "reads every topic as a change stream",
			want: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Kafka{}).CDCSupported())
		})
	}
}
