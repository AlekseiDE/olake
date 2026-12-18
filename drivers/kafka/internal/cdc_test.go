package driver

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/drivers/kafka/internal/kafkatest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestParseKafkaData(t *testing.T) {
	k := Kafka{} // schemaRegistryClient is nil
	tests := []struct {
		name          string
		record        *kgo.Record
		wantValue     map[string]interface{}
		wantKey       string
		wantKeyFields map[string]interface{}
		wantErr       bool
	}{
		{
			name: "json value and object key",
			record: &kgo.Record{
				Value: []byte(`{"a":1,"b":2}`),
				Key:   []byte(`{"id":"k1"}`),
			},
			wantValue: map[string]interface{}{
				"a": json.Number("1"),
				"b": json.Number("2"),
			},
			wantKey:       `{"id":"k1"}`,
			wantKeyFields: map[string]interface{}{"id": "k1"},
		},
		{
			name: "tombstone nil value keeps key",
			record: &kgo.Record{
				Value: nil,
				Key:   []byte(`{"id":"k1"}`),
			},
			wantValue:     nil,
			wantKey:       `{"id":"k1"}`,
			wantKeyFields: map[string]interface{}{"id": "k1"},
		},
		{
			name: "nil key",
			record: &kgo.Record{
				Value: []byte(`{"a":1,"b":2}`),
				Key:   nil,
			},
			wantValue: map[string]interface{}{
				"a": json.Number("1"),
				"b": json.Number("2"),
			},
			wantKey: "",
		},
		{
			name: "empty-bytes key",
			record: &kgo.Record{
				Value: []byte(`{"a":1,"b":2}`),
				Key:   []byte{},
			},
			wantValue: map[string]interface{}{
				"a": json.Number("1"),
				"b": json.Number("2"),
			},
			wantKey: "",
		},
		{
			name: "unparseable key falls back to canonicalize",
			record: &kgo.Record{
				Value: []byte(`{"a":1,"b":2}`),
				Key:   []byte(`not-json`),
			},
			wantValue: map[string]interface{}{
				"a": json.Number("1"),
				"b": json.Number("2"),
			},
			wantKey: k.canonicalizeKafkaKey([]byte(`not-json`)),
		},
		{
			name: "invalid json value errors",
			record: &kgo.Record{
				Value: []byte("not-json"),
			},
			wantErr: true,
		},
		{
			name: "json object key with spaces is canonicalized",
			record: &kgo.Record{
				Value: []byte(`{"a":1}`),
				Key:   []byte(`{"id":   "k1"}`),
			},
			wantKey:       `{"id":"k1"}`,
			wantKeyFields: map[string]interface{}{"id": "k1"},
			wantValue:     map[string]interface{}{"a": json.Number("1")},
		},
		{
			name: "json object key field order is canonicalized",
			record: &kgo.Record{
				Value: []byte(`{"a":1}`),
				Key:   []byte(`{"b":1,"a":2}`),
			},
			wantKey: `{"a":2,"b":1}`,
			wantKeyFields: map[string]interface{}{
				"a": json.Number("2"),
				"b": json.Number("1"),
			},
			wantValue: map[string]interface{}{"a": json.Number("1")},
		},
		{
			name: "tombstone spaced object key matches create",
			record: &kgo.Record{
				Value: nil,
				Key:   []byte(`{"id": "k1"}`),
			},
			wantValue:     nil,
			wantKey:       `{"id":"k1"}`,
			wantKeyFields: map[string]interface{}{"id": "k1"},
		},
		{
			name: "8-byte binary key is not treated as confluent payload",
			record: &kgo.Record{
				Value: []byte(`{"v":1}`),
				Key:   []byte{0, 0, 0, 0, 0, 0, 0, 5},
			},
			wantValue: map[string]interface{}{"v": json.Number("1")},
			wantKey:   "AAAAAAAAAAU=",
		},
		{
			name: "tombstone 8-byte binary key matches live",
			record: &kgo.Record{
				Value: nil,
				Key:   []byte{0, 0, 0, 0, 0, 0, 0, 5},
			},
			wantValue: nil,
			wantKey:   "AAAAAAAAAAU=",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value, key, keyFields, err := k.parseKafkaData(tt.record)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantValue, value)
			assert.Equal(t, tt.wantKey, key)
			assert.Equal(t, tt.wantKeyFields, keyFields)
		})
	}
}

func TestKafkaStreamChanges(t *testing.T) {
	testutils.UseStateFile(t)
	alice, bob := []byte(`{"id":1,"name":"alice"}`), []byte(`{"id":2,"name":"bob"}`)
	// A key that is not JSON is kept base64 encoded, and a _kafka_key upsert uses it as the row's olake id.
	userKey := []byte("user-1")
	storedUserKey := base64.StdEncoding.EncodeToString(userKey)
	testCases := []struct {
		name string
		// messages go to the test's topic in this order; a nil value is a tombstone.
		messages [][]byte
		// partitions is how many partitions the topic has, and messages go to them in turn. threads is how many readers may
		// share them. Each is 1 when unset.
		partitions int32
		threads    int
		// keys are the keys of the messages at the same index; a missing key leaves the message unkeyed.
		keys [][]byte
		// dedupKeys, when set, make the stream upsert on them.
		dedupKeys []string
		// schemaType and schema, when set, are registered for the topic, and framed values follow messages in the
		// Confluent wire format of the schema's id; an Avro value is given in Avro's JSON encoding.
		schemaType string
		schema     string
		framed     [][]byte
		// framedKeys are keys given and framed the same way.
		framedKeys [][]byte
		// committed is the offset the consumer group committed at the broker before this sync.
		committed int64
		// metadata is what the destination committed for the stream, handed to StreamChanges.
		metadata any
		// callbackErr is what the destination returns for every change.
		callbackErr error
		canceled    bool
		// canceledMidStream cancels the sync as the first change reaches the destination.
		canceledMidStream bool
		// takenOver starts another sync of the same consumer group as the first change reaches the destination.
		takenOver bool
		want      []abstract.CDCChange
		// wantCommitted is the offset the consumer group has committed once the sync ends.
		wantCommitted int64
		wantErr       string
	}{
		{
			name:     "streams a message",
			messages: [][]byte{alice},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
			},
			wantCommitted: 1,
		},
		{
			name:     "streams messages in offset order",
			messages: [][]byte{alice, bob},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
				{Kind: "create", Data: map[string]any{"id": json.Number("2"), "name": "bob", Partition: int32(0), Offset: int64(1)}},
			},
			wantCommitted: 2,
		},
		{
			name:       "one reader reads every partition to its end",
			messages:   [][]byte{alice, bob},
			partitions: 2,
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
				{Kind: "create", Data: map[string]any{"id": json.Number("2"), "name": "bob", Partition: int32(1), Offset: int64(0)}},
			},
			wantCommitted: 1,
		},
		{
			name:       "two readers read one partition each",
			messages:   [][]byte{alice, bob},
			partitions: 2,
			threads:    2,
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
				{Kind: "create", Data: map[string]any{"id": json.Number("2"), "name": "bob", Partition: int32(1), Offset: int64(0)}},
			},
			wantCommitted: 1,
		},
		{
			name:      "goes on from the offset the consumer group committed",
			messages:  [][]byte{alice, bob},
			committed: 1,
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("2"), "name": "bob", Partition: int32(0), Offset: int64(1)}},
			},
			wantCommitted: 2,
		},
		{
			name:     "skips a tombstone",
			messages: [][]byte{nil, alice},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(1)}},
			},
			wantCommitted: 2,
		},
		{
			name:      "a keyed message upserts on its key",
			messages:  [][]byte{alice},
			keys:      [][]byte{userKey},
			dedupKeys: []string{Key},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0), Key: storedUserKey},
					ExtraColumns: map[string]any{constants.OlakeID: storedUserKey},
				},
			},
			wantCommitted: 1,
		},
		{
			name:      "a tombstone deletes the row of its key",
			messages:  [][]byte{alice, nil},
			keys:      [][]byte{userKey, userKey},
			dedupKeys: []string{Key},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0), Key: storedUserKey},
					ExtraColumns: map[string]any{constants.OlakeID: storedUserKey},
				},
				{
					Kind:         "delete",
					Data:         map[string]any{Key: storedUserKey},
					ExtraColumns: map[string]any{constants.OlakeID: storedUserKey},
				},
			},
			wantCommitted: 2,
		},
		{
			// The olake id is the md5 of the key as it is stored.
			name:      "a JSON key is the same row however it is spelled",
			messages:  [][]byte{alice, nil},
			keys:      [][]byte{[]byte(`{"id":1,"region":"eu"}`), []byte(`{ "region": "eu", "id": 1 }`)},
			dedupKeys: []string{Key},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0), Key: `{"id":1,"region":"eu"}`},
					ExtraColumns: map[string]any{constants.OlakeID: "4a02102fe4e1e6f78363caf21da8c098"},
				},
				{
					Kind:         "delete",
					Data:         map[string]any{Key: `{"id":1,"region":"eu"}`},
					ExtraColumns: map[string]any{constants.OlakeID: "4a02102fe4e1e6f78363caf21da8c098"},
				},
			},
			wantCommitted: 2,
		},
		{
			name:       "an Avro string key is the same row as the plain key",
			messages:   [][]byte{alice},
			schemaType: "AVRO",
			schema:     `{"type":"string","avro.java.string":"String"}`,
			framedKeys: [][]byte{[]byte(`"user-1"`)},
			dedupKeys:  []string{Key},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0), Key: storedUserKey},
					ExtraColumns: map[string]any{constants.OlakeID: storedUserKey},
				},
			},
			wantCommitted: 1,
		},
		{
			name:       "a dedup key the value lacks comes from the record of the message key",
			messages:   [][]byte{[]byte(`{"name":"alice"}`)},
			schemaType: "AVRO",
			schema:     `{"type":"record","name":"user_key","fields":[{"name":"id","type":"long"}]}`,
			framedKeys: [][]byte{[]byte(`{"id":1}`)},
			dedupKeys:  []string{"id"},
			want: []abstract.CDCChange{
				{
					Kind: "update",
					// The stored key is the key's Avro bytes without the schema id, and 0x02 is Avro's 1.
					Data:         map[string]any{"id": int64(1), "name": "alice", Partition: int32(0), Offset: int64(0), Key: base64.StdEncoding.EncodeToString([]byte{0x02})},
					ExtraColumns: map[string]any{constants.OlakeID: utils.GetKeysHash(map[string]any{"id": int64(1)}, "id")},
				},
			},
			wantCommitted: 1,
		},
		{
			// The olake id is the md5 of {"id":1,"region":null}.
			name:      "several dedup keys make one id, with null for a field the message lacks",
			messages:  [][]byte{alice},
			dedupKeys: []string{"region", "id"},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)},
					ExtraColumns: map[string]any{constants.OlakeID: "23e4630913907d3f2e77bd67d253f5b2"},
				},
			},
			wantCommitted: 1,
		},
		{
			name:      "an unkeyed message of a key upsert appends by its partition and offset",
			messages:  [][]byte{alice},
			dedupKeys: []string{Key},
			want: []abstract.CDCChange{
				{
					Kind:         "create",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)},
					ExtraColumns: map[string]any{constants.OlakeID: utils.GetKeysHash(map[string]any{Partition: int32(0), Offset: int64(0)}, Offset, Partition)},
				},
			},
			wantCommitted: 1,
		},
		{
			name:      "a field dedup key upserts on that field",
			messages:  [][]byte{alice},
			dedupKeys: []string{"id"},
			want: []abstract.CDCChange{
				{
					Kind:         "update",
					Data:         map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)},
					ExtraColumns: map[string]any{constants.OlakeID: utils.GetKeysHash(map[string]any{"id": json.Number("1")}, "id")},
				},
			},
			wantCommitted: 1,
		},
		{
			name:      "a message whose dedup keys are all null fails",
			messages:  [][]byte{[]byte(`{"id":null,"name":"alice"}`)},
			dedupKeys: []string{"id"},
			wantErr:   "encountered null values for the dedup keys",
		},
		{
			name:          "a destination ahead of the broker moves the broker to its offset and reads nothing",
			messages:      [][]byte{alice, bob},
			metadata:      `{"partition_0": 1}`,
			wantCommitted: 1,
		},
		{
			name:     "a destination offset past the end of the partition fails",
			messages: [][]byte{alice},
			metadata: `{"partition_0": 5}`,
			wantErr:  "exceeds partition end offset",
		},
		{
			name:      "a broker ahead of the destination fails, as the messages between them would be lost",
			messages:  [][]byte{alice, bob, alice},
			committed: 2,
			metadata:  `{"partition_0": 1}`,
			wantErr:   "is ahead of destination metadata offset",
		},
		{
			name:     "destination metadata of another consumer group fails",
			messages: [][]byte{alice},
			metadata: `{"consumer_group_id": "another-group", "partition_0": 1}`,
			wantErr:  "consumer_group_id mismatch",
		},
		{
			name:     "destination metadata that is not JSON fails",
			messages: [][]byte{alice},
			metadata: "partition_0",
			wantErr:  "failed to unmarshal metadata state",
		},
		{
			name:     "destination metadata that is not text fails",
			messages: [][]byte{alice},
			metadata: 5,
			wantErr:  "failed to typecast metadata state",
		},
		{
			name:       "decodes Avro messages by their registered schema",
			schemaType: "AVRO",
			schema:     userAvroSchema,
			framed: [][]byte{
				[]byte(`{"id":1,"name":"alice","score":{"double":1.5}}`),
				[]byte(`{"id":2,"name":"bob","score":null}`),
			},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": int64(1), "name": "alice", "score": 1.5, Partition: int32(0), Offset: int64(0)}},
				{Kind: "create", Data: map[string]any{"id": int64(2), "name": "bob", "score": nil, Partition: int32(0), Offset: int64(1)}},
			},
			wantCommitted: 2,
		},
		{
			name:       "reads a message of a registered JSON schema as JSON",
			schemaType: "JSON",
			schema:     `{"type":"object","properties":{"id":{"type":"integer"}}}`,
			framed:     [][]byte{alice},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
			},
			wantCommitted: 1,
		},
		{
			name:      "a tombstone of a field upsert appends a row of its key",
			messages:  [][]byte{nil},
			keys:      [][]byte{userKey},
			dedupKeys: []string{"id"},
			want: []abstract.CDCChange{
				{
					Kind:         "create",
					Data:         map[string]any{Partition: int32(0), Offset: int64(0), Key: storedUserKey},
					ExtraColumns: map[string]any{constants.OlakeID: storedUserKey},
				},
			},
			wantCommitted: 1,
		},
		{
			name:          "skips a keyed message of an upsert whose value is not JSON",
			messages:      [][]byte{[]byte("not json")},
			keys:          [][]byte{userKey},
			dedupKeys:     []string{Key},
			wantCommitted: 1,
		},
		{
			name:          "skips a message whose registered schema is not a record",
			schemaType:    "AVRO",
			schema:        `{"type":"enum","name":"color","symbols":["RED","GREEN"]}`,
			framed:        [][]byte{[]byte(`"RED"`)},
			wantCommitted: 1,
		},
		{
			name:        "a message the destination cannot write stops the stream",
			messages:    [][]byte{alice},
			callbackErr: errors.New("destination rejected the change"),
			wantErr:     "destination rejected the change",
		},
		{
			name:        "an upsert the destination cannot write stops the stream",
			messages:    [][]byte{alice},
			dedupKeys:   []string{"id"},
			callbackErr: errors.New("destination rejected the change"),
			wantErr:     "destination rejected the change",
		},
		{
			name:        "a delete the destination cannot write stops the stream",
			messages:    [][]byte{nil},
			keys:        [][]byte{userKey},
			dedupKeys:   []string{Key},
			callbackErr: errors.New("destination rejected the change"),
			wantErr:     "destination rejected the change",
		},
		{
			name:        "a tombstone row the destination cannot write stops the stream",
			messages:    [][]byte{nil},
			keys:        [][]byte{userKey},
			dedupKeys:   []string{"id"},
			callbackErr: errors.New("destination rejected the change"),
			wantErr:     "destination rejected the change",
		},
		{
			name:        "an unkeyed row of a key upsert the destination cannot write stops the stream",
			messages:    [][]byte{alice},
			dedupKeys:   []string{Key},
			callbackErr: errors.New("destination rejected the change"),
			wantErr:     "destination rejected the change",
		},
		{
			name:              "stops reading once the sync is canceled",
			messages:          [][]byte{alice, bob},
			canceledMidStream: true,
			wantErr:           context.Canceled.Error(),
		},
		{
			name:      "stops once another sync of the same consumer group takes its partitions",
			messages:  [][]byte{alice, bob},
			takenOver: true,
			wantErr:   "partition loss during consumer group rebalance",
		},
		{
			name:     "fails when the broker cannot be asked which partitions the reader holds",
			messages: [][]byte{alice},
			canceled: true,
			wantErr:  "get assigned partitions failed",
		},
		{
			name:     "reads a framed message without a schema registry as the JSON after its header",
			messages: [][]byte{append([]byte{0, 0, 0, 0, 1}, alice...)},
			want: []abstract.CDCChange{
				{Kind: "create", Data: map[string]any{"id": json.Number("1"), "name": "alice", Partition: int32(0), Offset: int64(0)}},
			},
			wantCommitted: 1,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Every case reads its own topic with its own consumer group, so a message leaking between them shows in got.
			t.Parallel()
			h := testhandler.New(t)
			config := testConfig(h)
			topic := h.Database(kafkatest.Source)
			messages, keys, partitions := tc.messages, tc.keys, max(tc.partitions, 1)
			config.MaxThreads = max(tc.threads, 1)
			if tc.framed != nil {
				messages = append(slices.Clone(messages), registeredMessages(t, h, config, tc.schemaType, tc.schema, tc.framed)...)
			}
			if tc.framedKeys != nil {
				keys = registeredMessages(t, h, config, tc.schemaType, tc.schema, tc.framedKeys)
			}
			producer, err := kgo.NewClient(kgo.SeedBrokers(config.BootstrapServers), kgo.RecordPartitioner(kgo.ManualPartitioner()))
			require.NoError(t, err)
			t.Cleanup(producer.Close)
			admin := kadm.NewClient(producer)
			if partitions > 1 {
				added, err := admin.CreatePartitions(t.Context(), int(partitions)-1, topic)
				require.NoError(t, err)
				require.NoError(t, added.Error())
			}
			var partition int32
			for i, message := range messages {
				record := &kgo.Record{Topic: topic, Partition: partition, Value: message}
				partition = (partition + 1) % partitions
				if i < len(keys) {
					record.Key = keys[i]
				}
				require.NoError(t, producer.ProduceSync(t.Context(), record).FirstErr())
			}
			if tc.committed > 0 {
				offsets := kadm.Offsets{}
				offsets.AddOffset(topic, 0, tc.committed, -1)
				require.NoError(t, admin.CommitAllOffsets(t.Context(), config.ConsumerGroupID, offsets))
			}
			stream := types.NewStream(topic, "topics", nil).Wrap(0)
			stream.StreamMetadata.DedupKeys = tc.dedupKeys
			// start opens a sync up to its readers holding their partitions.
			start := func() *Kafka {
				own := *config
				k := &Kafka{config: &own}
				require.NoError(t, k.Setup(t.Context()))
				t.Cleanup(func() { _ = k.Close() })
				k.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType})
				require.NoError(t, k.PreCDC(t.Context(), []types.StreamInterface{stream}))
				return k
			}
			k := start()
			var metadataStates map[string]any
			if tc.metadata != nil {
				metadataStates = map[string]any{stream.ID(): tc.metadata}
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var got []abstract.CDCChange
			collect := func(_ context.Context, change abstract.CDCChange) error {
				// the broker stamps the time it appended the message
				delete(change.Data, KafkaTimestamp)
				got = append(got, abstract.CDCChange{Kind: change.Kind, Data: change.Data, ExtraColumns: change.ExtraColumns})
				if tc.canceledMidStream {
					cancel()
				}
				if tc.takenOver {
					start()
					require.Eventually(t, func() bool {
						stop, _ := k.readerManager.FetchExitState()
						return stop
					}, 30*time.Second, 20*time.Millisecond, "the broker tells the reader that it lost its partitions")
				}
				return tc.callbackErr
			}
			for reader := range k.MaxConnections() {
				_, err := k.StreamChanges(ctx, reader, metadataStates, collect)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					return
				}
				require.NoError(t, err)
				require.NoError(t, k.PostCDC(t.Context(), reader))
				if tc.threads > 1 {
					require.Len(t, got, len(tc.want)*(reader+1)/tc.threads, "each reader reads its own share of the partitions")
				}
			}
			require.Equal(t, config.MaxThreads, k.MaxConnections())
			// Which reader holds which partition is the broker's choice.
			slices.SortStableFunc(got, func(a, b abstract.CDCChange) int {
				first, _ := a.Data[Partition].(int32)
				second, _ := b.Data[Partition].(int32)
				return cmp.Compare(first, second)
			})
			require.Equal(t, tc.want, got)
			offsets, err := admin.FetchOffsets(t.Context(), config.ConsumerGroupID)
			require.NoError(t, err)
			for partition := range partitions {
				committed, _ := offsets.Lookup(topic, partition)
				require.Equal(t, tc.wantCommitted, committed.At)
			}
		})
	}
}

func TestKafkaChangeStreamConfig(t *testing.T) {
	testCases := []struct {
		name           string
		wantSequential bool
		wantParallel   bool
		wantConcurrent bool
	}{
		{
			name:         "reads the partitions through parallel change streams",
			wantParallel: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sequential, parallel, concurrent := (&Kafka{}).ChangeStreamConfig()
			require.Equal(t, tc.wantSequential, sequential)
			require.Equal(t, tc.wantParallel, parallel)
			require.Equal(t, tc.wantConcurrent, concurrent)
		})
	}
}

func TestKafkaPreCDC(t *testing.T) {
	testutils.UseStateFile(t)
	testCases := []struct {
		name string
		// noStreams starts CDC without any stream.
		noStreams bool
		// savedGroup stores the test's consumer group in the global state, with none in the config.
		savedGroup bool
		canceled   bool
		wantErr    string
	}{
		{
			name:      "fails without streams",
			noStreams: true,
			wantErr:   "no valid streams found for CDC",
		},
		{
			name:       "resumes with the consumer group the state saved",
			savedGroup: true,
		},
		{
			name:     "fails when the broker cannot be asked for the group's consumers",
			canceled: true,
			wantErr:  "failed to remove existing consumers",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			h := testhandler.New(t)
			config := testConfig(h)
			topic := h.Database(kafkatest.Source)
			k := &Kafka{config: config}
			require.NoError(t, k.Setup(t.Context()))
			t.Cleanup(func() { _ = k.Close() })
			require.NoError(t, k.client.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: []byte(`{"id":1}`)}).FirstErr())
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType}
			k.SetupState(state)
			if tc.savedGroup {
				state.SetGlobal(map[string]any{"consumer_group_id": config.ConsumerGroupID})
				config.ConsumerGroupID = ""
			}
			var streams []types.StreamInterface
			if !tc.noStreams {
				streams = []types.StreamInterface{types.NewStream(topic, "topics", nil).Wrap(0)}
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := k.PreCDC(ctx, streams)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, topic, k.consumerGroupID)
		})
	}
}

func TestKafkaPostCDC(t *testing.T) {
	testCases := []struct {
		name     string
		canceled bool
		wantErr  error
	}{
		{
			name: "commits nothing when the reader read nothing",
		},
		{
			name:     "fails once the sync is canceled",
			canceled: true,
			wantErr:  context.Canceled,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			h := testhandler.New(t)
			k := &Kafka{config: testConfig(h)}
			require.NoError(t, k.Setup(t.Context()))
			t.Cleanup(func() { _ = k.Close() })
			topic := h.Database(kafkatest.Source)
			require.NoError(t, k.client.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: []byte(`{"id":1}`)}).FirstErr())
			k.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType})
			require.NoError(t, k.PreCDC(t.Context(), []types.StreamInterface{types.NewStream(topic, "topics", nil).Wrap(0)}))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			require.ErrorIs(t, k.PostCDC(ctx, 0), tc.wantErr)
			offsets, err := kadm.NewClient(k.client).FetchOffsets(t.Context(), topic)
			require.NoError(t, err)
			_, committed := offsets.Lookup(topic, 0)
			require.False(t, committed)
		})
	}
}
