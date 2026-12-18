package kafkatest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestRegisterSchema(t *testing.T) {
	testCases := []struct {
		name     string
		schema   string
		canceled bool
		wantErr  string
	}{
		{
			name:   "registers a schema under the test's subject",
			schema: `{"type":"record","name":"user","fields":[{"name":"id","type":"long"}]}`,
		},
		{
			name:    "fails on a schema the registry rejects",
			schema:  `{"type":"record","name":"user","fields":[{"name":"id","type":"no_such_type"}]}`,
			wantErr: "Invalid schema",
		},
		{
			name:     "fails when the registry cannot be reached",
			schema:   `{"type":"record","name":"user","fields":[{"name":"id","type":"long"}]}`,
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Cleanup deletes the subject, which a rejected schema never made.
			subject := testhandler.New(t).Database(SchemaRegistry)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			id, err := RegisterSchema(ctx, subject, "AVRO", tc.schema)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NotZero(t, id, "the registry numbers schemas from 1")
		})
	}
}

func TestKafkaSourceCreate(t *testing.T) {
	testCases := []struct {
		name string
		// existing creates the topic the test owns a second time.
		existing bool
		canceled bool
		wantErr  string
	}{
		{
			name: "makes a topic of one partition",
		},
		{
			name:     "fails on a topic that exists",
			existing: true,
			wantErr:  kerr.TopicAlreadyExists.Message,
		},
		{
			name:     "fails when the broker cannot be reached",
			canceled: true,
			wantErr:  "operation was canceled",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			topic := testhandler.New(t).Database(Source)
			if !tc.existing {
				topic += "_created"
				t.Cleanup(func() { _ = Source.Drop(context.Background(), topic) })
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := Source.Create(ctx, topic)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, topicPartitions(t, topic))
		})
	}
}

func TestKafkaSourceDrop(t *testing.T) {
	testCases := []struct {
		name string
		// member keeps a consumer in the topic's consumer group while the topic is dropped.
		member   bool
		canceled bool
		wantErr  string
	}{
		{
			name: "deletes the topic",
		},
		{
			name:    "fails on a consumer group that still has a member",
			member:  true,
			wantErr: kerr.NonEmptyGroup.Message,
		},
		{
			name:     "fails when the broker cannot be reached",
			canceled: true,
			wantErr:  "operation was canceled",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			topic := testhandler.New(t).Database(Source)
			if tc.member {
				joinGroup(t, topic)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := Source.Drop(ctx, topic)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Zero(t, topicPartitions(t, topic))
		})
	}
}

func TestSchemaRegistrySourceDrop(t *testing.T) {
	testCases := []struct {
		name string
		// registered registers a schema under the subject first.
		registered bool
		canceled   bool
		wantErr    string
	}{
		{
			name:       "deletes the subject",
			registered: true,
		},
		{
			name: "a subject that has no schema is already dropped",
		},
		{
			name:     "fails when the registry cannot be reached",
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			subject := testhandler.New(t).Database(SchemaRegistry)
			if tc.registered {
				_, err := RegisterSchema(t.Context(), subject, "AVRO", `"string"`)
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := SchemaRegistry.Drop(ctx, subject)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			// The registry numbers a subject's versions from 1 again once the subject is gone for good.
			_, err = RegisterSchema(t.Context(), subject, "AVRO", `"long"`)
			require.NoError(t, err)
			require.Equal(t, []int{1}, subjectVersions(t, subject))
		})
	}
}

// topicPartitions counts the partitions the broker holds for topic, 0 when it has no such topic.
func topicPartitions(t *testing.T, topic string) int {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafkaService.Addr()))
	require.NoError(t, err)
	defer client.Close()
	topics, err := kadm.NewClient(client).ListTopics(t.Context(), topic)
	require.NoError(t, err)
	return len(topics[topic].Partitions)
}

// joinGroup keeps a consumer in the consumer group named after topic until the test ends.
func joinGroup(t *testing.T, topic string) {
	t.Helper()
	member, err := kgo.NewClient(kgo.SeedBrokers(kafkaService.Addr()), kgo.ConsumerGroup(topic), kgo.ConsumeTopics(topic))
	require.NoError(t, err)
	t.Cleanup(member.Close)
	require.Eventually(t, func() bool {
		groups, err := kadm.NewClient(member).DescribeGroups(t.Context(), topic)
		return err == nil && len(groups[topic].Members) == 1
	}, time.Minute, 100*time.Millisecond, "the consumer never joined its group")
}

// subjectVersions lists the versions the registry holds under subject.
func subjectVersions(t *testing.T, subject string) []int {
	t.Helper()
	var versions []int
	require.NoError(t, registryRequest(t.Context(), schemaRegistryService, http.MethodGet, "/subjects/"+subject+"/versions", nil, &versions))
	return versions
}
