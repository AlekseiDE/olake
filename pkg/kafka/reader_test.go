package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
)

// unreachableBroker returns a local address nothing listens on, so every request to it fails.
func unreachableBroker(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	require.NoError(t, listener.Close())
	return addr
}

// unreachableManager returns a manager for the olake-orders group whose admin client talks to
// unreachableBroker, with the client behind it.
func unreachableManager(t *testing.T) (*ReaderManager, *kgo.Client) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(unreachableBroker(t)), kgo.RequestRetries(0))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return NewReaderManager(ReaderConfig{ConsumerGroupID: "olake-orders", AdminClient: kadm.NewClient(client)}), client
}

// unreachableCtx bounds a request to unreachableBroker, which would otherwise retry for its full timeout.
func unreachableCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	t.Cleanup(cancel)
	return ctx
}

func TestReaderManagerGetReaderCount(t *testing.T) {
	testCases := []struct {
		name    string
		manager *ReaderManager
		want    int
	}{
		{
			name:    "no readers before any are created",
			manager: NewReaderManager(ReaderConfig{ConsumerGroupID: "olake-orders"}),
			want:    0,
		},
		{
			name: "one per created reader",
			manager: &ReaderManager{readers: []*kafkaReader{
				{id: "olake-orders-0", clientID: "olake-orders-client-0"},
				{id: "olake-orders-1", clientID: "olake-orders-client-1"},
			}},
			want: 2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.manager.GetReaderCount())
		})
	}
}

func TestReaderManagerGetPartitionOffsets(t *testing.T) {
	start := kadm.ListedOffset{Topic: "orders", Partition: 1, Offset: 40}
	end := kadm.ListedOffset{Topic: "orders", Partition: 1, Offset: 90}
	testCases := []struct {
		name         string
		startOffsets kadm.ListedOffsets
		endOffsets   kadm.ListedOffsets
		wantStart    kadm.ListedOffset
		wantEnd      kadm.ListedOffset
		wantFound    bool
	}{
		{
			name:         "both ends of the partition are listed",
			startOffsets: kadm.ListedOffsets{"orders": {1: start}},
			endOffsets:   kadm.ListedOffsets{"orders": {1: end}},
			wantStart:    start,
			wantEnd:      end,
			wantFound:    true,
		},
		{
			name:         "a partition without a start offset is skipped",
			startOffsets: kadm.ListedOffsets{"orders": {0: start}},
			endOffsets:   kadm.ListedOffsets{"orders": {1: end}},
			wantFound:    false,
		},
		{
			name:         "a partition without an end offset is skipped",
			startOffsets: kadm.ListedOffsets{"orders": {1: start}},
			endOffsets:   kadm.ListedOffsets{"payments": {1: end}},
			wantFound:    false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			gotStart, gotEnd, found := NewReaderManager(ReaderConfig{}).GetPartitionOffsets(tc.startOffsets, tc.endOffsets, "orders", 1)

			assert.Equal(t, tc.wantFound, found)
			assert.Equal(t, tc.wantStart, gotStart)
			assert.Equal(t, tc.wantEnd, gotEnd)
		})
	}
}

func TestReaderManagerFetchExitState(t *testing.T) {
	testCases := []struct {
		name       string
		nilManager bool
		exitMode   int32
		wantStop   bool
		wantErr    string
	}{
		{
			name:       "no manager, as in discover, never stops",
			nilManager: true,
			wantStop:   false,
		},
		{
			name:     "normal processing goes on",
			exitMode: normalProcessing,
			wantStop: false,
		},
		{
			name:     "a rebalance stops without an error",
			exitMode: gracefulExit,
			wantStop: true,
		},
		{
			name:     "lost partitions stop the sync for good",
			exitMode: nonRetryableExit,
			wantStop: true,
			wantErr:  "kafka sync aborted due to partition loss during consumer group rebalance",
		},
		{
			name:     "an unknown exit mode stops the sync for good",
			exitMode: 7,
			wantStop: true,
			wantErr:  "kafka sync aborted: unexpected exit mode",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var manager *ReaderManager
			if !tc.nilManager {
				manager = NewReaderManager(ReaderConfig{})
				manager.exitMode.Store(tc.exitMode)
			}

			stop, err := manager.FetchExitState()

			assert.Equal(t, tc.wantStop, stop)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, constants.ErrNonRetryable)
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestReaderManagerRestartReader(t *testing.T) {
	testCases := []struct {
		name string
		// seedBroker is the broker the recreated reader dials; "" leaves the reader slot empty
		seedBroker       string
		wantErr          string
		wantNonRetryable bool
	}{
		{
			name:             "a slot whose reader is gone",
			wantErr:          "reader not found for readerIndex 0",
			wantNonRetryable: false,
		},
		{
			name:             "a reader that cannot be recreated stops the sync for good",
			seedBroker:       "kafka:not-a-port",
			wantErr:          "failed to recreate kafka reader 0 after close",
			wantNonRetryable: true,
		},
		{
			name:       "the reader is recreated under the same reader and client ids",
			seedBroker: unreachableBroker(t),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			slot := &kafkaReader{id: "olake-orders-0", clientID: "olake-orders-client-0"}
			if tc.seedBroker != "" {
				previous, err := kgo.NewClient(kgo.SeedBrokers(unreachableBroker(t)))
				require.NoError(t, err)
				slot.reader = previous
			}
			manager := NewReaderManager(ReaderConfig{
				ConsumerGroupID: "olake-orders",
				Dialer:          []kgo.Opt{kgo.SeedBrokers(tc.seedBroker)},
			})
			manager.readers = append(manager.readers, slot)

			reader, err := manager.RestartReader(0)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Equal(t, tc.wantNonRetryable, errors.Is(err, constants.ErrNonRetryable))
				assert.Nil(t, reader)
				return
			}
			require.NoError(t, err)
			t.Cleanup(reader.Close)
			assert.Same(t, reader, manager.GetReader(0))
			assert.Equal(t, "olake-orders-client-0", reader.OptValue(kgo.ClientID))
			assert.Equal(t, "olake-orders-0", reader.OptValue(kgo.InstanceID))
			assert.Equal(t, "olake-orders", reader.OptValue(kgo.ConsumerGroup))
		})
	}
}

func TestReaderManagerListTopicOffsets(t *testing.T) {
	testCases := []struct {
		name    string
		topic   string
		wantErr string
	}{
		{
			name:    "a broker that cannot be reached",
			topic:   "orders",
			wantErr: "failed to list start offsets for topic orders: ",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager, _ := unreachableManager(t)

			startOffsets, endOffsets, err := manager.ListTopicOffsets(unreachableCtx(t), tc.topic)

			require.ErrorContains(t, err, tc.wantErr)
			assert.Nil(t, startOffsets)
			assert.Nil(t, endOffsets)
		})
	}
}

func TestReaderManagerFetchCommittedOffsets(t *testing.T) {
	testCases := []struct {
		name    string
		topic   string
		wantErr string
	}{
		{
			name:    "a broker that cannot be reached",
			topic:   "orders",
			wantErr: "failed to fetch committed offsets for group olake-orders topic orders: ",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager, _ := unreachableManager(t)

			offsets, err := manager.FetchCommittedOffsets(unreachableCtx(t), tc.topic)

			require.ErrorContains(t, err, tc.wantErr)
			assert.Nil(t, offsets)
		})
	}
}

func TestReaderManagerPartitionsForStream(t *testing.T) {
	testCases := []struct {
		name    string
		stream  types.StreamInterface
		wantErr string
	}{
		{
			name:    "a broker that cannot be reached",
			stream:  types.NewStream("orders", "shop", nil).Wrap(0),
			wantErr: "failed to fetch topic metadata for topic orders: ",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager, _ := unreachableManager(t)

			partitions, err := manager.PartitionsForStream(unreachableCtx(t), tc.stream)

			require.ErrorContains(t, err, tc.wantErr)
			assert.Nil(t, partitions)
		})
	}
}

func TestReaderManagerRemoveExistingConsumers(t *testing.T) {
	testCases := []struct {
		name    string
		wantErr string
	}{
		{
			name:    "a group coordinator that never answers",
			wantErr: "describe groups failed: ",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager, client := unreachableManager(t)

			err := manager.RemoveExistingConsumers(unreachableCtx(t), client)

			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestCustomGroupBalancerBalance(t *testing.T) {
	testCases := []struct {
		name string
		// withData are the partitions of orders that have messages to sync
		withData  []int32
		members   []string
		wantPlans [][]int32
	}{
		{
			name:     "no members get no plan",
			withData: []int32{0, 1},
		},
		{
			name:      "a single member takes every partition with data and none without",
			withData:  []int32{0, 2},
			members:   []string{"reader-0"},
			wantPlans: [][]int32{{0, 2}},
		},
		{
			name:      "members take the partitions with data in turn",
			withData:  []int32{0, 1, 2, 3},
			members:   []string{"reader-0", "reader-1"},
			wantPlans: [][]int32{{0, 2}, {1, 3}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			partitionMeta := map[string]types.PartitionMetaData{}
			for _, partition := range tc.withData {
				partitionMeta[PartitionMetadataKey("orders", partition)] = types.PartitionMetaData{}
			}
			balancer := NewCustomGroupBalancer(partitionMeta)
			members := []kmsg.JoinGroupResponseMember{}
			for _, member := range tc.members {
				members = append(members, kmsg.JoinGroupResponseMember{
					MemberID:         member,
					ProtocolMetadata: balancer.JoinGroupMetadata([]string{"orders"}, nil, 0),
				})
			}
			consumerBalancer, err := kgo.NewConsumerBalancer(balancer, members)
			require.NoError(t, err)

			plan, ok := balancer.Balance(consumerBalancer, map[string]int32{"orders": 4}).(*kgo.BalancePlan)
			require.True(t, ok)

			var plans [][]int32
			for _, topics := range plan.AsMemberIDMap() {
				plans = append(plans, topics["orders"])
			}
			assert.ElementsMatch(t, tc.wantPlans, plans)
		})
	}
}

func TestReaderInstanceID(t *testing.T) {
	t.Run("default id when no InstanceID is set", func(t *testing.T) {
		manager := NewReaderManager(ReaderConfig{})
		id, err := manager.readerInstanceID(0, map[string]struct{}{})
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(id, "group_"), "got %q", id)
	})

	t.Run("static id from InstanceID", func(t *testing.T) {
		manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{
			InstanceID: func(readerIndex int) string { return fmt.Sprintf("run-task-%d", readerIndex) },
		}})
		seen := map[string]struct{}{}
		first, err := manager.readerInstanceID(0, seen)
		require.NoError(t, err)
		second, err := manager.readerInstanceID(1, seen)
		require.NoError(t, err)
		assert.Equal(t, "run-task-0", first)
		assert.Equal(t, "run-task-1", second)
	})

	t.Run("empty id is rejected", func(t *testing.T) {
		manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{
			InstanceID: func(int) string { return "" },
		}})
		_, err := manager.readerInstanceID(0, map[string]struct{}{})
		assert.ErrorContains(t, err, "empty instance id")
	})

	t.Run("duplicate id is rejected", func(t *testing.T) {
		manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{
			InstanceID: func(int) string { return "same" },
		}})
		seen := map[string]struct{}{}
		_, err := manager.readerInstanceID(0, seen)
		require.NoError(t, err)
		_, err = manager.readerInstanceID(1, seen)
		assert.ErrorContains(t, err, "duplicate instance id")
	})
}

func TestCreateReadersKeepMembersRequiresInstanceID(t *testing.T) {
	// returns before any Kafka call, so no broker is needed
	manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{KeepMembers: true}})
	err := manager.CreateReaders(context.Background(), nil)
	assert.ErrorContains(t, err, "KeepMembers requires InstanceID")
}

func TestReaderManagerWaitForPartitionAssignment(t *testing.T) {
	testCases := []struct {
		name           string
		sessionTimeout time.Duration
	}{
		{
			name: "a cancelled sync returns its own error",
		},
		{
			name:           "a cancelled sync with a session timeout does not blame the broker",
			sessionTimeout: 30 * time.Minute,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager := NewReaderManager(ReaderConfig{Membership: GroupMembership{SessionTimeout: tc.sessionTimeout}})
			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			err := manager.waitForPartitionAssignment(ctx)

			require.ErrorIs(t, err, context.Canceled)
			assert.NotContains(t, err.Error(), "group.max.session.timeout.ms")
		})
	}
}
