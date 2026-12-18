package driver

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils"
)

// incrementalEvents are the documents the incremental tests read: event 3 has no updated_at and event 4 a null one,
// so only seq orders them.
var incrementalEvents = []any{
	bson.D{{Key: "_id", Value: int32(1)}, {Key: "updated_at", Value: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)}, {Key: "seq", Value: int64(1)}},
	bson.D{{Key: "_id", Value: int32(2)}, {Key: "updated_at", Value: time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC)}, {Key: "seq", Value: int64(2)}},
	bson.D{{Key: "_id", Value: int32(3)}, {Key: "seq", Value: int64(3)}},
	bson.D{{Key: "_id", Value: int32(4)}, {Key: "updated_at", Value: nil}, {Key: "seq", Value: int64(1)}},
}

// incrementalEventsStream returns the events stream of this test's own database, synced in syncMode on cursorField,
// with state holding the cursor values a previous sync saved.
func incrementalEventsStream(t *testing.T, syncMode types.SyncMode, cursorField string, state map[string]any) (*Mongo, *types.ConfiguredStream) {
	t.Helper()
	m := setupTestMongo(t, "events", incrementalEvents)
	schema, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: "events"})
	require.NoError(t, err)
	stream := schema.Wrap(0)
	stream.StreamMetadata.SyncMode = syncMode
	stream.StreamMetadata.CursorField = cursorField
	cursors := &types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType}
	for cursor, value := range state {
		cursors.SetCursor(stream, cursor, value)
	}
	m.SetupState(cursors)
	return m, stream
}

func TestMongoStreamIncrementalChanges(t *testing.T) {
	testutils.UseStateFile(t)
	errUnwritable := errors.New("destination is unwritable")
	testCases := []struct {
		name        string
		cursorField string
		state       map[string]any
		callbackErr error
		canceled    bool
		wantIDs     []int32
		wantErr     string
	}{
		{
			name:        "reads only the documents past the cursor",
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(1),
			},
			wantIDs: []int32{2, 3},
		},
		{
			name:        "a cursor read back from the state file as a float compares as a number",
			cursorField: "seq",
			state: map[string]any{
				"seq": float64(1),
			},
			wantIDs: []int32{2, 3},
		},
		{
			name:        "a date cursor saved as text compares as a date",
			cursorField: "updated_at",
			state: map[string]any{
				"updated_at": "2024-01-02T00:00:00.000000000Z",
			},
			wantIDs: []int32{2},
		},
		{
			name:        "documents without a primary cursor are read past the secondary cursor",
			cursorField: "updated_at:seq",
			state: map[string]any{
				"updated_at": "2024-01-02T00:00:00.000000000Z",
				"seq":        int64(2),
			},
			wantIDs: []int32{2, 3},
		},
		{
			name:        "a cursor at the newest document reads nothing",
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(3),
			},
		},
		{
			name:        "without a saved cursor no document is past it",
			cursorField: "seq",
		},
		{
			name:        "documents past the primary cursor are read when no secondary cursor was saved",
			cursorField: "updated_at:seq",
			state: map[string]any{
				"updated_at": "2024-01-02T00:00:00.000000000Z",
			},
			wantIDs: []int32{2},
		},
		{
			name:        "a document the destination cannot take fails the read",
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(2),
			},
			callbackErr: errUnwritable,
			wantErr:     "destination is unwritable",
		},
		{
			name:        "a canceled read fails",
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(1),
			},
			canceled: true,
			wantErr:  "failed to execute incremental query",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m, stream := incrementalEventsStream(t, types.INCREMENTAL, tc.cursorField, tc.state)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var gotIDs []int32
			err := m.StreamIncrementalChanges(ctx, stream, func(_ context.Context, record map[string]any, _ int64) error {
				gotIDs = append(gotIDs, record["_id"].(int32))
				return tc.callbackErr
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tc.wantIDs, gotIDs)
		})
	}
}

func TestMongoFetchMaxCursorValues(t *testing.T) {
	testCases := []struct {
		name          string
		cursorField   string
		empty         bool
		canceled      bool
		wantPrimary   any
		wantSecondary any
		wantErr       string
	}{
		{
			name:        "returns the largest value of the cursor",
			cursorField: "seq",
			wantPrimary: int64(3),
		},
		{
			name:          "returns the largest value of both cursors",
			cursorField:   "updated_at:seq",
			wantPrimary:   time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC),
			wantSecondary: int64(3),
		},
		{
			name:        "an empty collection has no largest value",
			cursorField: "seq",
			empty:       true,
		},
		{
			name:        "cursors that no document holds have no largest value",
			cursorField: "absent:missing",
		},
		{
			name:        "a canceled read fails",
			cursorField: "seq",
			canceled:    true,
			wantErr:     "failed to execute find max cursor values",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m, stream := incrementalEventsStream(t, types.INCREMENTAL, tc.cursorField, nil)
			if tc.empty {
				_, err := m.client.Database(m.config.Database).Collection("events").DeleteMany(t.Context(), bson.D{})
				require.NoError(t, err)
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			gotPrimary, gotSecondary, err := m.FetchMaxCursorValues(ctx, stream)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantPrimary, gotPrimary)
			require.Equal(t, tc.wantSecondary, gotSecondary)
		})
	}
}

func TestMongoThresholdFilter(t *testing.T) {
	testutils.UseStateFile(t)
	testCases := []struct {
		name        string
		syncMode    types.SyncMode
		cursorField string
		state       map[string]any
		// wantIDs are the events the returned conditions match.
		wantIDs []int32
		wantErr string
	}{
		{
			name:        "a full refresh stream filters nothing",
			syncMode:    types.FULLREFRESH,
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(1),
			},
			wantIDs: []int32{1, 2, 3, 4},
		},
		{
			name:        "an incremental stream without a saved cursor filters nothing",
			syncMode:    types.INCREMENTAL,
			cursorField: "seq",
			wantIDs:     []int32{1, 2, 3, 4},
		},
		{
			name:        "keeps the documents up to the saved cursor",
			syncMode:    types.INCREMENTAL,
			cursorField: "seq",
			state: map[string]any{
				"seq": float64(2),
			},
			wantIDs: []int32{1, 2, 4},
		},
		{
			name:        "a date cursor saved as text keeps the documents up to that date and those without one",
			syncMode:    types.INCREMENTAL,
			cursorField: "updated_at",
			state: map[string]any{
				"updated_at": "2024-01-02T00:00:00.000000000Z",
			},
			wantIDs: []int32{1, 3, 4},
		},
		{
			name:        "both cursors bound the documents",
			syncMode:    types.INCREMENTAL,
			cursorField: "updated_at:seq",
			state: map[string]any{
				"updated_at": "2024-01-02T00:00:00.000000000Z",
				"seq":        int64(1),
			},
			wantIDs: []int32{1, 4},
		},
		{
			name:        "a saved cursor that does not fit the cursor type fails",
			syncMode:    types.INCREMENTAL,
			cursorField: "seq",
			state: map[string]any{
				"seq": "not-a-number",
			},
			wantErr: "failed to convert primary cursor value",
		},
		{
			name:        "a saved secondary cursor that does not fit its type fails",
			syncMode:    types.INCREMENTAL,
			cursorField: "updated_at:seq",
			state: map[string]any{
				"updated_at": "2024-01-02T00:00:00.000000000Z",
				"seq":        "not-a-number",
			},
			wantErr: "failed to convert secondary cursor value",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m, stream := incrementalEventsStream(t, tc.syncMode, tc.cursorField, tc.state)

			conditions, err := m.ThresholdFilter(stream)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			filter := bson.D{}
			if len(conditions) > 0 {
				filter = bson.D{{Key: "$and", Value: conditions}}
			}
			cursor, err := m.client.Database(m.config.Database).Collection("events").Find(t.Context(), filter)
			require.NoError(t, err)
			var matched []struct {
				ID int32 `bson:"_id"`
			}
			require.NoError(t, cursor.All(t.Context(), &matched))
			gotIDs := make([]int32, 0, len(matched))
			for _, event := range matched {
				gotIDs = append(gotIDs, event.ID)
			}
			require.ElementsMatch(t, tc.wantIDs, gotIDs)
		})
	}
}
