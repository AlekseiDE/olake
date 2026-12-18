package driver

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils"
)

// incrementalEvents is the table the incremental tests read: rows 3 and 4 have no updated_at, so only seq orders them.
var incrementalEvents = []string{
	`CREATE TABLE events (id int PRIMARY KEY, updated_at datetime, seq bigint)`,
	`INSERT INTO events VALUES (1, '2024-01-01 00:00:00', 1), (2, '2024-01-03 00:00:00', 2), (3, NULL, 3), (4, NULL, 1)`,
}

// incrementalEventsStream returns the events stream of this test's own database, synced incrementally on cursorField.
func incrementalEventsStream(t *testing.T, cursorField string) (*MySQL, *types.ConfiguredStream) {
	t.Helper()
	m := standardSource(t, incrementalEvents...)
	schema, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: "events"})
	require.NoError(t, err)
	stream := schema.Wrap(0)
	stream.StreamMetadata.SyncMode = types.INCREMENTAL
	stream.StreamMetadata.CursorField = cursorField
	return m, stream
}

func TestMySQLStreamIncrementalChanges(t *testing.T) {
	testutils.UseStateFile(t)
	errUnwritable := errors.New("destination rejected the record")
	testCases := []struct {
		name        string
		cursorField string
		// state holds the cursor values a previous sync saved.
		state map[string]any
		// dropTable drops the table after its schema is read, as a table dropped between discover and sync is.
		dropTable   bool
		callbackErr error
		canceled    bool
		wantIDs     []int32
		wantErr     string
	}{
		{
			name:        "reads only the rows past the cursor",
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
			name:        "a timestamp cursor saved as text compares as a timestamp",
			cursorField: "updated_at",
			state: map[string]any{
				"updated_at": "2024-01-02T00:00:00.000000000Z",
			},
			wantIDs: []int32{2},
		},
		{
			name:        "rows without a primary cursor are read past the secondary cursor",
			cursorField: "updated_at:seq",
			state: map[string]any{
				"updated_at": "2024-01-02T00:00:00.000000000Z",
				"seq":        int64(2),
			},
			wantIDs: []int32{2, 3},
		},
		{
			name:        "a cursor at the newest row reads nothing",
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(3),
			},
		},
		{
			name:        "a cursor column missing from the schema fails",
			cursorField: "missing",
			state: map[string]any{
				"missing": int64(1),
			},
			wantErr: "cursor field missing not found in schema",
		},
		{
			name:        "fails when a row cannot be written",
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(1),
			},
			callbackErr: errUnwritable,
			wantErr:     errUnwritable.Error(),
		},
		{
			name:        "fails when the server cannot be asked",
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(1),
			},
			canceled: true,
			wantErr:  "failed to load column types of",
		},
		{
			name:        "fails when the table is gone",
			cursorField: "seq",
			state: map[string]any{
				"seq": int64(1),
			},
			dropTable: true,
			wantErr:   "failed to execute incremental query",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m, stream := incrementalEventsStream(t, tc.cursorField)
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			for cursor, value := range tc.state {
				state.SetCursor(stream, cursor, value)
			}
			m.SetupState(state)
			if tc.dropTable {
				_, err := m.client.ExecContext(t.Context(), "DROP TABLE events")
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var gotIDs []int32
			err := m.StreamIncrementalChanges(ctx, stream, func(_ context.Context, record map[string]any, _ int64) error {
				gotIDs = append(gotIDs, record["id"].(int32))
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

func TestMySQLFetchMaxCursorValues(t *testing.T) {
	testCases := []struct {
		name        string
		cursorField string
		// wantPrimary and wantSecondary are what the server's MAX returns, with text the driver reads as bytes kept as text.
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
			wantPrimary:   "2024-01-03 00:00:00",
			wantSecondary: int64(3),
		},
		{
			name:        "a cursor column missing from the schema fails",
			cursorField: "missing",
			wantErr:     "cursor field missing not found in schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m, stream := incrementalEventsStream(t, tc.cursorField)

			gotPrimary, gotSecondary, err := m.FetchMaxCursorValues(t.Context(), stream)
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
