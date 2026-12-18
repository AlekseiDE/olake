package abstract

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAbstractDriverBackfill(t *testing.T) {
	chunkA := types.Chunk{Min: nil, Max: int64(3)}
	chunkB := types.Chunk{Min: int64(3), Max: int64(5)}
	chunkC := types.Chunk{Min: int64(5), Max: nil}
	rowIDs := map[types.Chunk][]int64{chunkA: {1, 2}, chunkB: {3, 4}, chunkC: {5, 6}}
	splitAll := func() (*types.Set[types.Chunk], error) { return types.NewSet(chunkA, chunkB, chunkC), nil }
	splitErr := errors.New("table stats unavailable")
	readErr := errors.New("connection reset mid-chunk")

	testCases := []struct {
		name     string
		syncMode types.SyncMode
		// pending are the chunks a previous run left in state; nil starts a new backfill
		pending []types.Chunk
		split   func() (*types.Set[types.Chunk], error)
		// committedThreads and committedRows are what the destination already holds from a run
		// that committed but stopped before saving state
		committedThreads []string
		committedRows    []types.RawRecord
		readErrs         map[types.Chunk]error
		failCommit       string
		wantErr          string
		wantRows         []string
		wantPending      []types.Chunk
		wantBackfilled   bool
		// wantPendingAtCommit is how many chunks state still held when each commit landed
		wantPendingAtCommit []any
	}{
		{
			name:                "splits the table and removes each chunk after its commit",
			syncMode:            types.INCREMENTAL,
			split:               splitAll,
			wantRows:            []string{"1/r", "2/r", "3/r", "4/r", "5/r", "6/r"},
			wantPending:         nil,
			wantBackfilled:      true,
			wantPendingAtCommit: []any{3, 2, 1},
		},
		{
			name:     "resumes only the chunks left in state",
			syncMode: types.INCREMENTAL,
			pending:  []types.Chunk{chunkB, chunkC},
			split: func() (*types.Set[types.Chunk], error) {
				return nil, errors.New("chunks must not be split again while some are pending")
			},
			wantRows:            []string{"3/r", "4/r", "5/r", "6/r"},
			wantBackfilled:      true,
			wantPendingAtCommit: []any{2, 1},
		},
		{
			name:             "a chunk the destination already committed is not written again",
			syncMode:         types.INCREMENTAL,
			pending:          []types.Chunk{chunkA, chunkB, chunkC},
			split:            splitAll,
			committedThreads: []string{"db.s_min[<nil>]-max[3]"},
			committedRows: []types.RawRecord{
				types.CreateRawRecord(map[string]any{"id": int64(1)}, map[string]any{constants.OpType: "r"}, nil),
				types.CreateRawRecord(map[string]any{"id": int64(2)}, map[string]any{constants.OpType: "r"}, nil),
			},
			wantRows:            []string{"1/r", "2/r", "3/r", "4/r", "5/r", "6/r"},
			wantBackfilled:      true,
			wantPendingAtCommit: []any{3, 2, 1},
		},
		{
			name:                "a failed commit keeps its chunk and the unread ones pending",
			syncMode:            types.INCREMENTAL,
			split:               splitAll,
			failCommit:          "min[3]-max[5]",
			wantErr:             "commit failed",
			wantRows:            []string{"1/r", "2/r"},
			wantPending:         []types.Chunk{chunkB, chunkC},
			wantPendingAtCommit: []any{3},
		},
		{
			name:                "a read failure mid-chunk rolls back the rows it pushed",
			syncMode:            types.INCREMENTAL,
			split:               splitAll,
			readErrs:            map[types.Chunk]error{chunkB: readErr},
			wantErr:             readErr.Error(),
			wantRows:            []string{"1/r", "2/r"},
			wantPending:         []types.Chunk{chunkB, chunkC},
			wantPendingAtCommit: []any{3},
		},
		{
			name:     "a split failure fails the backfill before any chunk is saved",
			syncMode: types.INCREMENTAL,
			split: func() (*types.Set[types.Chunk], error) {
				return nil, splitErr
			},
			wantErr: "failed to get or split chunks: " + splitErr.Error(),
		},
		{
			name:     "an empty table completes the backfill without a writer",
			syncMode: types.INCREMENTAL,
			split: func() (*types.Set[types.Chunk], error) {
				return types.NewSet[types.Chunk](), nil
			},
			wantBackfilled: true,
		},
		{
			name:                "a cdc stream's backfill rows carry the zero cdc timestamp",
			syncMode:            types.CDC,
			split:               splitAll,
			wantRows:            []string{"1/r", "2/r", "3/r", "4/r", "5/r", "6/r"},
			wantBackfilled:      true,
			wantPendingAtCommit: []any{3, 2, 1},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := syncTestStream("s", tc.syncMode)
			state := newSyncTestState(t, "")
			if tc.pending != nil {
				state.SetChunks(stream.Self(), types.NewSet(tc.pending...))
			}

			tables := newSyncTestTables()
			tables.failCommit = tc.failCommit
			tables.rows[stream.ID()] = tc.committedRows
			if tc.committedThreads != nil {
				tables.metadata[stream.ID()] = &types.MetadataState{FullRefreshCommittedIDs: tc.committedThreads}
			}
			tables.sourcePosition = func() any { return state.GetChunks(stream.Self()).Len() }
			pool := newSyncTestPool(t, tables, stream)

			driver := NewAbstractDriver(t.Context(), stubDriver{
				typ:    "postgres",
				chunks: tc.split,
				chunkRows: func(chunk types.Chunk) ([]map[string]any, error) {
					var rows []map[string]any
					for _, id := range rowIDs[chunk] {
						rows = append(rows, map[string]any{"id": id})
					}
					return rows, tc.readErrs[chunk]
				},
			})
			driver.SetupState(state)
			// one chunk at a time, so the pending count each commit sees is fixed
			driver.GlobalConnGroup = utils.NewCGroupWithLimit(t.Context(), 1)

			backfilled := make(chan string, 1)
			err := driver.Backfill(t.Context(), backfilled, pool, stream)
			if err == nil {
				err = driver.GlobalConnGroup.Block()
			}

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantRows, tables.rowsOf(stream.ID()))
			assert.Equal(t, tc.wantPendingAtCommit, tables.positions)
			assert.Equal(t, tc.wantBackfilled, len(backfilled) == 1, "backfill reported complete")
			if pending := state.GetChunks(stream.Self()); pending != nil {
				assert.ElementsMatch(t, tc.wantPending, pending.Array())
				assert.Equal(t, tc.wantBackfilled, state.HasCompletedBackfill(stream.Self()))
			} else {
				assert.Empty(t, tc.wantPending)
			}

			for _, row := range tables.rows[stream.ID()][len(tc.committedRows):] {
				assert.Equal(t, fmt.Sprint(row.Data["id"]), row.OlakeColumns[constants.OlakeID], "a single-column key is its own _olake_id")
				cdcTimestamp, hasCDCTimestamp := row.OlakeColumns[constants.CdcTimestamp]
				assert.Equal(t, tc.syncMode == types.CDC, hasCDCTimestamp)
				if hasCDCTimestamp {
					assert.Equal(t, time.Unix(0, 0), cdcTimestamp)
				}
			}
		})
	}
}
