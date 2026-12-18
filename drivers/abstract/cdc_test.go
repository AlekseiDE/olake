package abstract

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// changeStreamLog records what each change stream of a RunChangeStream test read and acked.
type changeStreamLog struct {
	mu sync.Mutex
	// reads are "<identifier>:<stream IDs it had writers for>"
	reads []string
	// acks are "<identifier>:committed" when PostCDC ran after every table took that reader's
	// position, "<identifier>:uncommitted" when it ran before, "<identifier>:canceled" on a failed run
	acks []string
	// streams are the streams each reader read changes from
	streams map[int][]string
}

func TestAbstractDriverRunChangeStream(t *testing.T) {
	// a previous run finished both backfills
	const backfilledState = `{"type":"GLOBAL","global":{"state":{"lsn":"0/1"},"streams":["db.s0","db.s1"]}}`
	preCDCErr := errors.New("replication slot missing")
	splitErr := errors.New("table stats unavailable")

	testCases := []struct {
		name           string
		mode           string
		syncMode       types.SyncMode
		maxConnections int
		stateJSON      string
		// steadyState marks both tables as past the backfill overlap window
		steadyState bool
		// upsert gives both streams dedup keys: the source cannot tell an insert from an update
		upsert     bool
		preCDCErr  error
		splitErr   error
		failCommit string
		wantErr    string
		wantReads  []string
		wantAcks   []string
		wantRows   map[string][]string
		// wantBackfilled are the streams global state lists as backfilled
		wantBackfilled []string
	}{
		{
			name:      "sequential mode reads every stream in one change stream after both backfills",
			mode:      "sequential",
			syncMode:  types.CDC,
			wantReads: []string{"0:db.s0,db.s1"},
			wantAcks:  []string{"0:committed"},
			wantRows: map[string][]string{
				"db.s0": {"1/r", "100/i", "1/u", "1/d"},
				"db.s1": {"1/r", "100/i", "1/u", "1/d"},
			},
			wantBackfilled: []string{"db.s0", "db.s1"},
		},
		{
			name:           "parallel mode gives every reader a writer for every stream",
			mode:           "parallel",
			syncMode:       types.CDC,
			maxConnections: 2,
			wantReads:      []string{"0:db.s0,db.s1", "1:db.s0,db.s1"},
			wantAcks:       []string{"0:committed", "1:committed"},
			wantRows: map[string][]string{
				"db.s0": {"1/r", "100/i", "1/u", "1/d"},
				"db.s1": {"1/r", "101/i", "1/u", "1/d"},
			},
			wantBackfilled: []string{"db.s0", "db.s1"},
		},
		{
			name:      "concurrent mode gives each stream's reader only its own writer",
			mode:      "concurrent",
			syncMode:  types.CDC,
			wantReads: []string{"0:db.s0", "1:db.s1"},
			wantAcks:  []string{"0:committed", "1:committed"},
			wantRows: map[string][]string{
				"db.s0": {"1/r", "100/i", "1/u", "1/d"},
				"db.s1": {"1/r", "101/i", "1/u", "1/d"},
			},
		},
		{
			name:      "strict cdc streams skip the backfill",
			mode:      "sequential",
			syncMode:  types.STRICTCDC,
			wantReads: []string{"0:db.s0,db.s1"},
			wantAcks:  []string{"0:committed"},
			wantRows: map[string][]string{
				"db.s0": {"100/i", "1/u", "1/d"},
				"db.s1": {"100/i", "1/u", "1/d"},
			},
			wantBackfilled: []string{"db.s0", "db.s1"},
		},
		{
			name:        "finished backfills are not repeated and steady-state inserts are writes only",
			mode:        "sequential",
			syncMode:    types.CDC,
			stateJSON:   backfilledState,
			steadyState: true,
			wantReads:   []string{"0:db.s0,db.s1"},
			wantAcks:    []string{"0:committed"},
			wantRows: map[string][]string{
				"db.s0": {"100/c", "1/u", "1/d"},
				"db.s1": {"100/c", "1/u", "1/d"},
			},
			wantBackfilled: []string{"db.s0", "db.s1"},
		},
		{
			name:       "a failed commit leaves the position unacked",
			mode:       "sequential",
			syncMode:   types.STRICTCDC,
			failCommit: "db.s1_",
			wantErr:    "commit failed",
			wantReads:  []string{"0:db.s0,db.s1"},
			wantAcks:   []string{"0:canceled"},
			wantRows: map[string][]string{
				"db.s0": {"100/i", "1/u", "1/d"},
			},
			wantBackfilled: []string{"db.s0", "db.s1"},
		},
		{
			name:      "upsert streams write every change but a delete as an update",
			mode:      "sequential",
			syncMode:  types.STRICTCDC,
			upsert:    true,
			wantReads: []string{"0:db.s0,db.s1"},
			wantAcks:  []string{"0:committed"},
			wantRows: map[string][]string{
				"db.s0": {"100/u", "1/u", "1/d"},
				"db.s1": {"100/u", "1/u", "1/d"},
			},
			wantBackfilled: []string{"db.s0", "db.s1"},
		},
		{
			name:       "failed backfill commits never start the change stream",
			mode:       "sequential",
			syncMode:   types.CDC,
			failCommit: "_min[",
			wantErr:    "commit failed",
			wantRows:   map[string][]string{},
		},
		{
			name:      "a pre cdc failure stops before any backfill",
			mode:      "sequential",
			syncMode:  types.CDC,
			preCDCErr: preCDCErr,
			wantErr:   "failed in pre cdc run for driver[postgres]: " + preCDCErr.Error(),
			wantRows:  map[string][]string{},
		},
		{
			name:     "a backfill failure is not retried",
			mode:     "sequential",
			syncMode: types.CDC,
			splitErr: splitErr,
			wantErr:  constants.ErrNonRetryable.Error() + ": failed to run backfill: failed to get or split chunks: " + splitErr.Error(),
			wantRows: map[string][]string{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			streams := []types.StreamInterface{syncTestStream("s0", tc.syncMode), syncTestStream("s1", tc.syncMode)}
			byID := map[string]types.StreamInterface{}
			for _, stream := range streams {
				byID[stream.ID()] = stream
				if tc.upsert {
					stream.Self().StreamMetadata.DedupKeys = []string{"id"}
				}
			}
			state := newSyncTestState(t, tc.stateJSON)
			tables := newSyncTestTables()
			tables.failCommit = tc.failCommit
			if tc.steadyState {
				steady := false
				for id := range byID {
					tables.metadata[id] = &types.MetadataState{DedupInserts: &steady}
				}
			}
			pool := newSyncTestPool(t, tables, streams...)

			log := &changeStreamLog{streams: map[int][]string{}}
			driver := NewAbstractDriver(t.Context(), stubDriver{
				typ:              "postgres",
				cdcSupported:     true,
				maxConnections:   tc.maxConnections,
				changeStreamMode: tc.mode,
				preCDCErr:        tc.preCDCErr,
				chunks: func() (*types.Set[types.Chunk], error) {
					if tc.splitErr != nil {
						return nil, tc.splitErr
					}
					return types.NewSet(types.Chunk{}), nil
				},
				chunkRows: func(types.Chunk) ([]map[string]any, error) {
					return []map[string]any{{"id": int64(1)}}, nil
				},
				streamChanges: func(ctx context.Context, identifier int, metadataStates map[string]any, processFn CDCMsgFn) (any, error) {
					ids := slices.Sorted(maps.Keys(metadataStates))
					// a parallel reader reads the stream at its index, as MongoDB's do
					readIDs := ids
					if tc.mode == "parallel" {
						readIDs = []string{streams[identifier].ID()}
					}
					log.mu.Lock()
					log.reads = append(log.reads, fmt.Sprintf("%d:%s", identifier, strings.Join(ids, ",")))
					log.streams[identifier] = readIDs
					log.mu.Unlock()

					positions := map[string]any{}
					for _, id := range readIDs {
						for _, change := range []CDCChange{
							NewCDCChange(byID[id], time.Unix(100, 0), "insert", map[string]any{"id": int64(100 + identifier)}, nil, 0, nil),
							NewCDCChange(byID[id], time.Unix(101, 0), "update", map[string]any{"id": int64(1)}, nil, 0, nil),
							NewCDCChange(byID[id], time.Unix(102, 0), "delete", map[string]any{"id": int64(1)}, nil, 0, nil),
						} {
							if err := processFn(ctx, change); err != nil {
								return nil, err
							}
						}
						positions[id] = fmt.Sprintf("lsn-%d", identifier)
					}
					return positions, nil
				},
				postCDC: func(ctx context.Context, identifier int) error {
					log.mu.Lock()
					defer log.mu.Unlock()
					if ctx.Err() != nil {
						log.acks = append(log.acks, fmt.Sprintf("%d:canceled", identifier))
						return ctx.Err()
					}
					committed := true
					for _, id := range log.streams[identifier] {
						committed = committed && tables.hasCommittedState(id, fmt.Sprintf("lsn-%d", identifier))
					}
					log.acks = append(log.acks, fmt.Sprintf("%d:%s", identifier, map[bool]string{true: "committed", false: "uncommitted"}[committed]))
					return nil
				},
			})
			driver.SetupState(state)

			err := driver.RunChangeStream(t.Context(), pool, streams...)
			if err == nil {
				err = driver.GlobalConnGroup.Block()
			}

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.ElementsMatch(t, tc.wantReads, log.reads)
			assert.ElementsMatch(t, tc.wantAcks, log.acks)
			gotRows := map[string][]string{}
			for id := range byID {
				if rows := tables.rowsOf(id); rows != nil {
					gotRows[id] = rows
				}
			}
			assert.Equal(t, len(tc.wantRows), len(gotRows), "tables written")
			for id, rows := range tc.wantRows {
				assert.ElementsMatch(t, rows, gotRows[id], id)
			}
			var backfilled []string
			if global := state.GetGlobal(); global != nil && global.Streams != nil {
				backfilled = global.Streams.Array()
			}
			assert.ElementsMatch(t, tc.wantBackfilled, backfilled)
		})
	}
}
