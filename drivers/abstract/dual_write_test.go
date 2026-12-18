package abstract

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const dualTestDestination types.DestinationType = "abstract-dual-test"

// dualTestStore tracks per-destination-table commits (keyed by "destDB.destTable") and
// distinguishes append vs upsert tables just like Iceberg.
type dualTestStore struct {
	mu              sync.Mutex
	rows            map[string][]types.RawRecord
	metadata        map[string]*types.MetadataState
	appendModes     map[string]bool
	droppedTables   []string
	failCommitMatch string
}

func newDualTestStore() *dualTestStore {
	return &dualTestStore{
		rows:        map[string][]types.RawRecord{},
		metadata:    map[string]*types.MetadataState{},
		appendModes: map[string]bool{},
	}
}

func dualTableKey(stream types.StreamInterface) string {
	return stream.GetDestinationDatabase(nil) + "." + stream.GetDestinationTable()
}

type dualTestWriter struct {
	store    *dualTestStore
	tableKey string
	opts     *destination.Options
	staged   []types.RawRecord
}

func (w *dualTestWriter) Spec() any                   { return struct{}{} }
func (w *dualTestWriter) Type() string                { return string(dualTestDestination) }
func (w *dualTestWriter) Check(context.Context) error { return nil }

func (w *dualTestWriter) Setup(_ context.Context, stream types.StreamInterface, _ any, opts *destination.Options) (any, *types.MetadataState, error) {
	w.tableKey = dualTableKey(stream)
	w.opts = opts
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	w.store.appendModes[w.tableKey] = stream.AppendModeEnabled()
	meta := w.store.metadata[w.tableKey]
	if meta == nil {
		return map[string]string{}, nil, nil
	}
	clone := *meta
	clone.FullRefreshCommittedIDs = slices.Clone(meta.FullRefreshCommittedIDs)
	return map[string]string{}, &clone, nil
}

func (w *dualTestWriter) FlattenAndCleanData(_ context.Context, records []types.RawRecord) (bool, []types.RawRecord, any, error) {
	// Mutate record.Data in place just like Iceberg.FlattenAndCleanData to catch any shared-map races under -race.
	for idx := range records {
		if records[idx].Data == nil {
			records[idx].Data = map[string]any{}
		}
		records[idx].Data["_mutated_for"] = w.tableKey
		maps.Copy(records[idx].Data, records[idx].OlakeColumns)
	}
	return false, records, map[string]string{}, nil
}

func (w *dualTestWriter) EvolveSchema(_ context.Context, globalSchema, _ any) (any, error) {
	return globalSchema, nil
}

func (w *dualTestWriter) Write(_ context.Context, records []types.RawRecord) error {
	w.staged = append(w.staged, records...)
	return nil
}

func (w *dualTestWriter) DropStreams(_ context.Context, streams []types.StreamInterface) error {
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	for _, s := range streams {
		w.store.droppedTables = append(w.store.droppedTables, dualTableKey(s))
	}
	return nil
}

func (w *dualTestWriter) Close(ctx context.Context, finalMetadataState any) error {
	if ctx.Err() != nil {
		return nil
	}
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	if w.store.failCommitMatch != "" && strings.Contains(w.opts.ThreadID, w.store.failCommitMatch) {
		return fmt.Errorf("commit failed for %s", w.opts.ThreadID)
	}
	if len(w.staged) == 0 && finalMetadataState == nil {
		return nil
	}
	w.store.rows[w.tableKey] = append(w.store.rows[w.tableKey], w.staged...)
	meta := w.store.metadata[w.tableKey]
	if meta == nil {
		meta = &types.MetadataState{}
		w.store.metadata[w.tableKey] = meta
	}
	if ms, ok := finalMetadataState.(*types.MetadataState); ok && ms != nil {
		meta.State = ms.State
		meta.DedupInserts = ms.DedupInserts
	} else if len(w.staged) > 0 {
		meta.FullRefreshCommittedIDs = append(meta.FullRefreshCommittedIDs, w.opts.ThreadID)
	}
	return nil
}

func newDualTestPool(t *testing.T, store *dualTestStore, streams ...types.StreamInterface) *destination.WriterPool {
	t.Helper()
	prev, hadPrev := destination.RegisteredWriters[dualTestDestination]
	destination.RegisteredWriters[dualTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return &dualTestWriter{store: store}, nil, nil
	}
	t.Cleanup(func() {
		if hadPrev {
			destination.RegisteredWriters[dualTestDestination] = prev
		} else {
			delete(destination.RegisteredWriters, dualTestDestination)
		}
	})
	pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: dualTestDestination}, streams, 10)
	require.NoError(t, err)
	t.Cleanup(func() { pool.Shutdown(context.Background()) })
	return pool
}

func makeDualStream(syncMode types.SyncMode) *types.ConfiguredStream {
	appendTrue := true
	s := types.NewStream("orders", "shop", nil).
		WithPrimaryKey("id").
		WithSyncMode(types.CDC, types.STRICTCDC, types.FULLREFRESH)
	s.SyncMode = syncMode
	cs := s.Wrap(0)
	cs.StreamMetadata = types.StreamMetadata{
		StreamName:          "orders",
		SyncMode:            syncMode,
		AppendMode:          &appendTrue,
		DestinationDatabase: "raw_cdc",
		DestinationTable:    "orders",
		PartitionRegex:      "/{now(), day}",
		SnapshotTarget: &types.SnapshotTarget{
			Enabled:             true,
			DestinationDatabase: "raw_cdc_current",
			DestinationTable:    "orders",
		},
	}
	return cs
}

func TestDualWrite_BackfillAndPartialRecovery(t *testing.T) {
	chunkA := types.Chunk{Min: int64(1), Max: int64(3)}
	chunkB := types.Chunk{Min: int64(3), Max: int64(5)}

	t.Run("writes both history and snapshot from one chunk scan and counts stats once", func(t *testing.T) {
		stream := makeDualStream(types.CDC)
		state := newSyncTestState(t, "")
		store := newDualTestStore()
		pool := newDualTestPool(t, store, stream)

		chunkReads := 0
		driver := NewAbstractDriver(t.Context(), stubDriver{
			typ: "mysql",
			chunks: func() (*types.Set[types.Chunk], error) {
				return types.NewSet(chunkA, chunkB), nil
			},
			chunkRows: func(c types.Chunk) ([]map[string]any, error) {
				chunkReads++
				if c == chunkA {
					return []map[string]any{{"id": int64(1)}, {"id": int64(2)}}, nil
				}
				return []map[string]any{{"id": int64(3)}, {"id": int64(4)}}, nil
			},
		})
		driver.SetupState(state)
		driver.GlobalConnGroup = utils.NewCGroupWithLimit(t.Context(), 1)

		backfilled := make(chan string, 1)
		require.NoError(t, driver.Backfill(t.Context(), backfilled, pool, stream))
		require.NoError(t, driver.GlobalConnGroup.Block())

		assert.Equal(t, 2, chunkReads, "each chunk must be read from source exactly once")
		assert.Equal(t, int64(4), pool.GetStats().ReadCount.Load(), "stats must count source rows once")
		assert.True(t, store.appendModes["raw_cdc.orders"])
		assert.False(t, store.appendModes["raw_cdc_current.orders"])
		assert.Len(t, store.rows["raw_cdc.orders"], 4)
		assert.Len(t, store.rows["raw_cdc_current.orders"], 4)
		for _, r := range store.rows["raw_cdc.orders"] {
			assert.Equal(t, "raw_cdc.orders", r.Data["_mutated_for"])
		}
		for _, r := range store.rows["raw_cdc_current.orders"] {
			assert.Equal(t, "raw_cdc_current.orders", r.Data["_mutated_for"])
		}
	})

	t.Run("partial crash recovery replays chunk only into lagging snapshot table", func(t *testing.T) {
		stream := makeDualStream(types.CDC)
		state := newSyncTestState(t, "")
		state.SetChunks(stream.Self(), types.NewSet(chunkA))

		store := newDualTestStore()
		// Simulate crash after history committed chunkA, before snapshot committed chunkA.
		store.metadata["raw_cdc.orders"] = &types.MetadataState{
			FullRefreshCommittedIDs: []string{"shop.orders_min[1]-max[3]"},
		}
		pool := newDualTestPool(t, store, stream)

		driver := NewAbstractDriver(t.Context(), stubDriver{
			typ: "mysql",
			chunkRows: func(types.Chunk) ([]map[string]any, error) {
				return []map[string]any{{"id": int64(1)}, {"id": int64(2)}}, nil
			},
		})
		driver.SetupState(state)
		driver.GlobalConnGroup = utils.NewCGroupWithLimit(t.Context(), 1)

		backfilled := make(chan string, 1)
		require.NoError(t, driver.Backfill(t.Context(), backfilled, pool, stream))
		require.NoError(t, driver.GlobalConnGroup.Block())

		assert.Empty(t, store.rows["raw_cdc.orders"], "already-committed history table must not receive duplicate chunk rows")
		assert.Len(t, store.rows["raw_cdc_current.orders"], 2, "lagging snapshot table must receive chunk rows")
	})
}

func TestDualWrite_CDCFanOutAndRecovery(t *testing.T) {
	t.Run("fans out CDC events including TRUNCATE to both tables with deterministic truncate ID", func(t *testing.T) {
		stream := makeDualStream(types.STRICTCDC)
		state := newSyncTestState(t, `{"type":"GLOBAL","global":{"state":{"position":{"Name":"bin.000001","Pos":100}},"streams":["shop.orders"]}}`)
		store := newDualTestStore()
		steady := false
		store.metadata["raw_cdc.orders"] = &types.MetadataState{DedupInserts: &steady, State: `{"position":{"Name":"bin.000001","Pos":100}}`}
		store.metadata["raw_cdc_current.orders"] = &types.MetadataState{DedupInserts: &steady, State: `{"position":{"Name":"bin.000001","Pos":100}}`}
		pool := newDualTestPool(t, store, stream)

		driver := NewAbstractDriver(t.Context(), stubDriver{
			typ:              "mysql",
			cdcSupported:     true,
			changeStreamMode: "sequential",
			streamChanges: func(ctx context.Context, _ int, _ map[string]any, onMsg CDCMsgFn) (any, error) {
				ts := time.Unix(1700000000, 0).UTC()
				extra := map[string]any{"_cdc_binlog_file_name": "bin.000001", "_cdc_binlog_file_pos": uint32(150)}
				events := []CDCChange{
					NewCDCChange(stream, ts, "insert", map[string]any{"id": int64(1)}, extra, 100, nil),
					NewCDCChange(stream, ts, "update", map[string]any{"id": int64(1)}, extra, 100, nil),
					NewCDCChange(stream, ts, "delete", map[string]any{"id": int64(1)}, extra, 100, nil),
					NewCDCChange(stream, ts, "truncate", map[string]any{}, extra, 0, nil),
					NewCDCChange(stream, ts, "insert", map[string]any{"id": int64(2)}, extra, 100, nil),
				}
				for _, ev := range events {
					if err := onMsg(ctx, ev); err != nil {
						return nil, err
					}
				}
				return map[string]any{"position": map[string]any{"Name": "bin.000001", "Pos": 200}}, nil
			},
		})
		driver.SetupState(state)

		require.NoError(t, driver.RunChangeStream(t.Context(), pool, stream))
		require.NoError(t, driver.GlobalConnGroup.Block())

		assert.Equal(t, int64(5), pool.GetStats().ReadCount.Load(), "stats must count source CDC events once")
		assert.Equal(t, int64(400), pool.GetStats().BytesRead.Load(), "source bytes must be counted once")

		histRows := store.rows["raw_cdc.orders"]
		snapRows := store.rows["raw_cdc_current.orders"]
		require.Len(t, histRows, 5)
		require.Len(t, snapRows, 5)

		wantOps := []string{"c", "u", "d", "t", "c"}
		for i, wantOp := range wantOps {
			assert.Equal(t, wantOp, histRows[i].OlakeColumns[constants.OpType])
			assert.Equal(t, wantOp, snapRows[i].OlakeColumns[constants.OpType])
			assert.Equal(t, "raw_cdc.orders", histRows[i].Data["_mutated_for"])
			assert.Equal(t, "raw_cdc_current.orders", snapRows[i].Data["_mutated_for"])
		}
		truncID := histRows[3].OlakeColumns[constants.OlakeID].(string)
		assert.True(t, strings.HasPrefix(truncID, "truncate:"), "truncate row must carry synthetic truncate: _olake_id")
		assert.Equal(t, truncID, snapRows[3].OlakeColumns[constants.OlakeID], "both tables must receive the same deterministic truncate ID")
	})

	t.Run("partial CDC crash recovery replays only to lagging snapshot table", func(t *testing.T) {
		stream := makeDualStream(types.STRICTCDC)
		// Source state is still at pos=100; history already committed pos=200, snapshot still at pos=100.
		state := newSyncTestState(t, `{"type":"GLOBAL","global":{"state":{"server_id":1001,"state":{"position":{"Name":"bin.000001","Pos":100}}},"streams":["shop.orders"]}}`)
		store := newDualTestStore()
		steady := false
		store.metadata["raw_cdc.orders"] = &types.MetadataState{DedupInserts: &steady, State: `{"position":{"Name":"bin.000001","Pos":200}}`}
		store.metadata["raw_cdc_current.orders"] = &types.MetadataState{DedupInserts: &steady, State: `{"position":{"Name":"bin.000001","Pos":100}}`}
		pool := newDualTestPool(t, store, stream)

		var gotMetadata map[string]any
		driver := NewAbstractDriver(t.Context(), stubDriver{
			typ:              "mysql",
			cdcSupported:     true,
			changeStreamMode: "sequential",
			streamChanges: func(ctx context.Context, _ int, metadataStates map[string]any, onMsg CDCMsgFn) (any, error) {
				gotMetadata = maps.Clone(metadataStates)
				err := onMsg(ctx, NewCDCChange(stream, time.Unix(1700000000, 0).UTC(), "insert", map[string]any{"id": int64(42)}, nil, 50, nil))
				if err != nil {
					return nil, err
				}
				return `{"position":{"Name":"bin.000001","Pos":200}}`, nil
			},
		})
		driver.SetupState(state)

		require.NoError(t, driver.RunChangeStream(t.Context(), pool, stream))
		require.NoError(t, driver.GlobalConnGroup.Block())

		assert.Equal(t, `{"position":{"Name":"bin.000001","Pos":100}}`, gotMetadata[stream.ID()])
		assert.Equal(t, `{"position":{"Name":"bin.000001","Pos":200}}`, gotMetadata[stream.ID()+types.SnapshotWriterKeySuffix])
		assert.Empty(t, store.rows["raw_cdc.orders"], "already-committed history table must skip replayed rows")
		require.Len(t, store.rows["raw_cdc_current.orders"], 1, "lagging snapshot table must receive replayed rows")
	})

	t.Run("DropStreams drops both primary and companion snapshot tables", func(t *testing.T) {
		stream := makeDualStream(types.CDC)
		store := newDualTestStore()
		_ = newDualTestPool(t, store, stream)

		require.NoError(t, destination.DropStreams(t.Context(), &types.WriterConfig{Type: dualTestDestination}, []types.StreamInterface{stream}))
		assert.ElementsMatch(t, []string{"raw_cdc.orders", "raw_cdc_current.orders"}, store.droppedTables)
	})
}
