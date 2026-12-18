package legacywriter

import (
	"context"
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockHardDeleteLegacyServer struct {
	hardDelete bool
	sentBatches [][]*proto.IcebergPayload_IceRecord
	commitSnap  int64
}

func (m *mockHardDeleteLegacyServer) SendClientRequest(_ context.Context, reqPayload interface{}) (interface{}, error) {
	req, ok := reqPayload.(*proto.IcebergPayload)
	if !ok {
		return nil, fmt.Errorf("unexpected payload %T", reqPayload)
	}
	switch req.Type {
	case proto.IcebergPayload_RECORDS:
		m.sentBatches = append(m.sentBatches, req.Records)
		// Mirror IcebergTableOperator.addToTablePerSchema + PositionalDeltaWriter.willWrite:
		// when hardDelete=true, RecordType=="d" writes no data row and splits runs across batch indices.
		var ranges []*proto.FilePositionMap_Range
		var pos int64
		runStartIdx := int32(-1)
		runStartPos := int64(-1)
		runCount := int32(0)
		flush := func() {
			if runCount > 0 {
				ranges = append(ranges, &proto.FilePositionMap_Range{
					BatchStartIdx: runStartIdx,
					StartPosition: runStartPos,
					Count:         runCount,
				})
			}
			runStartIdx, runStartPos, runCount = -1, -1, 0
		}
		for idx, r := range req.Records {
			if m.hardDelete && r.RecordType == "d" {
				flush()
				continue
			}
			if runCount == 0 || int32(idx) != runStartIdx+runCount {
				flush()
				runStartIdx = int32(idx)
				runStartPos = pos
				runCount = 1
			} else {
				runCount++
			}
			pos++
		}
		flush()

		var maps []*proto.FilePositionMap
		if len(ranges) > 0 {
			maps = []*proto.FilePositionMap{{
				FilePath: fmt.Sprintf("batch_%d.parquet", len(m.sentBatches)),
				Ranges:   ranges,
			}}
		}
		return &proto.RecordIngestResponse{
			Result:           "ok",
			Success:          true,
			FilePositionMaps: maps,
		}, nil
	case proto.IcebergPayload_COMMIT:
		return &proto.RecordIngestResponse{Result: "committed", Success: true, SnapshotId: m.commitSnap}, nil
	default:
		return nil, fmt.Errorf("unexpected payload type %v", req.Type)
	}
}

func TestLegacyWriter_HardDelete(t *testing.T) {
	schema := map[string]string{
		constants.OlakeID: "string",
		constants.OpType:  "string",
		"val":             "string",
	}

	makeStream := func(hardDelete bool) *types.ConfiguredStream {
		s := types.NewStream("orders", "shop", nil).Wrap(0)
		appendFalse := false
		posType := string(types.UpdateTypePosition)
		s.StreamMetadata.AppendMode = &appendFalse
		s.StreamMetadata.UpdateType = &posType
		s.StreamMetadata.HardDelete = hardDelete
		return s
	}

	makeRec := func(id, op, val string) types.RawRecord {
		return types.CreateRawRecord(
			map[string]any{constants.OlakeID: id, constants.OpType: op, "val": val},
			map[string]any{constants.OlakeID: id, constants.OpType: op},
			nil,
		)
	}

	t.Run("delete-only batch sends DeleteFilePath/DeletePosition and removes key from StreamIndex", func(t *testing.T) {
		srv := &mockHardDeleteLegacyServer{hardDelete: true, commitSnap: 501}
		idx := &mockLegacyIndex{rows: map[string]types.RowLocation{
			"1": {FilePath: "old.parquet", Position: 0},
			"2": {FilePath: "old.parquet", Position: 1},
		}}
		w := New(&destination.Options{ThreadID: "t-leg-hd-only", TableIndex: idx}, schema, makeStream(true), srv, true, types.NewStreamIndexThread(idx))

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeRec("1", "d", "gone"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 1}))

		require.Len(t, srv.sentBatches, 1)
		require.Len(t, srv.sentBatches[0], 1)
		assert.Equal(t, "old.parquet", srv.sentBatches[0][0].GetDeleteFilePath())
		assert.Equal(t, int64(0), srv.sentBatches[0][0].GetDeletePosition())
		assert.NotContains(t, idx.rows, "1")
		assert.Contains(t, idx.rows, "2")
	})

	t.Run("mixed batch [insert, hard-delete, insert] indexes surrounding inserts accurately and deletes middle key", func(t *testing.T) {
		srv := &mockHardDeleteLegacyServer{hardDelete: true, commitSnap: 502}
		idx := &mockLegacyIndex{rows: map[string]types.RowLocation{
			"1": {FilePath: "old.parquet", Position: 0},
		}}
		w := New(&destination.Options{ThreadID: "t-leg-hd-mix", TableIndex: idx}, schema, makeStream(true), srv, true, types.NewStreamIndexThread(idx))

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeRec("2", "c", "two"),
			makeRec("1", "d", "one"),
			makeRec("3", "c", "three"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 2}))

		assert.NotContains(t, idx.rows, "1")
		assert.Equal(t, types.RowLocation{FilePath: "batch_1.parquet", Position: 0}, idx.rows["2"])
		assert.Equal(t, types.RowLocation{FilePath: "batch_1.parquet", Position: 1}, idx.rows["3"])
	})

	t.Run("insert then hard-delete of same key in same batch deletes key from StreamIndex instead of keeping insert location", func(t *testing.T) {
		srv := &mockHardDeleteLegacyServer{hardDelete: true, commitSnap: 503}
		idx := &mockLegacyIndex{rows: map[string]types.RowLocation{}}
		w := New(&destination.Options{ThreadID: "t-leg-hd-ins-del", TableIndex: idx}, schema, makeStream(true), srv, true, types.NewStreamIndexThread(idx))

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeRec("1", "c", "ephemeral"),
			makeRec("1", "d", "ephemeral"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 3}))

		assert.NotContains(t, idx.rows, "1", "hard-delete after insert in same batch must remove key from index")
	})

	t.Run("hard-delete then re-insert of committed key in same batch sends pre-batch delete once and indexes new row", func(t *testing.T) {
		srv := &mockHardDeleteLegacyServer{hardDelete: true, commitSnap: 504}
		idx := &mockLegacyIndex{rows: map[string]types.RowLocation{
			"1": {FilePath: "old.parquet", Position: 7},
		}}
		w := New(&destination.Options{ThreadID: "t-leg-hd-del-reins", TableIndex: idx}, schema, makeStream(true), srv, true, types.NewStreamIndexThread(idx))

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeRec("1", "d", "old"),
			makeRec("1", "d", "old_dup"),
			makeRec("1", "u", "reborn"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 4}))

		require.Len(t, srv.sentBatches, 1)
		require.Len(t, srv.sentBatches[0], 3)
		assert.Equal(t, "old.parquet", srv.sentBatches[0][0].GetDeleteFilePath())
		assert.Equal(t, int64(7), srv.sentBatches[0][0].GetDeletePosition())
		assert.Nil(t, srv.sentBatches[0][1].DeleteFilePath, "duplicate delete must not re-emit pre-batch position")
		assert.Nil(t, srv.sentBatches[0][2].DeleteFilePath, "re-insert after hard-delete must not re-emit pre-batch position")
		assert.Equal(t, types.RowLocation{FilePath: "batch_1.parquet", Position: 0}, idx.rows["1"])
	})

	t.Run("default hard_delete=false keeps tombstone row indexed", func(t *testing.T) {
		srv := &mockHardDeleteLegacyServer{hardDelete: false, commitSnap: 505}
		idx := &mockLegacyIndex{rows: map[string]types.RowLocation{
			"1": {FilePath: "old.parquet", Position: 0},
		}}
		w := New(&destination.Options{ThreadID: "t-leg-soft", TableIndex: idx}, schema, makeStream(false), srv, true, types.NewStreamIndexThread(idx))

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeRec("1", "d", "tombstone"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 5}))

		assert.Equal(t, types.RowLocation{FilePath: "batch_1.parquet", Position: 0}, idx.rows["1"])
	})
}
