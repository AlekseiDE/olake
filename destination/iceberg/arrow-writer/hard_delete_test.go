package arrowwriter

import (
	"context"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockHardDeleteArrowServer struct {
	mockArrowServer
	dvBatches []*proto.ArrowPayload_DeletionVectorBatch
}

func (m *mockHardDeleteArrowServer) SendClientRequest(ctx context.Context, reqPayload interface{}) (interface{}, error) {
	if req, ok := reqPayload.(*proto.ArrowPayload); ok && req.Type == proto.ArrowPayload_DELETION_VECTORS {
		m.dvBatches = append(m.dvBatches, req.Metadata.GetDeletionVectors())
		return &proto.ArrowIngestResponse{Result: "dv ok"}, nil
	}
	return m.mockArrowServer.SendClientRequest(ctx, reqPayload)
}

func countArrowCommittedRows(commitReq *proto.ArrowPayload) (dataRows, eqDelRows, posDelRows int64) {
	if commitReq == nil || commitReq.Metadata == nil {
		return 0, 0, 0
	}
	for _, fm := range commitReq.Metadata.FileMetadata {
		switch fm.FileType {
		case fileTypeData:
			dataRows += fm.RecordCount
		case fileTypeEqualityDelete:
			eqDelRows += fm.RecordCount
		case fileTypePositionalDelete:
			posDelRows += fm.RecordCount
		}
	}
	return dataRows, eqDelRows, posDelRows
}

func TestArrowWriter_HardDelete(t *testing.T) {
	schema := map[string]string{
		constants.OlakeID:        "string",
		constants.OpType:         "string",
		constants.OlakeTimestamp: "timestamptz",
		"val":                    "string",
	}

	makeStream := func(updateType types.UpdateType, hardDelete bool) *types.ConfiguredStream {
		stream := types.NewStream("orders", "shop", nil).Wrap(0)
		appendFalse := false
		ut := string(updateType)
		stream.StreamMetadata.AppendMode = &appendFalse
		stream.StreamMetadata.UpdateType = &ut
		stream.StreamMetadata.HardDelete = hardDelete
		return stream
	}

	t.Run("eq mode delete-only batch emits equality delete file with zero data files", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 101}}
		stream := makeStream(types.UpdateTypeEquality, true)
		w, err := New(context.Background(), &destination.Options{ThreadID: "t-eq-del-only"}, nil, schema, stream, srv, true, nil)
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "d", "old"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 1}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(0), dataRows, "hard delete must not write tombstone rows to data files")
		assert.Equal(t, int64(1), eqDelRows, "delete-only batch must still emit equality delete file")
		assert.Equal(t, int64(0), posDelRows)
	})

	t.Run("eq mode insert then hard-delete in same batch emits positional delete without equality delete", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 102}}
		stream := makeStream(types.UpdateTypeEquality, true)
		w, err := New(context.Background(), &destination.Options{ThreadID: "t-eq-ins-del"}, nil, schema, stream, srv, true, nil)
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "c", "v1"),
			makeArrowTestRecord("1", "d", "v1"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 2}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(1), dataRows)
		assert.Equal(t, int64(0), eqDelRows)
		assert.Equal(t, int64(1), posDelRows)
	})

	t.Run("eq mode hard-delete then re-insert in same batch emits equality delete and new data row", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 103}}
		stream := makeStream(types.UpdateTypeEquality, true)
		w, err := New(context.Background(), &destination.Options{ThreadID: "t-eq-del-reins"}, nil, schema, stream, srv, true, nil)
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "d", "v1"),
			makeArrowTestRecord("1", "c", "v2"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 3}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(1), dataRows)
		assert.Equal(t, int64(1), eqDelRows)
		assert.Equal(t, int64(0), posDelRows)
	})

	t.Run("eq mode update then hard-delete in same batch emits both equality delete and positional delete", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 104}}
		stream := makeStream(types.UpdateTypeEquality, true)
		w, err := New(context.Background(), &destination.Options{ThreadID: "t-eq-upd-del"}, nil, schema, stream, srv, true, nil)
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "u", "v2"),
			makeArrowTestRecord("1", "d", "v2"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 4}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(1), dataRows)
		assert.Equal(t, int64(1), eqDelRows)
		assert.Equal(t, int64(1), posDelRows)
	})

	t.Run("pos mode delete-only batch emits positional delete and removes key from StreamIndex", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 201}}
		stream := makeStream(types.UpdateTypePosition, true)
		idx := &mockStreamIndex{
			lastSnap: 100,
			rows: map[string]types.RowLocation{
				"1": {FilePath: "s3://bucket/table/data/old.parquet", Position: 0},
				"2": {FilePath: "s3://bucket/table/data/old.parquet", Position: 1},
			},
		}
		opts := &destination.Options{ThreadID: "t-pos-del-only", TableIndex: idx}
		w, err := New(context.Background(), opts, nil, schema, stream, srv, true, types.NewStreamIndexThread(idx))
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "d", "old"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 10}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(0), dataRows)
		assert.Equal(t, int64(0), eqDelRows)
		assert.Equal(t, int64(1), posDelRows)
		assert.NotContains(t, idx.rows, "1", "hard-deleted key must be removed from StreamIndex on commit")
		assert.Contains(t, idx.rows, "2")
		assert.Equal(t, int64(201), idx.commitSnap)
	})

	t.Run("pos mode insert then hard-delete in same batch deletes newly written row and drops key from StreamIndex", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 202}}
		stream := makeStream(types.UpdateTypePosition, true)
		idx := &mockStreamIndex{lastSnap: 100, rows: map[string]types.RowLocation{}}
		opts := &destination.Options{ThreadID: "t-pos-ins-del", TableIndex: idx}
		w, err := New(context.Background(), opts, nil, schema, stream, srv, true, types.NewStreamIndexThread(idx))
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "c", "ephemeral"),
			makeArrowTestRecord("1", "d", "ephemeral"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 11}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(1), dataRows)
		assert.Equal(t, int64(0), eqDelRows)
		assert.Equal(t, int64(1), posDelRows)
		assert.NotContains(t, idx.rows, "1")
	})

	t.Run("pos mode hard-delete then re-insert in same batch emits one positional delete and indexes new row", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 203}}
		stream := makeStream(types.UpdateTypePosition, true)
		idx := &mockStreamIndex{
			lastSnap: 100,
			rows: map[string]types.RowLocation{
				"1": {FilePath: "s3://bucket/table/data/old.parquet", Position: 0},
			},
		}
		opts := &destination.Options{ThreadID: "t-pos-del-reins", TableIndex: idx}
		w, err := New(context.Background(), opts, nil, schema, stream, srv, true, types.NewStreamIndexThread(idx))
		require.NoError(t, err)

		// Delete twice (second must be no-op) then re-insert with "u" (must not emit duplicate delete for old.parquet)
		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "d", "old"),
			makeArrowTestRecord("1", "d", "old"),
			makeArrowTestRecord("1", "u", "reborn"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 12}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(1), dataRows)
		assert.Equal(t, int64(0), eqDelRows)
		assert.Equal(t, int64(1), posDelRows, "must emit exactly one positional delete for the prior committed row")
		require.Contains(t, idx.rows, "1")
		assert.NotEqual(t, "s3://bucket/table/data/old.parquet", idx.rows["1"].FilePath)
		assert.Equal(t, int64(0), idx.rows["1"].Position)
	})

	t.Run("dv mode delete-only batch streams deletion vector and removes key from StreamIndex", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 301}}
		stream := makeStream(types.UpdateTypeDeletionVector, true)
		idx := &mockStreamIndex{
			lastSnap: 100,
			rows: map[string]types.RowLocation{
				"1": {FilePath: "s3://bucket/table/data/old.parquet", Position: 4},
			},
		}
		opts := &destination.Options{ThreadID: "t-dv-del-only", TableIndex: idx}
		w, err := New(context.Background(), opts, nil, schema, stream, srv, true, types.NewStreamIndexThread(idx))
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "d", "old"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 20}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(0), dataRows)
		assert.Equal(t, int64(0), eqDelRows)
		assert.Equal(t, int64(0), posDelRows)
		require.Len(t, srv.dvBatches, 1)
		require.Len(t, srv.dvBatches[0].Entries, 1)
		assert.Equal(t, "s3://bucket/table/data/old.parquet", srv.dvBatches[0].Entries[0].DataFilePath)
		assert.Equal(t, []int64{4}, srv.dvBatches[0].Entries[0].Positions)
		assert.NotContains(t, idx.rows, "1")
	})

	t.Run("default hard_delete=false preserves stock soft-delete tombstone row and index entry", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 401}}
		stream := makeStream(types.UpdateTypePosition, false)
		idx := &mockStreamIndex{
			lastSnap: 100,
			rows: map[string]types.RowLocation{
				"1": {FilePath: "s3://bucket/table/data/old.parquet", Position: 0},
			},
		}
		opts := &destination.Options{ThreadID: "t-soft-del", TableIndex: idx}
		w, err := New(context.Background(), opts, nil, schema, stream, srv, true, types.NewStreamIndexThread(idx))
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "d", "tombstone"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 30}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(1), dataRows, "stock soft-delete must still write _op_type='d' row")
		assert.Equal(t, int64(0), eqDelRows)
		assert.Equal(t, int64(1), posDelRows)
		require.Contains(t, idx.rows, "1", "stock soft-delete must keep tombstone indexed")
		assert.NotEqual(t, "s3://bucket/table/data/old.parquet", idx.rows["1"].FilePath)
	})

	t.Run("pos mode hard-delete then re-insert in next sync emits zero bogus positional deletes", func(t *testing.T) {
		stream := makeStream(types.UpdateTypePosition, true)
		idx := &mockStreamIndex{
			lastSnap: 100,
			rows: map[string]types.RowLocation{
				"1": {FilePath: "s3://bucket/table/data/old.parquet", Position: 0},
			},
		}

		// Sync 1: hard-delete id=1
		srv1 := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 501}}
		w1, err := New(context.Background(), &destination.Options{ThreadID: "t-pos-s1", TableIndex: idx}, nil, schema, stream, srv1, true, types.NewStreamIndexThread(idx))
		require.NoError(t, err)
		require.NoError(t, w1.Write(context.Background(), []types.RawRecord{makeArrowTestRecord("1", "d", "old")}))
		require.NoError(t, w1.Close(context.Background(), map[string]any{"pos": 1}))
		assert.NotContains(t, idx.rows, "1")

		// Sync 2: re-insert id=1 (even with opType="u" / "i"): must NOT find stale entry in index
		srv2 := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 502}}
		w2, err := New(context.Background(), &destination.Options{ThreadID: "t-pos-s2", TableIndex: idx}, nil, schema, stream, srv2, true, types.NewStreamIndexThread(idx))
		require.NoError(t, err)
		require.NoError(t, w2.Write(context.Background(), []types.RawRecord{makeArrowTestRecord("1", "u", "reborn")}))
		require.NoError(t, w2.Close(context.Background(), map[string]any{"pos": 2}))

		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv2.commitReq)
		assert.Equal(t, int64(1), dataRows)
		assert.Equal(t, int64(0), eqDelRows)
		assert.Equal(t, int64(0), posDelRows, "re-inserting a previously hard-deleted PK must not emit a bogus positional delete")
		require.Contains(t, idx.rows, "1")
	})

	t.Run("eq mode truncate followed by hard-delete skips redundant equality delete", func(t *testing.T) {
		srv := &mockHardDeleteArrowServer{mockArrowServer: mockArrowServer{commitSnapshotID: 601}}
		stream := makeStream(types.UpdateTypeEquality, true)
		w, err := New(context.Background(), &destination.Options{ThreadID: "t-eq-trunc-hd"}, nil, schema, stream, srv, true, nil)
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("truncate:1", "t", nil),
			makeArrowTestRecord("1", "d", "already_truncated"),
			makeArrowTestRecord("2", "c", "post_trunc"),
			makeArrowTestRecord("2", "d", "post_trunc"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 40}))

		require.NotNil(t, srv.commitReq)
		assert.True(t, srv.commitReq.Metadata.TruncateTable)
		dataRows, eqDelRows, posDelRows := countArrowCommittedRows(srv.commitReq)
		assert.Equal(t, int64(1), dataRows)
		assert.Equal(t, int64(0), eqDelRows, "hard-delete after TRUNCATE must not emit redundant equality delete")
		assert.Equal(t, int64(1), posDelRows, "hard-delete of post-truncate insert must still emit positional delete")
	})
}
