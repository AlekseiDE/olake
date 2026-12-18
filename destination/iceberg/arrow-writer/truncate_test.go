package arrowwriter

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockArrowServer struct {
	fileSeq          atomic.Int64
	uploaded         []string
	commitReq        *proto.ArrowPayload
	resetCalls       int
	commitSnapshotID int64
}

func (m *mockArrowServer) SendClientRequest(_ context.Context, reqPayload interface{}) (interface{}, error) {
	switch req := reqPayload.(type) {
	case *proto.ArrowPayload:
		switch req.Type {
		case proto.ArrowPayload_JSONSCHEMA:
			return &proto.ArrowIngestResponse{
				IcebergSchemas: map[string]string{
					fileTypeData: `{"type":"struct","schema-id":0,"fields":[` +
						`{"id":1,"name":"_olake_id","required":true,"type":"string"},` +
						`{"id":2,"name":"_op_type","required":false,"type":"string"},` +
						`{"id":3,"name":"_olake_timestamp","required":false,"type":"timestamptz"},` +
						`{"id":4,"name":"val","required":false,"type":"string"}]}`,
					fileTypeEqualityDelete: `{"type":"struct","schema-id":0,"fields":[` +
						`{"id":1,"name":"_olake_id","required":true,"type":"string"}]}`,
					fileTypePositionalDelete: `{"type":"struct","schema-id":0,"fields":[` +
						`{"id":2147483546,"name":"file_path","required":true,"type":"string"},` +
						`{"id":2147483545,"name":"pos","required":true,"type":"long"}]}`,
				},
			}, nil
		case proto.ArrowPayload_FILEPATH:
			n := m.fileSeq.Add(1)
			return &proto.ArrowIngestResponse{
				Result: fmt.Sprintf("s3://bucket/table/data/file-%d.parquet", n),
			}, nil
		case proto.ArrowPayload_UPLOAD_FILE:
			m.uploaded = append(m.uploaded, req.Metadata.FileUpload.FilePath)
			return &proto.ArrowIngestResponse{Result: req.Metadata.FileUpload.FilePath}, nil
		case proto.ArrowPayload_REGISTER_AND_COMMIT:
			m.commitReq = req
			snap := m.commitSnapshotID
			return &proto.ArrowIngestResponse{Result: "ok", SnapshotId: &snap}, nil
		}
	case *proto.IcebergPayload:
		if req.Type == proto.IcebergPayload_RESET_WRITER {
			m.resetCalls++
			return &proto.RecordIngestResponse{Result: "reset"}, nil
		}
	}
	return nil, fmt.Errorf("unexpected request %T", reqPayload)
}

type mockStreamIndex struct {
	rows       map[string]types.RowLocation
	lastSnap   int64
	truncated  int
	committed  int
	commitSnap int64
}

func (m *mockStreamIndex) Lookup(key string) (types.RowLocation, bool, error) {
	loc, ok := m.rows[key]
	return loc, ok, nil
}
func (m *mockStreamIndex) Commit(batch *types.StreamIndexThread, snap *int64) error {
	m.committed++
	_ = batch.Range(func(k string, loc types.RowLocation) error {
		m.rows[k] = loc
		return nil
	})
	_ = batch.RangeDeletes(func(k string) error {
		delete(m.rows, k)
		return nil
	})
	if snap != nil {
		m.commitSnap = *snap
	}
	return nil
}
func (m *mockStreamIndex) LastCommittedSnapshot() (int64, error) { return m.lastSnap, nil }
func (m *mockStreamIndex) Truncate() error {
	m.truncated++
	m.rows = map[string]types.RowLocation{}
	return nil
}
func (m *mockStreamIndex) Close() error { return nil }

func makeArrowTestRecord(id, opType string, val any) types.RawRecord {
	now := time.Now().UTC()
	data := map[string]any{
		constants.OlakeID:        id,
		constants.OpType:         opType,
		constants.OlakeTimestamp: now,
	}
	if val != nil {
		data["val"] = val
	}
	return types.CreateRawRecord(data, map[string]any{
		constants.OlakeID:        id,
		constants.OpType:         opType,
		constants.OlakeTimestamp: now,
	}, nil)
}

func TestArrowWriter_TruncateHandling(t *testing.T) {
	schema := map[string]string{
		constants.OlakeID:        "string",
		constants.OpType:         "string",
		constants.OlakeTimestamp: "timestamptz",
		"val":                    "string",
	}

	t.Run("append mode writes truncate marker row and sets TruncateTable=false", func(t *testing.T) {
		srv := &mockArrowServer{commitSnapshotID: 100}
		stream := types.NewStream("orders", "shop", nil).Wrap(0)
		appendTrue := true
		stream.StreamMetadata.AppendMode = &appendTrue
		opts := &destination.Options{ThreadID: "t-append"}

		w, err := New(context.Background(), opts, nil, schema, stream, srv, false, nil)
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "c", "before"),
			makeArrowTestRecord("truncate:abc", "t", nil),
			makeArrowTestRecord("2", "c", "after"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 10}))

		require.NotNil(t, srv.commitReq)
		assert.False(t, srv.commitReq.Metadata.TruncateTable)
		require.Len(t, srv.commitReq.Metadata.FileMetadata, 1)
		assert.Equal(t, int64(3), srv.commitReq.Metadata.FileMetadata[0].RecordCount)
	})

	t.Run("upsert mode discards pre-truncate writes, sets TruncateTable=true, and truncates stream index", func(t *testing.T) {
		srv := &mockArrowServer{commitSnapshotID: 202}
		stream := types.NewStream("orders", "shop", nil).Wrap(0)
		posType := string(types.UpdateTypePosition)
		stream.StreamMetadata.UpdateType = &posType
		idx := &mockStreamIndex{
			lastSnap: 100,
			rows:     map[string]types.RowLocation{"1": {FilePath: "old.parquet", Position: 0}},
		}
		opts := &destination.Options{ThreadID: "t-upsert", TableIndex: idx}
		idxThread := types.NewStreamIndexThread(idx)

		w, err := New(context.Background(), opts, nil, schema, stream, srv, true, idxThread)
		require.NoError(t, err)

		// Batch 1 (pre-truncate)
		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("1", "u", "pre_trunc_update"),
		}))
		// Batch 2 (truncate + post-truncate insert + update of same key)
		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("99", "c", "discarded_in_batch"),
			makeArrowTestRecord("truncate:xyz", "t", nil),
			makeArrowTestRecord("1", "c", "post_v1"),
			makeArrowTestRecord("1", "u", "post_v2"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 20}))

		require.NotNil(t, srv.commitReq)
		assert.True(t, srv.commitReq.Metadata.TruncateTable)

		// Only post-truncate data file (2 rows) + post-truncate positional delete file (1 row) must be committed
		var dataRows, posDelRows, eqDelRows int64
		for _, fm := range srv.commitReq.Metadata.FileMetadata {
			switch fm.FileType {
			case fileTypeData:
				dataRows += fm.RecordCount
			case fileTypePositionalDelete:
				posDelRows += fm.RecordCount
			case fileTypeEqualityDelete:
				eqDelRows += fm.RecordCount
			}
		}
		assert.Equal(t, int64(2), dataRows)
		assert.Equal(t, int64(1), posDelRows)
		assert.Equal(t, int64(0), eqDelRows)

		// Persistent stream index must have been truncated then committed at snapshot 202 with only key "1"
		assert.Equal(t, 1, idx.truncated)
		assert.Equal(t, 1, idx.committed)
		assert.Equal(t, int64(202), idx.commitSnap)
		assert.Contains(t, idx.rows, "1")
		assert.NotContains(t, idx.rows, "99")
		assert.NotEqual(t, "old.parquet", idx.rows["1"].FilePath)
	})

	t.Run("upsert mode truncate-only commits TruncateTable=true with zero files", func(t *testing.T) {
		srv := &mockArrowServer{commitSnapshotID: 303}
		stream := types.NewStream("orders", "shop", nil).Wrap(0)
		idx := &mockStreamIndex{
			lastSnap: 100,
			rows:     map[string]types.RowLocation{"1": {FilePath: "old.parquet", Position: 0}},
		}
		opts := &destination.Options{ThreadID: "t-trunc-only", TableIndex: idx}
		idxThread := types.NewStreamIndexThread(idx)

		w, err := New(context.Background(), opts, nil, schema, stream, srv, true, idxThread)
		require.NoError(t, err)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeArrowTestRecord("truncate:only", "t", nil),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 30}))

		require.NotNil(t, srv.commitReq)
		assert.True(t, srv.commitReq.Metadata.TruncateTable)
		assert.Empty(t, srv.commitReq.Metadata.FileMetadata)
		assert.Equal(t, 1, idx.truncated)
		assert.Empty(t, idx.rows)
	})
}
