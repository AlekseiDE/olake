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

type mockLegacyServer struct {
	resetCount int
	sentOps    [][]string
	commitReq  *proto.IcebergPayload
	commitSnap int64
}

func (m *mockLegacyServer) SendClientRequest(_ context.Context, reqPayload interface{}) (interface{}, error) {
	req, ok := reqPayload.(*proto.IcebergPayload)
	if !ok {
		return nil, fmt.Errorf("unexpected payload %T", reqPayload)
	}
	switch req.Type {
	case proto.IcebergPayload_RESET_WRITER:
		m.resetCount++
		return &proto.RecordIngestResponse{Result: "reset", Success: true}, nil
	case proto.IcebergPayload_RECORDS:
		ops := make([]string, 0, len(req.Records))
		for _, r := range req.Records {
			ops = append(ops, r.RecordType)
		}
		m.sentOps = append(m.sentOps, ops)
		return &proto.RecordIngestResponse{
			Result:  "ok",
			Success: true,
			FilePositionMaps: []*proto.FilePositionMap{{
				FilePath: "post_trunc.parquet",
				Ranges:   []*proto.FilePositionMap_Range{{BatchStartIdx: 0, StartPosition: 0, Count: int32(len(req.Records))}},
			}},
		}, nil
	case proto.IcebergPayload_COMMIT:
		m.commitReq = req
		return &proto.RecordIngestResponse{Result: "committed", Success: true, SnapshotId: m.commitSnap}, nil
	default:
		return nil, fmt.Errorf("unexpected payload type %v", req.Type)
	}
}

type mockLegacyIndex struct {
	rows      map[string]types.RowLocation
	truncated int
	committed int
}

func (m *mockLegacyIndex) Lookup(key string) (types.RowLocation, bool, error) {
	loc, ok := m.rows[key]
	return loc, ok, nil
}
func (m *mockLegacyIndex) Commit(batch *types.StreamIndexThread, _ *int64) error {
	m.committed++
	_ = batch.Range(func(k string, loc types.RowLocation) error {
		m.rows[k] = loc
		return nil
	})
	_ = batch.RangeDeletes(func(k string) error {
		delete(m.rows, k)
		return nil
	})
	return nil
}
func (m *mockLegacyIndex) LastCommittedSnapshot() (int64, error) { return 10, nil }
func (m *mockLegacyIndex) Truncate() error {
	m.truncated++
	m.rows = map[string]types.RowLocation{}
	return nil
}
func (m *mockLegacyIndex) Close() error { return nil }

func TestLegacyWriter_TruncateHandling(t *testing.T) {
	schema := map[string]string{
		constants.OlakeID: "string",
		constants.OpType:  "string",
		"val":             "string",
	}
	stream := types.NewStream("orders", "shop", nil).Wrap(0)

	makeRec := func(id, op string, val any) types.RawRecord {
		data := map[string]any{constants.OlakeID: id, constants.OpType: op}
		if val != nil {
			data["val"] = val
		}
		return types.CreateRawRecord(data, map[string]any{constants.OlakeID: id, constants.OpType: op}, nil)
	}

	t.Run("upsert mode sends RESET_WRITER, drops pre-truncate records, and commits TruncateTable=true", func(t *testing.T) {
		srv := &mockLegacyServer{commitSnap: 55}
		idx := &mockLegacyIndex{rows: map[string]types.RowLocation{"1": {FilePath: "old.parquet", Position: 0}}}
		opts := &destination.Options{ThreadID: "t-leg-upsert", TableIndex: idx}
		w := New(opts, schema, stream, srv, true, types.NewStreamIndexThread(idx))

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeRec("1", "u", "pre_trunc"),
			makeRec("truncate:1", "t", nil),
			makeRec("2", "c", "post_trunc"),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 1}))

		assert.Equal(t, 1, srv.resetCount)
		require.Len(t, srv.sentOps, 1)
		assert.Equal(t, []string{"c"}, srv.sentOps[0], "only post-truncate record must be sent")
		require.NotNil(t, srv.commitReq)
		assert.True(t, srv.commitReq.Metadata.TruncateTable)
		assert.Equal(t, 1, idx.truncated)
		assert.Equal(t, 1, idx.committed)
		assert.Contains(t, idx.rows, "2")
		assert.NotContains(t, idx.rows, "1")
	})

	t.Run("append mode sends truncate marker row without resetting writer", func(t *testing.T) {
		srv := &mockLegacyServer{commitSnap: 56}
		opts := &destination.Options{ThreadID: "t-leg-append"}
		w := New(opts, schema, stream, srv, false, nil)

		require.NoError(t, w.Write(context.Background(), []types.RawRecord{
			makeRec("1", "c", "before"),
			makeRec("truncate:2", "t", nil),
		}))
		require.NoError(t, w.Close(context.Background(), map[string]any{"pos": 2}))

		assert.Equal(t, 0, srv.resetCount)
		require.Len(t, srv.sentOps, 1)
		assert.Equal(t, []string{"c", "t"}, srv.sentOps[0])
		require.NotNil(t, srv.commitReq)
		assert.False(t, srv.commitReq.Metadata.TruncateTable)
	})
}
