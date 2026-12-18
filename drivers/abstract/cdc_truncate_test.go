package abstract

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTruncateOlakeID(t *testing.T) {
	stream := types.NewStream("orders", "shop", nil).Wrap(0)
	ts := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	c1 := NewCDCChange(stream, ts, "truncate", map[string]any{}, map[string]any{
		"_cdc_binlog_file_name": "bin.000001",
		"_cdc_binlog_file_pos":  uint32(150),
	}, 0, nil)
	c2 := NewCDCChange(stream, ts, "truncate", map[string]any{}, map[string]any{
		"_cdc_binlog_file_pos":  uint32(150),
		"_cdc_binlog_file_name": "bin.000001",
	}, 0, nil)
	c3 := NewCDCChange(stream, ts, "truncate", map[string]any{}, map[string]any{
		"_cdc_binlog_file_name": "bin.000001",
		"_cdc_binlog_file_pos":  uint32(250),
	}, 0, nil)

	id1 := truncateOlakeID(c1)
	id2 := truncateOlakeID(c2)
	id3 := truncateOlakeID(c3)

	assert.True(t, strings.HasPrefix(id1, "truncate:"))
	assert.Equal(t, id1, id2, "truncate ID must be deterministic regardless of extra-column iteration order")
	assert.NotEqual(t, id1, id3, "distinct binlog positions must produce distinct truncate IDs")
}

func TestMapChangeKindToOperationType_Truncate(t *testing.T) {
	stream := types.NewStream("orders", "shop", nil).Wrap(0)
	stream.StreamMetadata.DedupKeys = []string{"id"}

	assert.Equal(t, "t", mapChangeKindToOperationType("truncate", true, stream))
	assert.Equal(t, "t", mapChangeKindToOperationType("truncate", false, stream))
}

func TestAbstractDriverRunChangeStream_TruncateEvent(t *testing.T) {
	stream := types.NewStream("orders", "shop", nil).
		WithPrimaryKey("id").
		WithSyncMode(types.STRICTCDC).
		Wrap(0)
	stream.Stream.SyncMode = types.STRICTCDC
	stream.StreamMetadata.SyncMode = types.STRICTCDC

	state := newSyncTestState(t, `{"type":"GLOBAL","global":{"state":{"position":{"Name":"bin.000001","Pos":100}},"streams":["shop.orders"]}}`)
	store := newSyncTestTables()
	pool := newSyncTestPool(t, store, stream)

	ts := time.Unix(1700000000, 0).UTC()
	extra := map[string]any{"_cdc_binlog_file_name": "bin.000001", "_cdc_binlog_file_pos": uint32(150)}

	driver := NewAbstractDriver(t.Context(), stubDriver{
		typ:              "mysql",
		cdcSupported:     true,
		changeStreamMode: "sequential",
		streamChanges: func(ctx context.Context, _ int, _ map[string]any, onMsg CDCMsgFn) (any, error) {
			events := []CDCChange{
				NewCDCChange(stream, ts, "insert", map[string]any{"id": int64(1)}, extra, 100, nil),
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

	rows := store.rows["shop.orders"]
	require.Len(t, rows, 3)
	assert.Equal(t, "i", rows[0].OlakeColumns[constants.OpType])
	assert.Equal(t, "t", rows[1].OlakeColumns[constants.OpType])
	assert.Equal(t, "i", rows[2].OlakeColumns[constants.OpType])

	truncID, ok := rows[1].OlakeColumns[constants.OlakeID].(string)
	require.True(t, ok)
	assert.True(t, strings.HasPrefix(truncID, "truncate:"))
}
