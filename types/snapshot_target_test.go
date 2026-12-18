package types

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfiguredStream_SnapshotTarget(t *testing.T) {
	appendTrue := true
	appendFalse := false
	posMode := string(UpdateTypePosition)
	invalidMode := "bogus"

	baseStream := func(meta StreamMetadata) *ConfiguredStream {
		s := NewStream("orders", "shop", nil)
		s.AvailableWriteModes = []WriteMode{WriteModeAppend, WriteModeUpsert}
		s.AvailableUpdateTypes = []UpdateType{UpdateTypeEquality, UpdateTypePosition}
		s.DefaultStreamProperties = &DefaultStreamProperties{
			Normalization: true,
			AppendMode:    true,
			UpdateType:    UpdateTypeEquality,
		}
		return &ConfiguredStream{
			Stream:         s,
			StreamMetadata: meta,
		}
	}

	t.Run("derives separate database snapshot table with append_mode=false and empty partition", func(t *testing.T) {
		primary := baseStream(StreamMetadata{
			StreamName:          "orders",
			AppendMode:          &appendTrue,
			DestinationDatabase: "raw_cdc",
			DestinationTable:    "orders",
			PartitionRegex:      "/{now(), day}",
			SnapshotTarget: &SnapshotTarget{
				Enabled:             true,
				DestinationDatabase: "raw_cdc_current",
				UpdateType:          &posMode,
			},
		})
		require.NoError(t, primary.ValidateSnapshotTarget(Iceberg))
		assert.True(t, primary.HasSnapshotTarget())
		assert.False(t, primary.IsSnapshotTarget())
		assert.Equal(t, "shop.orders", primary.WriterArtifactKey())

		snap := primary.SnapshotStream()
		require.NotNil(t, snap)
		assert.True(t, snap.IsSnapshotTarget())
		assert.False(t, snap.HasSnapshotTarget())
		assert.False(t, snap.AppendModeEnabled())
		assert.Equal(t, "raw_cdc_current", snap.GetDestinationDatabase(nil))
		assert.Equal(t, "orders", snap.GetDestinationTable())
		assert.Equal(t, "", snap.GetPartitionRegex())
		assert.Equal(t, UpdateTypePosition, snap.GetUpdateType())
		assert.Equal(t, "shop.orders#snapshot", snap.WriterArtifactKey())
	})

	t.Run("defaults table name to <table>_current when sharing destination database", func(t *testing.T) {
		primary := baseStream(StreamMetadata{
			StreamName:          "orders",
			AppendMode:          &appendTrue,
			DestinationDatabase: "raw_cdc",
			DestinationTable:    "orders",
			SnapshotTarget: &SnapshotTarget{
				Enabled: true,
			},
		})
		require.NoError(t, primary.ValidateSnapshotTarget(Iceberg))
		snap := primary.SnapshotStream()
		require.NotNil(t, snap)
		assert.Equal(t, "raw_cdc", snap.GetDestinationDatabase(nil))
		assert.Equal(t, "orders_current", snap.GetDestinationTable())
	})

	t.Run("rejects primary with append_mode=false", func(t *testing.T) {
		primary := baseStream(StreamMetadata{
			StreamName: "orders",
			AppendMode: &appendFalse,
			SnapshotTarget: &SnapshotTarget{
				Enabled:             true,
				DestinationDatabase: "raw_cdc_current",
			},
		})
		err := primary.ValidateSnapshotTarget(Iceberg)
		require.Error(t, err)
		assert.ErrorContains(t, err, "append_mode=true")
	})

	t.Run("rejects non-upsert destination", func(t *testing.T) {
		primary := baseStream(StreamMetadata{
			StreamName: "orders",
			AppendMode: &appendTrue,
			SnapshotTarget: &SnapshotTarget{
				Enabled:             true,
				DestinationDatabase: "raw_cdc_current",
			},
		})
		err := primary.ValidateSnapshotTarget(Parquet)
		require.Error(t, err)
		assert.ErrorContains(t, err, "upsert-capable")
	})

	t.Run("rejects colliding destination database and table", func(t *testing.T) {
		primary := baseStream(StreamMetadata{
			StreamName:          "orders",
			AppendMode:          &appendTrue,
			DestinationDatabase: "raw_cdc",
			DestinationTable:    "orders",
			SnapshotTarget: &SnapshotTarget{
				Enabled:             true,
				DestinationDatabase: "raw_cdc",
				DestinationTable:    "orders",
			},
		})
		err := primary.ValidateSnapshotTarget(Iceberg)
		require.Error(t, err)
		assert.ErrorContains(t, err, "must differ")
	})

	t.Run("rejects invalid update_type on snapshot target", func(t *testing.T) {
		primary := baseStream(StreamMetadata{
			StreamName:          "orders",
			AppendMode:          &appendTrue,
			DestinationDatabase: "raw_cdc",
			SnapshotTarget: &SnapshotTarget{
				Enabled:             true,
				DestinationDatabase: "raw_cdc_current",
				UpdateType:          &invalidMode,
			},
		})
		err := primary.ValidateSnapshotTarget(Iceberg)
		require.Error(t, err)
		assert.ErrorContains(t, err, "invalid update type")
	})
}
