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

	t.Run("hard_delete defaults to false and propagates from snapshot_target", func(t *testing.T) {
		defaultPrimary := baseStream(StreamMetadata{
			StreamName:          "orders",
			AppendMode:          &appendTrue,
			DestinationDatabase: "raw_cdc",
			SnapshotTarget: &SnapshotTarget{
				Enabled:             true,
				DestinationDatabase: "raw_cdc_current",
			},
		})
		assert.False(t, defaultPrimary.HardDeleteEnabled())
		defaultSnap := defaultPrimary.SnapshotStream()
		require.NotNil(t, defaultSnap)
		assert.False(t, defaultSnap.HardDeleteEnabled(), "hard_delete must default to false")

		hardPrimary := baseStream(StreamMetadata{
			StreamName:          "orders",
			AppendMode:          &appendTrue,
			DestinationDatabase: "raw_cdc",
			HardDelete:          true, // ignored when append_mode=true
			SnapshotTarget: &SnapshotTarget{
				Enabled:             true,
				DestinationDatabase: "raw_cdc_current",
				HardDelete:          true,
			},
		})
		assert.False(t, hardPrimary.HardDeleteEnabled(), "append_mode=true stream must never enable hard_delete")
		hardSnap := hardPrimary.SnapshotStream()
		require.NotNil(t, hardSnap)
		assert.True(t, hardSnap.HardDeleteEnabled(), "snapshot_target.hard_delete=true must propagate to SnapshotStream")

		upsertHard := baseStream(StreamMetadata{
			StreamName: "orders",
			AppendMode: &appendFalse,
			HardDelete: true,
		})
		assert.True(t, upsertHard.HardDeleteEnabled(), "direct upsert stream with hard_delete=true must enable hard_delete")
	})

	t.Run("GetStreamsDelta detects hard_delete changes on upsert and snapshot_target streams", func(t *testing.T) {
		mkCatalog := func(meta StreamMetadata) *Catalog {
			cs := baseStream(meta)
			return &Catalog{
				Streams: []*ConfiguredStream{cs},
				SelectedStreams: map[string][]StreamMetadata{
					"shop": {meta},
				},
			}
		}

		oldUpsert := mkCatalog(StreamMetadata{StreamName: "orders", AppendMode: &appendFalse, HardDelete: false})
		newUpsert := mkCatalog(StreamMetadata{StreamName: "orders", AppendMode: &appendFalse, HardDelete: true})
		delta := GetStreamsDelta(oldUpsert, newUpsert, Iceberg)
		assert.Len(t, delta.Streams, 1)
		// Parquet cannot upsert, so hard_delete change produces no delta there.
		assert.Empty(t, GetStreamsDelta(oldUpsert, newUpsert, Parquet).Streams)

		oldSnap := mkCatalog(StreamMetadata{
			StreamName:     "orders",
			AppendMode:     &appendTrue,
			SnapshotTarget: &SnapshotTarget{Enabled: true, DestinationDatabase: "cur", HardDelete: false},
		})
		newSnap := mkCatalog(StreamMetadata{
			StreamName:     "orders",
			AppendMode:     &appendTrue,
			SnapshotTarget: &SnapshotTarget{Enabled: true, DestinationDatabase: "cur", HardDelete: true},
		})
		assert.Len(t, GetStreamsDelta(oldSnap, newSnap, Iceberg).Streams, 1)
	})
}
