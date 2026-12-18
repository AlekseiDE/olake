package types

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubStreamIndex struct {
	rows map[string]RowLocation
}

func (s *stubStreamIndex) Lookup(key string) (RowLocation, bool, error) {
	loc, ok := s.rows[key]
	return loc, ok, nil
}
func (s *stubStreamIndex) Commit(*StreamIndexThread, *int64) error { return nil }
func (s *stubStreamIndex) LastCommittedSnapshot() (int64, error)   { return 1, nil }
func (s *stubStreamIndex) Truncate() error                         { s.rows = map[string]RowLocation{}; return nil }
func (s *stubStreamIndex) Close() error                            { return nil }

func TestStreamIndexThread_ResetForTruncate(t *testing.T) {
	persistent := &stubStreamIndex{
		rows: map[string]RowLocation{
			"k1": {FilePath: "old.parquet", Position: 0},
		},
	}
	batch := NewStreamIndexThread(persistent)
	batch.Put("k2", RowLocation{FilePath: "pre_trunc.parquet", Position: 1})

	// Before truncate: finds both persistent and pending keys.
	loc, found, err := batch.Lookup("k1")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "old.parquet", loc.FilePath)

	// After truncate: drops pending and stops falling back to persistent index.
	batch.ResetForTruncate()
	assert.True(t, batch.Truncated())

	_, found, err = batch.Lookup("k1")
	require.NoError(t, err)
	assert.False(t, found, "must not resolve pre-truncate persistent keys")

	_, found, err = batch.Lookup("k2")
	require.NoError(t, err)
	assert.False(t, found, "must drop pre-truncate pending keys")

	// Post-truncate writes resolve normally within the batch.
	batch.Put("k1", RowLocation{FilePath: "post_trunc.parquet", Position: 0})
	loc, found, err = batch.Lookup("k1")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "post_trunc.parquet", loc.FilePath)
}

func TestStreamIndexThread_Delete(t *testing.T) {
	persistent := &stubStreamIndex{
		rows: map[string]RowLocation{
			"k1": {FilePath: "f1.parquet", Position: 0},
			"k2": {FilePath: "f1.parquet", Position: 1},
		},
	}
	batch := NewStreamIndexThread(persistent)

	// Deleting k1 hides it from Lookup (must not fall back to persistent).
	batch.Delete("k1")
	_, found, err := batch.Lookup("k1")
	require.NoError(t, err)
	assert.False(t, found, "deleted key must not fall back to persistent index")

	// Untouched k2 still resolves from persistent.
	loc, found, err := batch.Lookup("k2")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, RowLocation{FilePath: "f1.parquet", Position: 1}, loc)

	// Put k3 then delete k3 in the same batch: moves from Range to RangeDeletes.
	batch.Put("k3", RowLocation{FilePath: "f2.parquet", Position: 0})
	batch.Delete("k3")
	_, found, err = batch.Lookup("k3")
	require.NoError(t, err)
	assert.False(t, found)

	// Put k4 stays in Range.
	batch.Put("k4", RowLocation{FilePath: "f2.parquet", Position: 1})

	puts := map[string]RowLocation{}
	require.NoError(t, batch.Range(func(k string, l RowLocation) error {
		puts[k] = l
		return nil
	}))
	assert.Equal(t, map[string]RowLocation{"k4": {FilePath: "f2.parquet", Position: 1}}, puts)

	deletes := map[string]bool{}
	require.NoError(t, batch.RangeDeletes(func(k string) error {
		deletes[k] = true
		return nil
	}))
	assert.Equal(t, map[string]bool{"k1": true, "k3": true}, deletes)

	// Re-putting k1 clears its pending deletion.
	batch.Put("k1", RowLocation{FilePath: "f3.parquet", Position: 0})
	loc, found, err = batch.Lookup("k1")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, RowLocation{FilePath: "f3.parquet", Position: 0}, loc)

	deletes = map[string]bool{}
	require.NoError(t, batch.RangeDeletes(func(k string) error {
		deletes[k] = true
		return nil
	}))
	assert.Equal(t, map[string]bool{"k3": true}, deletes)
}
