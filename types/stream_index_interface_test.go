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
