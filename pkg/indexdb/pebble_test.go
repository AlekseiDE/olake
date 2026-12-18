package indexdb

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
)

func useIndexDirForPebbleTest(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	t.Setenv(constants.IndexDBDir, base)
	return base
}

func newStreamForPebbleTest(namespace, name string) *types.ConfiguredStream {
	return &types.ConfiguredStream{
		Stream: &types.Stream{
			Name:      name,
			Namespace: namespace,
		},
	}
}

func openPebbleIndexForTest(t *testing.T, stream types.StreamInterface) types.StreamIndex {
	t.Helper()
	index, err := Open(stream)
	require.NoError(t, err)
	return index
}

func commitPebbleRowsForTest(t *testing.T, index types.StreamIndex, rows map[string]types.RowLocation, snapshotID *int64) {
	t.Helper()
	batch := types.NewStreamIndexThread(index)
	for key, loc := range rows {
		batch.Put(key, loc)
	}
	require.NoError(t, index.Commit(batch, snapshotID))
}

// Seeds the index the way an earlier sync leaves it on disk: committed and closed.
func seedPebbleIndexForTest(t *testing.T, stream types.StreamInterface, rows map[string]types.RowLocation, snapshotID *int64) {
	t.Helper()
	index := openPebbleIndexForTest(t, stream)
	commitPebbleRowsForTest(t, index, rows, snapshotID)
	require.NoError(t, index.Close())
}

// Rewrites one key of a closed index on disk, as another build or a torn write would leave it.
// A nil value deletes the key.
func overwritePebbleKeyForTest(t *testing.T, base string, stream types.StreamInterface, key, value []byte) {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join(base, stream.GetDestinationDatabase(nil), stream.ID()+"-*"))
	require.NoError(t, err)
	require.Len(t, dirs, 1)
	db, err := pebble.Open(dirs[0], &pebble.Options{Logger: pebbleLogger{}})
	require.NoError(t, err)
	if value == nil {
		require.NoError(t, db.Delete(key, pebble.Sync))
	} else {
		require.NoError(t, db.Set(key, value, pebble.Sync))
	}
	require.NoError(t, db.Close())
}

func assertPebbleIndexHoldsForTest(t *testing.T, index types.StreamIndex, wantRows map[string]types.RowLocation, wantMissing []string, wantSnapshot int64) {
	t.Helper()
	for key, want := range wantRows {
		loc, found, err := index.Lookup(key)
		require.NoError(t, err)
		assert.True(t, found, "key %s", key)
		assert.Equal(t, want, loc, "key %s", key)
	}
	for _, key := range wantMissing {
		_, found, err := index.Lookup(key)
		require.NoError(t, err)
		assert.False(t, found, "key %s", key)
	}
	snapshotID, err := index.LastCommittedSnapshot()
	require.NoError(t, err)
	assert.Equal(t, wantSnapshot, snapshotID)
}

func TestDefaultOptions(t *testing.T) {
	workingDir, err := os.Getwd()
	require.NoError(t, err)

	testCases := []struct {
		name         string
		dir          string
		cacheSizeMB  string
		maxOpenFiles string
		want         StoreOptions
	}{
		{
			name:         "settings from the environment",
			dir:          "/var/lib/olake/index",
			cacheSizeMB:  "32",
			maxOpenFiles: "200",
			want: StoreOptions{
				Dir:          "/var/lib/olake/index",
				CacheSize:    32 * 1024 * 1024,
				MemTableSize: 64 * 1024 * 1024,
				MaxOpenFiles: 200,
			},
		},
		{
			name: "defaults when nothing is set",
			want: StoreOptions{
				Dir:          filepath.Join(workingDir, "olake-table-index"),
				CacheSize:    128 * 1024 * 1024,
				MemTableSize: 64 * 1024 * 1024,
				MaxOpenFiles: 1000,
			},
		},
		{
			name:         "cache size that is not a number",
			dir:          "/var/lib/olake/index",
			cacheSizeMB:  "lots",
			maxOpenFiles: "200",
			want: StoreOptions{
				Dir:          "/var/lib/olake/index",
				CacheSize:    128 * 1024 * 1024,
				MemTableSize: 64 * 1024 * 1024,
				MaxOpenFiles: 200,
			},
		},
		{
			name:         "cache size of zero",
			dir:          "/var/lib/olake/index",
			cacheSizeMB:  "0",
			maxOpenFiles: "200",
			want: StoreOptions{
				Dir:          "/var/lib/olake/index",
				CacheSize:    128 * 1024 * 1024,
				MemTableSize: 64 * 1024 * 1024,
				MaxOpenFiles: 200,
			},
		},
		{
			name:         "negative cache size",
			dir:          "/var/lib/olake/index",
			cacheSizeMB:  "-8",
			maxOpenFiles: "200",
			want: StoreOptions{
				Dir:          "/var/lib/olake/index",
				CacheSize:    128 * 1024 * 1024,
				MemTableSize: 64 * 1024 * 1024,
				MaxOpenFiles: 200,
			},
		},
		{
			name:         "max open files that is not a number",
			dir:          "/var/lib/olake/index",
			cacheSizeMB:  "32",
			maxOpenFiles: "many",
			want: StoreOptions{
				Dir:          "/var/lib/olake/index",
				CacheSize:    32 * 1024 * 1024,
				MemTableSize: 64 * 1024 * 1024,
				MaxOpenFiles: 1000,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(constants.IndexDBDir, tc.dir)
			t.Setenv(constants.IndexDBCacheSizePerStream, tc.cacheSizeMB)
			t.Setenv(constants.MaxOpenFilesPerStream, tc.maxOpenFiles)

			assert.Equal(t, tc.want, DefaultOptions())
		})
	}
}

func TestOpen(t *testing.T) {
	longName := strings.Repeat("events_", 20)
	testCases := []struct {
		name         string
		stream       *types.ConfiguredStream
		seed         func(t *testing.T, base string, stream types.StreamInterface)
		wantErr      string
		wantRows     map[string]types.RowLocation
		wantMissing  []string
		wantSnapshot int64
	}{
		{
			name:         "new index is empty",
			wantMissing:  []string{"k1"},
			wantSnapshot: 0,
		},
		{
			name: "index written earlier keeps its rows and snapshot",
			seed: func(t *testing.T, _ string, stream types.StreamInterface) {
				seedPebbleIndexForTest(t, stream, map[string]types.RowLocation{
					"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
					"k2": {FilePath: "s3://lake/users/b.parquet", Position: 2},
				}, new(int64(42)))
			},
			wantRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				"k2": {FilePath: "s3://lake/users/b.parquet", Position: 2},
			},
			wantSnapshot: 42,
		},
		{
			name: "same table in another namespace has its own index",
			seed: func(t *testing.T, _ string, _ types.StreamInterface) {
				seedPebbleIndexForTest(t, newStreamForPebbleTest("archive", "users"), map[string]types.RowLocation{
					"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				}, new(int64(42)))
			},
			wantMissing:  []string{"k1"},
			wantSnapshot: 0,
		},
		{
			name:   "long stream names sharing a prefix have their own index",
			stream: newStreamForPebbleTest("public", longName+"b"),
			seed: func(t *testing.T, _ string, _ types.StreamInterface) {
				seedPebbleIndexForTest(t, newStreamForPebbleTest("public", longName+"a"), map[string]types.RowLocation{
					"k1": {FilePath: "s3://lake/events/a.parquet", Position: 1},
				}, new(int64(42)))
			},
			wantMissing:  []string{"k1"},
			wantSnapshot: 0,
		},
		{
			name: "index written in another format version is rebuilt",
			seed: func(t *testing.T, base string, stream types.StreamInterface) {
				seedPebbleIndexForTest(t, stream, map[string]types.RowLocation{
					"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				}, new(int64(42)))
				overwritePebbleKeyForTest(t, base, stream, append([]byte{prefixMeta}, metaFormatVersion...), binary.AppendUvarint(nil, formatVersion+1))
			},
			wantMissing:  []string{"k1"},
			wantSnapshot: 0,
		},
		{
			name: "index without a format version is rebuilt",
			seed: func(t *testing.T, base string, stream types.StreamInterface) {
				seedPebbleIndexForTest(t, stream, map[string]types.RowLocation{
					"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				}, new(int64(42)))
				overwritePebbleKeyForTest(t, base, stream, append([]byte{prefixMeta}, metaFormatVersion...), nil)
			},
			wantMissing:  []string{"k1"},
			wantSnapshot: 0,
		},
		{
			name: "unreadable format version",
			seed: func(t *testing.T, base string, stream types.StreamInterface) {
				seedPebbleIndexForTest(t, stream, nil, nil)
				overwritePebbleKeyForTest(t, base, stream, append([]byte{prefixMeta}, metaFormatVersion...), []byte{})
			},
			wantErr: "corrupt stream index counter format_version",
		},
		{
			name: "index another sync holds open",
			seed: func(t *testing.T, _ string, stream types.StreamInterface) {
				index := openPebbleIndexForTest(t, stream)
				t.Cleanup(func() { require.NoError(t, index.Close()) })
			},
			wantErr: "failed to open pebble db",
		},
		{
			name: "index directory that cannot be created",
			seed: func(t *testing.T, base string, stream types.StreamInterface) {
				require.NoError(t, os.WriteFile(filepath.Join(base, stream.GetDestinationDatabase(nil)), []byte("not a directory"), 0o600))
			},
			wantErr: "failed to create stream index directory",
		},
		{
			name: "an index with a corrupt next file id is refused",
			seed: func(t *testing.T, base string, stream types.StreamInterface) {
				seedPebbleIndexForTest(t, stream, map[string]types.RowLocation{"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1}}, nil)
				overwritePebbleKeyForTest(t, base, stream, append([]byte{prefixMeta}, metaNextFileID...), []byte{})
			},
			wantErr: "corrupt stream index counter next_file_id",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := useIndexDirForPebbleTest(t)
			stream := tc.stream
			if stream == nil {
				stream = newStreamForPebbleTest("public", "users")
			}
			if tc.seed != nil {
				tc.seed(t, base, stream)
			}

			index, err := Open(stream)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, index.Close()) })
			assertPebbleIndexHoldsForTest(t, index, tc.wantRows, tc.wantMissing, tc.wantSnapshot)
		})
	}
}

func TestDrop(t *testing.T) {
	dropped := newStreamForPebbleTest("public", "users")
	kept := newStreamForPebbleTest("public", "orders")

	testCases := []struct {
		name         string
		seedDropped  map[string]types.RowLocation
		seedKept     map[string]types.RowLocation
		wantDropped  []string
		wantKeptRows map[string]types.RowLocation
		// indexDirIsFile points the index folder at a file, so the index path cannot be walked
		indexDirIsFile bool
		wantErr        string
	}{
		{
			name: "dropped index opens empty",
			seedDropped: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			wantDropped: []string{"k1"},
		},
		{
			name: "other streams keep their index",
			seedDropped: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			seedKept: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/orders/a.parquet", Position: 7},
			},
			wantDropped: []string{"k1"},
			wantKeptRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/orders/a.parquet", Position: 7},
			},
		},
		{
			name:        "stream that never had an index",
			wantDropped: []string{"k1"},
		},
		{
			name:           "an index folder that cannot be walked is reported",
			indexDirIsFile: true,
			wantErr:        "failed to remove stream index for stream[public.users]",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := useIndexDirForPebbleTest(t)
			if tc.indexDirIsFile {
				file := filepath.Join(base, "not-a-folder")
				require.NoError(t, os.WriteFile(file, nil, 0o600))
				t.Setenv(constants.IndexDBDir, file)
			}
			if tc.seedDropped != nil {
				seedPebbleIndexForTest(t, dropped, tc.seedDropped, new(int64(5)))
			}
			if tc.seedKept != nil {
				seedPebbleIndexForTest(t, kept, tc.seedKept, new(int64(6)))
			}

			err := Drop(dropped)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)

			droppedIndex := openPebbleIndexForTest(t, dropped)
			t.Cleanup(func() { require.NoError(t, droppedIndex.Close()) })
			assertPebbleIndexHoldsForTest(t, droppedIndex, nil, tc.wantDropped, 0)
			if tc.wantKeptRows != nil {
				keptIndex := openPebbleIndexForTest(t, kept)
				t.Cleanup(func() { require.NoError(t, keptIndex.Close()) })
				assertPebbleIndexHoldsForTest(t, keptIndex, tc.wantKeptRows, nil, 6)
			}
		})
	}
}

func TestPebbleIndexLookup(t *testing.T) {
	testCases := []struct {
		name      string
		commits   []map[string]types.RowLocation
		reopen    bool
		rawRows   map[string][]byte
		key       string
		want      types.RowLocation
		wantFound bool
		wantErr   string
	}{
		{
			name: "committed key resolves to its file and position",
			commits: []map[string]types.RowLocation{
				{"k1": {FilePath: "s3://lake/users/a.parquet", Position: 3}},
			},
			key:       "k1",
			want:      types.RowLocation{FilePath: "s3://lake/users/a.parquet", Position: 3},
			wantFound: true,
		},
		{
			name: "key resolves after the index is reopened",
			commits: []map[string]types.RowLocation{
				{"k1": {FilePath: "s3://lake/users/a.parquet", Position: 3}},
			},
			reopen:    true,
			key:       "k1",
			want:      types.RowLocation{FilePath: "s3://lake/users/a.parquet", Position: 3},
			wantFound: true,
		},
		{
			name: "key never committed",
			commits: []map[string]types.RowLocation{
				{"k1": {FilePath: "s3://lake/users/a.parquet", Position: 3}},
			},
			key:       "k2",
			wantFound: false,
		},
		{
			name: "key resolves to its latest commit",
			commits: []map[string]types.RowLocation{
				{"k1": {FilePath: "s3://lake/users/a.parquet", Position: 3}},
				{"k1": {FilePath: "s3://lake/users/b.parquet", Position: 9}},
			},
			key:       "k1",
			want:      types.RowLocation{FilePath: "s3://lake/users/b.parquet", Position: 9},
			wantFound: true,
		},
		{
			name: "keys sharing a file",
			commits: []map[string]types.RowLocation{
				{
					"k1": {FilePath: "s3://lake/users/a.parquet", Position: 0},
					"k2": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				},
			},
			reopen:    true,
			key:       "k2",
			want:      types.RowLocation{FilePath: "s3://lake/users/a.parquet", Position: 1},
			wantFound: true,
		},
		{
			name: "largest position",
			commits: []map[string]types.RowLocation{
				{"k1": {FilePath: "s3://lake/users/a.parquet", Position: math.MaxInt64}},
			},
			reopen:    true,
			key:       "k1",
			want:      types.RowLocation{FilePath: "s3://lake/users/a.parquet", Position: math.MaxInt64},
			wantFound: true,
		},
		{
			name: "entry without a readable file id",
			rawRows: map[string][]byte{
				"k1": {0xff},
			},
			key:     "k1",
			wantErr: "corrupt stream index entry for key[k1]: unreadable file id",
		},
		{
			name: "entry without a readable position",
			rawRows: map[string][]byte{
				"k1": {0x00},
			},
			key:     "k1",
			wantErr: "corrupt stream index entry for key[k1]: unreadable position",
		},
		{
			name: "entry with a position past int64",
			rawRows: map[string][]byte{
				"k1": binary.AppendUvarint([]byte{0x00}, math.MaxUint64),
			},
			key:     "k1",
			wantErr: "corrupt stream index entry for key[k1]: position 18446744073709551615 out of range",
		},
		{
			name: "entry pointing at a file the index does not know",
			rawRows: map[string][]byte{
				"k1": {0x07, 0x01},
			},
			key:     "k1",
			wantErr: "failed to resolve indexed file id[7]",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := useIndexDirForPebbleTest(t)
			stream := newStreamForPebbleTest("public", "users")
			index := openPebbleIndexForTest(t, stream)
			t.Cleanup(func() { require.NoError(t, index.Close()) })
			for _, rows := range tc.commits {
				commitPebbleRowsForTest(t, index, rows, nil)
			}
			if tc.reopen || tc.rawRows != nil {
				require.NoError(t, index.Close())
				for key, value := range tc.rawRows {
					overwritePebbleKeyForTest(t, base, stream, append([]byte{prefixRow}, key...), value)
				}
				index = openPebbleIndexForTest(t, stream)
			}

			loc, found, err := index.Lookup(tc.key)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.False(t, found)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantFound, found)
			assert.Equal(t, tc.want, loc)
		})
	}
}

func TestPebbleIndexCommit(t *testing.T) {
	testCases := []struct {
		name         string
		seedRows     map[string]types.RowLocation
		seedSnapshot *int64
		// rawFilePaths overwrite the file id stored for a path
		rawFilePaths map[string][]byte
		rows         map[string]types.RowLocation
		snapshotID   *int64
		wantErr      string
		wantRows     map[string]types.RowLocation
		wantMissing  []string
		wantSnapshot int64
	}{
		{
			name: "rows and snapshot commit together",
			rows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				"k2": {FilePath: "s3://lake/users/b.parquet", Position: 2},
			},
			snapshotID: new(int64(7)),
			wantRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				"k2": {FilePath: "s3://lake/users/b.parquet", Position: 2},
			},
			wantSnapshot: 7,
		},
		{
			name:         "no batch records only the snapshot",
			rows:         nil,
			snapshotID:   new(int64(7)),
			wantMissing:  []string{"k1"},
			wantSnapshot: 7,
		},
		{
			name: "batch without a snapshot keeps the last one",
			seedRows: map[string]types.RowLocation{
				"k0": {FilePath: "s3://lake/users/a.parquet", Position: 0},
			},
			seedSnapshot: new(int64(5)),
			rows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/b.parquet", Position: 1},
			},
			wantRows: map[string]types.RowLocation{
				"k0": {FilePath: "s3://lake/users/a.parquet", Position: 0},
				"k1": {FilePath: "s3://lake/users/b.parquet", Position: 1},
			},
			wantSnapshot: 5,
		},
		{
			name:         "nothing to commit",
			seedSnapshot: new(int64(5)),
			rows:         map[string]types.RowLocation{},
			wantSnapshot: 5,
		},
		{
			name: "negative position is refused along with its snapshot",
			rows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: -1},
			},
			snapshotID:   new(int64(9)),
			wantErr:      "stream index position for key[k1] must not be negative, got -1",
			wantMissing:  []string{"k1"},
			wantSnapshot: 0,
		},
		{
			name: "row moved to another file",
			seedRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			rows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/b.parquet", Position: 4},
			},
			wantRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/b.parquet", Position: 4},
			},
		},
		{
			name: "file new to a reopened index keeps earlier files apart",
			seedRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			rows: map[string]types.RowLocation{
				"k2": {FilePath: "s3://lake/users/c.parquet", Position: 5},
			},
			wantRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				"k2": {FilePath: "s3://lake/users/c.parquet", Position: 5},
			},
		},
		{
			name: "file known to a reopened index",
			seedRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			rows: map[string]types.RowLocation{
				"k2": {FilePath: "s3://lake/users/a.parquet", Position: 2},
				"k3": {FilePath: "s3://lake/users/c.parquet", Position: 3},
			},
			wantRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				"k2": {FilePath: "s3://lake/users/a.parquet", Position: 2},
				"k3": {FilePath: "s3://lake/users/c.parquet", Position: 3},
			},
		},
		{
			name:         "a corrupt file id for a known file fails the commit",
			seedRows:     map[string]types.RowLocation{"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1}},
			rawFilePaths: map[string][]byte{"s3://lake/users/a.parquet": {1, 2, 3}},
			rows:         map[string]types.RowLocation{"k2": {FilePath: "s3://lake/users/a.parquet", Position: 2}},
			wantErr:      "corrupt file id for s3://lake/users/a.parquet: expected 8 bytes, got 3",
			wantRows:     map[string]types.RowLocation{"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1}},
			wantMissing:  []string{"k2"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := useIndexDirForPebbleTest(t)
			stream := newStreamForPebbleTest("public", "users")
			if tc.seedRows != nil || tc.seedSnapshot != nil {
				seedPebbleIndexForTest(t, stream, tc.seedRows, tc.seedSnapshot)
			}
			for path, value := range tc.rawFilePaths {
				overwritePebbleKeyForTest(t, base, stream, append([]byte{prefixFileByPath}, path...), value)
			}
			index := openPebbleIndexForTest(t, stream)
			t.Cleanup(func() { require.NoError(t, index.Close()) })
			var batch *types.StreamIndexThread
			if tc.rows != nil {
				batch = types.NewStreamIndexThread(index)
				for key, loc := range tc.rows {
					batch.Put(key, loc)
				}
			}

			err := index.Commit(batch, tc.snapshotID)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assertPebbleIndexHoldsForTest(t, index, tc.wantRows, tc.wantMissing, tc.wantSnapshot)
			require.NoError(t, index.Close())
			index = openPebbleIndexForTest(t, stream)
			assertPebbleIndexHoldsForTest(t, index, tc.wantRows, tc.wantMissing, tc.wantSnapshot)
		})
	}
}

func TestPebbleIndexLastCommittedSnapshot(t *testing.T) {
	testCases := []struct {
		name        string
		snapshotIDs []int64
		reopen      bool
		rawSnapshot []byte
		want        int64
		wantErr     string
	}{
		{
			name: "no snapshot committed yet",
			want: 0,
		},
		{
			name:        "latest commit wins",
			snapshotIDs: []int64{3, 8},
			want:        8,
		},
		{
			name:        "snapshot survives a reopen",
			snapshotIDs: []int64{8},
			reopen:      true,
			want:        8,
		},
		{
			name:        "largest snapshot id",
			snapshotIDs: []int64{math.MaxInt64},
			reopen:      true,
			want:        math.MaxInt64,
		},
		{
			name:        "unreadable snapshot",
			rawSnapshot: []byte{0x80},
			wantErr:     "corrupt indexed snapshot",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := useIndexDirForPebbleTest(t)
			stream := newStreamForPebbleTest("public", "users")
			index := openPebbleIndexForTest(t, stream)
			t.Cleanup(func() { require.NoError(t, index.Close()) })
			for _, snapshotID := range tc.snapshotIDs {
				require.NoError(t, index.Commit(nil, new(snapshotID)))
			}
			if tc.reopen || tc.rawSnapshot != nil {
				require.NoError(t, index.Close())
				if tc.rawSnapshot != nil {
					overwritePebbleKeyForTest(t, base, stream, append([]byte{prefixMeta}, metaSnapshot...), tc.rawSnapshot)
				}
				index = openPebbleIndexForTest(t, stream)
			}

			got, err := index.LastCommittedSnapshot()

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestPebbleIndexTruncate(t *testing.T) {
	testCases := []struct {
		name         string
		seedRows     map[string]types.RowLocation
		seedSnapshot *int64
		rowsAfter    map[string]types.RowLocation
		reopen       bool
		wantRows     map[string]types.RowLocation
		wantMissing  []string
		wantSnapshot int64
	}{
		{
			name: "rows and snapshot are dropped",
			seedRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			seedSnapshot: new(int64(5)),
			wantMissing:  []string{"k1"},
			wantSnapshot: 0,
		},
		{
			name: "truncated index stays empty after a reopen",
			seedRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			seedSnapshot: new(int64(5)),
			reopen:       true,
			wantMissing:  []string{"k1"},
			wantSnapshot: 0,
		},
		{
			name: "rows committed after a truncate survive a reopen",
			seedRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
				"k2": {FilePath: "s3://lake/users/b.parquet", Position: 2},
			},
			seedSnapshot: new(int64(5)),
			rowsAfter: map[string]types.RowLocation{
				"k3": {FilePath: "s3://lake/users/b.parquet", Position: 3},
			},
			reopen: true,
			wantRows: map[string]types.RowLocation{
				"k3": {FilePath: "s3://lake/users/b.parquet", Position: 3},
			},
			wantMissing:  []string{"k1", "k2"},
			wantSnapshot: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			useIndexDirForPebbleTest(t)
			stream := newStreamForPebbleTest("public", "users")
			index := openPebbleIndexForTest(t, stream)
			t.Cleanup(func() { require.NoError(t, index.Close()) })
			commitPebbleRowsForTest(t, index, tc.seedRows, tc.seedSnapshot)

			require.NoError(t, index.Truncate())

			if tc.rowsAfter != nil {
				commitPebbleRowsForTest(t, index, tc.rowsAfter, nil)
			}
			if tc.reopen {
				require.NoError(t, index.Close())
				index = openPebbleIndexForTest(t, stream)
			}
			assertPebbleIndexHoldsForTest(t, index, tc.wantRows, tc.wantMissing, tc.wantSnapshot)
		})
	}
}

func TestPebbleIndexClose(t *testing.T) {
	testCases := []struct {
		name         string
		rows         map[string]types.RowLocation
		snapshotID   *int64
		wantRows     map[string]types.RowLocation
		wantSnapshot int64
	}{
		{
			name: "closed index opens again with its rows",
			rows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			snapshotID: new(int64(5)),
			wantRows: map[string]types.RowLocation{
				"k1": {FilePath: "s3://lake/users/a.parquet", Position: 1},
			},
			wantSnapshot: 5,
		},
		{
			name:         "index closed with nothing committed",
			wantSnapshot: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			useIndexDirForPebbleTest(t)
			stream := newStreamForPebbleTest("public", "users")
			index := openPebbleIndexForTest(t, stream)
			commitPebbleRowsForTest(t, index, tc.rows, tc.snapshotID)

			require.NoError(t, index.Close())

			reopened := openPebbleIndexForTest(t, stream)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			assertPebbleIndexHoldsForTest(t, reopened, tc.wantRows, nil, tc.wantSnapshot)
		})
	}
}

func TestPebbleIndex_Delete(t *testing.T) {
	t.Run("delete blocks fallback during batch and removes key from PebbleDB across reopen", func(t *testing.T) {
		useIndexDirForPebbleTest(t)
		stream := newStreamForPebbleTest("public", "orders")
		index := openPebbleIndexForTest(t, stream)

		seedRows := map[string]types.RowLocation{
			"1": {FilePath: "s3://lake/orders/f1.parquet", Position: 0},
			"2": {FilePath: "s3://lake/orders/f1.parquet", Position: 1},
		}
		commitPebbleRowsForTest(t, index, seedRows, new(int64(10)))

		// Delete-only batch targeting key "1"
		batch := types.NewStreamIndexThread(index)
		loc, found, err := batch.Lookup("1")
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, seedRows["1"], loc)

		batch.Delete("1")
		_, found, err = batch.Lookup("1")
		require.NoError(t, err)
		assert.False(t, found, "deleted key must not fall back to PebbleDB during batch")

		// Key "1" is still in PebbleDB until Commit runs
		_, foundInDB, err := index.Lookup("1")
		require.NoError(t, err)
		assert.True(t, foundInDB)

		require.NoError(t, index.Commit(batch, new(int64(11))))
		assertPebbleIndexHoldsForTest(t, index, map[string]types.RowLocation{"2": seedRows["2"]}, []string{"1"}, 11)

		// Verify deletion survives Close + Reopen
		require.NoError(t, index.Close())
		reopened := openPebbleIndexForTest(t, stream)
		t.Cleanup(func() { require.NoError(t, reopened.Close()) })
		assertPebbleIndexHoldsForTest(t, reopened, map[string]types.RowLocation{"2": seedRows["2"]}, []string{"1"}, 11)
	})

	t.Run("delete then re-insert in same batch persists new location, put then delete removes key", func(t *testing.T) {
		useIndexDirForPebbleTest(t)
		stream := newStreamForPebbleTest("public", "orders")
		index := openPebbleIndexForTest(t, stream)
		t.Cleanup(func() { require.NoError(t, index.Close()) })

		commitPebbleRowsForTest(t, index, map[string]types.RowLocation{
			"1": {FilePath: "s3://lake/orders/f1.parquet", Position: 0},
		}, new(int64(1)))

		batch := types.NewStreamIndexThread(index)
		// Delete committed key "1", then re-insert at new location in same batch
		batch.Delete("1")
		_, found, err := batch.Lookup("1")
		require.NoError(t, err)
		assert.False(t, found)
		newLoc := types.RowLocation{FilePath: "s3://lake/orders/f2.parquet", Position: 0}
		batch.Put("1", newLoc)

		// Insert key "2", then delete it in same batch
		batch.Put("2", types.RowLocation{FilePath: "s3://lake/orders/f2.parquet", Position: 1})
		batch.Delete("2")

		require.NoError(t, index.Commit(batch, new(int64(2))))
		assertPebbleIndexHoldsForTest(t, index, map[string]types.RowLocation{"1": newLoc}, []string{"2"}, 2)
	})
}
