package driver

import (
	"bytes"
	"compress/gzip"
	"context"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	pq "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/drivers/s3/internal/pkg/parser"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils"
)

// TestGroupFilesIntoChunks tests the 2GB chunking logic
func TestGroupFilesIntoChunks(t *testing.T) {
	tests := []struct {
		name           string
		files          []FileObject
		expectedChunks int
		description    string
		validateChunks func(*testing.T, []types.Chunk)
	}{
		{
			name: "all small files - should group into 1 chunk",
			files: []FileObject{
				{FileKey: "file1.csv", Size: 500 * 1024 * 1024}, // 500MB
				{FileKey: "file2.csv", Size: 500 * 1024 * 1024}, // 500MB
				{FileKey: "file3.csv", Size: 800 * 1024 * 1024}, // 800MB
			},
			expectedChunks: 1, // Total: 1.8GB < 2GB
			description:    "small files should be grouped into a single chunk",
			validateChunks: func(t *testing.T, chunks []types.Chunk) {
				// First chunk should be an array of file keys
				fileKeys, ok := chunks[0].Min.([]string)
				require.True(t, ok, "chunk Min should be []string for grouped files")
				assert.Len(t, fileKeys, 3, "should contain all 3 files")
			},
		},
		{
			name: "small files exceed 2GB - should split into multiple chunks",
			files: []FileObject{
				{FileKey: "file1.csv", Size: 1.5 * 1024 * 1024 * 1024}, // 1.5GB
				{FileKey: "file2.csv", Size: 1.5 * 1024 * 1024 * 1024}, // 1.5GB
				{FileKey: "file3.csv", Size: 500 * 1024 * 1024},        // 500MB
			},
			expectedChunks: 2, // [file1]=1.5GB, [file2,file3]=2GB
			description:    "files should be grouped until they would exceed 2GB",
			validateChunks: func(t *testing.T, chunks []types.Chunk) {
				// Chunks can be in any order (Set doesn't guarantee order)
				// One chunk should have 1 file, another should have 2 files
				var oneFileChunks, twoFileChunks int
				for _, chunk := range chunks {
					fileKeys, ok := chunk.Min.([]string)
					require.True(t, ok, "chunk Min should be []string")
					if len(fileKeys) == 1 {
						oneFileChunks++
					} else if len(fileKeys) == 2 {
						twoFileChunks++
					}
				}
				assert.Equal(t, 1, oneFileChunks, "should have 1 chunk with 1 file")
				assert.Equal(t, 1, twoFileChunks, "should have 1 chunk with 2 files")
			},
		},
		{
			name: "single large file - should be individual chunk",
			files: []FileObject{
				{FileKey: "large.parquet", Size: 3 * 1024 * 1024 * 1024}, // 3GB
			},
			expectedChunks: 1,
			description:    "single large file (>2GB) should be its own chunk",
			validateChunks: func(t *testing.T, chunks []types.Chunk) {
				// For consistency, even single large files use []string
				fileKeys, ok := chunks[0].Min.([]string)
				require.True(t, ok, "chunk Min should be []string even for large files")
				assert.Len(t, fileKeys, 1, "should contain exactly 1 file")
				assert.Equal(t, "large.parquet", fileKeys[0])
			},
		},
		{
			name: "mix of large and small files",
			files: []FileObject{
				{FileKey: "large1.parquet", Size: 3 * 1024 * 1024 * 1024},   // 3GB
				{FileKey: "small1.csv", Size: 500 * 1024 * 1024},            // 500MB
				{FileKey: "small2.csv", Size: 400 * 1024 * 1024},            // 400MB
				{FileKey: "large2.parquet", Size: 2.5 * 1024 * 1024 * 1024}, // 2.5GB
			},
			expectedChunks: 3, // large1, [small1,small2], large2
			description:    "should separate large files and group small files",
			validateChunks: func(t *testing.T, chunks []types.Chunk) {
				// Verify all chunks use []string format
				for i, chunk := range chunks {
					_, ok := chunk.Min.([]string)
					require.True(t, ok, "chunk %d Min should be []string", i)
				}
			},
		},
		{
			name:           "empty file list",
			files:          []FileObject{},
			expectedChunks: 0,
			description:    "empty file list should produce no chunks",
			validateChunks: func(t *testing.T, chunks []types.Chunk) {
				assert.Len(t, chunks, 0, "should have no chunks")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &S3{}
			chunks := s.groupFilesIntoChunks(tt.files)

			// Convert types.Set to slice for easier testing
			assert.Equal(t, tt.expectedChunks, chunks.Len(), tt.description)

			if tt.validateChunks != nil && chunks.Len() > 0 {
				// Use Array() to convert Set to slice
				chunkSlice := chunks.Array()
				tt.validateChunks(t, chunkSlice)
			}
		})
	}
}

// TestChunkIteratorTypes tests handling of different chunk Min types
func TestChunkIteratorTypes(t *testing.T) {
	tests := []struct {
		name        string
		chunkMin    any
		expectError bool
		description string
	}{
		{
			name:        "single file - []string with one element",
			chunkMin:    []string{"file1.csv"},
			expectError: false,
			description: "should handle []string with single element (large file)",
		},
		{
			name:        "multiple files - []string with multiple elements",
			chunkMin:    []string{"file1.csv", "file2.csv", "file3.csv"},
			expectError: false,
			description: "should handle []string with multiple elements (grouped small files)",
		},
		{
			name:        "interface slice from state deserialization",
			chunkMin:    []interface{}{"file1.csv", "file2.csv"},
			expectError: false,
			description: "should handle []interface{} from JSON state deserialization",
		},
		{
			name:        "invalid type - integer",
			chunkMin:    12345,
			expectError: true,
			description: "should error on invalid chunk Min type",
		},
		{
			name:        "invalid type - map",
			chunkMin:    map[string]string{"file": "data.csv"},
			expectError: true,
			description: "should error on map chunk Min type",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Note: This test validates the type checking logic
			// Full ChunkIterator testing requires S3 mock which is integration test territory
			chunk := types.Chunk{
				Min: tt.chunkMin,
				Max: nil,
			}

			// Simulate the type checking logic from ChunkIterator
			var fileKeys []string
			var err error

			switch v := chunk.Min.(type) {
			case []string:
				fileKeys = v
			case []interface{}:
				fileKeys = make([]string, len(v))
				for i, item := range v {
					str, ok := item.(string)
					if !ok {
						err = assert.AnError
						break
					}
					fileKeys[i] = str
				}
			default:
				err = assert.AnError
			}

			if tt.expectError {
				assert.Error(t, err, tt.description)
			} else {
				assert.NoError(t, err, tt.description)
				assert.NotEmpty(t, fileKeys, "should have extracted file keys")
			}
		})
	}
}

// TestIncrementalSyncFiltering tests cursor-based filtering for incremental sync
func TestIncrementalSyncFiltering(t *testing.T) {
	tests := []struct {
		name            string
		files           []FileObject
		cursorTimestamp string
		expectedCount   int
		expectedFiles   []string
	}{
		{
			name: "empty cursor - backfill mode (all files)",
			files: []FileObject{
				{FileKey: "file1.csv", LastModified: "2024-01-01T10:00:00Z"},
				{FileKey: "file2.csv", LastModified: "2024-01-02T10:00:00Z"},
			},
			cursorTimestamp: "",
			expectedCount:   2,
			expectedFiles:   []string{"file1.csv", "file2.csv"},
		},
		{
			name: "with cursor - only new files",
			files: []FileObject{
				{FileKey: "file1.csv", LastModified: "2024-01-01T10:00:00Z"},
				{FileKey: "file2.csv", LastModified: "2024-01-02T10:00:00Z"},
				{FileKey: "file3.csv", LastModified: "2024-01-03T10:00:00Z"},
			},
			cursorTimestamp: "2024-01-02T10:00:00Z",
			expectedCount:   1,
			expectedFiles:   []string{"file3.csv"},
		},
		{
			name: "with cursor - no new files",
			files: []FileObject{
				{FileKey: "file1.csv", LastModified: "2024-01-01T10:00:00Z"},
				{FileKey: "file2.csv", LastModified: "2024-01-02T10:00:00Z"},
			},
			cursorTimestamp: "2024-01-03T00:00:00Z",
			expectedCount:   0,
			expectedFiles:   []string{},
		},
		{
			name: "with cursor - multiple new files",
			files: []FileObject{
				{FileKey: "file1.csv", LastModified: "2024-01-01T10:00:00Z"},
				{FileKey: "file2.csv", LastModified: "2024-01-02T10:00:00Z"},
				{FileKey: "file3.csv", LastModified: "2024-01-03T10:00:00Z"},
				{FileKey: "file4.csv", LastModified: "2024-01-02T15:00:00Z"},
			},
			cursorTimestamp: "2024-01-02T10:00:00Z",
			expectedCount:   2,
			expectedFiles:   []string{"file3.csv", "file4.csv"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &S3{}

			// Use filterFilesByCursor which is the actual implementation
			filtered := s.filterFilesByCursor(tt.files, tt.cursorTimestamp)

			assert.Equal(t, tt.expectedCount, len(filtered), "filtered file count mismatch")

			// Verify expected files
			filteredKeys := make([]string, len(filtered))
			for i, f := range filtered {
				filteredKeys[i] = f.FileKey
			}

			for _, expectedFile := range tt.expectedFiles {
				assert.Contains(t, filteredKeys, expectedFile, "expected file not in results")
			}
		})
	}
}

// TestCursorTimestampComparison tests timestamp comparison logic
func TestCursorTimestampComparison(t *testing.T) {
	tests := []struct {
		name            string
		fileTimestamp   string
		cursorTimestamp string
		shouldInclude   bool
	}{
		{
			name:            "file newer than cursor",
			fileTimestamp:   "2024-01-02T10:00:00Z",
			cursorTimestamp: "2024-01-01T10:00:00Z",
			shouldInclude:   true,
		},
		{
			name:            "file older than cursor",
			fileTimestamp:   "2024-01-01T10:00:00Z",
			cursorTimestamp: "2024-01-02T10:00:00Z",
			shouldInclude:   false,
		},
		{
			name:            "file same as cursor",
			fileTimestamp:   "2024-01-01T10:00:00Z",
			cursorTimestamp: "2024-01-01T10:00:00Z",
			shouldInclude:   false, // Equal timestamps are not included
		},
		{
			name:            "empty cursor - backfill mode",
			fileTimestamp:   "2024-01-01T10:00:00Z",
			cursorTimestamp: "",
			shouldInclude:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &S3{}
			files := []FileObject{
				{FileKey: "test.csv", LastModified: tt.fileTimestamp},
			}

			filtered := s.filterFilesByCursor(files, tt.cursorTimestamp)

			if tt.shouldInclude {
				assert.Len(t, filtered, 1, "file should be included")
			} else {
				assert.Len(t, filtered, 0, "file should not be included")
			}
		})
	}
}

// TestParserConfigGetters tests the config getter methods
func TestParserConfigGetters(t *testing.T) {
	t.Run("GetCSVConfig returns correct config", func(t *testing.T) {
		config := &Config{
			BucketName: "test-bucket",
			Region:     "us-east-1",
			FileFormat: FormatCSV,
		}
		err := config.Validate()
		require.NoError(t, err)

		csvConfig := config.GetCSVConfig()
		assert.NotNil(t, csvConfig)
		assert.Equal(t, ",", csvConfig.Delimiter)
		assert.Equal(t, "\"", csvConfig.QuoteCharacter)
		assert.True(t, csvConfig.HasHeader)
		assert.Equal(t, 0, csvConfig.SkipRows)
	})

	t.Run("GetJSONConfig returns correct config", func(t *testing.T) {
		config := &Config{
			BucketName: "test-bucket",
			Region:     "us-east-1",
			FileFormat: FormatJSON,
		}
		err := config.Validate()
		require.NoError(t, err)

		jsonConfig := config.GetJSONConfig()
		assert.NotNil(t, jsonConfig)
		assert.True(t, jsonConfig.LineDelimited)
	})

	t.Run("GetParquetConfig returns correct config", func(t *testing.T) {
		config := &Config{
			BucketName: "test-bucket",
			Region:     "us-east-1",
			FileFormat: FormatParquet,
		}
		err := config.Validate()
		require.NoError(t, err)

		parquetConfig := config.GetParquetConfig()
		assert.NotNil(t, parquetConfig)
		assert.True(t, parquetConfig.StreamingEnabled)
	})
}

// TestStateManagement tests state-related operations
func TestStateManagement(t *testing.T) {
	t.Run("state type should be stream-level", func(t *testing.T) {
		s := &S3{}
		assert.Equal(t, types.StreamType, s.StateType())
	})

	t.Run("setup state initializes correctly", func(t *testing.T) {
		s := &S3{}
		state := &types.State{
			RWMutex: &sync.RWMutex{},
			Type:    types.StreamType,
		}
		s.SetupState(state)
		assert.NotNil(t, s.state)
		assert.Equal(t, state, s.state)
	})
}

// TestMaxConnectionsAndRetries tests configuration getters
func TestMaxConnectionsAndRetries(t *testing.T) {
	t.Run("MaxConnections returns config value", func(t *testing.T) {
		s := &S3{
			config: &Config{
				MaxThreads: 8,
			},
		}
		assert.Equal(t, 8, s.MaxConnections())
	})

	t.Run("MaxRetries returns config value", func(t *testing.T) {
		s := &S3{
			config: &Config{
				RetryCount: 5,
			},
		}
		assert.Equal(t, 5, s.MaxRetries())
	})
}

// TestCDCNotSupported tests that CDC operations return errors
func TestCDCNotSupported(t *testing.T) {
	s := &S3{}
	ctx := context.Background()

	t.Run("CDCSupported returns false", func(t *testing.T) {
		assert.False(t, s.CDCSupported())
	})

	t.Run("PreCDC returns error", func(t *testing.T) {
		err := s.PreCDC(ctx, []types.StreamInterface{})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "CDC is not supported")
	})

	t.Run("StreamChanges returns error", func(t *testing.T) {
		_, err := s.StreamChanges(ctx, 0, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "CDC is not supported")
	})

	t.Run("PostCDC returns error", func(t *testing.T) {
		err := s.PostCDC(ctx, 0)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "CDC is not supported")
	})
}

// parquetUser is a row of the Parquet objects the tests read: one column per Go type the parser emits.
type parquetUser struct {
	ID      int32     `parquet:"id"`
	Name    string    `parquet:"name"`
	Score   float32   `parquet:"score"`
	Created time.Time `parquet:"created,timestamp(millisecond)"`
}

// parquetObject encodes rows as the body of a Parquet object.
func parquetObject(t *testing.T, rows ...parquetUser) []byte {
	t.Helper()
	var body bytes.Buffer
	writer := pq.NewGenericWriter[parquetUser](&body)
	_, err := writer.Write(rows)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	return body.Bytes()
}

func TestS3ChunkIterator(t *testing.T) {
	var zipped bytes.Buffer
	writer := gzip.NewWriter(&zipped)
	_, err := writer.Write([]byte("id,name\n1,alice\n"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	// restoredFromState is a chunk's Min as a resumed sync reads it back from the state file.
	restoredFromState := func(keys []string) any {
		restored := make([]any, len(keys))
		for i, key := range keys {
			restored[i] = key
		}
		return restored
	}
	created := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	alice := parquetObject(t, parquetUser{ID: 1, Name: "alice", Score: 1.5, Created: created})
	parquetInMemory := func(config *Config) {
		config.Parquet = &parser.ParquetConfig{StreamingEnabled: false}
	}
	xmlRows := func(config *Config) {
		config.XML = &parser.XMLConfig{RowIdentifier: "user"}
	}
	testCases := []struct {
		name        string
		format      FileFormat
		compression CompressionType
		// configure sets the format's options before Setup.
		configure func(config *Config)
		objects   map[string][]byte
		// files are the chunk's files, by key below the test's folder.
		files []string
		// chunk makes the chunk's Min of the files' keys; unset, it is the keys as a fresh backfill makes it.
		chunk         func(keys []string) any
		normalization bool
		canceled      bool
		want          []map[string]any
		// wantBytes is each record's data size, the sum of its values' sizes, before the cursor column is added.
		wantBytes []int64
		wantErr   string
	}{
		{
			name:   "reads every record of the chunk's files in order",
			format: FormatCSV,
			objects: map[string][]byte{
				"users/a.csv": []byte("id,name\n1,alice\n2,\n"),
				"users/b.csv": []byte("id,name\n3,carol\n"),
			},
			files: []string{"users/a.csv", "users/b.csv"},
			want: []map[string]any{
				{"id": float64(1), "name": "alice"},
				{"id": float64(2), "name": nil},
				{"id": float64(3), "name": "carol"},
			},
			wantBytes: []int64{13, 8, 13},
		},
		{
			name:      "reads a chunk a resumed sync restored from state",
			format:    FormatCSV,
			objects:   map[string][]byte{"users/a.csv": []byte("id,name\n1,alice\n")},
			files:     []string{"users/a.csv"},
			chunk:     restoredFromState,
			want:      []map[string]any{{"id": float64(1), "name": "alice"}},
			wantBytes: []int64{13},
		},
		{
			name:        "decompresses a gzip file",
			format:      FormatCSV,
			compression: CompressionGzip,
			objects:     map[string][]byte{"users/a.csv.gz": zipped.Bytes()},
			files:       []string{"users/a.csv.gz"},
			want:        []map[string]any{{"id": float64(1), "name": "alice"}},
			wantBytes:   []int64{13},
		},
		{
			name:      "skips a file deleted after discovery",
			format:    FormatCSV,
			objects:   map[string][]byte{"users/a.csv": []byte("id,name\n1,alice\n")},
			files:     []string{"users/gone.csv", "users/a.csv"},
			want:      []map[string]any{{"id": float64(1), "name": "alice"}},
			wantBytes: []int64{13},
		},
		{
			name:   "reads a JSON lines file with nested values",
			format: FormatJSON,
			objects: map[string][]byte{
				"users/a.jsonl": []byte(`{"id":1,"name":"alice","tags":["a","bc"],"address":{"city":"paris"},"active":true}` + "\n"),
			},
			files: []string{"users/a.jsonl"},
			want: []map[string]any{
				{"id": float64(1), "name": "alice", "tags": []any{"a", "bc"}, "address": map[string]any{"city": "paris"}, "active": true},
			},
			wantBytes: []int64{22},
		},
		{
			name:      "reads a Parquet file through ranged reads",
			format:    FormatParquet,
			objects:   map[string][]byte{"users/a.parquet": alice},
			files:     []string{"users/a.parquet"},
			want:      []map[string]any{{"id": int32(1), "name": "alice", "score": float32(1.5), "created": created}},
			wantBytes: []int64{21},
		},
		{
			name:      "reads a Parquet file whole when streaming is off",
			format:    FormatParquet,
			configure: parquetInMemory,
			objects:   map[string][]byte{"users/a.parquet": alice},
			files:     []string{"users/a.parquet"},
			want:      []map[string]any{{"id": int32(1), "name": "alice", "score": float32(1.5), "created": created}},
			wantBytes: []int64{21},
		},
		{
			name:      "skips a Parquet file deleted after discovery",
			format:    FormatParquet,
			objects:   map[string][]byte{"users/a.parquet": alice},
			files:     []string{"users/gone.parquet", "users/a.parquet"},
			want:      []map[string]any{{"id": int32(1), "name": "alice", "score": float32(1.5), "created": created}},
			wantBytes: []int64{21},
		},
		{
			name:          "reads a record per row element of an XML file when normalization is on",
			format:        FormatXML,
			configure:     xmlRows,
			objects:       map[string][]byte{"users/a.xml": []byte(`<user id="1"><name>alice</name></user>`)},
			files:         []string{"users/a.xml"},
			normalization: true,
			want:          []map[string]any{{"_id": "1", "name": "alice"}},
			wantBytes:     []int64{6},
		},
		{
			name:      "reads an XML file as one record when normalization is off",
			format:    FormatXML,
			configure: xmlRows,
			objects:   map[string][]byte{"users/a.xml": []byte(`<user id="1"><name>alice</name></user>`)},
			files:     []string{"users/a.xml"},
			want:      []map[string]any{{"user": map[string]any{"_id": "1", "name": "alice"}}},
			wantBytes: []int64{6},
		},
		{
			name:     "a canceled sync fails instead of skipping the file",
			format:   FormatCSV,
			objects:  map[string][]byte{"users/a.csv": []byte("id,name\n1,alice\n")},
			files:    []string{"users/a.csv"},
			canceled: true,
			wantErr:  "failed to get reader",
		},
		{
			name:      "a canceled sync fails a Parquet file read whole instead of skipping it",
			format:    FormatParquet,
			configure: parquetInMemory,
			objects:   map[string][]byte{"users/a.parquet": alice},
			files:     []string{"users/a.parquet"},
			canceled:  true,
			wantErr:   "failed to get reader",
		},
		{
			name:        "a gzip file that is not gzip fails",
			format:      FormatCSV,
			compression: CompressionGzip,
			objects: map[string][]byte{
				"users/a.csv":    []byte("id\n1\n"),
				"users/b.csv.gz": []byte("id\n2\n"),
			},
			files:   []string{"users/a.csv", "users/b.csv.gz"},
			wantErr: "failed to get reader",
		},
		{
			name:    "a restored chunk holding a key that is not text fails",
			format:  FormatCSV,
			objects: map[string][]byte{"users/a.csv": []byte("id\n1\n")},
			files:   []string{"users/a.csv"},
			chunk: func(keys []string) any {
				return []any{keys[0], 5}
			},
			wantErr: "invalid file key type in chunk",
		},
		{
			name:    "a chunk that holds no file keys fails",
			format:  FormatCSV,
			objects: map[string][]byte{"users/a.csv": []byte("id\n1\n")},
			files:   []string{"users/a.csv"},
			chunk: func([]string) any {
				return 5
			},
			wantErr: "invalid chunk Min type",
		},
		{
			name:   "a value that does not convert to its column's type fails",
			format: FormatCSV,
			objects: map[string][]byte{
				"users/a.csv": []byte("id\n1\n"),
				"users/b.csv": []byte("id\nx\n"),
			},
			files:   []string{"users/a.csv", "users/b.csv"},
			wantErr: "failed to process file",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config, lastModified := sourceFolder(t, tc.format, tc.objects)
			config.Compression = tc.compression
			if tc.configure != nil {
				tc.configure(config)
			}
			s := &S3{config: config}
			require.NoError(t, s.Setup(t.Context()))
			_, err := s.GetStreamNames(t.Context())
			require.NoError(t, err)
			stream, err := s.ProduceSchema(t.Context(), types.StreamID{Namespace: "s3", Name: "users"})
			require.NoError(t, err)
			configured := stream.Wrap(0)
			configured.StreamMetadata.Normalization = &tc.normalization
			keys := make([]string, len(tc.files))
			for i, file := range tc.files {
				keys[i] = config.PathPrefix + "/" + file
			}
			chunk := types.Chunk{Min: keys}
			if tc.chunk != nil {
				chunk.Min = tc.chunk(keys)
			}
			ctx := t.Context()
			if tc.canceled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			var got []map[string]any
			var gotBytes []int64
			err = s.ChunkIterator(ctx, configured, chunk, func(_ context.Context, record map[string]any, recordBytes int64) error {
				// Each record carries the last-modified time of a file of the chunk, the cursor of an incremental sync.
				assert.Contains(t, slices.Collect(maps.Values(lastModified)), record[lastModifiedField])
				delete(record, lastModifiedField)
				got = append(got, record)
				gotBytes = append(gotBytes, recordBytes)
				return nil
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.wantBytes, gotBytes)
		})
	}
}

// chunkTestDestination is the fake destination TestS3GetOrSplitChunks builds its WriterPool on.
const chunkTestDestination types.DestinationType = "s3-chunk-test"

// checkOnlyWriter passes the pool's destination check; chunking writes nothing.
type checkOnlyWriter struct{ destination.Writer }

func (checkOnlyWriter) Check(context.Context) error { return nil }

func TestS3GetOrSplitChunks(t *testing.T) {
	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return checkOnlyWriter{}, nil, nil
	}
	target := constants.EffectiveParquetSize
	t.Cleanup(func() {
		delete(destination.RegisteredWriters, chunkTestDestination)
		constants.EffectiveParquetSize = target
	})
	constants.EffectiveParquetSize = 10
	testCases := []struct {
		name string
		// files are the files of the bucket, listed by their key.
		files map[string][]byte
		// want is the files of each chunk.
		want [][]string
		// wantIDs are the rows of all the chunks together.
		wantIDs []any
	}{
		{
			name: "groups files that fill the target size into one chunk",
			files: map[string][]byte{
				"users/a.csv": []byte("id\n1\n"),
				"users/b.csv": []byte("id\n2\n"),
			},
			want:    [][]string{{"users/a.csv", "users/b.csv"}},
			wantIDs: []any{float64(1), float64(2)},
		},
		{
			name: "starts a new chunk before the files pass the target size",
			files: map[string][]byte{
				"users/a.csv": []byte("id\n1\n"),
				"users/b.csv": []byte("id\n22\n"),
			},
			want:    [][]string{{"users/a.csv"}, {"users/b.csv"}},
			wantIDs: []any{float64(1), float64(22)},
		},
		{
			name: "gives a file of the target size a chunk of its own",
			files: map[string][]byte{
				"users/a.csv": []byte("id\n1\n"),
				"users/b.csv": []byte("id\n2\n3\n44\n"),
				"users/c.csv": []byte("id\n5\n"),
			},
			want:    [][]string{{"users/a.csv"}, {"users/b.csv"}, {"users/c.csv"}},
			wantIDs: []any{float64(1), float64(2), float64(3), float64(44), float64(5)},
		},
		{
			name: "a stream without files has no chunks",
			files: map[string][]byte{
				"orders/a.csv": []byte("id\n1\n"),
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
			require.NoError(t, err)
			config, _ := sourceFolder(t, FormatCSV, tc.files)
			s := &S3{config: config}
			require.NoError(t, s.Setup(t.Context()))
			_, err = s.GetStreamNames(t.Context())
			require.NoError(t, err)
			stream := types.NewStream("users", "s3", nil)
			stream.UpsertField("id", types.Float64, true, false)
			configured := stream.Wrap(0)

			chunks, err := s.GetOrSplitChunks(t.Context(), pool, configured)
			require.NoError(t, err)
			want := make([]types.Chunk, 0, len(tc.want))
			files := 0
			for _, names := range tc.want {
				var keys []string
				var size int64
				for _, name := range names {
					keys = append(keys, config.PathPrefix+"/"+name)
					size += int64(len(tc.files[name]))
				}
				files += len(names)
				want = append(want, types.Chunk{Min: keys, Max: size})
			}
			require.ElementsMatch(t, want, chunks.Array())
			// The pool counts files, not rows: an S3 stream's row count is unknown until its files are read.
			require.Equal(t, int64(files), pool.GetStats().TotalRecordsToSync.Load())
			var ids []any
			for _, chunk := range chunks.Array() {
				require.NoError(t, s.ChunkIterator(t.Context(), configured, chunk, func(_ context.Context, record map[string]any, _ int64) error {
					ids = append(ids, record["id"])
					return nil
				}))
			}
			require.ElementsMatch(t, tc.wantIDs, ids)
		})
	}
}

// unconfiguredStream is a stream that is not the catalog's *types.ConfiguredStream.
type unconfiguredStream struct{ types.StreamInterface }

func TestS3StreamIncrementalChanges(t *testing.T) {
	testutils.UseStateFile(t)
	users := map[string][]byte{
		"users/a.csv": []byte("id,name\n1,alice\n"),
		"users/b.csv": []byte("id,name\n2,bob\n"),
	}
	beforeEveryFile := func([]string) any {
		return "2000-01-01T00:00:00Z"
	}
	testCases := []struct {
		name    string
		objects map[string][]byte
		// stream renames the discovered stream to one discovery found no files for.
		stream      string
		cursorField string
		// cursor is the cursor state holds, given the files' last-modified times; unset, state holds none.
		cursor func(lastModified []string) any
		// later are files that come after the driver saved its own cursor, as at the end of a backfill.
		later map[string][]byte
		// wrap hands the driver something other than the catalog's configured stream.
		wrap     func(stream *types.ConfiguredStream) types.StreamInterface
		canceled bool
		want     []map[string]any
		wantErr  string
	}{
		{
			name:        "reads the files modified after the cursor",
			objects:     users,
			cursorField: lastModifiedField,
			cursor:      beforeEveryFile,
			want: []map[string]any{
				{"id": float64(1), "name": "alice"},
				{"id": float64(2), "name": "bob"},
			},
		},
		{
			name:        "reads nothing when no file is newer than the cursor",
			objects:     users,
			cursorField: lastModifiedField,
			cursor: func(lastModified []string) any {
				return slices.Max(lastModified)
			},
		},
		{
			name:        "reads only the files that came after the cursor the driver saved",
			objects:     users,
			cursorField: lastModifiedField,
			later:       map[string][]byte{"users/0.csv": []byte("id,name\n3,carol\n")},
			want: []map[string]any{
				{"id": float64(3), "name": "carol"},
			},
		},
		{
			name:    "reads nothing for a stream without a cursor field",
			objects: users,
			cursor:  beforeEveryFile,
		},
		{
			name:        "reads nothing while state holds no cursor",
			objects:     users,
			cursorField: lastModifiedField,
		},
		{
			name:        "reads nothing for a cursor that is not a timestamp",
			objects:     users,
			cursorField: lastModifiedField,
			cursor: func([]string) any {
				return float64(5)
			},
		},
		{
			name:        "reads nothing for a stream that is not a configured stream",
			objects:     users,
			cursorField: lastModifiedField,
			cursor:      beforeEveryFile,
			wrap: func(stream *types.ConfiguredStream) types.StreamInterface {
				return unconfiguredStream{stream}
			},
		},
		{
			name:        "reads nothing for a stream discovery found no files for",
			objects:     users,
			stream:      "orders",
			cursorField: lastModifiedField,
			cursor:      beforeEveryFile,
		},
		{
			name:        "a canceled sync stops before reading a file",
			objects:     users,
			cursorField: lastModifiedField,
			cursor:      beforeEveryFile,
			canceled:    true,
			wantErr:     "context canceled",
		},
		{
			name: "a file that does not parse fails the sync",
			objects: map[string][]byte{
				"users/a.csv": []byte("id\n1\n"),
				"users/b.csv": []byte("id\nx\n"),
			},
			cursorField: lastModifiedField,
			cursor:      beforeEveryFile,
			wantErr:     "failed to process incremental file",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config, lastModified := sourceFolder(t, FormatCSV, tc.objects)
			s := &S3{config: config}
			require.NoError(t, s.Setup(t.Context()))
			_, err := s.GetStreamNames(t.Context())
			require.NoError(t, err)
			stream, err := s.ProduceSchema(t.Context(), types.StreamID{Namespace: "s3", Name: "users"})
			require.NoError(t, err)
			if tc.stream != "" {
				stream.Name = tc.stream
			}
			configured := stream.Wrap(0)
			configured.StreamMetadata.CursorField = tc.cursorField
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			if tc.later != nil {
				saved, _, err := s.FetchMaxCursorValues(t.Context(), configured)
				require.NoError(t, err)
				state.SetCursor(configured, lastModifiedField, saved)
				// The cursor holds whole seconds.
				time.Sleep(1100 * time.Millisecond)
				maps.Copy(lastModified, upload(t, config, tc.later))
				_, err = s.GetStreamNames(t.Context())
				require.NoError(t, err)
			}
			times := slices.Collect(maps.Values(lastModified))
			if tc.cursor != nil {
				state.SetCursor(configured, lastModifiedField, tc.cursor(times))
			}
			s.SetupState(state)
			var input types.StreamInterface = configured
			if tc.wrap != nil {
				input = tc.wrap(configured)
			}
			ctx := t.Context()
			if tc.canceled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			var got []map[string]any
			err = s.StreamIncrementalChanges(ctx, input, func(_ context.Context, record map[string]any, _ int64) error {
				assert.Contains(t, times, record[lastModifiedField])
				delete(record, lastModifiedField)
				got = append(got, record)
				return nil
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
