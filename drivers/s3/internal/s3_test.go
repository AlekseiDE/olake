package driver

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/datazip-inc/olake/drivers/s3/internal/pkg/parser"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestExtractStreamName tests the folder grouping logic (always level 1)
func TestExtractStreamName(t *testing.T) {
	tests := []struct {
		name               string
		pathPrefix         string
		fileKey            string
		expectedStreamName string
	}{
		{
			name:               "extract first folder - multiple levels",
			pathPrefix:         "",
			fileKey:            "users/2024-01-01/data.csv",
			expectedStreamName: "users",
		},
		{
			name:               "with path prefix - remove prefix and extract first folder",
			pathPrefix:         "data/raw",
			fileKey:            "data/raw/users/2024-01-01/data.csv",
			expectedStreamName: "users",
		},
		{
			name:               "file at root level - no folders",
			pathPrefix:         "",
			fileKey:            "data.csv",
			expectedStreamName: "data.csv",
		},
		{
			name:               "single folder level",
			pathPrefix:         "",
			fileKey:            "users/data.csv",
			expectedStreamName: "users",
		},
		{
			name:               "deeply nested - only first folder",
			pathPrefix:         "",
			fileKey:            "orders/2024/01/15/file.csv",
			expectedStreamName: "orders",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &S3{
				config: &Config{
					PathPrefix: tt.pathPrefix,
				},
			}

			streamName := s.extractStreamName(tt.fileKey)
			assert.Equal(t, tt.expectedStreamName, streamName)
		})
	}
}

// TestConfigValidation tests configuration validation
func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name        string
		config      Config
		expectError bool
		errorMsg    string
	}{
		{
			name: "valid config",
			config: Config{
				BucketName:      "test-bucket",
				Region:          "us-east-1",
				AccessKeyID:     "test-key",
				SecretAccessKey: "test-secret",
				FileFormat:      FormatCSV,
			},
			expectError: false,
		},
		{
			name: "missing bucket name",
			config: Config{
				Region:          "us-east-1",
				AccessKeyID:     "test-key",
				SecretAccessKey: "test-secret",
				FileFormat:      FormatCSV,
			},
			expectError: true,
			errorMsg:    "bucket_name is required",
		},
		{
			name: "missing credentials - should pass (uses default credential chain)",
			config: Config{
				BucketName: "test-bucket",
				Region:     "us-east-1",
				FileFormat: FormatCSV,
			},
			expectError: false, // Changed: now credentials are optional
		},
		{
			name: "partial credentials - access key only",
			config: Config{
				BucketName:  "test-bucket",
				Region:      "us-east-1",
				AccessKeyID: "test-key",
				// Missing SecretAccessKey
				FileFormat: FormatCSV,
			},
			expectError: true,
			errorMsg:    "access_key_id and secret_access_key must be provided together",
		},
		{
			name: "partial credentials - secret key only",
			config: Config{
				BucketName:      "test-bucket",
				Region:          "us-east-1",
				SecretAccessKey: "test-secret",
				// Missing AccessKeyID
				FileFormat: FormatCSV,
			},
			expectError: true,
			errorMsg:    "access_key_id and secret_access_key must be provided together",
		},
		{
			name: "invalid file format",
			config: Config{
				BucketName:      "test-bucket",
				Region:          "us-east-1",
				AccessKeyID:     "test-key",
				SecretAccessKey: "test-secret",
				FileFormat:      "invalid",
			},
			expectError: true,
			errorMsg:    "invalid file_format",
		},
		{
			name: "defaults applied",
			config: Config{
				BucketName:      "test-bucket",
				Region:          "us-east-1",
				AccessKeyID:     "test-key",
				SecretAccessKey: "test-secret",
				FileFormat:      FormatCSV,
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()

			if tt.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errorMsg)
			} else {
				require.NoError(t, err)
				// Check defaults are applied
				assert.NotZero(t, tt.config.MaxThreads)
			}
		})
	}
}

// TestMatchesFileFormat tests file format matching
func TestMatchesFileFormat(t *testing.T) {
	tests := []struct {
		name        string
		fileFormat  FileFormat
		compression CompressionType
		fileKey     string
		expected    bool
	}{
		{
			name:        "CSV without compression",
			fileFormat:  FormatCSV,
			compression: CompressionNone,
			fileKey:     "data.csv",
			expected:    true,
		},
		{
			name:        "CSV with gzip compression",
			fileFormat:  FormatCSV,
			compression: CompressionGzip,
			fileKey:     "data.csv.gz",
			expected:    true,
		},
		{
			name:        "JSON line delimited",
			fileFormat:  FormatJSON,
			compression: CompressionNone,
			fileKey:     "data.jsonl",
			expected:    true,
		},
		{
			name:        "JSON with gzip",
			fileFormat:  FormatJSON,
			compression: CompressionGzip,
			fileKey:     "data.json.gz",
			expected:    true,
		},
		{
			name:        "Parquet",
			fileFormat:  FormatParquet,
			compression: CompressionNone,
			fileKey:     "data.parquet",
			expected:    true,
		},
		{
			name:        "wrong format",
			fileFormat:  FormatCSV,
			compression: CompressionNone,
			fileKey:     "data.json",
			expected:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &S3{
				config: &Config{
					FileFormat:  tt.fileFormat,
					Compression: tt.compression,
				},
			}

			result := s.matchesFileFormat(tt.fileKey)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// TestFetchMaxCursorValues tests cursor value fetching
func TestFetchMaxCursorValues(t *testing.T) {
	s := &S3{
		discoveredFiles: map[string][]FileObject{
			"users": {
				{FileKey: "users/file1.csv", LastModified: "2024-01-01T10:00:00Z"},
				{FileKey: "users/file2.csv", LastModified: "2024-01-02T10:00:00Z"},
				{FileKey: "users/file3.csv", LastModified: "2024-01-01T15:00:00Z"},
			},
			"orders": {
				{FileKey: "orders/file1.csv", LastModified: "2024-01-03T10:00:00Z"},
			},
		},
	}

	tests := []struct {
		name           string
		streamName     string
		expectedCursor string
	}{
		{
			name:           "multiple files - returns max",
			streamName:     "users",
			expectedCursor: "2024-01-02T10:00:00Z",
		},
		{
			name:           "single file",
			streamName:     "orders",
			expectedCursor: "2024-01-03T10:00:00Z",
		},
		{
			name:           "non-existent stream",
			streamName:     "products",
			expectedCursor: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := types.NewStream(tt.streamName, "s3", nil)
			configuredStream := stream.Wrap(0)

			ctx := context.Background()
			cursor, _, err := s.FetchMaxCursorValues(ctx, configuredStream)
			require.NoError(t, err)

			if tt.expectedCursor == "" {
				assert.Nil(t, cursor)
			} else {
				assert.Equal(t, tt.expectedCursor, cursor)
			}
		})
	}
}

// TestFilterFilesByCursor tests the unified cursor-based filtering logic
func TestFilterFilesByCursor(t *testing.T) {
	s := &S3{}

	files := []FileObject{
		{FileKey: "file1.csv", LastModified: "2024-01-01T10:00:00Z"},
		{FileKey: "file2.csv", LastModified: "2024-01-02T10:00:00Z"},
		{FileKey: "file3.csv", LastModified: "2024-01-03T10:00:00Z"},
		{FileKey: "file4.csv", LastModified: "2024-01-02T15:00:00Z"},
	}

	tests := []struct {
		name            string
		cursorTimestamp string
		expectedCount   int
		expectedFiles   []string
	}{
		{
			name:            "empty cursor - backfill mode (all files)",
			cursorTimestamp: "",
			expectedCount:   4,
			expectedFiles:   []string{"file1.csv", "file2.csv", "file3.csv", "file4.csv"},
		},
		{
			name:            "cursor in middle - incremental mode",
			cursorTimestamp: "2024-01-02T10:00:00Z",
			expectedCount:   2,
			expectedFiles:   []string{"file3.csv", "file4.csv"},
		},
		{
			name:            "cursor after all files - no files to process",
			cursorTimestamp: "2024-01-04T00:00:00Z",
			expectedCount:   0,
			expectedFiles:   []string{},
		},
		{
			name:            "cursor before all files - all files",
			cursorTimestamp: "2024-01-01T00:00:00Z",
			expectedCount:   4,
			expectedFiles:   []string{"file1.csv", "file2.csv", "file3.csv", "file4.csv"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filtered := s.filterFilesByCursor(files, tt.cursorTimestamp)

			assert.Equal(t, tt.expectedCount, len(filtered), "filtered file count mismatch")

			// Verify expected files are in the filtered result
			filteredKeys := make([]string, len(filtered))
			for i, f := range filtered {
				filteredKeys[i] = f.FileKey
			}

			for _, expectedFile := range tt.expectedFiles {
				assert.Contains(t, filteredKeys, expectedFile, "expected file not found in filtered results")
			}
		})
	}
}

func TestS3Setup(t *testing.T) {
	testCases := []struct {
		name string
		// configure changes the config of the test's folder before Setup.
		configure func(config *Config)
		wantErr   string
	}{
		{
			name:      "connects to the bucket",
			configure: func(*Config) {},
		},
		{
			name: "a bucket that does not exist fails",
			configure: func(config *Config) {
				config.BucketName = "olake-ut-bucket-that-does-not-exist"
			},
			wantErr: "failed to access bucket olake-ut-bucket-that-does-not-exist",
		},
		{
			name: "a wrong secret key fails",
			configure: func(config *Config) {
				config.SecretAccessKey = "wrong"
			},
			wantErr: "failed to access bucket",
		},
		{
			name: "a file pattern that is no regex fails",
			configure: func(config *Config) {
				config.FilePattern = "("
			},
			wantErr: "failed to compile file_pattern regex",
		},
		{
			name: "an invalid config fails",
			configure: func(config *Config) {
				config.FileFormat = "avro"
			},
			wantErr: "failed to validate config",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config, _ := sourceFolder(t, FormatCSV, nil)
			tc.configure(config)

			err := (&S3{config: config}).Setup(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestS3GetStreamNames(t *testing.T) {
	testCases := []struct {
		name        string
		format      FileFormat
		compression CompressionType
		filePattern string
		// objects are the keys in the test's folder.
		objects []string
		want    []string
	}{
		{
			name:    "groups files into a stream per first folder, and a file at the top into its own",
			format:  FormatCSV,
			objects: []string{"users/a.csv", "users/2024/b.csv", "orders/c.csv", "top.csv"},
			want:    []string{"users", "orders", "top.csv"},
		},
		{
			name:    "skips files of another format and folders",
			format:  FormatJSON,
			objects: []string{"users/a.json", "events/b.jsonl", "users/c.csv", "notes/readme.txt", "empty/"},
			want:    []string{"users", "events"},
		},
		{
			name:        "keeps only the files that match the file pattern",
			format:      FormatCSV,
			filePattern: `/users/`,
			objects:     []string{"users/a.csv", "orders/b.csv"},
			want:        []string{"users"},
		},
		{
			name:        "reads gzip files when the files are gzip compressed",
			format:      FormatCSV,
			compression: CompressionGzip,
			objects:     []string{"users/a.csv.gz", "orders/b.csv"},
			want:        []string{"users", "orders"},
		},
		{
			name:    "an empty folder has no streams",
			format:  FormatCSV,
			objects: nil,
			want:    []string{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			objects := map[string][]byte{}
			for _, key := range tc.objects {
				objects[key] = nil
			}
			config, _ := sourceFolder(t, tc.format, objects)
			config.Compression = tc.compression
			config.FilePattern = tc.filePattern
			s := &S3{config: config}
			require.NoError(t, s.Setup(t.Context()))

			got, err := s.GetStreamNames(t.Context())
			require.NoError(t, err)
			want := make([]types.StreamID, 0, len(tc.want))
			for _, name := range tc.want {
				want = append(want, types.StreamID{Namespace: "s3", Name: name})
			}
			require.ElementsMatch(t, want, got)
		})
	}
}

func TestS3ProduceSchema(t *testing.T) {
	alice := parquetObject(t, parquetUser{ID: 1, Name: "alice", Score: 1.5, Created: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)})
	parquetColumns := map[string][]types.DataType{
		"id":              {types.Int32},
		"name":            {types.String},
		"score":           {types.Float32},
		"created":         {types.TimestampMilli},
		lastModifiedField: {types.String},
	}
	testCases := []struct {
		name   string
		format FileFormat
		// configure sets the format's options before Setup.
		configure func(config *Config)
		objects   map[string][]byte
		stream    string
		// wantColumns holds each column's types, Null among them when the column is nullable.
		wantColumns map[string][]types.DataType
		wantErr     string
	}{
		{
			name:    "infers a CSV stream's columns, every one nullable",
			format:  FormatCSV,
			objects: map[string][]byte{"users/a.csv": []byte("id,name,active\n1,alice,true\n2,bob,false\n")},
			stream:  "users",
			wantColumns: map[string][]types.DataType{
				"id":              {types.Float64, types.Null},
				"name":            {types.String, types.Null},
				"active":          {types.Bool, types.Null},
				lastModifiedField: {types.String},
			},
		},
		{
			name:    "infers a JSON lines stream's columns",
			format:  FormatJSON,
			objects: map[string][]byte{"users/a.jsonl": []byte(`{"id":1,"name":"alice","tags":["a"]}` + "\n" + `{"id":2,"name":null}` + "\n")},
			stream:  "users",
			wantColumns: map[string][]types.DataType{
				"id":              {types.Float64},
				"name":            {types.String, types.Null},
				"tags":            {types.Array},
				lastModifiedField: {types.String},
			},
		},
		{
			name:    "a stream without files fails",
			format:  FormatCSV,
			objects: map[string][]byte{"users/a.csv": []byte("id\n1\n")},
			stream:  "orders",
			wantErr: "no files found for stream: orders",
		},
		{
			name:    "a file that does not parse fails",
			format:  FormatJSON,
			objects: map[string][]byte{"users/a.json": []byte("{not json")},
			stream:  "users",
			wantErr: "failed to infer schema",
		},
		{
			name:        "infers a Parquet stream's columns from the file's schema through ranged reads",
			format:      FormatParquet,
			objects:     map[string][]byte{"users/a.parquet": alice},
			stream:      "users",
			wantColumns: parquetColumns,
		},
		{
			name:   "infers a Parquet stream's columns from the file read whole when streaming is off",
			format: FormatParquet,
			configure: func(config *Config) {
				config.Parquet = &parser.ParquetConfig{StreamingEnabled: false}
			},
			objects:     map[string][]byte{"users/a.parquet": alice},
			stream:      "users",
			wantColumns: parquetColumns,
		},
		{
			name:   "infers an XML stream's columns from its row elements, attributes prefixed",
			format: FormatXML,
			configure: func(config *Config) {
				config.XML = &parser.XMLConfig{RowIdentifier: "user"}
			},
			objects: map[string][]byte{"users/a.xml": []byte(`<users><user id="1"><name>alice</name></user><user id="2"><name>bob</name></user></users>`)},
			stream:  "users",
			wantColumns: map[string][]types.DataType{
				"_id":             {types.String},
				"name":            {types.String},
				lastModifiedField: {types.String},
			},
		},
		{
			name:   "a gzip file that is not gzip fails",
			format: FormatCSV,
			configure: func(config *Config) {
				config.Compression = CompressionGzip
			},
			objects: map[string][]byte{"users/a.csv.gz": []byte("id\n1\n")},
			stream:  "users",
			wantErr: "failed to get file reader",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config, _ := sourceFolder(t, tc.format, tc.objects)
			if tc.configure != nil {
				tc.configure(config)
			}
			s := &S3{config: config}
			require.NoError(t, s.Setup(t.Context()))
			_, err := s.GetStreamNames(t.Context())
			require.NoError(t, err)

			stream, err := s.ProduceSchema(t.Context(), types.StreamID{Namespace: "s3", Name: tc.stream})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, slices.Collect(maps.Keys(tc.wantColumns)), stream.Schema.ColumnNames())
			for column, want := range tc.wantColumns {
				_, property := stream.Schema.GetProperty(column)
				require.ElementsMatch(t, want, property.Type.Array(), "column %s", column)
			}
			require.Equal(t, []string{lastModifiedField}, stream.AvailableCursorFields.Array())
			require.ElementsMatch(t, []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL}, stream.SupportedSyncModes.Array())
		})
	}
}
