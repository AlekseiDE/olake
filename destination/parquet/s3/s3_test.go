package s3

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3manager"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination/destinationtest"
)

// newStore opens a store on a MinIO bucket of the test's own.
func newStore(t *testing.T) (*Store, *destinationtest.Bucket) {
	t.Helper()
	bucket := destinationtest.NewS3Bucket(t)
	store, err := New(Config{Bucket: bucket.Name, Region: "us-east-1", AccessKey: bucket.User, SecretKey: bucket.Key, S3Endpoint: bucket.Endpoint})
	require.NoError(t, err)
	return store, bucket
}

func TestS3ObjectKey(t *testing.T) {
	tests := []struct {
		name     string
		prefix   string
		relative string
		want     string
	}{
		{
			name:     "no prefix",
			relative: "namespace/table/data.parquet",
			want:     "namespace/table/data.parquet",
		},
		{
			name:     "joins s3 path",
			prefix:   "root",
			relative: "namespace/table/data.parquet",
			want:     "root/namespace/table/data.parquet",
		},
		{
			name:     "nested s3 path",
			prefix:   "allowed/path",
			relative: "namespace/table/_olake_2pc/finish.json",
			want:     "allowed/path/namespace/table/_olake_2pc/finish.json",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &Store{prefix: tt.prefix}
			require.Equal(t, tt.want, store.ObjectKey(tt.relative))
		})
	}
}

func TestS3IsNotFound(t *testing.T) {
	store := &Store{}
	require.False(t, store.IsNotFound(nil))
	require.False(t, store.IsNotFound(errors.New("other")))
	require.True(t, store.IsNotFound(awserr.New(awss3.ErrCodeNoSuchKey, "missing", nil)))
	require.True(t, store.IsNotFound(awserr.New("NotFound", "missing", nil)))
	require.False(t, store.IsNotFound(awserr.New("AccessDenied", "denied", nil)))
}

func TestNewS3Store(t *testing.T) {
	t.Run("trims s3 path", func(t *testing.T) {
		store, err := New(Config{Bucket: "bucket", Region: "us-east-1", Prefix: "/root/"})
		require.NoError(t, err)
		require.Equal(t, "s3", store.Kind)
		require.Equal(t, "bucket", store.bucket)
		require.Equal(t, "root", store.prefix)
		require.Equal(t, "root/namespace/table", store.ObjectKey("namespace/table"))
		require.False(t, store.gcs)
	})

	t.Run("custom endpoint uses path style", func(t *testing.T) {
		store, err := New(Config{
			Bucket:     "bucket",
			Region:     "us-east-1",
			S3Endpoint: "https://storage.googleapis.com",
		})
		require.NoError(t, err)
		client, ok := store.client.(*awss3.S3)
		require.True(t, ok)
		require.Equal(t, "https://storage.googleapis.com", aws.StringValue(client.Config.Endpoint))
		require.True(t, aws.BoolValue(client.Config.S3ForcePathStyle))
		require.True(t, store.gcs)
	})
}

func TestStorePut(t *testing.T) {
	testCases := []struct {
		name string
		// stored is what the key held before.
		stored  string
		refused bool
		wantErr string
	}{
		{
			name: "stores an object",
		},
		{
			name:   "replaces an object",
			stored: "old",
		},
		{
			name:    "a bucket that refuses the object fails",
			refused: true,
			wantErr: "403",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			if tc.stored != "" {
				bucket.Put("table/metadata.json", []byte(tc.stored))
			}
			if tc.refused {
				bucket.FailNext(http.MethodPut, "table/metadata.json")
			}

			err := store.Put(t.Context(), "table/metadata.json", []byte("new"))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "new", string(bucket.Get("table/metadata.json")))
		})
	}
}

func TestStoreUploadFile(t *testing.T) {
	testCases := []struct {
		name    string
		size    int64
		refused bool
		wantErr string
	}{
		{
			name: "stores a file",
			size: 10,
		},
		{
			name: "stores a file that takes more than one part",
			size: 2*s3manager.DefaultUploadPartSize + 10,
		},
		{
			name:    "a bucket that refuses the file fails",
			size:    10,
			refused: true,
			wantErr: "403",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			data := make([]byte, tc.size)
			for index := range data {
				data[index] = byte(index % 251)
			}
			path := filepath.Join(t.TempDir(), "data.parquet")
			require.NoError(t, os.WriteFile(path, data, 0o600))
			file, err := os.Open(path)
			require.NoError(t, err)
			defer file.Close()
			if tc.refused {
				bucket.FailNext(http.MethodPut, "table/data.parquet")
			}

			err = store.UploadFile(t.Context(), "table/data.parquet", file)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.True(t, string(data) == string(bucket.Get("table/data.parquet")), "the object is not the file")
		})
	}
}

func TestStoreGet(t *testing.T) {
	testCases := []struct {
		name string
		key  string
		// otherBucket reads from a bucket that does not exist.
		otherBucket bool
		want        string
		wantErr     string
		// wantNotFound is whether the store takes the error for a missing object.
		wantNotFound bool
	}{
		{
			name: "reads an object",
			key:  "table/metadata.json",
			want: "checkpoint",
		},
		{
			name:         "a missing object is not found",
			key:          "table/finish.json",
			wantErr:      awss3.ErrCodeNoSuchKey,
			wantNotFound: true,
		},
		{
			name:        "a missing bucket is no missing object",
			key:         "table/metadata.json",
			otherBucket: true,
			wantErr:     awss3.ErrCodeNoSuchBucket,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			bucket.Put("table/metadata.json", []byte("checkpoint"))
			if tc.otherBucket {
				store.bucket += "-other"
			}

			got, err := store.Get(t.Context(), tc.key)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Equal(t, tc.wantNotFound, store.IsNotFound(err))
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}

func TestStoreList(t *testing.T) {
	many := make([]string, 1001)
	for index := range many {
		many[index] = fmt.Sprintf("table/%04d.parquet", index)
	}
	testCases := []struct {
		name    string
		stored  []string
		refused bool
		want    []string
		wantErr string
	}{
		{
			name:   "lists the objects under the prefix, not its sibling's",
			stored: []string{"table/a.parquet", "table/day=1/b.parquet", "table_backup/c.parquet"},
			want:   []string{"table/a.parquet", "table/day=1/b.parquet"},
		},
		{
			name:   "lists more objects than one answer holds",
			stored: many,
			want:   many,
		},
		{
			name: "lists nothing under an unused prefix",
		},
		{
			name:    "a bucket that refuses to list fails",
			refused: true,
			wantErr: "403",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			for _, key := range tc.stored {
				bucket.Put(key, nil)
			}
			if tc.refused {
				bucket.FailNext(http.MethodGet, "")
			}

			got, err := store.List(t.Context(), "table/")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestStoreCopy(t *testing.T) {
	testCases := []struct {
		name    string
		source  string
		missing bool
		wantErr string
	}{
		{
			name:   "copies an object",
			source: "table/_olake_2pc/data.parquet",
		},
		{
			name:   "copies an object whose partition value has characters a URL escapes",
			source: "table/_olake_2pc/city=São Paulo & 50%20+#?/data.parquet",
		},
		{
			name:    "a missing object fails",
			source:  "table/_olake_2pc/data.parquet",
			missing: true,
			wantErr: awss3.ErrCodeNoSuchKey,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			if !tc.missing {
				bucket.Put(tc.source, []byte("rows"))
			}

			err := store.Copy(t.Context(), tc.source, "table/data.parquet")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "rows", string(bucket.Get("table/data.parquet")))
			require.Equal(t, "rows", string(bucket.Get(tc.source)))
		})
	}
}

func TestStoreDelete(t *testing.T) {
	testCases := []struct {
		name    string
		key     string
		refused bool
		want    []string
		wantErr string
	}{
		{
			name: "deletes one object",
			key:  "table/a.parquet",
			want: []string{"table/b.parquet"},
		},
		{
			name: "an object that is already gone is no error",
			key:  "table/c.parquet",
			want: []string{"table/a.parquet", "table/b.parquet"},
		},
		{
			name:    "a bucket that refuses the delete fails",
			key:     "table/a.parquet",
			refused: true,
			wantErr: "403",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			bucket.Put("table/a.parquet", nil)
			bucket.Put("table/b.parquet", nil)
			if tc.refused {
				bucket.FailNext(http.MethodDelete, tc.key)
			}

			err := store.Delete(t.Context(), tc.key)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, bucket.Keys(""))
		})
	}
}

func TestStoreDeletePrefix(t *testing.T) {
	const batch, dataKey, stagedKey = http.MethodPost + " ", "table/data.parquet", "table/_olake_2pc/staged.parquet"
	testCases := []struct {
		name string
		// gcs is a store on Google Cloud Storage, which has no batch deletes.
		gcs bool
		// more is how many objects the table has besides the two.
		more int
		// refused are the requests the bucket refuses, as method and key.
		refused [][2]string
		// wantBatch is whether the store asks for a batch delete.
		wantBatch bool
		wantErr   string
	}{
		{
			name:      "deletes a table's objects in one batch",
			wantBatch: true,
		},
		{
			name:      "deletes them one by one when the bucket refuses the batch",
			refused:   [][2]string{{http.MethodPost, ""}},
			wantBatch: true,
		},
		{
			name: "deletes them one by one on Google Cloud Storage",
			gcs:  true,
		},
		{
			name: "deletes more objects one by one than one listing holds",
			gcs:  true,
			more: 1000,
		},
		{
			name:    "an object the bucket refuses to delete fails",
			gcs:     true,
			refused: [][2]string{{http.MethodDelete, stagedKey}},
			wantErr: "403",
		},
		{
			name:    "a bucket that refuses to list fails",
			gcs:     true,
			refused: [][2]string{{http.MethodGet, ""}},
			wantErr: "failed to list objects for prefix table/",
		},
		{
			name:    "a bucket that refuses the batch and the single deletes fails",
			refused: [][2]string{{http.MethodPost, ""}, {http.MethodDelete, dataKey}},
			wantErr: "fallback individual delete also failed",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			store.gcs = tc.gcs
			for _, key := range []string{dataKey, stagedKey, "table_backup/data.parquet"} {
				bucket.Put(key, nil)
			}
			for index := range tc.more {
				bucket.Put(fmt.Sprintf("table/%04d.parquet", index), nil)
			}
			for _, request := range tc.refused {
				bucket.FailNext(request[0], request[1])
			}

			err := store.DeletePrefix(t.Context(), "table/")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{"table_backup/data.parquet"}, bucket.Keys(""))
			if tc.wantBatch {
				require.Contains(t, bucket.Requests(), batch)
			} else {
				require.NotContains(t, bucket.Requests(), batch)
			}
		})
	}
}

func TestStoreIsRateLimitError(t *testing.T) {
	refused := func(status int) error {
		return awserr.NewRequestFailure(awserr.New("Refused", "refused", nil), status, "request-id")
	}
	testCases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "no error",
		},
		{
			name: "AWS throttles with 503",
			err:  refused(http.StatusServiceUnavailable),
			want: true,
		},
		{
			name: "Google throttles with 429",
			err:  fmt.Errorf("failed to delete: %w", refused(http.StatusTooManyRequests)),
			want: true,
		},
		{
			name: "a denied request",
			err:  refused(http.StatusForbidden),
		},
		{
			name: "an error without a response",
			err:  errors.New("connection reset"),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Store{}).IsRateLimitError(tc.err))
		})
	}
}
