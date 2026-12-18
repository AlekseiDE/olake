package objstorage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/pkg/objstorage/s3client"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// isolateAWSEnv clears AWS environment configuration so factory tests are
// deterministic regardless of the host's AWS setup. Client construction does
// no network I/O (IMDS is disabled explicitly).
func isolateAWSEnv(t *testing.T) {
	t.Helper()
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_ENDPOINT_URL", "")
	t.Setenv("AWS_ENDPOINT_URL_S3", "")
	t.Setenv("AWS_CONFIG_FILE", "/nonexistent-aws-config")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent-aws-credentials")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

func TestWrapNotFound(t *testing.T) {
	// Typed S3 API error codes map to ErrNotFound, original text preserved
	typed := fmt.Errorf("operation error S3: GetObject, %w",
		&smithy.GenericAPIError{Code: "NoSuchKey", Message: "The specified key does not exist."})
	err := wrapNotFound(typed)
	require.ErrorIs(t, err, ErrNotFound)
	require.ErrorContains(t, err, "The specified key does not exist.")

	headStyle := &smithy.GenericAPIError{Code: "NotFound", Message: "Not Found"}
	require.ErrorIs(t, wrapNotFound(headStyle), ErrNotFound)

	// Untyped errors mentioning the S3 codes still classify (S3-compatible fallback)
	require.ErrorIs(t, wrapNotFound(errors.New("api error NoSuchKey: no such object")), ErrNotFound)

	// Everything else passes through unchanged
	denied := &smithy.GenericAPIError{Code: "AccessDenied", Message: "Access Denied"}
	require.NotErrorIs(t, wrapNotFound(denied), ErrNotFound)
	plain := errors.New("connection reset")
	require.Equal(t, plain, wrapNotFound(plain))
}

func TestNewS3StoreEndpointMode(t *testing.T) {
	isolateAWSEnv(t)

	store, err := NewS3Store(context.Background(), S3Config{
		Bucket:          "test-bucket",
		Endpoint:        "http://localhost:9000",
		AccessKeyID:     "admin",
		SecretAccessKey: "password",
	})
	require.NoError(t, err)

	impl, ok := store.(*s3Store)
	require.True(t, ok)
	require.Equal(t, "test-bucket", impl.bucket)

	opts := impl.client.Options()
	require.True(t, opts.UsePathStyle, "endpoint mode must force path-style addressing")
	require.Equal(t, "http://localhost:9000", aws.ToString(opts.BaseEndpoint))
	require.Equal(t, aws.RequestChecksumCalculationWhenRequired, opts.RequestChecksumCalculation)
	require.Equal(t, aws.ResponseChecksumValidationWhenRequired, opts.ResponseChecksumValidation)
	// With no region configured anywhere, endpoint mode falls back to us-east-1 for signing
	require.Equal(t, "us-east-1", opts.Region)
}

func TestNewS3StoreEndpointModeKeepsExplicitRegion(t *testing.T) {
	isolateAWSEnv(t)

	store, err := NewS3Store(context.Background(), S3Config{
		Bucket:          "test-bucket",
		Region:          "eu-west-1",
		Endpoint:        "http://localhost:9000",
		AccessKeyID:     "admin",
		SecretAccessKey: "password",
	})
	require.NoError(t, err)

	opts := store.(*s3Store).client.Options()
	require.Equal(t, "eu-west-1", opts.Region)
}

func TestNewS3StoreAWSMode(t *testing.T) {
	isolateAWSEnv(t)

	store, err := NewS3Store(context.Background(), S3Config{
		Bucket:          "test-bucket",
		Region:          "ap-south-1",
		AccessKeyID:     "ak",
		SecretAccessKey: "sk",
	})
	require.NoError(t, err)

	opts := store.(*s3Store).client.Options()
	require.Equal(t, "ap-south-1", opts.Region)
	require.False(t, opts.UsePathStyle, "AWS mode must keep virtual-hosted addressing")
	require.Nil(t, opts.BaseEndpoint)
	// AWS-path behavior stays byte-identical: no checksum overrides
	require.NotEqual(t, aws.RequestChecksumCalculationWhenRequired, opts.RequestChecksumCalculation)
	require.NotEqual(t, aws.ResponseChecksumValidationWhenRequired, opts.ResponseChecksumValidation)
}

// minioFolder puts objects in the test's own folder of the MinIO bucket, which the handler removes. It returns the
// store's config, the folder's prefix and each object's entity tag as S3 answered the upload, quotes stripped.
func minioFolder(t *testing.T, objects map[string]string) (S3Config, string, map[string]string) {
	t.Helper()
	dest := testhandler.New(t).Destination(destinationtest.ParquetMinIO)
	writer := dest.Config.WriterConfig.(map[string]any)
	config := S3Config{
		Bucket:          writer["s3_bucket"].(string),
		Region:          writer["s3_region"].(string),
		AccessKeyID:     writer["s3_access_key"].(string),
		SecretAccessKey: writer["s3_secret_key"].(string),
		Endpoint:        writer["s3_endpoint"].(string),
	}
	prefix := writer["s3_path"].(string) + "/" + dest.Database + "/"
	client, err := s3client.NewS3Client(t.Context(), s3client.Config{
		Region:          config.Region,
		AccessKeyID:     config.AccessKeyID,
		SecretAccessKey: config.SecretAccessKey,
		Endpoint:        config.Endpoint,
	})
	require.NoError(t, err)
	etags := map[string]string{}
	for key, body := range objects {
		put, err := client.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(config.Bucket),
			Key:    aws.String(prefix + key),
			Body:   strings.NewReader(body),
		})
		require.NoError(t, err)
		etags[key] = strings.Trim(aws.ToString(put.ETag), `"`)
	}
	return config, prefix, etags
}

// minioStore is a store over the test's own folder of the MinIO bucket holding objects, and the folder's prefix.
func minioStore(t *testing.T, objects map[string]string, configure func(config *S3Config)) (Store, string, map[string]string) {
	t.Helper()
	config, prefix, etags := minioFolder(t, objects)
	if configure != nil {
		configure(&config)
	}
	store, err := NewS3Store(t.Context(), config)
	require.NoError(t, err)
	return store, prefix, etags
}

// missingBucket points a store at a bucket nobody created.
func missingBucket(config *S3Config) {
	config.Bucket = "olake-objstorage-no-such-bucket"
}

func TestS3StoreCheck(t *testing.T) {
	testCases := []struct {
		name      string
		configure func(config *S3Config)
		wantErr   string
	}{
		{
			name: "reaches a bucket the keys can read",
		},
		{
			name:      "a bucket that does not exist fails",
			configure: missingBucket,
			wantErr:   "NotFound",
		},
		{
			name: "a wrong secret fails",
			configure: func(config *S3Config) {
				config.SecretAccessKey = "wrong"
			},
			wantErr: "Forbidden",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			store, _, _ := minioStore(t, nil, tc.configure)

			err := store.Check(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestS3StoreList(t *testing.T) {
	objects := map[string]string{
		"a.csv":     "id\n1\n",
		"dir/b.csv": "id\n2\n3\n",
	}
	errStop := errors.New("stop listing")
	testCases := []struct {
		name string
		// prefix is listed below the test's folder.
		prefix    string
		configure func(config *S3Config)
		// fnErr is what the callback returns for every object.
		fnErr    error
		canceled bool
		// want are the objects listed, keys below the test's folder; entity tags come from the upload.
		want    []ObjectInfo
		wantErr string
	}{
		{
			name: "lists every object below the prefix with its size and entity tag",
			want: []ObjectInfo{
				{
					Key:  "a.csv",
					Size: 5,
				},
				{
					Key:  "dir/b.csv",
					Size: 7,
				},
			},
		},
		{
			name:   "lists only the objects below a narrower prefix",
			prefix: "dir/",
			want: []ObjectInfo{
				{
					Key:  "dir/b.csv",
					Size: 7,
				},
			},
		},
		{
			name:    "stops at the first error the callback returns",
			fnErr:   errStop,
			wantErr: "stop listing",
		},
		{
			name:     "a canceled listing fails",
			canceled: true,
			wantErr:  "context canceled",
		},
		{
			name:      "a bucket that does not exist fails",
			configure: missingBucket,
			wantErr:   "NoSuchBucket",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			store, folder, etags := minioStore(t, objects, tc.configure)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var got []ObjectInfo
			err := store.List(ctx, folder+tc.prefix, func(info ObjectInfo) error {
				require.False(t, info.LastModified.IsZero())
				info.Key, info.LastModified = strings.TrimPrefix(info.Key, folder), time.Time{}
				got = append(got, info)
				return tc.fnErr
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			want := slices.Clone(tc.want)
			for idx := range want {
				want[idx].ETag = etags[want[idx].Key]
			}
			require.Equal(t, want, got)
		})
	}
}

func TestS3StoreOpen(t *testing.T) {
	testCases := []struct {
		name    string
		key     string
		want    string
		wantErr error
	}{
		{
			name: "reads the object's body",
			key:  "a.csv",
			want: "id\n1\n",
		},
		{
			name:    "a missing object is not found",
			key:     "missing.csv",
			wantErr: ErrNotFound,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			store, folder, _ := minioStore(t, map[string]string{"a.csv": "id\n1\n"}, nil)

			body, err := store.Open(t.Context(), folder+tc.key)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			defer body.Close()
			got, err := io.ReadAll(body)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}

func TestS3StoreOpenRange(t *testing.T) {
	testCases := []struct {
		name    string
		key     string
		offset  int64
		length  int64
		want    string
		wantErr string
	}{
		{
			name:   "reads the bytes of a range",
			key:    "digits.txt",
			offset: 3,
			length: 4,
			want:   "3456",
		},
		{
			name:   "a range past the end ends at the object's end",
			key:    "digits.txt",
			offset: 7,
			length: 10,
			want:   "789",
		},
		{
			name:    "a negative offset fails",
			key:     "digits.txt",
			offset:  -1,
			length:  2,
			wantErr: "invalid range",
		},
		{
			name:    "an empty range fails",
			key:     "digits.txt",
			length:  0,
			wantErr: "invalid range",
		},
		{
			name:    "a missing object is not found",
			key:     "missing.txt",
			length:  2,
			wantErr: ErrNotFound.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			store, folder, _ := minioStore(t, map[string]string{"digits.txt": "0123456789"}, nil)

			body, err := store.(RangeOpener).OpenRange(t.Context(), folder+tc.key, tc.offset, tc.length)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			defer body.Close()
			got, err := io.ReadAll(body)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}
