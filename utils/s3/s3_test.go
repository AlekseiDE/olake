// The tests sit outside package s3: the MinIO handler they read and write through imports it.
package s3_test

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/pkg/objstorage/s3client"
	"github.com/datazip-inc/olake/utils/s3"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// TestGetObject runs first in this binary: nothing can unset the shared client once Init builds it.
func TestGetObject(t *testing.T) {
	testCases := []struct {
		name string
		// initialized is whether Init built the shared client before the read.
		initialized bool
		// objects are in the test's folder before the read, by key below it.
		objects map[string]string
		// priorJob is the job folder an earlier read recorded, below the test's folder; empty for none.
		priorJob string
		// key is the key read, below the test's folder.
		key      string
		wantBody string
		// wantJob is the job folder recorded once the read returns, below the test's folder.
		wantJob string
		wantErr string
	}{
		{
			name:        "before Init there is no client to read with",
			initialized: false,
			key:         "job/state.json",
			wantJob:     "job",
			wantErr:     "s3 storage not initialized",
		},
		{
			name:        "the first read records the job's bucket and folder",
			initialized: true,
			objects:     map[string]string{"job/state.json": `{"cursor":1}`},
			key:         "job/state.json",
			wantBody:    `{"cursor":1}`,
			wantJob:     "job",
		},
		{
			name:        "a later read keeps the job folder the first one recorded",
			initialized: true,
			objects:     map[string]string{"other/config.json": `{}`},
			priorJob:    "job",
			key:         "other/config.json",
			wantBody:    `{}`,
			wantJob:     "job",
		},
		{
			name:        "a key that does not exist fails",
			initialized: true,
			key:         "job/missing.json",
			wantJob:     "job",
			wantErr:     "NoSuchKey",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			storage := newJobStorage(t)
			for key, body := range tc.objects {
				storage.put(t, key, body)
			}
			if tc.initialized {
				require.NoError(t, s3.Init(t.Context()))
			}
			if tc.priorJob != "" {
				s3.JobBucket, s3.JobPrefix = storage.bucket, storage.prefix+"/"+tc.priorJob
			}
			object, err := s3.GetObject(t.Context(), storage.bucket, storage.prefix+"/"+tc.key)
			require.Equal(t, storage.bucket, s3.JobBucket)
			require.Equal(t, storage.prefix+"/"+tc.wantJob, s3.JobPrefix)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			defer object.Body.Close()
			body, err := io.ReadAll(object.Body)
			require.NoError(t, err)
			require.Equal(t, tc.wantBody, string(body))
		})
	}
}

func TestUploadFileToS3(t *testing.T) {
	testCases := []struct {
		name string
		// content is the local file's content.
		content string
		// missingFile uploads a path where no file exists.
		missingFile bool
		// absentBucket uploads to a bucket that does not exist.
		absentBucket bool
		// key is the key written, below the test's folder.
		key     string
		wantErr string
	}{
		{
			name:    "a local file lands at the key",
			content: `{"synced":2}`,
			key:     "job/stats.json",
		},
		{
			name:        "a local file that does not exist fails",
			missingFile: true,
			key:         "job/stats.json",
			wantErr:     "failed to open local file",
		},
		{
			name:         "a bucket that does not exist fails",
			content:      `{"synced":2}`,
			absentBucket: true,
			key:          "job/stats.json",
			wantErr:      "failed to upload",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			storage := newJobStorage(t)
			require.NoError(t, s3.Init(t.Context()))
			local := filepath.Join(t.TempDir(), "stats.json")
			if !tc.missingFile {
				require.NoError(t, os.WriteFile(local, []byte(tc.content), 0o600))
			}
			bucket := storage.bucket
			if tc.absentBucket {
				bucket = strings.ReplaceAll(storage.id, "_", "-")
			}
			err := s3.UploadFileToS3(t.Context(), local, bucket, storage.prefix+"/"+tc.key)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.content, storage.read(t, tc.key))
		})
	}
}

func TestInit(t *testing.T) {
	testCases := []struct {
		name        string
		storageMode string
		// awsProfile names a profile the AWS config files lack.
		awsProfile string
		wantErr    string
	}{
		{
			name:        "outside S3 storage mode Init loads no AWS config",
			storageMode: "",
			awsProfile:  "olake-absent-profile",
		},
		{
			name:        "an AWS profile the config files lack fails in S3 storage mode",
			storageMode: constants.StorageModeS3,
			awsProfile:  "olake-absent-profile",
			wantErr:     "failed to load AWS config",
		},
		{
			name:        "S3 storage mode builds the client the environment describes",
			storageMode: constants.StorageModeS3,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			storage := newJobStorage(t)
			t.Setenv(constants.EnvStorageMode, tc.storageMode)
			if tc.awsProfile != "" {
				absent := filepath.Join(t.TempDir(), "absent")
				t.Setenv("AWS_CONFIG_FILE", absent)
				t.Setenv("AWS_SHARED_CREDENTIALS_FILE", absent)
				t.Setenv("AWS_PROFILE", tc.awsProfile)
			}
			err := s3.Init(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.storageMode != constants.StorageModeS3 {
				return
			}
			storage.put(t, "job/state.json", `{}`)
			object, err := s3.GetObject(t.Context(), storage.bucket, storage.prefix+"/job/state.json")
			require.NoError(t, err, "the client must reach MinIO with the environment's endpoint and keys")
			require.NoError(t, object.Body.Close())
		})
	}
}

func TestIsS3Job(t *testing.T) {
	testCases := []struct {
		name        string
		storageMode string
		want        bool
	}{
		{
			name:        "s3 storage mode is an S3 job",
			storageMode: constants.StorageModeS3,
			want:        true,
		},
		{
			name:        "another storage mode is not",
			storageMode: "nfs",
			want:        false,
		},
		{
			name:        "no storage mode is not",
			storageMode: "",
			want:        false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(constants.EnvStorageMode, tc.storageMode)
			require.Equal(t, tc.want, s3.IsS3Job())
		})
	}
}

// jobStorage is a MinIO folder of the test's own, removed when the test ends, that the job's S3 storage
// reaches through the environment Init reads. The job starts having read no folder.
type jobStorage struct {
	client *awss3.Client
	bucket string
	// prefix is the folder's key prefix, without a trailing slash.
	prefix string
	// id is the test's id, which names the folder.
	id string
}

func newJobStorage(t *testing.T) *jobStorage {
	t.Helper()
	dest := testhandler.New(t).Destination(destinationtest.ParquetMinIO)
	config := dest.Config.WriterConfig.(map[string]any)
	t.Setenv(constants.EnvStorageMode, constants.StorageModeS3)
	t.Setenv(constants.EnvS3Region, config["s3_region"].(string))
	t.Setenv(constants.EnvS3AccessKeyID, config["s3_access_key"].(string))
	t.Setenv(constants.EnvS3SecretAccessKey, config["s3_secret_key"].(string))
	t.Setenv(constants.EnvS3Endpoint, config["s3_endpoint"].(string))
	s3.JobBucket, s3.JobPrefix = "", ""
	t.Cleanup(func() { s3.JobBucket, s3.JobPrefix = "", "" })
	client, err := s3client.NewS3Client(t.Context(), s3client.Config{
		Region:          config["s3_region"].(string),
		AccessKeyID:     config["s3_access_key"].(string),
		SecretAccessKey: config["s3_secret_key"].(string),
		Endpoint:        config["s3_endpoint"].(string),
	})
	require.NoError(t, err)
	// The handler removes the Parquet folder of the test's database.
	return &jobStorage{
		client: client,
		bucket: config["s3_bucket"].(string),
		prefix: config["s3_path"].(string) + "/" + dest.Database,
		id:     dest.Database,
	}
}

// put writes an object into the folder, by key below it.
func (j *jobStorage) put(t *testing.T, key, body string) {
	t.Helper()
	_, err := j.client.PutObject(t.Context(), &awss3.PutObjectInput{
		Bucket: aws.String(j.bucket),
		Key:    aws.String(j.prefix + "/" + key),
		Body:   strings.NewReader(body),
	})
	require.NoError(t, err)
}

// read returns the body of an object in the folder, by key below it.
func (j *jobStorage) read(t *testing.T, key string) string {
	t.Helper()
	object, err := j.client.GetObject(t.Context(), &awss3.GetObjectInput{
		Bucket: aws.String(j.bucket),
		Key:    aws.String(j.prefix + "/" + key),
	})
	require.NoError(t, err)
	defer object.Body.Close()
	body, err := io.ReadAll(object.Body)
	require.NoError(t, err)
	return string(body)
}
