// The tests sit outside package utils: the MinIO handler they read and write through imports it.
package utils_test

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/pkg/objstorage/s3client"
	"github.com/datazip-inc/olake/utils"
	s3util "github.com/datazip-inc/olake/utils/s3"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// s3JobFolder is a folder of its own in the MinIO bucket for one test, with a client of the bucket.
type s3JobFolder struct {
	client *s3.Client
	bucket string
	// prefix is the folder's key prefix, without a trailing slash.
	prefix string
	// id is the test's id, which names the folder.
	id string
}

// uri is the folder's s3:// address.
func (f *s3JobFolder) uri() string {
	return "s3://" + f.bucket + "/" + f.prefix
}

// newS3JobFolder gives the test its own folder in the MinIO bucket, removed when the test ends, and points the
// job's S3 storage at MinIO. The job starts having read no folder.
func newS3JobFolder(t *testing.T) *s3JobFolder {
	t.Helper()
	dest := testhandler.New(t).Destination(destinationtest.ParquetMinIO)
	config := dest.Config.WriterConfig.(map[string]any)
	t.Setenv(constants.EnvStorageMode, constants.StorageModeS3)
	t.Setenv(constants.EnvS3Region, config["s3_region"].(string))
	t.Setenv(constants.EnvS3AccessKeyID, config["s3_access_key"].(string))
	t.Setenv(constants.EnvS3SecretAccessKey, config["s3_secret_key"].(string))
	t.Setenv(constants.EnvS3Endpoint, config["s3_endpoint"].(string))
	s3util.JobBucket, s3util.JobPrefix = "", ""
	t.Cleanup(func() { s3util.JobBucket, s3util.JobPrefix = "", "" })
	client, err := s3client.NewS3Client(t.Context(), s3client.Config{
		Region:          config["s3_region"].(string),
		AccessKeyID:     config["s3_access_key"].(string),
		SecretAccessKey: config["s3_secret_key"].(string),
		Endpoint:        config["s3_endpoint"].(string),
	})
	require.NoError(t, err)
	// The handler removes the Parquet folder of the test's database.
	return &s3JobFolder{
		client: client,
		bucket: config["s3_bucket"].(string),
		prefix: config["s3_path"].(string) + "/" + dest.Database,
		id:     dest.Database,
	}
}

// put writes objects into the folder, by key below it.
func (f *s3JobFolder) put(t *testing.T, objects map[string]string) {
	t.Helper()
	for key, body := range objects {
		_, err := f.client.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(f.bucket),
			Key:    aws.String(f.prefix + "/" + key),
			Body:   strings.NewReader(body),
		})
		require.NoError(t, err)
	}
}

// objects reads every object in the folder, by key below it.
func (f *s3JobFolder) objects(t *testing.T) map[string]string {
	t.Helper()
	objects := map[string]string{}
	pages := s3.NewListObjectsV2Paginator(f.client, &s3.ListObjectsV2Input{Bucket: aws.String(f.bucket), Prefix: aws.String(f.prefix + "/")})
	for pages.HasMorePages() {
		page, err := pages.NextPage(t.Context())
		require.NoError(t, err)
		for _, object := range page.Contents {
			got, err := f.client.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String(f.bucket), Key: object.Key})
			require.NoError(t, err)
			body, err := io.ReadAll(got.Body)
			require.NoError(t, got.Body.Close())
			require.NoError(t, err)
			objects[strings.TrimPrefix(aws.ToString(object.Key), f.prefix+"/")] = string(body)
		}
	}
	return objects
}

// jobFolder is the s3:// folder a later upload writes the job's artifacts to, empty when there is none.
func jobFolder() string {
	if s3util.JobBucket == "" {
		return ""
	}
	return "s3://" + s3util.JobBucket + "/" + s3util.JobPrefix
}

func TestResolveS3Paths(t *testing.T) {
	testCases := []struct {
		name string
		// localStorage runs the job without S3 storage.
		localStorage bool
		// objects are put in the test's folder, by key below it.
		objects map[string]string
		// configFolder is the folder the worker hands the job its flag files in.
		configFolder string
		// The paths below write the test's folder as {folder} and the temp folder downloads land in as {tmp}.
		flagPaths     []string
		telemetry     []string
		wantPaths     []string
		wantTelemetry []string
		// wantFiles are the files downloaded into the temp folder, by name.
		wantFiles     map[string]string
		wantJobFolder string
		wantErr       string
	}{
		{
			name:          "keeps every path without S3 storage",
			localStorage:  true,
			flagPaths:     []string{"/mnt/config/config.json", "", "not-set"},
			telemetry:     []string{"/mnt/config/telemetry.json"},
			wantPaths:     []string{"/mnt/config/config.json", "", "not-set"},
			wantTelemetry: []string{"/mnt/config/telemetry.json"},
			wantFiles:     map[string]string{},
		},
		{
			name: "downloads each S3 path into the temp folder",
			objects: map[string]string{
				"config.json":    `{"host":"db"}`,
				"state.json":     `{"type":"STREAM"}`,
				"telemetry.json": `{"id":"1"}`,
			},
			flagPaths:     []string{"{folder}/config.json", "{folder}/state.json", "not-set"},
			telemetry:     []string{"{folder}/telemetry.json"},
			wantPaths:     []string{"{tmp}/config.json", "{tmp}/state.json", "not-set"},
			wantTelemetry: []string{"{tmp}/telemetry.json"},
			wantFiles: map[string]string{
				"config.json":    `{"host":"db"}`,
				"state.json":     `{"type":"STREAM"}`,
				"telemetry.json": `{"id":"1"}`,
			},
			wantJobFolder: "{folder}",
		},
		{
			name:          "a config folder replaces the folder of every path",
			objects:       map[string]string{"run/config.json": `{"host":"db"}`},
			configFolder:  "{folder}/run/",
			flagPaths:     []string{"s3://scheduled/old-hash/config.json", "not-set"},
			telemetry:     []string{"/mnt/config/old-hash/telemetry.json"},
			wantPaths:     []string{"{tmp}/config.json", "not-set"},
			wantTelemetry: []string{"{folder}/run/telemetry.json"},
			wantFiles:     map[string]string{"config.json": `{"host":"db"}`},
			wantJobFolder: "{folder}/run",
		},
		{
			name:          "a telemetry file that cannot be downloaded keeps its path",
			objects:       map[string]string{"config.json": `{}`},
			flagPaths:     []string{"{folder}/config.json"},
			telemetry:     []string{"{folder}/telemetry.json"},
			wantPaths:     []string{"{tmp}/config.json"},
			wantTelemetry: []string{"{folder}/telemetry.json"},
			wantFiles:     map[string]string{"config.json": `{}`},
			wantJobFolder: "{folder}",
		},
		{
			name:      "an S3 path without a key fails",
			flagPaths: []string{"s3://bucket-only"},
			wantErr:   "invalid s3 uri: s3://bucket-only",
		},
		{
			name:      "an S3 object that does not exist fails",
			flagPaths: []string{"{folder}/config.json"},
			wantErr:   "failed to download {folder}/config.json",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			folder := newS3JobFolder(t)
			if tc.localStorage {
				t.Setenv(constants.EnvStorageMode, "")
			}
			folder.put(t, tc.objects)
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			paths := strings.NewReplacer("{folder}", folder.uri(), "{tmp}", tmp)
			t.Setenv(constants.EnvS3ConfigFolder, paths.Replace(tc.configFolder))
			flagPaths, telemetry := make([]*string, len(tc.flagPaths)), make([]*string, len(tc.telemetry))
			for i, flagPath := range tc.flagPaths {
				flagPaths[i] = aws.String(paths.Replace(flagPath))
			}
			for i, telemetryPath := range tc.telemetry {
				telemetry[i] = aws.String(paths.Replace(telemetryPath))
			}

			err := utils.ResolveS3Paths(t.Context(), flagPaths, telemetry)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, paths.Replace(tc.wantErr))
				return
			}
			require.NoError(t, err)
			for i, want := range tc.wantPaths {
				require.Equal(t, paths.Replace(want), *flagPaths[i])
			}
			for i, want := range tc.wantTelemetry {
				require.Equal(t, paths.Replace(want), *telemetry[i])
			}
			entries, err := os.ReadDir(tmp)
			require.NoError(t, err)
			gotFiles := map[string]string{}
			for _, entry := range entries {
				body, err := os.ReadFile(filepath.Join(tmp, entry.Name()))
				require.NoError(t, err)
				gotFiles[entry.Name()] = string(body)
			}
			require.Equal(t, tc.wantFiles, gotFiles)
			require.Equal(t, paths.Replace(tc.wantJobFolder), jobFolder())
		})
	}
}

func TestFinalizeS3Upload(t *testing.T) {
	artifactKeys := []string{
		constants.StreamsPath,
		constants.AvailableStreamsPath,
		constants.SelectedStreamsPath,
		constants.StatePath,
		constants.DifferencePath,
		constants.DifferenceAvailableStreamsPath,
		constants.DifferenceSelectedStreamsPath,
	}
	testCases := []struct {
		name string
		// jobFolder is the folder the job read its flags from, below the test's folder "{folder}"; empty when
		// it read none from S3, and "{missing}" names a bucket that does not exist.
		jobFolder string
		// artifacts are the files the job wrote, by the viper key of their path.
		artifacts map[string]string
		// unwritten are viper keys whose path names a file the job did not write.
		unwritten []string
		noSave    bool
		// want are the objects in the test's folder once the upload ends, by key below it.
		want    map[string]string
		wantErr string
	}{
		{
			name:      "uploads each artifact under its own name into the job's folder",
			jobFolder: "{folder}/job",
			artifacts: map[string]string{
				constants.StreamsPath:                    "streams",
				constants.AvailableStreamsPath:           "available",
				constants.SelectedStreamsPath:            "selected",
				constants.StatePath:                      "state",
				constants.DifferencePath:                 "difference",
				constants.DifferenceAvailableStreamsPath: "difference available",
				constants.DifferenceSelectedStreamsPath:  "difference selected",
			},
			want: map[string]string{
				"job/streams.json":                      "streams",
				"job/available_streams.json":            "available",
				"job/selected_streams.json":             "selected",
				"job/state.json":                        "state",
				"job/difference_streams.json":           "difference",
				"job/difference_available_streams.json": "difference available",
				"job/difference_selected_streams.json":  "difference selected",
			},
		},
		{
			name:      "skips an artifact the job did not write",
			jobFolder: "{folder}/job",
			artifacts: map[string]string{constants.StatePath: "state"},
			unwritten: []string{constants.StreamsPath},
			want:      map[string]string{"job/state.json": "state"},
		},
		{
			name:      "no-save uploads nothing",
			jobFolder: "{folder}/job",
			artifacts: map[string]string{constants.StatePath: "state"},
			noSave:    true,
			want:      map[string]string{},
		},
		{
			name:      "a job that read nothing from S3 uploads nothing",
			artifacts: map[string]string{constants.StatePath: "state"},
			want:      map[string]string{},
		},
		{
			name:      "an upload that fails is an error",
			jobFolder: "s3://{missing}/job",
			artifacts: map[string]string{constants.StatePath: "state"},
			want:      map[string]string{},
			wantErr:   "failed to upload config folder artifacts to S3",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			folder := newS3JobFolder(t)
			require.NoError(t, s3util.Init(t.Context()))
			// A bucket name allows no underscore.
			missingBucket := strings.ReplaceAll(folder.id, "_", "-") + "-missing"
			jobFolderURI := strings.NewReplacer("{folder}", folder.uri(), "{missing}", missingBucket).Replace(tc.jobFolder)
			s3util.JobBucket, s3util.JobPrefix, _ = strings.Cut(strings.TrimPrefix(jobFolderURI, "s3://"), "/")
			tmp := t.TempDir()
			for _, key := range artifactKeys {
				previous := viper.Get(key)
				t.Cleanup(func() { viper.Set(key, previous) })
				viper.Set(key, "")
			}
			for key, body := range tc.artifacts {
				local := filepath.Join(tmp, strings.ToLower(key))
				require.NoError(t, os.WriteFile(local, []byte(body), 0o600))
				viper.Set(key, local)
			}
			for _, key := range tc.unwritten {
				viper.Set(key, filepath.Join(tmp, strings.ToLower(key)))
			}

			err := utils.FinalizeS3Upload(t.Context(), tc.noSave)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, folder.objects(t))
		})
	}
}
