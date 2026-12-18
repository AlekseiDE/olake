package driver

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/pkg/objstorage/s3client"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// sourceFolder gives the test its own folder in the MinIO bucket, removed when the test ends, holding objects by
// key below it. It returns a config that reads the folder as files of format, and each object's last-modified time.
func sourceFolder(t *testing.T, format FileFormat, objects map[string][]byte) (*Config, map[string]string) {
	t.Helper()
	dest := testhandler.New(t).Destination(destinationtest.ParquetMinIO)
	writer := dest.Config.WriterConfig.(map[string]any)
	config := &Config{
		BucketName:      writer["s3_bucket"].(string),
		Region:          writer["s3_region"].(string),
		AccessKeyID:     writer["s3_access_key"].(string),
		SecretAccessKey: writer["s3_secret_key"].(string),
		Endpoint:        writer["s3_endpoint"].(string),
		// The handler removes the Parquet folder of the test's database.
		PathPrefix: writer["s3_path"].(string) + "/" + dest.Database,
		FileFormat: format,
	}
	return config, upload(t, config, objects)
}

// upload puts objects into the folder config reads, and returns each one's last-modified time.
func upload(t *testing.T, config *Config, objects map[string][]byte) map[string]string {
	t.Helper()
	client, err := s3client.NewS3Client(t.Context(), s3client.Config{
		Region:          config.Region,
		AccessKeyID:     config.AccessKeyID,
		SecretAccessKey: config.SecretAccessKey,
		Endpoint:        config.Endpoint,
	})
	require.NoError(t, err)
	lastModified := map[string]string{}
	for key, body := range objects {
		objectKey := config.PathPrefix + "/" + key
		_, err := client.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(config.BucketName),
			Key:    aws.String(objectKey),
			Body:   strings.NewReader(string(body)),
		})
		require.NoError(t, err)
		head, err := client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String(config.BucketName), Key: aws.String(objectKey)})
		require.NoError(t, err)
		lastModified[objectKey] = head.LastModified.UTC().Format("2006-01-02T15:04:05Z")
	}
	return lastModified
}
