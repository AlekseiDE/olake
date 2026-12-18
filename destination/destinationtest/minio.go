// Package destinationtest has the destinations unit tests write to, as testhandler.DestinationKind values.
// Their containers come from utils/testutils/testutils.mk, and cleanup removes one test's database from each.
package destinationtest

import (
	"context"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/datazip-inc/olake/pkg/objstorage/s3client"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

const (
	bucket = "warehouse"
	region = "us-east-1"
	// serverUser and serverKey log in to MinIO and the JDBC catalog's Postgres, as
	// destination/iceberg/local-test/catalog/docker-compose.yml sets them.
	serverUser = "olake"
	serverKey  = "olake-testhandler"
)

// minioService is the object store behind Parquet on S3 and behind every Iceberg warehouse.
var minioService = &testhandler.Service{
	Container: "olake-catalog-minio",
	Port:      19000,
	Target:    "testutils.minio.start",
	Ready: func(ctx context.Context, s *testhandler.Service) error {
		client, err := minioClient(ctx, s)
		if err != nil {
			return err
		}
		_, err = client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
		return err
	},
}

// minioClient reaches the server on its published port. It takes the service as an argument: Ready sits in
// minioService's initializer, which cannot refer to itself.
func minioClient(ctx context.Context, s *testhandler.Service) (*s3.Client, error) {
	return s3client.NewS3Client(ctx, s3client.Config{Region: region, AccessKeyID: serverUser, SecretAccessKey: serverKey, Endpoint: "http://" + s.Addr()})
}

// listObjects returns the keys of every object under a key prefix of the shared bucket.
func listObjects(ctx context.Context, client *s3.Client, prefix string) ([]string, error) {
	return listBucket(ctx, client, bucket, prefix+"/")
}

// listBucket returns the keys of every object of a bucket that start with prefix.
func listBucket(ctx context.Context, client *s3.Client, name, prefix string) ([]string, error) {
	var keys []string
	pages := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{Bucket: aws.String(name), Prefix: aws.String(prefix)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, object := range page.Contents {
			keys = append(keys, aws.ToString(object.Key))
		}
	}
	return keys, nil
}

// removePrefix deletes every object under a key prefix of the shared bucket.
func removePrefix(ctx context.Context, prefix string) error {
	client, err := minioClient(ctx, minioService)
	if err != nil {
		return err
	}
	keys, err := listObjects(ctx, client, prefix)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}); err != nil {
			return err
		}
	}
	return nil
}

// putObject writes one object into the shared bucket.
func putObject(ctx context.Context, key, body string) error {
	client, err := minioClient(ctx, minioService)
	if err != nil {
		return err
	}
	_, err = client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(body)})
	return err
}
