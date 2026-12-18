package destinationtest

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// Copy is the method FailNext and Requests give a copy, whose key is the object it copies.
const Copy = "COPY"

// Bucket is a test's own bucket on a real object store: an S3 bucket on MinIO or a blob container on Azurite.
type Bucket struct {
	Name string
	// Endpoint is a proxy to the server for the code under test, which FailNext and Requests go by. User and Key sign in.
	Endpoint string
	User     string
	Key      string

	t    testing.TB
	put  func(ctx context.Context, key string, data []byte) error
	get  func(ctx context.Context, key string) ([]byte, error)
	list func(ctx context.Context, prefix string) ([]string, error)

	mu       sync.Mutex
	requests []string
	failing  []string
}

// NewS3Bucket makes a bucket on MinIO for a test.
func NewS3Bucket(t testing.TB) *Bucket {
	t.Helper()
	b := newBucket(t, s3Buckets, serverUser, serverKey, "")
	client, err := minioClient(t.Context(), minioService)
	if err == nil {
		_, err = client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: &b.Name})
	}
	if err != nil {
		t.Fatalf("destinationtest: creating bucket %s: %s", b.Name, err)
	}
	b.put = func(ctx context.Context, key string, data []byte) error {
		_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: &b.Name, Key: &key, Body: bytes.NewReader(data)})
		return err
	}
	b.get = func(ctx context.Context, key string) ([]byte, error) {
		object, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &b.Name, Key: &key})
		if err != nil {
			if missing := (*s3types.NoSuchKey)(nil); errors.As(err, &missing) {
				return nil, nil
			}
			return nil, err
		}
		defer object.Body.Close()
		return io.ReadAll(object.Body)
	}
	b.list = func(ctx context.Context, prefix string) ([]string, error) {
		return listBucket(ctx, client, b.Name, prefix)
	}
	return b
}

// NewAzureContainer makes a blob container on Azurite for a test.
func NewAzureContainer(t testing.TB) *Bucket {
	t.Helper()
	b := newBucket(t, azureContainers, azuriteUser, azuriteKey, "/"+azuriteUser)
	client, err := azuriteClient(azuriteService)
	if err == nil {
		_, err = client.CreateContainer(t.Context(), b.Name, nil)
	}
	if err != nil {
		t.Fatalf("destinationtest: creating container %s: %s", b.Name, err)
	}
	b.put = func(ctx context.Context, key string, data []byte) error {
		_, err := client.UploadBuffer(ctx, b.Name, key, data, nil)
		return err
	}
	b.get = func(ctx context.Context, key string) ([]byte, error) {
		blob, err := client.DownloadStream(ctx, b.Name, key, nil)
		if err != nil {
			if bloberror.HasCode(err, bloberror.BlobNotFound) {
				return nil, nil
			}
			return nil, err
		}
		defer blob.Body.Close()
		return io.ReadAll(blob.Body)
	}
	b.list = func(ctx context.Context, prefix string) ([]string, error) {
		var keys []string
		pages := client.NewListBlobsFlatPager(b.Name, &azblob.ListBlobsFlatOptions{Prefix: &prefix})
		for pages.More() {
			page, err := pages.NextPage(ctx)
			if err != nil {
				return nil, err
			}
			for _, blob := range page.Segment.BlobItems {
				keys = append(keys, *blob.Name)
			}
		}
		return keys, nil
	}
	return b
}

// newBucket names a test's bucket of a kind and starts its proxy; path comes before the bucket in the server's URLs.
func newBucket(t testing.TB, kind *bucketKind, user, key, path string) *Bucket {
	t.Helper()
	b := &Bucket{Name: bucketName(testhandler.New(t).Destination(kind).Database), User: user, Key: key, t: t}
	// It keeps the Host header, which S3 signs.
	server := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: kind.service.Addr()})
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if b.fails(r) {
			// The SDKs do not retry it.
			w.WriteHeader(http.StatusForbidden)
			return
		}
		server.ServeHTTP(w, r)
	}))
	t.Cleanup(proxy.Close)
	b.Endpoint = proxy.URL + path
	return b
}

// Put stores an object, as if an earlier run had left it.
func (b *Bucket) Put(key string, data []byte) {
	b.t.Helper()
	if err := b.put(b.t.Context(), key, data); err != nil {
		b.t.Fatalf("destinationtest: storing %s: %s", key, err)
	}
}

// Get reads an object, nil when there is none.
func (b *Bucket) Get(key string) []byte {
	b.t.Helper()
	data, err := b.get(b.t.Context(), key)
	if err != nil {
		b.t.Fatalf("destinationtest: reading %s: %s", key, err)
	}
	return data
}

// Keys lists the objects whose key starts with prefix, in order.
func (b *Bucket) Keys(prefix string) []string {
	b.t.Helper()
	keys, err := b.list(b.t.Context(), prefix)
	if err != nil {
		b.t.Fatalf("destinationtest: listing %s: %s", prefix, err)
	}
	slices.Sort(keys)
	return keys
}

// FailNext makes the server refuse the next request with this method, or a Copy, on key.
func (b *Bucket) FailNext(method, key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failing = append(b.failing, method+" "+key)
}

// Requests lists the requests the code under test sent, each as its method and key. A request on the bucket has no key.
func (b *Bucket) Requests() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.requests)
}

// fails notes a request and reports whether the test wants it to fail.
func (b *Bucket) fails(r *http.Request) bool {
	method, path := r.Method, r.URL.Path
	if source := cmp.Or(r.Header.Get("X-Amz-Copy-Source"), r.Header.Get("X-Ms-Copy-Source")); source != "" {
		method = Copy
		path, _ = url.PathUnescape(source)
	}
	_, key, _ := strings.Cut(path, b.Name)
	request := method + " " + strings.TrimPrefix(key, "/")
	b.mu.Lock()
	defer b.mu.Unlock()
	b.requests = append(b.requests, request)
	index := slices.Index(b.failing, request)
	if index < 0 {
		return false
	}
	b.failing = slices.Delete(b.failing, index, index+1)
	return true
}

// bucketKind has the handler check a server and drop each test's bucket on it. It makes no writer config, so the one the
// Parquet writer keeps for the process does not bind it: a test binary can use buckets of both servers.
type bucketKind struct {
	service *testhandler.Service
	drop    func(ctx context.Context, bucket string) error
}

func (k *bucketKind) Name() string {
	return k.service.Container + " bucket"
}

func (k *bucketKind) Services() []*testhandler.Service {
	return []*testhandler.Service{k.service}
}

func (k *bucketKind) Open(context.Context, testing.TB) (*types.WriterConfig, error) {
	return &types.WriterConfig{}, nil
}

func (k *bucketKind) Drop(ctx context.Context, database string) error {
	return k.drop(ctx, bucketName(database))
}

// bucketName is a test's id as a bucket name, which takes no underscore.
func bucketName(database string) string {
	return strings.ReplaceAll(database, "_", "-")
}

var s3Buckets = &bucketKind{
	service: minioService,
	drop: func(ctx context.Context, bucket string) error {
		client, err := minioClient(ctx, minioService)
		if err != nil {
			return err
		}
		// MinIO then deletes the bucket's objects too.
		force := s3.WithAPIOptions(smithyhttp.AddHeaderValue("X-Minio-Force-Delete", "true"))
		_, err = client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: &bucket}, force)
		if missing := (*s3types.NoSuchBucket)(nil); errors.As(err, &missing) {
			return nil
		}
		return err
	},
}

var azureContainers = &bucketKind{
	service: azuriteService,
	drop: func(ctx context.Context, bucket string) error {
		client, err := azuriteClient(azuriteService)
		if err != nil {
			return err
		}
		if _, err = client.DeleteContainer(ctx, bucket, nil); bloberror.HasCode(err, bloberror.ContainerNotFound) {
			return nil
		}
		return err
	},
}

// Every Azurite has this account, which its documentation publishes.
const (
	azuriteUser = "devstoreaccount1"
	azuriteKey  = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)

// azuriteService is the Azure Blob Storage behind Parquet on Azure.
var azuriteService = &testhandler.Service{
	Container: "olake-catalog-azurite",
	Port:      11001,
	Target:    "testutils.azurite.start",
	Ready: func(ctx context.Context, s *testhandler.Service) error {
		client, err := azuriteClient(s)
		if err != nil {
			return err
		}
		_, err = client.ServiceClient().GetProperties(ctx, nil)
		return err
	},
}

// azuriteClient reaches the server on its published port. It takes the service as an argument, as minioClient does.
func azuriteClient(s *testhandler.Service) (*azblob.Client, error) {
	credential, err := azblob.NewSharedKeyCredential(azuriteUser, azuriteKey)
	if err != nil {
		return nil, err
	}
	return azblob.NewClientWithSharedKeyCredential("http://"+s.Addr()+"/"+azuriteUser, credential, nil)
}
