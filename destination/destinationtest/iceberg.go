package destinationtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

const writerJarName = "olake-iceberg-java-writer.jar"

// httpClient bounds every request, so a server that stalls fails the call instead of hanging the test.
var httpClient = &http.Client{Timeout: 30 * time.Second}

// icebergKind writes Iceberg tables through one catalog into the MinIO warehouse.
type icebergKind struct {
	name string
	// catalog is the container that serves the catalog.
	catalog *testhandler.Service
	// jvm is the writer JVM the kind's tests share and call directly; only IcebergJVM has one. Tests must not start a
	// writer of their own: each one kills any other writer on port 50051, such as a parallel test's.
	jvm *testhandler.Service
	// warehouse is the writer's iceberg_s3_path.
	warehouse string
	// config holds the catalog's own keys of the writer config.
	config map[string]any
	// dropNamespace removes a namespace and its tables from the catalog.
	dropNamespace func(ctx context.Context, namespace string) error
	// files is the key prefix that holds a namespace's files in the bucket.
	files func(namespace string) string
}

func (k *icebergKind) Name() string {
	return k.name
}

func (k *icebergKind) Services() []*testhandler.Service {
	if k.jvm != nil {
		return []*testhandler.Service{minioService, k.catalog, k.jvm}
	}
	return []*testhandler.Service{minioService, k.catalog}
}

// Open returns the MinIO warehouse plus the catalog's keys.
func (k *icebergKind) Open(context.Context, testing.TB) (*types.WriterConfig, error) {
	config := map[string]any{
		"iceberg_s3_path": k.warehouse,
		"aws_region":      region,
		"aws_access_key":  serverUser,
		"aws_secret_key":  serverKey,
		"s3_endpoint":     "http://" + minioService.Addr(),
		"s3_path_style":   true,
		"s3_use_ssl":      false,
	}
	if jar := writerJar(); jar != "" {
		config["sink_jar_path"] = jar
	}
	maps.Copy(config, k.config)
	return &types.WriterConfig{Type: types.Iceberg, WriterConfig: config}, nil
}

func (k *icebergKind) Drop(ctx context.Context, database string) error {
	return errors.Join(k.dropNamespace(ctx, database), removePrefix(ctx, k.files(database)))
}

// writerJar finds the built writer jar above the working directory. The writer's own lookup
// fails from some package directories; when no jar is found the writer reports that itself.
func writerJar() string {
	dir, err := os.Getwd()
	if err != nil {
		return ""
	}
	for {
		jar := filepath.Join(dir, writerJarName)
		if _, err := os.Stat(jar); err == nil {
			return jar
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return ""
		}
		dir = parent
	}
}

// request sends one HTTP request and returns the status code and the body.
func request(ctx context.Context, method, url string, header map[string]string, body string) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	for key, value := range header {
		req.Header.Set(key, value)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(data), err
}

// httpReady passes when the published port answers a GET on path with 200.
func httpReady(path string) func(context.Context, *testhandler.Service) error {
	return func(ctx context.Context, s *testhandler.Service) error {
		status, _, err := request(ctx, http.MethodGet, "http://"+s.Addr()+path, nil, "")
		if err == nil && status != http.StatusOK {
			err = fmt.Errorf("GET %s returned status %d", path, status)
		}
		return err
	}
}
