package kafka

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
)

// Atomic fields: the fake registry's handler runs on the server's goroutines.
type schemaRegistryRequestForTest struct {
	count         atomic.Int32
	path          atomic.Value
	authorization atomic.Value
	accept        atomic.Value
}

func startSchemaRegistryForTest(t *testing.T, status int, body string) (*httptest.Server, *schemaRegistryRequestForTest) {
	t.Helper()
	seen := &schemaRegistryRequestForTest{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.count.Add(1)
		seen.path.Store(r.URL.Path)
		seen.authorization.Store(r.Header.Get("Authorization"))
		seen.accept.Store(r.Header.Get("Accept"))
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server, seen
}

func TestSchemaRegistryClientInit(t *testing.T) {
	preset := &http.Client{Timeout: time.Second}

	testCases := []struct {
		name        string
		client      *SchemaRegistryClient
		wantClient  *http.Client
		wantTimeout time.Duration
	}{
		{
			name:        "new client times out after 30 seconds",
			client:      &SchemaRegistryClient{Endpoint: "http://registry:8081"},
			wantTimeout: 30 * time.Second,
		},
		{
			name: "client already set is kept",
			client: &SchemaRegistryClient{
				Endpoint:   "http://registry:8081",
				httpClient: preset,
			},
			wantClient:  preset,
			wantTimeout: time.Second,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tc.client.Init()

			require.NotNil(t, tc.client.httpClient)
			assert.Equal(t, tc.wantTimeout, tc.client.httpClient.Timeout)
			if tc.wantClient != nil {
				assert.Same(t, tc.wantClient, tc.client.httpClient)
			}
		})
	}
}

func TestSchemaRegistryClientValidate(t *testing.T) {
	testCases := []struct {
		name              string
		status            int
		username          string
		password          string
		bearerToken       string
		endpoint          string
		registryDown      bool
		wantAuthorization string
		wantErr           string
		wantCategory      errs.Category
		wantCode          string
	}{
		{
			name:   "reachable registry",
			status: http.StatusOK,
		},
		{
			name:              "bearer token",
			status:            http.StatusOK,
			bearerToken:       "token-1",
			wantAuthorization: "Bearer token-1",
		},
		{
			name:              "bearer token wins over basic auth",
			status:            http.StatusOK,
			username:          "olake",
			password:          "secret",
			bearerToken:       "token-1",
			wantAuthorization: "Bearer token-1",
		},
		{
			name:              "basic auth",
			status:            http.StatusOK,
			username:          "olake",
			password:          "secret",
			wantAuthorization: "Basic b2xha2U6c2VjcmV0",
		},
		{
			name:              "username without a password sends no credentials",
			status:            http.StatusOK,
			username:          "olake",
			wantAuthorization: "",
		},
		{
			name:         "invalid credentials",
			status:       http.StatusUnauthorized,
			wantErr:      "schema registry authentication failed: invalid credentials",
			wantCategory: errs.AuthFailed,
			wantCode:     "schema_registry.http_401",
		},
		{
			name:         "access forbidden",
			status:       http.StatusForbidden,
			wantErr:      "schema registry authentication failed: access forbidden",
			wantCategory: errs.PermissionDenied,
			wantCode:     "schema_registry.http_403",
		},
		{
			name:         "registry path not found",
			status:       http.StatusNotFound,
			wantErr:      "schema registry returned unexpected status: 404",
			wantCategory: errs.ObjectNotFound,
			wantCode:     "schema_registry.http_404",
		},
		{
			name:         "request timed out",
			status:       http.StatusRequestTimeout,
			wantErr:      "schema registry returned unexpected status: 408",
			wantCategory: errs.Timeout,
			wantCode:     "schema_registry.http_408",
		},
		{
			name:         "rate limited",
			status:       http.StatusTooManyRequests,
			wantErr:      "schema registry returned unexpected status: 429",
			wantCategory: errs.ResourceExhausted,
			wantCode:     "schema_registry.http_429",
		},
		{
			name:         "server error",
			status:       http.StatusInternalServerError,
			wantErr:      "schema registry returned unexpected status: 500",
			wantCategory: errs.NetworkUnreachable,
			wantCode:     "schema_registry.http_500",
		},
		{
			name:         "unmapped status is left unclassified",
			status:       http.StatusBadRequest,
			wantErr:      "schema registry returned unexpected status: 400",
			wantCategory: errs.Unclassified,
		},
		{
			name:         "registry not listening",
			registryDown: true,
			wantErr:      "failed to connect to schema registry",
			wantCategory: errs.Unclassified,
		},
		{
			name:         "malformed endpoint",
			endpoint:     "http://registry:8081\x7f",
			wantErr:      "failed to connect to schema registry: failed to create request",
			wantCategory: errs.Unclassified,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server, seen := startSchemaRegistryForTest(t, tc.status, "[]")
			client := &SchemaRegistryClient{
				Endpoint:    server.URL,
				Username:    tc.username,
				Password:    tc.password,
				BearerToken: tc.bearerToken,
			}
			if tc.endpoint != "" {
				client.Endpoint = tc.endpoint
			}
			if tc.registryDown {
				server.Close()
			}
			client.Init()

			err := client.Validate()

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				failure := errs.From(err)
				assert.Equal(t, tc.wantCategory, failure.Category)
				assert.Equal(t, tc.wantCode, failure.Code)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "/subjects", seen.path.Load())
			assert.Equal(t, "application/vnd.schemaregistry.v1+json", seen.accept.Load())
			assert.Equal(t, tc.wantAuthorization, seen.authorization.Load())
		})
	}
}

func TestSchemaRegistryClientFetchSchema(t *testing.T) {
	const userSchema = `{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}`

	testCases := []struct {
		name         string
		status       int
		body         string
		registryDown bool
		fetches      int
		wantRequests int32
		wantType     types.SchemaType
		wantDecoded  any
		wantErr      string
		wantCategory errs.Category
	}{
		{
			name:         "schema without a type is avro",
			status:       http.StatusOK,
			body:         `{"schema":"` + userSchema + `"}`,
			fetches:      1,
			wantRequests: 1,
			wantType:     types.SchemaTypeAvro,
			wantDecoded:  map[string]any{"id": int64(42)},
		},
		{
			name:         "avro schema",
			status:       http.StatusOK,
			body:         `{"schema":"` + userSchema + `","schemaType":"AVRO"}`,
			fetches:      1,
			wantRequests: 1,
			wantType:     types.SchemaTypeAvro,
			wantDecoded:  map[string]any{"id": int64(42)},
		},
		{
			name:         "json schema has no avro codec",
			status:       http.StatusOK,
			body:         `{"schema":"{\"type\":\"object\"}","schemaType":"JSON"}`,
			fetches:      1,
			wantRequests: 1,
			wantType:     types.SchemaTypeJSON,
		},
		{
			name:         "protobuf schema has no avro codec",
			status:       http.StatusOK,
			body:         `{"schema":"syntax = \"proto3\"; message User { int64 id = 1; }","schemaType":"PROTOBUF"}`,
			fetches:      1,
			wantRequests: 1,
			wantType:     types.SchemaTypeProtobuf,
		},
		{
			name:         "schema is fetched once per id",
			status:       http.StatusOK,
			body:         `{"schema":"` + userSchema + `"}`,
			fetches:      3,
			wantRequests: 1,
			wantType:     types.SchemaTypeAvro,
			wantDecoded:  map[string]any{"id": int64(42)},
		},
		{
			name:         "missing schema is asked for again",
			status:       http.StatusNotFound,
			body:         `{"error_code":40403,"message":"Schema not found"}`,
			fetches:      2,
			wantRequests: 2,
			wantErr:      "schema registry returned status 404 for schema ID 7",
			wantCategory: errs.ObjectNotFound,
		},
		{
			name:         "registry error",
			status:       http.StatusServiceUnavailable,
			fetches:      1,
			wantRequests: 1,
			wantErr:      "schema registry returned status 503 for schema ID 7",
			wantCategory: errs.NetworkUnreachable,
		},
		{
			name:         "response that is not json",
			status:       http.StatusOK,
			body:         `<html>proxy error</html>`,
			fetches:      1,
			wantRequests: 1,
			wantErr:      "failed to decode schema response",
			wantCategory: errs.Unclassified,
		},
		{
			name:         "avro schema that is not json",
			status:       http.StatusOK,
			body:         `{"schema":"record User"}`,
			fetches:      1,
			wantRequests: 1,
			wantErr:      "failed to normalize schema ID 7",
			wantCategory: errs.Unclassified,
		},
		{
			name:         "avro schema the codec rejects",
			status:       http.StatusOK,
			body:         `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"no_such_type\"}]}"}`,
			fetches:      1,
			wantRequests: 1,
			wantErr:      "failed to create Avro codec for schema ID 7",
			wantCategory: errs.Unclassified,
		},
		{
			name:         "registry not listening",
			registryDown: true,
			fetches:      1,
			wantRequests: 0,
			wantErr:      "failed to fetch schema",
			wantCategory: errs.Unclassified,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server, seen := startSchemaRegistryForTest(t, tc.status, tc.body)
			if tc.registryDown {
				server.Close()
			}
			client := &SchemaRegistryClient{Endpoint: server.URL}
			client.Init()

			var schema *types.RegisteredSchema
			var err error
			for range tc.fetches {
				schema, err = client.FetchSchema(7)
			}

			assert.Equal(t, tc.wantRequests, seen.count.Load())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, schema)
				assert.Equal(t, tc.wantCategory, errs.From(err).Category)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "/schemas/ids/7", seen.path.Load())
			assert.Equal(t, tc.wantType, schema.SchemaType)
			if tc.wantDecoded == nil {
				assert.Nil(t, schema.Codec)
				return
			}
			require.NotNil(t, schema.Codec)
			// 0x54 is 42 as an Avro zig-zag long: the codec must read the registry's schema.
			decoded, _, err := schema.Codec.NativeFromBinary([]byte{0x54})
			require.NoError(t, err)
			assert.Equal(t, tc.wantDecoded, decoded)
		})
	}
}
