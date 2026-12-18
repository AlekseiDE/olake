package azure

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination/destinationtest"
)

// newStore opens a store on an Azurite container of the test's own.
func newStore(t *testing.T) (*Store, *destinationtest.Bucket) {
	t.Helper()
	bucket := destinationtest.NewAzureContainer(t)
	store, err := New(Config{AuthType: AuthSharedKey, AccountName: bucket.User, AccountKey: bucket.Key, Container: bucket.Name, Endpoint: bucket.Endpoint})
	require.NoError(t, err)
	return store, bucket
}

func TestBlobClientOptionsTryTimeout(t *testing.T) {
	options := blobClientOptions()
	require.Equal(t, azureTryTimeout, options.Retry.TryTimeout)
	require.Equal(t, "olake", options.Telemetry.ApplicationID)
}

func TestAzureObjectKey(t *testing.T) {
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
			name:     "joins azure path",
			prefix:   "root",
			relative: "namespace/table/data.parquet",
			want:     "root/namespace/table/data.parquet",
		},
		{
			name:     "nested azure path",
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

func TestAzureIsNotFound(t *testing.T) {
	store := &Store{}
	require.False(t, store.IsNotFound(nil))
	require.False(t, store.IsNotFound(errors.New("other")))
	require.True(t, store.IsNotFound(&azcore.ResponseError{
		ErrorCode:  string(bloberror.BlobNotFound),
		StatusCode: 404,
	}))
	require.False(t, store.IsNotFound(&azcore.ResponseError{
		ErrorCode:  string(bloberror.ContainerNotFound),
		StatusCode: 404,
	}))
}

func TestNewAzureStore(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("olake-azure-test-key"))
	conn := fmt.Sprintf(
		"DefaultEndpointsProtocol=https;AccountName=olakeaccount;AccountKey=%s;EndpointSuffix=core.windows.net",
		key,
	)

	tests := []struct {
		name          string
		cfg           Config
		env           map[string]string
		wantErr       string
		wantPrefix    string
		wantURL       string
		wantContainer string
	}{
		{
			name: "shared key trims prefix and defaults service URL",
			cfg: Config{
				AuthType:    AuthSharedKey,
				AccountName: "olakeaccount",
				AccountKey:  key,
				Container:   "container",
				Prefix:      "/root/",
			},
			wantPrefix:    "root",
			wantURL:       "https://olakeaccount.blob.core.windows.net/",
			wantContainer: "container",
		},
		{
			name: "shared key uses configured service URL",
			cfg: Config{
				AuthType:    AuthSharedKey,
				AccountName: "olakeaccount",
				AccountKey:  key,
				Container:   "container",
				Endpoint:    "http://127.0.0.1:10000/devstoreaccount1",
			},
			wantURL: "http://127.0.0.1:10000/devstoreaccount1",
		},
		{
			name: "shared key requires service URL",
			cfg: Config{
				AuthType:   AuthSharedKey,
				AccountKey: key,
				Container:  "container",
			},
			wantErr: "azure service URL is required with shared key",
		},
		{
			name: "shared key rejects invalid account key",
			cfg: Config{
				AuthType:    AuthSharedKey,
				AccountName: "olakeaccount",
				AccountKey:  "not-base64",
				Container:   "container",
			},
			wantErr: "failed to create Azure Shared Key Credential",
		},
		{
			name:    "rejects empty auth type",
			cfg:     Config{AuthType: "", AccountName: "olakeaccount", AccountKey: key},
			wantErr: `unsupported azure auth type ""`,
		},
		{
			name: "sas token",
			cfg: Config{
				AuthType:    AuthSASToken,
				AccountName: "olakeaccount",
				Container:   "container",
				SASToken:    "?sv=2023-11-03&sig=fake",
			},
			wantContainer: "container",
		},
		{
			name: "connection string",
			cfg: Config{
				AuthType:         AuthConnectionString,
				Container:        "container",
				ConnectionString: conn,
			},
			wantContainer: "container",
			wantURL:       "https://olakeaccount.blob.core.windows.net/",
		},
		{
			name: "connection string uses BlobEndpoint for Azurite copy check",
			cfg: Config{
				AuthType:  AuthConnectionString,
				Container: "container",
				ConnectionString: fmt.Sprintf(
					"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=%s;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;",
					key,
				),
			},
			wantContainer: "container",
			wantURL:       "http://127.0.0.1:10000/devstoreaccount1/",
		},
		{
			name: "identity uses the default credential chain",
			cfg: Config{
				AuthType:    AuthIdentity,
				AccountName: "olakeaccount",
				Container:   "container",
			},
			wantContainer: "container",
			wantURL:       "https://olakeaccount.blob.core.windows.net/",
		},
		{
			name: "identity with a client id uses a managed identity",
			cfg: Config{
				AuthType:    AuthIdentity,
				AccountName: "olakeaccount",
				Container:   "container",
				ClientID:    "client",
			},
			wantContainer: "container",
			wantURL:       "https://olakeaccount.blob.core.windows.net/",
		},
		{
			name: "identity with a client id uses the pod's workload identity when it has one",
			cfg: Config{
				AuthType:    AuthIdentity,
				AccountName: "olakeaccount",
				Container:   "container",
				ClientID:    "client",
			},
			env: map[string]string{
				"AZURE_FEDERATED_TOKEN_FILE": "/var/run/secrets/azure/tokens/azure-identity-token",
				"AZURE_TENANT_ID":            "tenant",
			},
			wantContainer: "container",
			wantURL:       "https://olakeaccount.blob.core.windows.net/",
		},
		{
			name: "identity rejects a workload identity without its tenant",
			cfg: Config{
				AuthType:    AuthIdentity,
				AccountName: "olakeaccount",
				Container:   "container",
				ClientID:    "client",
			},
			env: map[string]string{
				"AZURE_FEDERATED_TOKEN_FILE": "/var/run/secrets/azure/tokens/azure-identity-token",
			},
			wantErr: "failed to create Azure workload identity credential",
		},
		{
			name: "rejects invalid connection string",
			cfg: Config{
				AuthType:         AuthConnectionString,
				ConnectionString: "not-a-connection-string",
			},
			wantErr: "failed to create Azure Blob Storage client",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{"AZURE_FEDERATED_TOKEN_FILE", "AZURE_TENANT_ID"} {
				t.Setenv(name, tt.env[name])
			}
			store, err := New(tt.cfg)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.Nil(t, store)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "azure", store.Kind)
			if tt.wantPrefix != "" {
				require.Equal(t, tt.wantPrefix, store.prefix)
			}
			if tt.wantURL != "" {
				require.Equal(t, tt.wantURL, store.serviceURL)
			}
			if tt.wantContainer != "" {
				require.Equal(t, tt.wantContainer, store.container)
			}
		})
	}
}

func TestAzureIsADLSFolder(t *testing.T) {
	trueValue := "true"
	falseValue := "false"
	tests := []struct {
		name     string
		metadata map[string]*string
		want     bool
	}{
		{
			name:     "hdi_isfolder true",
			metadata: map[string]*string{"hdi_isfolder": &trueValue},
			want:     true,
		},
		{
			name:     "metadata key is case insensitive",
			metadata: map[string]*string{"Hdi_IsFolder": &trueValue},
			want:     true,
		},
		{
			name:     "hdi_isfolder false",
			metadata: map[string]*string{"hdi_isfolder": &falseValue},
			want:     false,
		},
		{
			name: "missing metadata",
			want: false,
		},
		{
			name:     "unrelated metadata",
			metadata: map[string]*string{"other": &trueValue},
			want:     false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, isADLSFolder(tt.metadata))
		})
	}
}

func TestAzureSortFolders(t *testing.T) {
	tests := []struct {
		name    string
		folders []string
		want    []string
	}{
		{
			name:    "deepest path first",
			folders: []string{"db/table", "db/table/part", "db", "db/table/part/"},
			want:    []string{"db/table/part/", "db/table/part", "db/table", "db"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			folders := append([]string(nil), tt.folders...)
			sortAzureFolders(folders)
			require.Equal(t, tt.want, folders)
		})
	}
}

func TestStorePut(t *testing.T) {
	testCases := []struct {
		name string
		// signIn is how the store signs in to the container; nil keeps the account's key.
		signIn func(t *testing.T, store *Store, bucket *destinationtest.Bucket) Config
		// stored is what the key held before.
		stored  string
		wantErr string
	}{
		{
			name: "stores a blob with the account's key",
		},
		{
			name:   "replaces a blob",
			stored: "old",
		},
		{
			name: "stores a blob with a SAS token",
			signIn: func(t *testing.T, store *Store, bucket *destinationtest.Bucket) Config {
				signed, err := store.client.ServiceClient().GetSASURL(sas.AccountResourceTypes{Object: true}, sas.AccountPermissions{Write: true}, time.Now().Add(time.Hour), nil)
				require.NoError(t, err)
				_, token, _ := strings.Cut(signed, "?")
				return Config{AuthType: AuthSASToken, SASToken: token, Endpoint: bucket.Endpoint}
			},
		},
		{
			name: "stores a blob with a connection string",
			signIn: func(_ *testing.T, _ *Store, bucket *destinationtest.Bucket) Config {
				return Config{AuthType: AuthConnectionString, ConnectionString: fmt.Sprintf("AccountName=%s;AccountKey=%s;BlobEndpoint=%s;", bucket.User, bucket.Key, bucket.Endpoint)}
			},
		},
		{
			name: "a key that is not the account's fails",
			signIn: func(_ *testing.T, _ *Store, bucket *destinationtest.Bucket) Config {
				return Config{AuthType: AuthSharedKey, AccountName: bucket.User, AccountKey: base64.StdEncoding.EncodeToString([]byte("another key")), Endpoint: bucket.Endpoint}
			},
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
			if tc.signIn != nil {
				config := tc.signIn(t, store, bucket)
				config.Container = bucket.Name
				var err error
				store, err = New(config)
				require.NoError(t, err)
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
		refused bool
		wantErr string
	}{
		{
			name: "stores a file",
		},
		{
			name:    "a container that refuses the file fails",
			refused: true,
			wantErr: "403",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			path := filepath.Join(t.TempDir(), "data.parquet")
			require.NoError(t, os.WriteFile(path, []byte("rows"), 0o600))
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
			require.Equal(t, "rows", string(bucket.Get("table/data.parquet")))
		})
	}
}

func TestStoreGet(t *testing.T) {
	testCases := []struct {
		name string
		key  string
		// otherContainer reads from a container that does not exist.
		otherContainer bool
		want           string
		wantErr        bloberror.Code
		// wantNotFound is whether the store takes the error for a missing blob.
		wantNotFound bool
	}{
		{
			name: "reads a blob",
			key:  "table/metadata.json",
			want: "checkpoint",
		},
		{
			name:         "a missing blob is not found",
			key:          "table/finish.json",
			wantErr:      bloberror.BlobNotFound,
			wantNotFound: true,
		},
		{
			name:           "a missing container is no missing blob",
			key:            "table/metadata.json",
			otherContainer: true,
			wantErr:        bloberror.ContainerNotFound,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			bucket.Put("table/metadata.json", []byte("checkpoint"))
			if tc.otherContainer {
				store.container += "-other"
			}

			got, err := store.Get(t.Context(), tc.key)
			if tc.wantErr != "" {
				require.True(t, bloberror.HasCode(err, tc.wantErr), err)
				require.Equal(t, tc.wantNotFound, store.IsNotFound(err))
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}

// putFolder stores the blob that a storage account with folders lists for a folder.
func putFolder(t *testing.T, store *Store, folder string) {
	t.Helper()
	marker := "true"
	_, err := store.client.UploadBuffer(t.Context(), store.container, folder, nil, &azblob.UploadBufferOptions{Metadata: map[string]*string{"hdi_isfolder": &marker}})
	require.NoError(t, err)
}

func TestStoreList(t *testing.T) {
	testCases := []struct {
		name    string
		stored  []string
		folders []string
		refused bool
		want    []string
		wantErr string
	}{
		{
			name:   "lists the blobs under the prefix, not its sibling's",
			stored: []string{"table/a.parquet", "table/day=1/b.parquet", "table_backup/c.parquet"},
			want:   []string{"table/a.parquet", "table/day=1/b.parquet"},
		},
		{
			name:    "leaves out the folders",
			stored:  []string{"table/day=1/b.parquet"},
			folders: []string{"table/day=1"},
			want:    []string{"table/day=1/b.parquet"},
		},
		{
			name: "lists nothing under an unused prefix",
		},
		{
			name:    "a container that refuses to list fails",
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
			for _, folder := range tc.folders {
				putFolder(t, store, folder)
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

// reportCopies puts a proxy before the server that reports these statuses for a copy, one per question about it, before
// it lets the server's own answers through. Azure runs a large copy after it answered; Azurite ends each before.
func reportCopies(t *testing.T, endpoint string, statuses []blob.CopyStatusType) string {
	t.Helper()
	target, err := url.Parse(endpoint)
	require.NoError(t, err)
	server := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: target.Scheme, Host: target.Host})
	server.ModifyResponse = func(answer *http.Response) error {
		if answer.Request.Method != http.MethodHead || len(statuses) == 0 {
			return nil
		}
		answer.Header.Set("X-Ms-Copy-Status", string(statuses[0]))
		if statuses[0] == "" {
			answer.Header.Del("X-Ms-Copy-Status")
		}
		statuses = statuses[1:]
		return nil
	}
	proxy := httptest.NewServer(server)
	t.Cleanup(proxy.Close)
	return proxy.URL + target.Path
}

func TestStoreCopy(t *testing.T) {
	testCases := []struct {
		name    string
		source  string
		missing bool
		// statuses are what the server first says about the copy.
		statuses []blob.CopyStatusType
		// refused is the method of the request on the copy that the server refuses.
		refused string
		// timeout ends the copy's context; zero leaves it open.
		timeout time.Duration
		wantErr string
	}{
		{
			name:   "copies a blob",
			source: "table/_olake_2pc/data.parquet",
		},
		{
			name:   "copies a blob whose partition value has characters a URL escapes",
			source: "table/_olake_2pc/city=São Paulo & 50%20+#?/data.parquet",
		},
		{
			name:     "waits for a copy that the server still runs",
			source:   "table/_olake_2pc/data.parquet",
			statuses: []blob.CopyStatusType{blob.CopyStatusTypePending, blob.CopyStatusTypePending},
		},
		{
			name:     "a copy that the server gave up on fails",
			source:   "table/_olake_2pc/data.parquet",
			statuses: []blob.CopyStatusType{blob.CopyStatusTypePending, blob.CopyStatusTypeFailed},
			wantErr:  "table/_olake_2pc/data.parquet -> table/data.parquet: failed",
		},
		{
			name:     "a copy without a status fails",
			source:   "table/_olake_2pc/data.parquet",
			statuses: []blob.CopyStatusType{""},
			wantErr:  "missing copy status",
		},
		{
			name:     "a copy that still runs when its context ends fails",
			source:   "table/_olake_2pc/data.parquet",
			statuses: []blob.CopyStatusType{blob.CopyStatusTypePending},
			timeout:  azureCopyPoll / 2,
			wantErr:  "context deadline exceeded",
		},
		{
			name:    "a copy whose status the server refuses to tell fails",
			source:  "table/_olake_2pc/data.parquet",
			refused: http.MethodHead,
			wantErr: "failed to poll azure copy",
		},
		{
			name:    "a missing blob fails",
			source:  "table/_olake_2pc/data.parquet",
			missing: true,
			wantErr: "failed to start azure copy",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, bucket := newStore(t)
			store, err := New(Config{AuthType: AuthSharedKey, AccountName: bucket.User, AccountKey: bucket.Key, Container: bucket.Name, Endpoint: reportCopies(t, bucket.Endpoint, tc.statuses)})
			require.NoError(t, err)
			if !tc.missing {
				bucket.Put(tc.source, []byte("rows"))
			}
			if tc.refused != "" {
				bucket.FailNext(tc.refused, "table/data.parquet")
			}
			ctx := t.Context()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}

			err = store.Copy(ctx, tc.source, "table/data.parquet")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "rows", string(bucket.Get("table/data.parquet")))
			require.Equal(t, "rows", string(bucket.Get(tc.source)))
			polls := 0
			for _, request := range bucket.Requests() {
				if request == http.MethodHead+" table/data.parquet" {
					polls++
				}
			}
			require.Equal(t, len(tc.statuses)+1, polls)
		})
	}
}

func TestStoreDelete(t *testing.T) {
	testCases := []struct {
		name string
		key  string
		// otherContainer deletes from a container that does not exist.
		otherContainer bool
		refused        bool
		want           []string
		wantErr        string
	}{
		{
			name: "deletes one blob",
			key:  "table/a.parquet",
			want: []string{"table/b.parquet"},
		},
		{
			name: "a blob that is already gone is no error",
			key:  "table/c.parquet",
			want: []string{"table/a.parquet", "table/b.parquet"},
		},
		{
			name:           "a container that is already gone is no error",
			key:            "table/a.parquet",
			otherContainer: true,
			want:           []string{"table/a.parquet", "table/b.parquet"},
		},
		{
			name:    "a container that refuses the delete fails",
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
			if tc.otherContainer {
				store.container += "-other"
			}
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
	testCases := []struct {
		name string
		// refused is the method and key of the request the container refuses.
		refused [2]string
		wantErr string
	}{
		{
			name: "deletes a table's blobs, then its folders from the deepest up",
		},
		{
			name:    "a container that refuses to list fails",
			refused: [2]string{http.MethodGet, ""},
			wantErr: "403",
		},
		{
			name:    "a blob the container refuses to delete fails",
			refused: [2]string{http.MethodDelete, "table/data.parquet"},
			wantErr: "403",
		},
		{
			name:    "a folder the container refuses to delete fails",
			refused: [2]string{http.MethodDelete, "table/day=1"},
			wantErr: "403",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, bucket := newStore(t)
			for _, key := range []string{"table/data.parquet", "table/day=1/hour=2/data.parquet", "table_backup/data.parquet"} {
				bucket.Put(key, nil)
			}
			for _, folder := range []string{"table/day=1", "table/day=1/hour=2"} {
				putFolder(t, store, folder)
			}
			if tc.refused[0] != "" {
				bucket.FailNext(tc.refused[0], tc.refused[1])
			}

			err := store.DeletePrefix(t.Context(), "table/")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{"table_backup/data.parquet"}, bucket.Keys(""))
			requests := bucket.Requests()
			require.Equal(t, []string{"DELETE table/day=1/hour=2", "DELETE table/day=1"}, requests[len(requests)-2:])
		})
	}
}

func TestStoreIsRateLimitError(t *testing.T) {
	testCases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "no error",
		},
		{
			name: "a throttled request",
			err:  fmt.Errorf("failed to delete: %w", &azcore.ResponseError{StatusCode: http.StatusTooManyRequests}),
			want: true,
		},
		{
			name: "a busy server",
			err:  &azcore.ResponseError{StatusCode: http.StatusServiceUnavailable},
			want: true,
		},
		{
			name: "a denied request",
			err:  &azcore.ResponseError{StatusCode: http.StatusForbidden},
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
