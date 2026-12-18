package destinationtest

// Keep third-party imports to testify: go mod tidy follows this file's imports into the go.sum
// of every module whose tests import the package.
import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination"
	_ "github.com/datazip-inc/olake/destination/parquet"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestHandlerDestination(t *testing.T) {
	testCases := []struct {
		name string
		kind testhandler.DestinationKind
		// prefix is where the kind keeps one test's files in the bucket.
		prefix func(database string) string
		// write creates what the product's writer would create for the test's database.
		write func(t *testing.T, dest *testhandler.Destination)
		// entries reports what the catalog still holds for the test's database.
		entries func(t *testing.T, database string) string
		// wantErr is why Open must refuse the kind once the test binary already uses first.
		wantErr string
		first   testhandler.DestinationKind
		// belowJar runs the test from a folder below a built writer jar, which the config must name.
		belowJar bool
	}{
		{
			name:   "parquet on minio passes the writer's own check",
			kind:   ParquetMinIO,
			prefix: func(database string) string { return "parquet/" + database },
			write: func(t *testing.T, dest *testhandler.Destination) {
				_, err := destination.NewWriterPool(t.Context(), dest.Config, nil, 1)
				require.NoError(t, err)
			},
		},
		{
			name:    "a second parquet kind in one test binary is refused",
			kind:    ParquetLocal,
			wantErr: "keeps its first config",
			first:   ParquetMinIO,
		},
		{
			name:   "iceberg on a jdbc catalog",
			kind:   IcebergJDBC,
			prefix: func(database string) string { return "iceberg_jdbc/" + database },
			write: func(t *testing.T, dest *testhandler.Destination) {
				// No writer runs here, so the test creates the catalog's two tables itself, locked against a parallel run.
				_, err := psql(t.Context(), jdbcCatalogService, `DO $$ BEGIN
					PERFORM pg_advisory_xact_lock(1);
					CREATE TABLE IF NOT EXISTS iceberg_tables (
						catalog_name VARCHAR(255) NOT NULL, table_namespace VARCHAR(255) NOT NULL, table_name VARCHAR(255) NOT NULL,
						metadata_location VARCHAR(1000), previous_metadata_location VARCHAR(1000),
						PRIMARY KEY (catalog_name, table_namespace, table_name));
					CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
						catalog_name VARCHAR(255) NOT NULL, namespace VARCHAR(255) NOT NULL, property_key VARCHAR(255) NOT NULL,
						property_value VARCHAR(1000),
						PRIMARY KEY (catalog_name, namespace, property_key));
					INSERT INTO iceberg_tables VALUES ('olake_iceberg', '`+dest.Database+`', 'users', 's3a://`+bucket+`/users', NULL);
					INSERT INTO iceberg_namespace_properties VALUES ('olake_iceberg', '`+dest.Database+`', 'exists', 'true');
				END $$`)
				require.NoError(t, err)
			},
			entries: func(t *testing.T, database string) string {
				rows, err := psql(t.Context(), jdbcCatalogService,
					`SELECT table_name FROM iceberg_tables WHERE table_namespace = '`+database+`'
					 UNION ALL SELECT property_key FROM iceberg_namespace_properties WHERE namespace = '`+database+`'`)
				require.NoError(t, err)
				return rows
			},
		},
		{
			name: "iceberg through the shared writer JVM, which listens at its address",
			kind: IcebergJVM,
			prefix: func(database string) string {
				return "iceberg_jdbc/" + database
			},
			write: func(t *testing.T, _ *testhandler.Destination) {
				conn, err := net.DialTimeout("tcp", IcebergJVMAddr(), 10*time.Second)
				require.NoError(t, err)
				require.NoError(t, conn.Close())
			},
		},
		{
			name: "iceberg hands the writer the jar built above the working directory",
			kind: IcebergJDBC,
			prefix: func(database string) string {
				return "iceberg_jdbc/" + database
			},
			belowJar: true,
		},
		{
			name: "a rest namespace the test never created drops without error",
			kind: IcebergREST,
			prefix: func(database string) string {
				return "iceberg_rest/" + database
			},
		},
		{
			name:   "iceberg on a rest catalog",
			kind:   IcebergREST,
			prefix: func(database string) string { return "iceberg_rest/" + database },
			write: func(t *testing.T, dest *testhandler.Destination) {
				catalog := "http://" + restCatalogService.Addr() + "/v1/namespaces"
				header := map[string]string{"Content-Type": "application/json"}
				status, body, err := request(t.Context(), http.MethodPost, catalog, header, `{"namespace":["`+dest.Database+`"]}`)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, status, body)
				// The catalog writes the table's metadata file to MinIO itself.
				status, body, err = request(t.Context(), http.MethodPost, catalog+"/"+dest.Database+"/tables", header,
					`{"name":"users","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}}`)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, status, body)
			},
			entries: func(t *testing.T, database string) string {
				status, body, err := request(t.Context(), http.MethodGet, "http://"+restCatalogService.Addr()+"/v1/namespaces/"+database, nil, "")
				require.NoError(t, err)
				if status == http.StatusNotFound {
					return ""
				}
				return body
			},
		},
		{
			name:   "iceberg on a hive metastore",
			kind:   IcebergHive,
			prefix: func(database string) string { return "iceberg_hive/" + database + ".db" },
			write: func(t *testing.T, dest *testhandler.Destination) {
				// The metastore creates the namespace folder in MinIO itself.
				_, err := beeline(t.Context(), "CREATE DATABASE "+dest.Database+" LOCATION 's3a://"+bucket+"/iceberg_hive/"+dest.Database+".db'")
				require.NoError(t, err)
			},
			entries: func(t *testing.T, database string) string {
				listed, err := beeline(t.Context(), "SHOW DATABASES")
				require.NoError(t, err)
				require.Contains(t, listed, "default")
				if strings.Contains(listed, database) {
					return listed
				}
				return ""
			},
		},
		{
			name:   "iceberg on a glue catalog",
			kind:   IcebergGlue,
			prefix: func(database string) string { return "iceberg_glue/" + database + ".db" },
			write: func(t *testing.T, dest *testhandler.Destination) {
				status, body, err := glueCall(t.Context(), "CreateDatabase", `{"DatabaseInput":{"Name":"`+dest.Database+`"}}`)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, status, body)
				status, body, err = glueCall(t.Context(), "CreateTable", `{"DatabaseName":"`+dest.Database+`","TableInput":{"Name":"users"}}`)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, status, body)
			},
			entries: func(t *testing.T, database string) string {
				status, body, err := glueCall(t.Context(), "GetDatabase", `{"Name":"`+database+`"}`)
				require.NoError(t, err)
				if status != http.StatusOK && strings.Contains(body, "EntityNotFoundException") {
					return ""
				}
				return body
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.wantErr != "" {
				testhandler.New(t).Destination(tc.first)
				_, err := tc.kind.Open(t.Context(), t)
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			var dest *testhandler.Destination
			t.Run("test", func(t *testing.T) {
				jar := ""
				if tc.belowJar {
					root := t.TempDir()
					jar = filepath.Join(root, "olake-iceberg-java-writer.jar")
					require.NoError(t, os.WriteFile(jar, nil, 0o600))
					work := filepath.Join(root, "drivers", "s3")
					require.NoError(t, os.MkdirAll(work, 0o750))
					t.Chdir(work)
				}
				dest = testhandler.New(t).Destination(tc.kind)
				if tc.belowJar {
					require.Equal(t, jar, dest.Config.WriterConfig.(map[string]any)["sink_jar_path"])
				}
				if tc.write != nil {
					tc.write(t, dest)
				}
				// Stands in for a data file a writer left under the test's database.
				require.NoError(t, putObject(t.Context(), tc.prefix(dest.Database)+"/users/data/part.parquet", "data"))
				require.NotEmpty(t, objects(t, tc.prefix(dest.Database)))
			})
			require.Empty(t, objects(t, tc.prefix(dest.Database)), "cleanup must delete the test's files")
			if tc.entries != nil {
				require.Empty(t, tc.entries(t, dest.Database), "cleanup must drop the test's catalog entries")
			}
		})
	}
}

// objects lists what the shared bucket holds under a key prefix.
func objects(t *testing.T, prefix string) []string {
	t.Helper()
	client, err := minioClient(t.Context(), minioService)
	require.NoError(t, err)
	keys, err := listObjects(t.Context(), client, prefix)
	require.NoError(t, err)
	return keys
}

func TestIcebergKindDrop(t *testing.T) {
	testCases := []struct {
		name string
		kind testhandler.DestinationKind
		// awsProfile names a profile the AWS config files lack, so the bucket client cannot be built.
		awsProfile string
		canceled   bool
		wantErr    string
	}{
		{
			name:     "a drop cut short by its context reports the failure",
			kind:     IcebergREST,
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
		{
			name:       "a drop that cannot build its bucket client reports the failure",
			kind:       IcebergREST,
			awsProfile: "olake-absent-profile",
			wantErr:    "failed to load AWS config",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The handler's own cleanup drops the database once more, with a live context and the real config.
			database := testhandler.New(t).Destination(tc.kind).Database
			if tc.awsProfile != "" {
				absent := filepath.Join(t.TempDir(), "absent")
				t.Setenv("AWS_CONFIG_FILE", absent)
				t.Setenv("AWS_SHARED_CREDENTIALS_FILE", absent)
				t.Setenv("AWS_PROFILE", tc.awsProfile)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			require.ErrorContains(t, tc.kind.Drop(ctx, database), tc.wantErr)
		})
	}
}
