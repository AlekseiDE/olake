package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/types"
)

// standInCommands makes scripts the only commands the destination finds, so a test starts no JVM of its own and can kill
// no process but the ones it made. A script has its folder in $dir. The test keeps docker, which it reads tables with.
func standInCommands(t *testing.T, scripts map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	docker, err := exec.LookPath("docker")
	require.NoError(t, err)
	require.NoError(t, os.Symlink(docker, filepath.Join(dir, "docker")))
	for name, script := range scripts {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\ndir=${0%/*}\n"+script+"\n"), 0o600))
		require.NoError(t, exec.Command("chmod", "+x", path).Run())
	}
	t.Setenv("PATH", dir)
	return dir
}

// relayWriterPort connects the port the destination's JVM listens on to the JVM every test shares.
func relayWriterPort(t *testing.T) {
	t.Helper()
	listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(defaultServerPort)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	relay := func(to, from net.Conn) {
		_, _ = io.Copy(to, from)
		_ = to.Close()
	}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			jvm, err := net.Dial("tcp", destinationtest.IcebergJVMAddr())
			if err != nil {
				_ = client.Close()
				continue
			}
			go relay(jvm, client)
			go relay(client, jvm)
		}
	}()
}

// TestNewWriterPool covers the JVM the Iceberg destination starts and stops. A script stands in for java, as a real one
// would first kill whatever listens on its fixed port; what the pool sends to that port reaches the shared JVM.
func TestNewWriterPool(t *testing.T) {
	const (
		jar            = "olake-iceberg-java-writer.jar"
		credentials    = `{"type":"service_account"}`
		started        = `echo "Server started on port 50051"; `
		stopsWhenAsked = `trap 'kill $!; echo > "$dir/stopped"; exit' TERM; ` + started + `/bin/sleep 600 & wait`
		ignoresStop    = `trap '' TERM; ` + started + `exec /bin/sleep 600`
		ssFinds        = `echo 'LISTEN 0 4096 *:50051 *:* users:(("java",pid=PID,fd=5))'`
	)
	jdbc := map[string]any{"catalog_type": "jdbc", "jdbc_url": "jdbc:postgresql://catalog:5432/iceberg", "jdbc_username": "olake", "jdbc_password": "secret"}
	jdbcSettings := map[string]any{"catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog", "uri": "jdbc:postgresql://catalog:5432/iceberg", "jdbc.user": "olake", "jdbc.password": "secret"}
	testCases := []struct {
		name string
		// catalog is the catalog's part of the destination config.
		catalog map[string]any
		// java is what the JVM does once it has its settings; empty leaves java out.
		java string
		// commands find and kill the process left on the JVM's port, whose id takes the place of PID.
		commands map[string]string
		// stopNow stops the pool with a context that is already canceled.
		stopNow bool
		// wantCatalog are the JVM's settings for the catalog, and wantCredentials what its Google credentials file holds.
		wantCatalog     map[string]any
		wantCredentials string
		// wantKilled is whether the process left on the port is killed.
		wantKilled bool
		wantErr    string
	}{
		{
			name:        "starts the JVM on a JDBC catalog",
			catalog:     jdbc,
			java:        stopsWhenAsked,
			wantCatalog: jdbcSettings,
		},
		{
			name: "starts the JVM on a Glue catalog with keys of its own",
			catalog: map[string]any{
				"catalog_type":           "glue",
				"glue_additional_config": true,
				"glue_access_key":        "olake",
				"glue_secret_key":        "secret",
				"glue_endpoint":          "https://glue.example.com",
				"glue_catalog_id":        "123456789012",
				"glue_region":            "eu-west-1",
			},
			java: stopsWhenAsked,
			wantCatalog: map[string]any{
				"catalog-impl":           "org.apache.iceberg.aws.glue.GlueCatalog",
				"client.factory":         "io.olake.iceberg.OlakeAwsClientFactory",
				"glue.access-key-id":     "olake",
				"glue.secret-access-key": "secret",
				"glue.endpoint":          "https://glue.example.com",
				"glue.id":                "123456789012",
				"glue.region":            "eu-west-1",
			},
		},
		{
			name: "starts the JVM on a Hive catalog",
			catalog: map[string]any{
				"catalog_type":      "hive",
				"hive_uri":          "thrift://metastore:9083",
				"hive_clients":      5,
				"hive_sasl_enabled": true,
			},
			java: stopsWhenAsked,
			wantCatalog: map[string]any{
				"catalog-impl":                "org.apache.iceberg.hive.HiveCatalog",
				"uri":                         "thrift://metastore:9083",
				"clients":                     "5",
				"hive.metastore.sasl.enabled": "true",
				"engine.hive.enabled":         "true",
			},
		},
		{
			name: "hands the JVM a Google service account in a file that is gone once the JVM stops",
			catalog: map[string]any{
				"catalog_type":             "biglake",
				"rest_catalog_url":         "https://biglake.example.com",
				"gcp_service_account_json": credentials,
				"gcp_project_id":           "olake-project",
			},
			java: stopsWhenAsked,
			wantCatalog: map[string]any{
				"catalog-impl":                       "io.olake.iceberg.OlakeRESTCatalog",
				"uri":                                "https://biglake.example.com",
				"rest.sigv4-enabled":                 "false",
				"rest.auth.type":                     "org.apache.iceberg.gcp.auth.GoogleAuthManager",
				"header.x-goog-user-project":         "olake-project",
				"header.X-Iceberg-Access-Delegation": "vended-credentials",
				"client.region":                      "us-east-1",
			},
			wantCredentials: credentials,
		},
		{
			name:        "kills a JVM that does not stop once the context is canceled",
			catalog:     jdbc,
			java:        ignoresStop,
			stopNow:     true,
			wantCatalog: jdbcSettings,
		},
		{
			name:    "first kills the process ss finds on the JVM's port",
			catalog: jdbc,
			java:    stopsWhenAsked,
			commands: map[string]string{
				"ss":   ssFinds,
				"kill": `kill "$@"`,
			},
			wantCatalog: jdbcSettings,
			wantKilled:  true,
		},
		{
			name:    "first kills the process lsof finds on the JVM's port where there is no ss",
			catalog: jdbc,
			java:    stopsWhenAsked,
			commands: map[string]string{
				"lsof": "echo PID",
				"kill": `kill "$@"`,
			},
			wantCatalog: jdbcSettings,
			wantKilled:  true,
		},
		{
			name:    "starts the JVM when ss finds nothing on its port",
			catalog: jdbc,
			java:    stopsWhenAsked,
			commands: map[string]string{
				"ss":   "exit 0",
				"lsof": "echo PID",
				"kill": `kill "$@"`,
			},
			wantCatalog: jdbcSettings,
		},
		{
			name:    "starts the JVM when ss fails",
			catalog: jdbc,
			java:    stopsWhenAsked,
			commands: map[string]string{
				"ss":   "exit 1",
				"kill": `kill "$@"`,
			},
			wantCatalog: jdbcSettings,
		},
		{
			name:    "starts the JVM when the process on its port cannot be killed",
			catalog: jdbc,
			java:    stopsWhenAsked,
			commands: map[string]string{
				"ss":   ssFinds,
				"kill": "exit 1",
			},
			wantCatalog: jdbcSettings,
		},
		{
			name:    "a JVM that exits before it is ready fails with the error it printed",
			catalog: jdbc,
			java:    "echo 'ERROR no route to the catalog' >&2; /bin/sleep 0.2; exit 1",
			wantErr: "no route to the catalog",
		},
		{
			name: "a JVM that cannot be started leaves no credentials file behind",
			catalog: map[string]any{
				"catalog_type":             "biglake",
				"rest_catalog_url":         "https://biglake.example.com",
				"gcp_service_account_json": credentials,
			},
			wantErr: "failed to start process",
		},
		{
			name: "a catalog of no known type starts no JVM",
			catalog: map[string]any{
				"catalog_type": "unknown",
			},
			java:    stopsWhenAsked,
			wantErr: "unsupported catalog_type",
		},
		{
			name: "a config without an S3 path starts no JVM",
			catalog: map[string]any{
				"iceberg_s3_path": "",
			},
			java:    stopsWhenAsked,
			wantErr: "s3_path is required",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			table := destinationtest.NewIcebergTable(t, nil)
			ownCheckTable(t, table.Namespace, "shared")
			relayWriterPort(t)
			left := exec.Command("/bin/sleep", "600")
			require.NoError(t, left.Start())
			go func() { _ = left.Wait() }()
			t.Cleanup(func() { _ = left.Process.Kill() })
			scripts := map[string]string{}
			for command, script := range tc.commands {
				scripts[command] = strings.ReplaceAll(script, "PID", strconv.Itoa(left.Process.Pid))
			}
			if tc.java != "" {
				scripts["java"] = `printf '%s\n' "$@" >> "$dir/arguments"; /usr/bin/env > "$dir/environment"; echo $$ > "$dir/pid"; ` + tc.java
			}
			dir := standInCommands(t, scripts)
			temporary := t.TempDir()
			t.Setenv("TMPDIR", temporary)
			t.Setenv("AWS_ACCESS_KEY_ID", "from the shell")
			config := map[string]any{
				"iceberg_s3_path":      "s3a://warehouse/iceberg",
				"aws_region":           "us-east-1",
				"aws_access_key":       "storage",
				"aws_secret_key":       "storage-secret",
				"s3_endpoint":          "http://minio:9000",
				"sink_jar_path":        jar,
				"sink_rpc_server_host": "127.0.0.1",
			}
			maps.Copy(config, tc.catalog)
			stream := usersStream(table.Namespace, true, usersColumns)

			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: types.Iceberg, WriterConfig: config}, []types.StreamInterface{stream}, 10)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Empty(t, fileNames(t, temporary))
				return
			}
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			defer pool.Shutdown(ctx)
			// Two threads write through the pool's one JVM.
			for id := range int64(2) {
				writer, _, err := pool.NewWriter(t.Context(), stream, destination.WithThreadID(table.Namespace+strconv.FormatInt(id, 10)), destination.WithBackfill(true))
				require.NoError(t, err)
				require.NoError(t, writer.Push(t.Context(), userChange(id, "r"), 0))
				require.NoError(t, writer.Close(t.Context(), nil))
			}
			require.ElementsMatch(t, []map[string]any{userRow(0, "r"), userRow(1, "r")}, table.Files(t).Live)

			arguments := strings.Split(strings.TrimSpace(readFile(t, dir, "arguments")), "\n")
			require.Len(t, arguments, 6)
			require.Equal(t, []string{"-XX:+UseG1GC", "-XX:MaxRAMPercentage=75.0", "-XX:+ExitOnOutOfMemoryError", "-jar", jar}, arguments[:5])
			var settings map[string]any
			require.NoError(t, json.Unmarshal([]byte(arguments[5]), &settings))
			environment := readFile(t, dir, "environment")
			require.Contains(t, environment, "AWS_ACCESS_KEY_ID=storage\n")
			require.Contains(t, environment, "AWS_SECRET_ACCESS_KEY=storage-secret\n")
			if tc.wantCredentials != "" {
				path := settings["gcp.auth.credentials-path"].(string)
				require.Contains(t, environment, "GOOGLE_APPLICATION_CREDENTIALS="+path+"\n")
				require.Equal(t, tc.wantCredentials, readFile(t, path))
			}
			delete(settings, "gcp.auth.credentials-path")
			delete(settings, "failure-report-path")
			want := map[string]any{
				"port":                   "50051",
				"warehouse":              "s3a://warehouse/iceberg",
				"catalog-name":           "olake_iceberg",
				"table-prefix":           "",
				"write.format.default":   "parquet",
				"arrow-writer-enabled":   "false",
				"io-impl":                "org.apache.iceberg.io.ResolvingFileIO",
				"s3.client-factory-impl": "io.olake.iceberg.OlakeS3ClientFactory",
				"s3.endpoint":            "http://minio:9000",
				"s3.region":              "us-east-1",
				"s3.access-key-id":       "storage",
				"s3.secret-access-key":   "storage-secret",
				"s3.path-style-access":   "true",
				"s3.ssl-enabled":         "false",
			}
			maps.Copy(want, tc.wantCatalog)
			require.Equal(t, want, settings)
			require.Equal(t, tc.wantKilled, errors.Is(left.Process.Signal(syscall.Signal(0)), os.ErrProcessDone))

			if tc.stopNow {
				cancel()
			}
			pool.Shutdown(ctx)
			pid, err := strconv.Atoi(strings.TrimSpace(readFile(t, dir, "pid")))
			require.NoError(t, err)
			require.Eventually(t, func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }, 5*time.Second, 10*time.Millisecond)
			require.Equal(t, !tc.stopNow, slices.Contains(fileNames(t, dir), "stopped"), "the JVM was asked to stop")
			require.Empty(t, fileNames(t, temporary))
		})
	}
}

// readFile reads the file at a path given in parts.
func readFile(t *testing.T, path ...string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(path...))
	require.NoError(t, err)
	return string(data)
}

// fileNames lists the files in dir.
func fileNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}
