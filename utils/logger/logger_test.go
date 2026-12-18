package logger

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
)

// Init writes to whatever os.Stdout is when it runs, so swapping it there captures every line.
// The previous logger comes back when t ends, so later tests log as before.
func initLoggerForTest(t *testing.T, s3Mode bool) (string, func() string) {
	t.Helper()
	configFolder := t.TempDir()
	previousFolder := viper.Get(constants.ConfigFolder)
	viper.Set(constants.ConfigFolder, configFolder)
	stdoutPath := filepath.Join(t.TempDir(), "stdout.log")
	stdout, err := os.Create(stdoutPath)
	require.NoError(t, err)
	previousStdout, previousLogger := os.Stdout, logger
	os.Stdout = stdout
	Init(s3Mode)
	os.Stdout = previousStdout
	t.Cleanup(func() {
		logger = previousLogger
		viper.Set(constants.ConfigFolder, previousFolder)
		_ = stdout.Close()
	})
	return configFolder, func() string {
		data, err := os.ReadFile(stdoutPath)
		require.NoError(t, err)
		return string(data)
	}
}

func jsonLogLinesForTest(t *testing.T, output string) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		entry := map[string]any{}
		require.NoError(t, json.Unmarshal([]byte(line), &entry), "log line %q", line)
		entries = append(entries, entry)
	}
	return entries
}

func assertLoggedForTest(t *testing.T, output, wantLevel string, wantMessage any) {
	t.Helper()
	entries := jsonLogLinesForTest(t, output)
	require.Len(t, entries, 1)
	assert.Equal(t, wantLevel, entries[0]["level"])
	assert.Equal(t, wantMessage, entries[0]["message"])
}

func TestInit(t *testing.T) {
	testCases := []struct {
		name         string
		s3Mode       bool
		log          func()
		wantStdout   []map[string]any
		wantConsole  []string
		wantLogFile  []map[string]any
		wantNoLogDir bool
	}{
		{
			name:   "s3 job writes numbered json lines to stdout only",
			s3Mode: true,
			log: func() {
				Info("first")
				Warn("second")
			},
			wantStdout: []map[string]any{
				{"level": "info", "message": "first", "seq": float64(1)},
				{"level": "warn", "message": "second", "seq": float64(2)},
			},
			wantNoLogDir: true,
		},
		{
			name: "local sync writes the console and the log file",
			log: func() {
				Info("synced")
				Error("failed")
			},
			wantConsole: []string{
				"\x1b[32mINFO\x1b[0m synced",
				"\x1b[31mERROR\x1b[0m failed",
			},
			wantLogFile: []map[string]any{
				{"level": "info", "message": "synced"},
				{"level": "error", "message": "failed"},
			},
		},
		{
			name: "console colors debug and warn",
			log: func() {
				Debug("probing")
				Warn("slow")
			},
			wantConsole: []string{
				"\x1b[36mDEBUG\x1b[0m probing",
				"\x1b[33mWARN\x1b[0m slow",
			},
			wantLogFile: []map[string]any{
				{"level": "debug", "message": "probing"},
				{"level": "warn", "message": "slow"},
			},
		},
		{
			name: "structured message is json on the console and in the file",
			log: func() {
				Info(map[string]any{"type": "STATE"})
			},
			wantConsole: []string{
				`{"type":"STATE"}`,
			},
			wantLogFile: []map[string]any{
				{"level": "info", "message": map[string]any{"type": "STATE"}},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configFolder, stdout := initLoggerForTest(t, tc.s3Mode)

			tc.log()

			if tc.wantStdout != nil {
				entries := jsonLogLinesForTest(t, stdout())
				require.Len(t, entries, len(tc.wantStdout))
				for i, want := range tc.wantStdout {
					for key, value := range want {
						assert.Equal(t, value, entries[i][key], "line %d %s", i, key)
					}
				}
			}
			for _, want := range tc.wantConsole {
				assert.Contains(t, stdout(), want)
			}
			if tc.wantNoLogDir {
				assert.NoDirExists(t, filepath.Join(configFolder, "logs"))
			}
			if tc.wantLogFile != nil {
				logFiles, err := filepath.Glob(filepath.Join(configFolder, "logs", "sync_*", "olake.log"))
				require.NoError(t, err)
				require.Len(t, logFiles, 1)
				data, err := os.ReadFile(logFiles[0])
				require.NoError(t, err)
				entries := jsonLogLinesForTest(t, string(data))
				require.Len(t, entries, len(tc.wantLogFile))
				for i, want := range tc.wantLogFile {
					for key, value := range want {
						assert.Equal(t, value, entries[i][key], "line %d %s", i, key)
					}
				}
			}
		})
	}
}

func TestInfo(t *testing.T) {
	testCases := []struct {
		name         string
		values       []any
		wantMessage  any
		wantContains []string
	}{
		{
			name:        "text is the message",
			values:      []any{"sync started"},
			wantMessage: "sync started",
		},
		{
			name:        "structured value stays a json object",
			values:      []any{map[string]any{"type": "SPEC", "spec": map[string]any{"title": "Postgres"}}},
			wantMessage: map[string]any{"type": "SPEC", "spec": map[string]any{"title": "Postgres"}},
		},
		{
			name:         "every value is written",
			values:       []any{"rows synced:", 42},
			wantContains: []string{"rows synced:", "42"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Info(tc.values...)

			if tc.wantContains == nil {
				assertLoggedForTest(t, stdout(), "info", tc.wantMessage)
				return
			}
			entries := jsonLogLinesForTest(t, stdout())
			require.Len(t, entries, 1)
			assert.Equal(t, "info", entries[0]["level"])
			message, isText := entries[0]["message"].(string)
			require.True(t, isText)
			for _, want := range tc.wantContains {
				assert.Contains(t, message, want)
			}
		})
	}
}

func TestInfof(t *testing.T) {
	testCases := []struct {
		name        string
		format      string
		args        []any
		wantMessage string
	}{
		{
			name:        "verbs are filled",
			format:      "synced %d rows of %s",
			args:        []any{10, "users"},
			wantMessage: "synced 10 rows of users",
		},
		{
			name:        "format without verbs",
			format:      "sync finished",
			wantMessage: "sync finished",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Infof(tc.format, tc.args...)

			assertLoggedForTest(t, stdout(), "info", tc.wantMessage)
		})
	}
}

func TestDebug(t *testing.T) {
	testCases := []struct {
		name        string
		value       any
		wantMessage string
	}{
		{
			name:        "text",
			value:       "chunk boundaries computed",
			wantMessage: "chunk boundaries computed",
		},
		{
			name:        "error prints its text",
			value:       errors.New("stats table empty"),
			wantMessage: "stats table empty",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Debug(tc.value)

			assertLoggedForTest(t, stdout(), "debug", tc.wantMessage)
		})
	}
}

func TestDebugf(t *testing.T) {
	testCases := []struct {
		name        string
		format      string
		args        []any
		wantMessage string
	}{
		{
			name:        "verbs are filled",
			format:      "chunk %d of %d",
			args:        []any{1, 4},
			wantMessage: "chunk 1 of 4",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Debugf(tc.format, tc.args...)

			assertLoggedForTest(t, stdout(), "debug", tc.wantMessage)
		})
	}
}

func TestWarn(t *testing.T) {
	testCases := []struct {
		name        string
		value       any
		wantMessage string
	}{
		{
			name:        "text",
			value:       "retrying",
			wantMessage: "retrying",
		},
		{
			name:        "error prints its text",
			value:       errors.New("connection reset"),
			wantMessage: "connection reset",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Warn(tc.value)

			assertLoggedForTest(t, stdout(), "warn", tc.wantMessage)
		})
	}
}

func TestWarnf(t *testing.T) {
	testCases := []struct {
		name        string
		format      string
		args        []any
		wantMessage string
	}{
		{
			name:        "verbs are filled",
			format:      "retry %d of %d for %s",
			args:        []any{2, 5, "users"},
			wantMessage: "retry 2 of 5 for users",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Warnf(tc.format, tc.args...)

			assertLoggedForTest(t, stdout(), "warn", tc.wantMessage)
		})
	}
}

func TestError(t *testing.T) {
	testCases := []struct {
		name        string
		value       any
		wantMessage string
	}{
		{
			name:        "text",
			value:       "writer failed",
			wantMessage: "writer failed",
		},
		{
			name:        "error prints its text",
			value:       errors.New("commit conflict"),
			wantMessage: "commit conflict",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Error(tc.value)

			assertLoggedForTest(t, stdout(), "error", tc.wantMessage)
		})
	}
}

func TestErrorf(t *testing.T) {
	testCases := []struct {
		name        string
		format      string
		args        []any
		wantMessage string
	}{
		{
			name:        "verbs are filled",
			format:      "failed to read %s: %s",
			args:        []any{"users", errors.New("EOF")},
			wantMessage: "failed to read users: EOF",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)

			Errorf(tc.format, tc.args...)

			assertLoggedForTest(t, stdout(), "error", tc.wantMessage)
		})
	}
}

func TestStatsLogger(t *testing.T) {
	testCases := []struct {
		name          string
		threads       int64
		recordsToSync int64
		syncedRecords int64
		bytesRead     int64
		wantEstimate  bool
		// storageMode is OLAKE_STORAGE_MODE for the run; wantLogged is a line the log must hold
		storageMode string
		wantLogged  string
	}{
		{
			name:          "progress with records left has an estimate",
			threads:       3,
			recordsToSync: 100,
			syncedRecords: 40,
			bytesRead:     2048,
			wantEstimate:  true,
		},
		{
			name:          "nothing synced yet has no estimate",
			threads:       1,
			recordsToSync: 100,
			syncedRecords: 0,
			bytesRead:     0,
			wantEstimate:  false,
		},
		{
			name:          "more synced than counted has no estimate",
			threads:       1,
			recordsToSync: 10,
			syncedRecords: 40,
			bytesRead:     512,
			wantEstimate:  false,
		},
		{
			name:          "an S3 job keeps the local stats when their upload fails",
			threads:       2,
			recordsToSync: 100,
			syncedRecords: 40,
			bytesRead:     1024,
			wantEstimate:  true,
			storageMode:   constants.StorageModeS3,
			wantLogged:    "failed to upload stats.json: s3 storage not initialized",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configFolder, stdout := initLoggerForTest(t, true)
			t.Setenv(constants.EnvStorageMode, tc.storageMode)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			StatsLogger(ctx, func() (int64, int64, int64, int64) {
				return tc.threads, tc.recordsToSync, tc.syncedRecords, tc.bytesRead
			})

			var stats map[string]any
			require.Eventually(t, func() bool {
				data, err := os.ReadFile(filepath.Join(configFolder, "stats.json"))
				return err == nil && json.Unmarshal(data, &stats) == nil
			}, 10*time.Second, 20*time.Millisecond)
			cancel()
			require.Eventually(t, func() bool {
				return strings.Contains(stdout(), "Monitoring stopped")
			}, 5*time.Second, 20*time.Millisecond)

			assert.Contains(t, stdout(), tc.wantLogged)
			assert.Equal(t, float64(tc.threads), stats["Writer Threads"])
			assert.Equal(t, float64(tc.syncedRecords), stats["Synced Records"])
			assert.Equal(t, float64(tc.bytesRead), stats["Bytes Read"])
			assert.Regexp(t, `^\d+\.\d{2} rps$`, stats["Speed"])
			assert.Regexp(t, `^\d+\.\d{2}$`, stats["Seconds Elapsed"])
			if tc.wantEstimate {
				assert.Regexp(t, `^\d+\.\d{2} s$`, stats["Estimated Remaining Time"])
			} else {
				assert.Equal(t, "Not Determined", stats["Estimated Remaining Time"])
			}
		})
	}
}

// useStatsDir points the config folder at a temp dir and returns the stats.json path in it.
func useStatsDir(t *testing.T) string {
	t.Helper()
	t.Setenv(constants.EnvStorageMode, "") // no S3 upload

	previous := viper.Get(constants.ConfigFolder)
	t.Cleanup(func() { viper.Set(constants.ConfigFolder, previous) })

	dir := t.TempDir()
	viper.Set(constants.ConfigFolder, dir)
	return filepath.Join(dir, "stats.json")
}

func readStats(t *testing.T, statsPath string) map[string]any {
	t.Helper()
	content, err := os.ReadFile(statsPath)
	require.NoError(t, err)

	var stats map[string]any
	require.NoError(t, json.Unmarshal(content, &stats))
	return stats
}

func TestWriteStats(t *testing.T) {
	testCases := []struct {
		name              string
		recordsToSync     int64
		syncedRecords     int64
		expectedRemaining string
	}{
		{name: "records left to sync", recordsToSync: 150, syncedRecords: 100, expectedRemaining: "5.00 s"},
		{name: "all records synced", recordsToSync: 100, syncedRecords: 100, expectedRemaining: "0.00 s"},
		{name: "no records synced yet", recordsToSync: 100, syncedRecords: 0, expectedRemaining: "Not Determined"},
		{name: "more records synced than planned", recordsToSync: 50, syncedRecords: 100, expectedRemaining: "Not Determined"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			statsPath := useStatsDir(t)

			// fake clock, so the elapsed time is exactly 10 s
			synctest.Test(t, func(t *testing.T) {
				startTime := time.Now()
				time.Sleep(10 * time.Second)
				writeStats(t.Context(), startTime, func() (int64, int64, int64, int64) {
					return 2, tc.recordsToSync, tc.syncedRecords, 2048
				})
			})

			stats := readStats(t, statsPath)
			assert.EqualValues(t, 2, stats["Writer Threads"])
			assert.EqualValues(t, tc.syncedRecords, stats["Synced Records"])
			assert.EqualValues(t, 2048, stats["Bytes Read"])
			assert.Equal(t, "10.00", stats["Seconds Elapsed"])
			assert.Equal(t, tc.expectedRemaining, stats["Estimated Remaining Time"])
		})
	}
}

func TestStatsLoggerFlush(t *testing.T) {
	testCases := []struct {
		name          string
		runFor        time.Duration // how long the sync runs before its last records
		canceled      bool          // the sync context is canceled before the flush
		expectedTicks bool          // stats.json was already written by a tick
	}{
		{name: "sync shorter than one tick", runFor: time.Second},
		{name: "records synced after the last tick", runFor: 3 * time.Second, expectedTicks: true},
		{name: "context canceled before the flush", runFor: 3 * time.Second, canceled: true, expectedTicks: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			statsPath := useStatsDir(t)

			// fake clock, so the test doesn't wait for the 2 s ticker
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel() // stops the ticker goroutine

				var synced atomic.Int64
				synced.Store(100)
				flush := StatsLogger(ctx, func() (int64, int64, int64, int64) {
					return 1, 150, synced.Load(), synced.Load() * 10
				})

				time.Sleep(tc.runFor)
				synctest.Wait()
				synced.Store(150)

				// before the flush the last 50 records are missing
				if tc.expectedTicks {
					assert.EqualValues(t, 100, readStats(t, statsPath)["Synced Records"])
				} else {
					assert.NoFileExists(t, statsPath)
				}

				if tc.canceled {
					cancel()
					synctest.Wait()
				}
				flush()

				stats := readStats(t, statsPath)
				assert.EqualValues(t, 150, stats["Synced Records"])
				assert.EqualValues(t, 1500, stats["Bytes Read"])
			})
		})
	}
}

func TestSetupAndStartProcess(t *testing.T) {
	testCases := []struct {
		name            string
		command         []string
		wantLines       int
		wantErr         string
		wantErrContains string
	}{
		{
			name:      "ready line on stdout",
			command:   []string{"sh", "-c", "echo 'Server started on port 50051'; exec sleep 30"},
			wantLines: 1,
		},
		{
			name:      "ready line on stderr",
			command:   []string{"sh", "-c", "echo 'INFO server started on port 50051' >&2; exec sleep 30"},
			wantLines: 1,
		},
		{
			name:      "exit before ready names the status and the first stderr line",
			command:   []string{"sh", "-c", "echo 'loading catalog'; echo 'Error: catalog unreachable' >&2; sleep 1; exit 3"},
			wantLines: 2,
			wantErr:   "failed to start iceberg writer: iceberg-writer exited before ready: exit status 3: Error: catalog unreachable",
		},
		{
			name:    "clean exit before ready",
			command: []string{"sh", "-c", "exit 0"},
			wantErr: "failed to start iceberg writer: iceberg-writer exited before ready",
		},
		{
			name:            "binary that cannot start",
			command:         []string{filepath.Join(t.TempDir(), "olake-iceberg-java-writer")},
			wantErrContains: "failed to start process: fork/exec",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)
			cmd := exec.Command(tc.command[0], tc.command[1:]...)
			t.Cleanup(func() {
				if cmd.Process != nil {
					_ = cmd.Process.Kill()
				}
			})

			err := SetupAndStartProcess("iceberg-writer", cmd)

			switch {
			case tc.wantErr != "":
				assert.EqualError(t, err, tc.wantErr)
			case tc.wantErrContains != "":
				assert.ErrorContains(t, err, tc.wantErrContains)
			default:
				require.NoError(t, err)
			}
			// the readers log on after SetupAndStartProcess returns, and the next test replaces the logger
			require.Eventually(t, func() bool { return strings.Count(stdout(), "\n") == tc.wantLines }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// printedForTest returns what write prints to os.Stdout.
func printedForTest(t *testing.T, write func()) string {
	t.Helper()
	stdoutPath := filepath.Join(t.TempDir(), "printed.txt")
	stdout, err := os.Create(stdoutPath)
	require.NoError(t, err)
	previousStdout := os.Stdout
	os.Stdout = stdout
	write()
	os.Stdout = previousStdout
	require.NoError(t, stdout.Close())
	data, err := os.ReadFile(stdoutPath)
	require.NoError(t, err)
	return string(data)
}

func TestLogRequest(t *testing.T) {
	testCases := []struct {
		name         string
		method       string
		target       string
		body         string
		wantContains []string
	}{
		{
			name:         "prints the request line, host and body",
			method:       http.MethodPost,
			target:       "http://catalog.internal/v1/namespaces",
			body:         `{"namespace":["olake"]}`,
			wantContains: []string{"POST /v1/namespaces HTTP/1.1", "Host: catalog.internal", `{"namespace":["olake"]}`},
		},
		{
			name:         "a request without a body",
			method:       http.MethodGet,
			target:       "http://catalog.internal/v1/config",
			wantContains: []string{"GET /v1/config HTTP/1.1", "Host: catalog.internal"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			require.NoError(t, err)

			printed := printedForTest(t, func() { LogRequest(req) })

			for _, want := range tc.wantContains {
				assert.Contains(t, printed, want)
			}
		})
	}
}

func TestLogResponse(t *testing.T) {
	testCases := []struct {
		name         string
		status       int
		body         string
		wantContains []string
	}{
		{
			name:         "prints the status line and body",
			status:       http.StatusOK,
			body:         `{"defaults":{}}`,
			wantContains: []string{"HTTP/1.1 200 OK", `{"defaults":{}}`},
		},
		{
			name:         "an error status",
			status:       http.StatusServiceUnavailable,
			body:         "catalog restarting",
			wantContains: []string{"HTTP/1.1 503 Service Unavailable", "catalog restarting"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			recorder.WriteHeader(tc.status)
			_, err := io.WriteString(recorder, tc.body)
			require.NoError(t, err)

			printed := printedForTest(t, func() { LogResponse(recorder.Result()) })

			for _, want := range tc.wantContains {
				assert.Contains(t, printed, want)
			}
		})
	}
}

func TestFileLogger(t *testing.T) {
	testCases := []struct {
		name         string
		configFolder bool
		wantErr      string
	}{
		{
			name:         "writes the content as JSON in the config folder",
			configFolder: true,
		},
		{
			name:    "no config folder",
			wantErr: "config folder is not set",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			folder := ""
			if tc.configFolder {
				folder = t.TempDir()
			}
			previousFolder := viper.Get(constants.ConfigFolder)
			viper.Set(constants.ConfigFolder, folder)
			t.Cleanup(func() { viper.Set(constants.ConfigFolder, previousFolder) })

			err := FileLogger(map[string]int{"Synced Records": 40}, "stats", ".json")

			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			written, err := os.ReadFile(filepath.Join(folder, "stats.json"))
			require.NoError(t, err)
			assert.JSONEq(t, `{"Synced Records":40}`, string(written))
		})
	}
}

func TestFileLoggerWithPath(t *testing.T) {
	testCases := []struct {
		name     string
		content  any
		previous string
		file     string
		want     string
		wantErr  string
	}{
		{
			name:     "replaces what the file held",
			content:  map[string]string{"state": "new"},
			previous: `{"state":"older and longer"}`,
			file:     "state.json",
			want:     `{"state":"new"}`,
		},
		{
			name:    "no path",
			content: map[string]string{"state": "new"},
			wantErr: "path is not set",
		},
		{
			name:    "content that has no JSON form",
			content: make(chan int),
			file:    "state.json",
			wantErr: "failed to marshal content",
		},
		{
			name:    "a folder that does not exist",
			content: map[string]string{"state": "new"},
			file:    filepath.Join("missing", "state.json"),
			wantErr: "failed to create or open file",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			path := ""
			if tc.file != "" {
				path = filepath.Join(t.TempDir(), tc.file)
			}
			if tc.previous != "" {
				require.NoError(t, os.WriteFile(path, []byte(tc.previous), 0o600))
			}

			err := FileLoggerWithPath(tc.content, path)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			written, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, tc.want, string(written))
		})
	}
}

func TestFormatBytes(t *testing.T) {
	testCases := []struct {
		name  string
		bytes int64
		want  string
	}{
		{
			name:  "under a kilobyte stays in bytes",
			bytes: 1023,
			want:  "1023 B",
		},
		{
			name:  "exactly a kilobyte",
			bytes: 1024,
			want:  "1.00 KB",
		},
		{
			name:  "a fraction of a megabyte",
			bytes: 1536 * 1024,
			want:  "1.50 MB",
		},
		{
			name:  "gigabytes",
			bytes: 5 * 1024 * 1024 * 1024,
			want:  "5.00 GB",
		},
		{
			name:  "terabytes",
			bytes: 2 * 1024 * 1024 * 1024 * 1024,
			want:  "2.00 TB",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, FormatBytes(tc.bytes))
		})
	}
}

func TestProcessOutputReaderStartReading(t *testing.T) {
	testCases := []struct {
		name    string
		isError bool
		lines   []string
		// wantLevels is each line's log level, in order
		wantLevels []string
	}{
		{
			name:       "plain output logs as info",
			lines:      []string{"catalog loaded", "Server started on port 50051"},
			wantLevels: []string{"info", "info"},
		},
		{
			name:       "an exception and its stack trace log as errors, and the next line as info again",
			lines:      []string{"java.lang.IllegalStateException: boom", "\tat io.olake.Writer.flush(Writer.java:42)", "retrying"},
			wantLevels: []string{"error", "error", "info"},
		},
		{
			name:       "an error reader logs every line as an error",
			isError:    true,
			lines:      []string{"picked up JAVA_TOOL_OPTIONS"},
			wantLevels: []string{"error"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)
			reader, writer, err := NewProcessLogger("iceberg-writer", tc.isError)
			require.NoError(t, err)

			reader.StartReading()
			_, err = io.WriteString(writer, strings.Join(tc.lines, "\n")+"\n")
			require.NoError(t, err)
			require.NoError(t, writer.Close())

			var entries []map[string]any
			require.Eventually(t, func() bool {
				output := stdout()
				if strings.Count(output, "\n") < len(tc.lines) {
					return false
				}
				entries = jsonLogLinesForTest(t, output)
				return true
			}, 5*time.Second, 10*time.Millisecond)
			require.Len(t, entries, len(tc.lines))
			for i, entry := range entries {
				assert.Equal(t, tc.wantLevels[i], entry["level"], tc.lines[i])
				assert.Equal(t, "iceberg-writer "+tc.lines[i], entry["message"])
			}
		})
	}
}
