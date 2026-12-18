package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os/exec"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

const (
	syncTimeout                 = 5 * time.Minute
	icebergDestinationFile      = "iceberg_s3_destination.json"
	icebergArrowDestinationFile = "iceberg_s3_destination_arrow.json"

	// maxThreads is the source's max_threads every memory limit is measured with.
	maxThreads = 2

	// LimitBuffer is the headroom over the peak in the limit suggested when the peak share check fails: a peak
	// at about 83% of its limit.
	LimitBuffer = 0.20
	// DefaultMinPeakShare is the share of its limit a sync's peak must exceed unless its case sets MinPeakShare:
	// at or under it the limit is too loose.
	DefaultMinPeakShare = 0.60
	// DefaultGoBand is how far the olake Go process's peak may move from its expected value, either way, unless its
	// case sets GoBand.
	DefaultGoBand = 0.20
)

// testSizesMB are the sizes, in MB, every sync runs with in place of their defaults: the seeded tables and
// the memory limits are measured at these. Each env var mirrors one of the *TestEnv constants in olake.
var testSizesMB = map[string]int{
	"OLAKE_TEST_EFFECTIVE_PARQUET_SIZE_MB":   256, // default 2 GB
	"OLAKE_TEST_MAX_DESTINATION_BATCH_MB":    128, // default 1 GB
	"OLAKE_TEST_ARROW_DATA_FILE_SIZE_MB":     64,  // default 512 MB
	"OLAKE_TEST_ARROW_DELETE_FILE_SIZE_MB":   8,   // default 64 MB
	"OLAKE_TEST_UNAVAILABLE_VALUES_CACHE_MB": 16,  // default 128 MB
}

// TestHandler is one memory case: syncs of the table the driver has seeded, each in a container capped
// at a hardcoded limit.
type TestHandler struct {
	// TestConfig holds the tables in Tables: each one's CursorField is the cursor an
	// incremental case syncs on (the other sync modes leave it unset).
	*testutils.TestConfig
	SyncMode               string
	UseArrowWriter         bool
	BackfillMemoryLimitMiB int
	ChangesMemoryLimitMiB  int
	BackfillGoMiB          int
	ChangesGoMiB           int
	Toast                  bool
	// MinPeakShare overrides DefaultMinPeakShare, for a case whose peak swings more than the others'.
	MinPeakShare float64
	// GoBand overrides DefaultGoBand, for a case whose Go peak swings more than the others'.
	GoBand float64
}

// TestMemory runs all the backfill at backfill limit, and the sync with state with changes limit.
func (th *TestHandler) TestMemory(t *testing.T) {
	ctx := t.Context()

	err := testutils.EditJSONFile(th.GetFilePath("source.json"), func(source map[string]any) error {
		source["max_threads"] = maxThreads
		return nil
	})
	require.NoError(t, err, "failed to set max_threads in source.json")

	code, out, err := testutils.RunOlake(ctx, t, th.TestConfig, testutils.DiscoverArgs()...)
	if err != nil || code != 0 {
		t.Fatal(testutils.RenderOlakeFailure(code, err, out))
	}
	require.NoError(t, th.IsolateDestinationDB(), "failed to isolate the destination database in the catalog")
	testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
	if !testutils.KeepTestData() {
		defer testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
	}
	// Selects this case's streams only, always with normalization on, the UpdateSelectedStreams default (discover
	// leaves it off for MongoDB): the limits are measured with the writers flattening every record.
	selections := make([]testutils.StreamSelection, 0, len(th.Tables))
	for _, name := range th.TableNames() {
		selections = append(selections, testutils.StreamSelection{Name: name})
	}
	err = testutils.UpdateSelectedStreams(th.TestConfig, th.Namespace, selections)
	require.NoError(t, err, "failed to select the streams in the catalog")
	err = th.Catalog().Edit(func(doc map[string]any) error {
		for key, spec := range th.Tables {
			entry := testutils.SelectedStreamEntry(doc, th.Namespace, th.TableName(key))
			entry["sync_mode"] = th.SyncMode
			if th.SyncMode == "incremental" {
				entry["cursor_field"] = spec.CursorField
			}
		}
		return nil
	})
	require.NoErrorf(t, err, "failed to set sync_mode %s", th.SyncMode)
	th.logCatalog(t)

	if !t.Run("Backfill", func(t *testing.T) { th.runCappedSync(ctx, t, false, th.BackfillMemoryLimitMiB, th.BackfillGoMiB) }) {
		return
	}
	if th.SyncMode == "full_refresh" {
		return
	}

	th.ExecuteQuery(ctx, t, th.TestConfig, testutils.Ternary(th.Toast, "memory_toast_update", "memory_update").(string))
	t.Run("Changes", func(t *testing.T) { th.runCappedSync(ctx, t, true, th.ChangesMemoryLimitMiB, th.ChangesGoMiB) })
}

// logCatalog logs the catalog the case's syncs run with: selected_streams indented to read its settings, and each
// synced stream with its long schema on one line.
func (th *TestHandler) logCatalog(t *testing.T) {
	t.Helper()
	catalog, err := th.Catalog().Read()
	require.NoErrorf(t, err, "failed to read the catalog %s", th.Catalog())
	selected, err := json.MarshalIndent(catalog["selected_streams"], "", "  ")
	require.NoError(t, err, "failed to encode selected_streams")
	t.Logf("%s syncs with selected_streams: %s", t.Name(), selected)
	for _, name := range th.TableNames() {
		stream, err := json.Marshal(testutils.AvailableStreamEntry(catalog, th.Namespace, name))
		require.NoErrorf(t, err, "failed to encode stream %s", name)
		t.Logf("stream %s: %s", name, stream)
	}
}

// runCappedSync runs one miniature sync with --memory and --memory-swap both at limitMiB, so going over it is an
// OOM kill, and checks the olake Go process's peak against goMiB.
func (th *TestHandler) runCappedSync(ctx context.Context, t *testing.T, useState bool, limitMiB, goMiB int) {
	name := th.UniqueID()

	limit := fmt.Sprintf("%dm", limitMiB)
	// --memory and --memory-swap are used to cap the container's memory usage.
	flags := []string{"--add-host", "host.docker.internal:host-gateway", "--name", name, "--rm=false", "-d",
		"--memory", limit, "--memory-swap", limit}
	for env, sizeMB := range testSizesMB {
		flags = append(flags, "-e", fmt.Sprintf("%s=%d", env, sizeMB))
	}
	destination := testutils.Ternary(th.UseArrowWriter, icebergArrowDestinationFile, icebergDestinationFile).(string)
	syncArgs := testutils.SyncArgs(th.TestConfig, useState, destination)
	t.Logf("sync %s starts with destination %s, max_threads %d, a %d MiB limit and test sizes in MB %v",
		t.Name(), destination, maxThreads, limitMiB, testSizesMB)
	// --rm=false keeps the stopped container for the reads below; removing it frees the name for the next sync.
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	out, err := exec.CommandContext(ctx, "docker", testutils.DockerRunArgs(th.TestConfig, flags, syncArgs)...).CombinedOutput()
	require.NoErrorf(t, err, "failed to start the sync container %s: %s", name, out)

	var running, oomKilled bool
	var exitCode, peakMiB, goPeakMiB int
	deadline := time.Now().Add(syncTimeout)
	for {
		workingSet, goPeak := memoryMiB(name)
		peakMiB, goPeakMiB = max(peakMiB, workingSet), max(goPeakMiB, goPeak)
		state, err := exec.Command("docker", "inspect", "-f", "{{.State.Running}} {{.State.OOMKilled}} {{.State.ExitCode}}", name).Output()
		require.NoErrorf(t, err, "failed to inspect the sync container %s", name)
		_, err = fmt.Sscan(string(state), &running, &oomKilled, &exitCode)
		require.NoErrorf(t, err, "failed to read the state of the sync container %s: %q", name, state)
		if !running || oomKilled || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Logged on every outcome: the peaks of many runs are what the limit and its margins are set from.
	t.Logf("sync %s peaked at %d MiB, %.1f%% of its %d MiB limit (oom killed: %t); its Go process at %d MiB, expected %s",
		t.Name(), peakMiB, 100*float64(peakMiB)/float64(limitMiB), limitMiB, oomKilled, goPeakMiB,
		testutils.Ternary(goMiB > 0, fmt.Sprintf("%d MiB", goMiB), "unchecked"))

	// The failures name the sync (test, case and phase) and the case field to edit, such as BackfillGoMiB.
	phase := testutils.Ternary(useState, "Changes", "Backfill").(string)
	logs, err := exec.Command("docker", "logs", name).CombinedOutput()
	require.NoErrorf(t, err, "failed to read the logs of the sync container %s", name)
	require.Falsef(t, oomKilled, "sync %s went over its %sMemoryLimitMiB of %d MiB: a process in the container was OOM-killed\n%s",
		t.Name(), phase, limitMiB, logs)
	require.Falsef(t, running, "sync %s did not finish within %s\n%s", t.Name(), syncTimeout, logs)
	if exitCode != 0 {
		t.Fatalf("sync %s failed: %s", t.Name(), testutils.RenderOlakeFailure(exitCode, nil, logs))
	}
	if goMiB > 0 {
		goBand := testutils.Ternary(th.GoBand > 0, th.GoBand, DefaultGoBand).(float64)
		require.Greaterf(t, goPeakMiB, 0, "no peak of the Go process of sync %s was read", t.Name())
		require.LessOrEqualf(t, float64(goPeakMiB), float64(goMiB)*(1+goBand),
			"memory regression: the Go process of sync %s peaked at %d MiB, more than %.0f%% over its %sGoMiB of %d MiB",
			t.Name(), goPeakMiB, goBand*100, phase, goMiB)
		require.GreaterOrEqualf(t, float64(goPeakMiB), float64(goMiB)*(1-goBand),
			"the Go process of sync %s peaked at %d MiB, more than %.0f%% under its %sGoMiB of %d MiB: if memory use went "+
				"down on purpose, lower %sGoMiB", t.Name(), goPeakMiB, goBand*100, phase, goMiB, phase)
	}

	minPeakShare := testutils.Ternary(th.MinPeakShare > 0, th.MinPeakShare, DefaultMinPeakShare).(float64)
	require.Greaterf(t, float64(peakMiB), minPeakShare*float64(limitMiB),
		"sync %s peaked at %d MiB, at or under %.0f%% of its %sMemoryLimitMiB of %d MiB: set %sMemoryLimitMiB to %d MiB",
		t.Name(), peakMiB, minPeakShare*100, phase, limitMiB, phase, int(math.Ceil(float64(peakMiB)*(1+LimitBuffer))))
}

// memoryMiB reads the container's working set and the peak resident memory (VmHWM) of its PID 1: the olake
// Go process alone, since the JVM is a child process with memory of its own.
func memoryMiB(name string) (workingSet, goPeak int) {
	out, err := exec.Command("docker", "exec", name, "sh", "-c",
		"cat /sys/fs/cgroup/memory.current; grep '^inactive_file ' /sys/fs/cgroup/memory.stat; grep '^VmHWM' /proc/1/status").Output()
	if err != nil {
		return 0, 0
	}
	var current, inactive, goPeakKB int64
	if _, err := fmt.Sscanf(string(out), "%d\ninactive_file %d\nVmHWM: %d kB", &current, &inactive, &goPeakKB); err != nil {
		return 0, 0
	}
	// Drop the file cache the kernel frees before an OOM kill, and convert bytes to MiB.
	return int((current - inactive) >> 20), int(goPeakKB >> 10)
}
