package logger

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
