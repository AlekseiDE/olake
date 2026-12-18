package db2

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// Streams v1 (--catalog / streams.json) coverage, run alongside the streams v2 suites.
// Delete this file when streams v1 support is removed.

func TestDB2StreamsV1Discover(t *testing.T) {
	db2BaseConfig(t, testutils.WithStreamsV1()).TestDiscover(t)
}

func TestDB2StreamsV1Sync(t *testing.T) {
	t.Parallel()
	cfg := db2SyncConfig(t, setDB2ExpectedRows, testutils.WithStreamsV1())
	cfg.TestSync(t, []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: cfg.IncrementalSteps(), Parquet: cfg.IncrementalSteps()},
	})
}
