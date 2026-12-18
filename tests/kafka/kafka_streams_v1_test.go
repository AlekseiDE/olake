package kafka

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// Streams v1 (--catalog / streams.json) coverage, run alongside the streams v2 suites.
// Delete this file when streams v1 support is removed.

func TestKafkaStreamsV1Discover(t *testing.T) {
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			format.newTestHandler(t, testutils.WithStreamsV1()).TestDiscover(t)
		})
	}
}

func TestKafkaStreamsV1Sync(t *testing.T) {
	t.Parallel()
	for _, format := range kafkaFormats {
		t.Run(format.name, func(t *testing.T) {
			t.Parallel()
			cfg := format.newSyncTestHandler(t, testutils.WithStreamsV1())
			cfg.TestSync(t, []integration.SyncRun{
				{Mode: "strict_cdc", SeedOp: "add", Iceberg: cfg.KafkaCDCSteps(), Parquet: cfg.KafkaCDCSteps()},
			})
		})
	}
}
