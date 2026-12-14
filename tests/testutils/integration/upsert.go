package integration

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

type Upsert struct {
	Name      string
	Operation string
	UseState  bool
	OpSymbol  string
	Expected  map[string]map[string]interface{} // table key to that table's expected row
}

// RunUpsertIceberg seeds a Kafka upsert stream's topic with seedOp and runs steps as Arrow Iceberg sync+verify rounds.
func (th *TestHandler) RunUpsertIceberg(t *testing.T, seedOp string, steps []Upsert) {
	ctx := t.Context()

	if err := th.IsolateDestinationDB(); err != nil {
		t.Fatalf("failed to isolate the destination database in the catalog: %s", err)
	}
	if err := setStreamsUpsert(th.TestConfig, th.Namespace, th.TableNames(), th.DedupKeys); err != nil {
		t.Fatalf("failed to set stream upsert: %s", err)
	}
	if err := th.selectTablesWith(th.tables(), false); err != nil {
		t.Fatalf("failed to update the catalog: %s", err)
	}

	if err := th.IcebergWriter(ctx, t, true, func(ctx context.Context, t *testing.T) error {
		testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
		th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
		th.ExecuteQuery(ctx, t, th.TestConfig, "create")
		th.ExecuteQuery(ctx, t, th.TestConfig, seedOp)
		if err := os.RemoveAll(th.tableIndexHostDir()); err != nil {
			return fmt.Errorf("failed to clear table index: %w", err)
		}

		scenario := th.newScenario()
		for _, tc := range steps {
			if err := th.runSyncAndVerify(ctx, t, scenario, tc.UseState, "iceberg", tc.Operation, tc.OpSymbol, tc.Expected, true); err != nil {
				return fmt.Errorf("%s: %w", tc.Name, err)
			}
		}
		testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
		return nil
	}); err != nil {
		t.Fatalf("upsert iceberg: %v", err)
	}
}

// RunUpsertIcebergExpectFail seeds the topic with seedOp and asserts the first Arrow Iceberg sync fails with wantErr.
func (th *TestHandler) RunUpsertIcebergExpectFail(t *testing.T, seedOp, wantErr string) {
	ctx := t.Context()

	if err := th.IsolateDestinationDB(); err != nil {
		t.Fatalf("failed to isolate the destination database in the catalog: %s", err)
	}
	if err := setStreamsUpsert(th.TestConfig, th.Namespace, th.TableNames(), th.DedupKeys); err != nil {
		t.Fatalf("failed to set stream upsert: %s", err)
	}
	if err := th.selectTablesWith(th.tables(), false); err != nil {
		t.Fatalf("failed to update the catalog: %s", err)
	}

	if err := th.IcebergWriter(ctx, t, true, func(ctx context.Context, t *testing.T) error {
		testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
		th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
		th.ExecuteQuery(ctx, t, th.TestConfig, "create")
		th.ExecuteQuery(ctx, t, th.TestConfig, seedOp)
		if err := os.RemoveAll(th.tableIndexHostDir()); err != nil {
			return fmt.Errorf("failed to clear table index: %w", err)
		}
		return th.runSyncAndVerify(ctx, t, th.newScenario(), false, "iceberg", "", "c", th.ExpectedData(), true)
	}); err == nil {
		t.Fatalf("sync must fail (%s)", wantErr)
	} else if !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("expected %q, got: %v", wantErr, err)
	}
}

// setStreamsUpsert runs setStreamUpsert on each named table and stops at the first error.
func setStreamsUpsert(cfg *testutils.TestConfig, namespace string, tables []string, dedupKeys []string) error {
	for _, table := range tables {
		if err := setStreamUpsert(cfg, namespace, table, dedupKeys); err != nil {
			return fmt.Errorf("failed to set upsert on %s: %w", table, err)
		}
	}
	return nil
}

func setStreamUpsert(cfg *testutils.TestConfig, namespace, table string, dedupKeys []string) error {
	if len(dedupKeys) == 0 {
		return fmt.Errorf("upsert mode requires at least one dedup key")
	}
	keys := make([]interface{}, 0, len(dedupKeys))
	for _, k := range dedupKeys {
		keys = append(keys, k)
	}
	return editSelectedStream(cfg, namespace, table, func(entry map[string]interface{}) {
		entry["append_mode"] = false
		entry["dedup_keys"] = keys
	})
}
