package integration

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
)

// TestSync runs the happy-path sync suite: the driver's runs (see TestCommonSync), then the Iceberg table index,
// Azurite and Parquet rolling tests. It seeds its catalog from the committed catalog templates instead of
// discovering one, the way the 2PC and rebalance suites do -- TestDiscover already proves the two are identical.
func (th *TestHandler) TestSync(t *testing.T, runs []SyncRun) {
	ctx := t.Context()

	th.TestCommonSync(t, runs)

	// Iceberg row-index / delete-mode tests run on the base (legacy) writer config, the one
	// the java writer's table indexer serves; IcebergWriter pins it back after the arrow runs.
	if !slices.Contains(constants.SkipCDCDrivers, constants.DriverType(th.Driver)) && hasIcebergTableIndexTest(th.Driver) {
		t.Run("Iceberg Table Index Eq to Pos Conversion", func(t *testing.T) {
			if err := th.IcebergWriter(ctx, t, false, th.testIcebergEqToPosConversion); err != nil {
				t.Fatalf("Iceberg Table Index Eq to Pos Conversion test failed: %v", err)
			}
		})
		t.Run("Iceberg Table Index Clean Table Positional", func(t *testing.T) {
			if err := th.IcebergWriter(ctx, t, false, th.testIcebergCleanTablePositionalWithPebbleIndex); err != nil {
				t.Fatalf("Iceberg Table Index Clean Table Positional test failed: %v", err)
			}
		})
		t.Run("Iceberg Table Index Rebuild Index From Scratch", func(t *testing.T) {
			if err := th.IcebergWriter(ctx, t, false, th.testIcebergRebuildIndexFromScratch); err != nil {
				t.Fatalf("Iceberg Table Index Rebuild Index From Scratch test failed: %v", err)
			}
		})
	}

	t.Run("Azurite", func(t *testing.T) {
		if err := th.testAzureBlob(ctx, t); err != nil {
			t.Fatalf("Parquet Azurite test failed: %v", err)
		}
	})

	// Asserts the writer splits bulk output into size-bounded files without losing rows. Runs
	// last: it replaces the table contents and clears the catalog's regex/filter config.
	if hasParquetRollingTest(th.Driver) {
		t.Run("Parquet Rolling", func(t *testing.T) {
			if err := th.testParquetRolling(ctx, t); err != nil {
				t.Fatalf("Parquet Rolling test failed: %v", err)
			}
		})
	}

	// 3. Clean up
	if testutils.KeepTestData() {
		t.Logf("keeping %s source data for Sync as (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
		return
	}
	th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
	t.Logf("%s sync test cleanup", th.Driver)
}

// TestCommonSync runs each of the driver's runs: its Iceberg steps on the legacy and the arrow writer, then its
// Parquet steps. Each scenario recreates and seeds the source and renders the catalog in the run's mode, with each
// table's partition regex for the scenario's destination, because the two destinations read the regex in different
// formats (see runSyncCases). It leaves the source table in place: dropping it afterwards is the caller's job, as TestSync does.
func (th *TestHandler) TestCommonSync(t *testing.T, runs []SyncRun) {
	ctx := t.Context()
	for _, run := range runs {
		if len(run.Iceberg) > 0 {
			for _, wt := range run.icebergWriters() {
				name := fmt.Sprintf("Iceberg (%s) Full load + %s tests", wt.name, run.Mode)
				if run.UpdateType != "" {
					name = fmt.Sprintf("Iceberg (%s, %s) Full load + %s tests", wt.name, run.UpdateType, run.Mode)
				}
				t.Run(name, func(t *testing.T) {
					if err := th.IcebergWriter(ctx, t, wt.useArrow, func(ctx context.Context, t *testing.T) error {
						return th.IcebergFullLoadAndSync(ctx, t, run)
					}); err != nil {
						t.Fatalf("Iceberg (%s) Full load + %s tests failed: %v", wt.name, run.Mode, err)
					}
				})
			}
		}
		if len(run.Parquet) > 0 {
			t.Run(fmt.Sprintf("Parquet Full load + %s tests", run.Mode), func(t *testing.T) {
				if err := th.ParquetFullLoadAndSync(ctx, t, run); err != nil {
					t.Fatalf("Parquet Full load + %s tests failed: %v", run.Mode, err)
				}
			})
		}
	}
}

// IcebergFullLoadAndSync seeds the source with run's SeedOp and runs its Iceberg steps in its mode on the selected
// Iceberg writer. It drops the Iceberg tables first, so rows an aborted run left cannot reach this run's verify, and
// between steps as SyncRun describes.
func (th *TestHandler) IcebergFullLoadAndSync(ctx context.Context, t *testing.T, run SyncRun) error {
	t.Logf("Starting Iceberg Full load + %s tests", run.Mode)

	testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
	th.runSyncCases(ctx, t, "iceberg", run.SeedOp, run.Mode, run.UpdateType, run.Mode == "incremental" && !run.KeepIcebergTables, run.Iceberg)

	t.Logf("Iceberg Full load + %s tests completed successfully", run.Mode)

	if testutils.KeepTestData() {
		t.Logf("keeping %s source data (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
		return nil
	}
	// Drop the Iceberg table after all tests are finished
	testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
	return nil
}

// ParquetFullLoadAndSync seeds the source with run's SeedOp and runs its Parquet steps in its mode, deleting the
// table's files before each step.
func (th *TestHandler) ParquetFullLoadAndSync(ctx context.Context, t *testing.T, run SyncRun) error {
	t.Logf("Starting Parquet Full load + %s tests", run.Mode)

	if err := testutils.DeleteParquetTables(t, th.DestinationDB, th.TableNames()); err != nil {
		return err
	}
	th.runSyncCases(ctx, t, "parquet", run.SeedOp, run.Mode, "", true, run.Parquet)

	t.Logf("Parquet Full load + %s tests completed successfully", run.Mode)
	return nil
}
