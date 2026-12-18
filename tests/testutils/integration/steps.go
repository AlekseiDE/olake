package integration

import (
	"context"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// SyncStep is one sync of a suite's step list: the source operation that runs before it (none when empty), whether
// it resumes from the last state, the op type its rows carry, and each table's expected rows, keyed by table key (nil
// for a delete). PreSetup runs on the host before the step. VerifyNoDuplicates asserts COUNT(*) equals COUNT(DISTINCT
// _olake_id) after the sync, and ExpectedRowCount, when above 0, asserts COUNT(DISTINCT _olake_id) for OpSymbol;
// both query the Iceberg tables, so a Parquet run skips them.
type SyncStep struct {
	Name               string
	Operation          string
	UseState           bool
	OpSymbol           string
	Expected           map[string]testutils.ExpectedRows
	PreSetup           []func(*testutils.TestConfig) error
	VerifyNoDuplicates bool
	ExpectedRowCount   int64
}

// SyncRun is one sync mode of a suite and the steps it runs on each destination. Mode is the catalog's sync_mode:
// cdc, strict_cdc or incremental. SeedOp is the source operation that seeds every table before the first step of
// each destination. Iceberg runs on the legacy and the arrow writer, or on the arrow writer alone when ArrowOnly is
// set; Parquet runs on Parquet. A list that is not given does not run.
//
// An incremental run drops the Iceberg tables before every step: incremental writes every step's rows as "u", so a
// kept table would hand the next step's verify the earlier step's rows too. KeepIcebergTables keeps them, for a
// suite whose steps build on the rows and table properties earlier steps wrote (2PC recovery). A cdc or strict_cdc
// run never drops between steps. Parquet always deletes its files before every step.
//
// UpdateType, when set, is the update_type ("pos" or "dv") every table's stream is selected with on the Iceberg
// runs, so the run's updates and deletes go through positional deletes or deletion vectors instead of the
// default equality deletes. Parquet has no update type and ignores it.
type SyncRun struct {
	Mode              string
	SeedOp            string
	Iceberg           []SyncStep
	ArrowOnly         bool
	KeepIcebergTables bool
	Parquet           []SyncStep
	UpdateType        string
}

// icebergWriter is an Iceberg writer a run's Iceberg steps go through.
type icebergWriter struct {
	name     string
	useArrow bool
}

// icebergWriters are the writers run's Iceberg steps go through: the legacy and the arrow writer, or the arrow
// writer alone when the run is ArrowOnly.
func (run SyncRun) icebergWriters() []icebergWriter {
	if run.ArrowOnly {
		return []icebergWriter{{"Arrow", true}}
	}
	return []icebergWriter{{"Legacy", false}, {"Arrow", true}}
}

// CDCSteps are the full load and CDC steps of a database driver.
func (th *TestHandler) CDCSteps() []SyncStep {
	return []SyncStep{
		{
			Name:      "Full-Refresh",
			Operation: "",
			UseState:  false,
			OpSymbol:  "r",
			Expected:  th.ExpectedRowsForOperation(th.seedOp()),
		},
		{
			Name:      "CDC - insert",
			Operation: "insert",
			UseState:  true,
			OpSymbol:  "c",
			Expected:  th.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "CDC - update",
			Operation: "cdc_update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  th.ExpectedRowsForOperation("cdc_update"),
		},
		{
			Name:      "CDC - delete",
			Operation: "delete",
			UseState:  true,
			OpSymbol:  "d",
			Expected:  nil,
		},
	}
}

// KafkaCDCSteps are Kafka's strict CDC steps: the first read of the seeded topic, then the updated messages, which
// Kafka writes as new messages ("c").
func (th *TestHandler) KafkaCDCSteps() []SyncStep {
	return []SyncStep{
		{
			Name:      "CDC - strict - insert",
			Operation: "",
			UseState:  false,
			OpSymbol:  "c",
			Expected:  th.ExpectedRowsForOperation(th.seedOp()),
		},
		{
			Name:      "CDC - strict - update",
			Operation: "update",
			UseState:  true,
			OpSymbol:  "c",
			Expected:  th.ExpectedRowsForOperation("update"),
		},
	}
}

// IncrementalSteps are the full load and incremental steps.
func (th *TestHandler) IncrementalSteps() []SyncStep {
	return []SyncStep{
		{
			Name:      "Full-Refresh",
			Operation: "",
			UseState:  false,
			OpSymbol:  "r",
			Expected:  th.ExpectedRowsForOperation(th.seedOp()),
		},
		{
			Name:      "Incremental - insert",
			Operation: "insert",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  th.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "Incremental - update",
			Operation: "update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  th.ExpectedRowsForOperation("update"),
		},
	}
}

// UpsertSteps are the strict CDC steps of an upsert stream: the first read of the seeded topic, the update
// (updateOp), and, with tombstone, the delete a tombstone message makes. The first upserted insert is read back as
// insertOpSymbol: "c" on Iceberg, "u" on Parquet.
func (th *TestHandler) UpsertSteps(insertOpSymbol, updateOp string, tombstone bool) []SyncStep {
	steps := []SyncStep{
		{
			Name:      "CDC - strict - insert",
			Operation: "",
			UseState:  false,
			OpSymbol:  insertOpSymbol,
			Expected:  th.ExpectedRowsForOperation(th.seedOp()),
		},
		{
			Name:      "CDC - strict - update",
			Operation: updateOp,
			UseState:  true,
			OpSymbol:  "u",
			Expected:  th.ExpectedRowsForOperation(updateOp),
		},
	}
	if tombstone {
		steps = append(steps, SyncStep{
			Name:      "CDC - strict - delete",
			Operation: "upsert_tombstone",
			UseState:  true,
			OpSymbol:  "d",
			Expected:  nil,
		})
	}
	return steps
}

// runSyncCases recreates the source and seeds it with seedOp, renders the catalog with each table's settings for
// destination ("iceberg" or "parquet", see resetCatalog), sets every stream to syncMode (see updateStreamsConfig) and
// runs steps in order against destination.
// syncMode is cdc, strict_cdc or incremental. updateType ("pos" or "dv"), when set, is written to every table's
// stream after the catalog is rendered; empty keeps each table's own update type.
//
// Each step runs its PreSetup, evolves the schema before an "update" (unless the suite skips it), clears the
// destination first when clearEachCase is set, syncs and verifies (as CDC under cdc and strict_cdc, except the
// Full-Refresh step), and checks for duplicates when the step asks. A failed step stops the steps after it (see
// scenarioState.runCase): each builds on the state the failed one never wrote.
func (th *TestHandler) runSyncCases(ctx context.Context, t *testing.T, destination, seedOp, syncMode, updateType string, clearEachCase bool, steps []SyncStep) {
	require.NotEmpty(t, seedOp, "a %s run needs the operation that seeds the source", syncMode)
	th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
	th.ExecuteQuery(ctx, t, th.TestConfig, "create")
	th.ExecuteQuery(ctx, t, th.TestConfig, seedOp)
	if syncMode != "cdc" && syncMode != "strict_cdc" && syncMode != "incremental" {
		t.Fatalf("sync mode %q is none of cdc, strict_cdc and incremental", syncMode)
	}
	th.resetCatalog(t, destination)
	require.NoError(t, th.updateStreamsConfig(syncMode), "failed to set sync mode %s in the catalog", syncMode)
	if updateType != "" {
		require.NoError(t, th.setUpdateTypes(updateType), "failed to set update type %s in the catalog", updateType)
	}
	isCDC := syncMode != "incremental"

	scenario := th.newScenario()
	for _, tc := range steps {
		if scenario.runCase(t, tc.Name, func(t *testing.T) {
			for _, preSetup := range tc.PreSetup {
				if err := preSetup(th.TestConfig); err != nil {
					t.Fatalf("%s pre-sync setup failed: %v", tc.Name, err)
				}
			}

			// schema evolution
			if (tc.Operation == "update" || tc.Operation == "cdc_update") && !th.SkipSchemaEvolution {
				th.ExecuteQuery(ctx, t, th.TestConfig, "evolve-schema")
			}

			if clearEachCase {
				if destination == "parquet" {
					if err := th.deleteParquetFiles(t, scenario.active()); err != nil {
						t.Fatalf("Failed to delete parquet files before %s: %v", tc.Name, err)
					}
				} else {
					testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
				}
			}

			if err := th.runSyncAndVerify(
				ctx,
				t,
				scenario,
				tc.UseState,
				destination,
				tc.Operation,
				tc.OpSymbol,
				tc.Expected,
				isCDC && tc.Name != "Full-Refresh",
			); err != nil {
				t.Fatalf("%s test failed: %v", tc.Name, err)
			}

			// a run shares its steps between Iceberg and Parquet (PartitionRuns gives the same CDC steps to both), and
			// Parquet has no Iceberg table, so the duplicate check runs on Iceberg only
			if tc.VerifyNoDuplicates && destination != "parquet" {
				VerifyIcebergTablesNoDuplicates(ctx, t, scenario.activeTableNames(), th.DestinationDB, tc.OpSymbol, tc.ExpectedRowCount)
			}
		}) {
			break
		}
	}
}
