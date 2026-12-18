package integration

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// Test2PCIntegration runs the Two-Phase Commit (2PC) failure-recovery suite against the driver image: each of the
// driver's runs through TestCommonSync, on Iceberg only (a run must give no Parquet steps). Its incremental run sets
// KeepIcebergTables: the recovery steps read the rows and the olake_2pc table property the earlier steps wrote. It
// runs apart from the happy-path integration tests, so the two can be scheduled and reported separately.
func (th *TestHandler) Test2PCIntegration(t *testing.T, runs []SyncRun) {
	t.Run("Sync", func(t *testing.T) {
		for _, run := range runs {
			require.Empty(t, run.Parquet, "the 2PC suite runs on Iceberg only, but its %s run gives Parquet steps", run.Mode)
		}
		th.TestCommonSync(t, runs)

		if testutils.KeepTestData() {
			t.Logf("keeping %s 2PC sync test data (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
			return
		}
		th.ExecuteQuery(t.Context(), t, th.TestConfig, "drop")
		t.Logf("%s 2PC sync test cleanup", th.Driver)
	})
}

// TwoPCCDCSteps are the 2PC CDC steps of a database driver. They simulate a state-save failure mid-sync: save a
// checkpoint before the CDC insert, run it, then restore the checkpoint and insert a second row (insert_2pc), so
// the driver must recover without duplicating rows. The recovery sync advances the state to the committed metadata
// LSN with a bounded sync and lands no new row; the sync after it sees the original insert and the insert_2pc rows.
func (th *TestHandler) TwoPCCDCSteps() []SyncStep {
	return th.twoPCSteps("c", twoPCStepNames{
		Insert:       "CDC - insert",
		Recovery:     "CDC - Recovery Sync",
		PostRecovery: "CDC - Post Recovery Sync",
	})
}

// TwoPCIncrementalSteps are the 2PC incremental steps. They simulate a state-save failure after the cursor
// advances: save a checkpoint before the incremental insert, run it, then restore the checkpoint and insert a
// second row (insert_2pc). The cursor must re-read the overlapping range, deduplicate the original insert via
// MERGE INTO, and surface only the net-new insert_2pc row; the sync after it sees both rows. The run keeps its
// Iceberg tables between the steps (KeepIcebergTables).
func (th *TestHandler) TwoPCIncrementalSteps() []SyncStep {
	return th.twoPCSteps("u", twoPCStepNames{
		Insert:       "Incremental - insert",
		Recovery:     "Incremental - State Save Failure Sync",
		PostRecovery: "Incremental - Post Recovery Sync",
	})
}

// twoPCStepNames are the names of the steps a database driver's 2PC run has after its full load.
type twoPCStepNames struct {
	Insert       string
	Recovery     string
	PostRecovery string
}

// twoPCSteps are the 2PC steps of a database driver in one mode: the full load, the insert a state checkpoint is
// saved before, the recovery sync after that checkpoint is restored and insert_2pc ran, and the sync after the
// recovery. opSymbol is the op type the syncs after the full load write: "c" in CDC, "u" in incremental.
func (th *TestHandler) twoPCSteps(opSymbol string, names twoPCStepNames) []SyncStep {
	// The table is never dropped between the steps, so each step expects the rows of its op type the earlier steps
	// wrote, together with the rows the sync after its operation writes.
	inserted := th.ExpectedRowsForOperation("insert")
	recovered := addRows(inserted, th.ExpectedRowsForOperation("insert_2pc"))
	postRecovery := addRows(recovered, th.ExpectedRowsForOperation("post_recovery"))
	return []SyncStep{
		{
			Name:               "Full-Refresh",
			Operation:          "",
			UseState:           false,
			OpSymbol:           "r",
			Expected:           th.ExpectedRowsForOperation("add"),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   5,
		},
		{
			Name:      names.Insert,
			Operation: "insert",
			UseState:  true,
			OpSymbol:  opSymbol,
			Expected:  inserted,
			PreSetup:  []func(*testutils.TestConfig) error{testutils.SaveStateFile},
		},
		{
			// Simulate the 2PC failure: restore the state to the checkpoint saved before the insert, insert a second
			// record, run sync. ExpectedRowCount is 1: the recovery lands only what the restored state did not cover.
			Name:               names.Recovery,
			Operation:          "insert_2pc",
			UseState:           true,
			OpSymbol:           opSymbol,
			Expected:           recovered,
			PreSetup:           []func(*testutils.TestConfig) error{testutils.RestoreStateFile},
			VerifyNoDuplicates: true,
			ExpectedRowCount:   1,
		},
		{
			// The state is consistent again: a normal sync sees the insert row and the insert_2pc row, 2 distinct
			// records by _olake_id.
			Name:               names.PostRecovery,
			Operation:          "post_recovery",
			UseState:           true,
			OpSymbol:           opSymbol,
			Expected:           postRecovery,
			VerifyNoDuplicates: true,
			ExpectedRowCount:   2,
		},
	}
}

// KafkaTwoPCSteps are Kafka's 2PC steps: the initial load, a second batch of messages, a recovery sync after
// insert_2pc, and a sync after the recovery. Kafka keeps no state checkpoint to restore, so each step checks the
// count of distinct rows the topic has reached.
func (th *TestHandler) KafkaTwoPCSteps() []SyncStep {
	// Kafka's first read and its inserts are all 'c', and the table is never dropped between the steps, so each step
	// expects every row the earlier steps wrote, together with the rows the sync after its operation writes.
	seeded := th.ExpectedRowsForOperation("add")
	inserted := addRows(seeded, th.ExpectedRowsForOperation("insert"))
	recovered := addRows(inserted, th.ExpectedRowsForOperation("insert_2pc"))
	postRecovery := addRows(recovered, th.ExpectedRowsForOperation("post_recovery"))
	return []SyncStep{
		{
			Name:               "CDC - initial load",
			Operation:          "",
			UseState:           false,
			OpSymbol:           "c",
			Expected:           seeded,
			VerifyNoDuplicates: true,
			ExpectedRowCount:   5,
		},
		{
			Name:               "CDC - insert",
			Operation:          "insert",
			UseState:           true,
			OpSymbol:           "c",
			Expected:           inserted,
			VerifyNoDuplicates: true,
			ExpectedRowCount:   10,
		},
		{
			Name:               "CDC - Recovery Sync",
			Operation:          "insert_2pc",
			UseState:           true,
			OpSymbol:           "c",
			Expected:           recovered,
			VerifyNoDuplicates: true,
			ExpectedRowCount:   11,
		},
		{
			Name:               "CDC - Post Recovery Sync",
			Operation:          "post_recovery",
			UseState:           true,
			OpSymbol:           "c",
			Expected:           postRecovery,
			VerifyNoDuplicates: true,
			ExpectedRowCount:   12,
		},
	}
}
