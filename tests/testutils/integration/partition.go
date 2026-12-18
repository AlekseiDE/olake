package integration

import (
	"maps"
	"slices"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The partition suites (tests/<driver>/<driver>_partition_test.go) sync a few tables per driver, each with its own
// partition regexes, through the common sync. Besides the driver's standard rows, each table holds one seeded row
// per column its Iceberg regex partitions on: a copy of row 1 with that column set to its seeded value, so every
// partition field has a row in a partition of its own. A wrong transform then puts a row in the wrong partition,
// which the partition checks find; with the standard rows alone every field would hold one partition.
//
// The update step moves every seeded row to the next seeded row's partitions (the last one back to row 1's), so
// every row also changes partition, which is what the update type runs (pos, dv) need.
//
// The operations below are the suites' own: each driver's partition ExecuteQuery handles them for its tables and
// passes every other operation to the driver's standard ExecuteQuery.
const (
	// PartitionAddOp seeds the source: the driver's standard rows, then the seeded rows.
	PartitionAddOp = "partition_add"
	// PartitionUpdateOp and PartitionCDCUpdateOp move every seeded row to the next seeded row's partitions. They
	// are two names for one change, so a table can expect other rows from the CDC update than from the incremental
	// one (a source that sends a placeholder for an unchanged value on CDC).
	PartitionUpdateOp    = "partition_update"
	PartitionCDCUpdateOp = "partition_cdc_update"
	// PartitionDeleteOp deletes the first seeded row.
	PartitionDeleteOp = "partition_delete"
	// PartitionIncrementalInsertOp names the rows the incremental insert step reads of the standard insert: an
	// incremental sync reads only the rows above its saved cursor, so a row inserted with a lower cursor is not read.
	PartitionIncrementalInsertOp = "partition_incremental_insert"
)

const (
	// PartitionSeedID is the row key of the first seeded row; seeded row i has key PartitionSeedID+i.
	PartitionSeedID = 100
	// PartitionMovedCursor is the cursor a moved row gets, above every earlier one, so an incremental sync reads it;
	// moved row i gets PartitionMovedCursor+i.
	PartitionMovedCursor = 3000
)

// PartitionValue is one seeded value of a partition column: Source is what the source is given (a SQL literal for a
// database, a Go value for a document, a message or a file), Expected is what the destination returns for it, nil
// when the suite does not check it.
type PartitionValue struct {
	Source   any
	Expected any
}

// PartitionRow is one seeded row: the partition columns it sets, each to its seeded value. Every other column keeps
// row 1's value.
type PartitionRow map[string]PartitionValue

// PartitionSeedColumns are the columns a table's Iceberg regex partitions on, in regex order and each once, without
// now(): the sync time, which no source row can set.
func PartitionSeedColumns(settings testutils.StreamSettings) []string {
	var columns []string
	for _, column := range settings.PartitionColumns("iceberg") {
		if column == "now()" || slices.Contains(columns, column) {
			continue
		}
		columns = append(columns, column)
	}
	return columns
}

// PartitionRows gives a table's seeded rows: one per column of PartitionSeedColumns, which sets that column alone to
// its value in seed. A column with no value in seed fails the test: without a row that sets it, every row would sit in
// one partition and the partition check could not tell a wrong transform from a right one.
func PartitionRows(t *testing.T, settings testutils.StreamSettings, seed map[string]PartitionValue) []PartitionRow {
	t.Helper()
	columns := PartitionSeedColumns(settings)
	require.NotEmpty(t, columns, "a partition table needs an Iceberg partition regex")
	rows := make([]PartitionRow, 0, len(columns))
	for _, column := range columns {
		value, ok := seed[column]
		require.Truef(t, ok, "the partition regex %q partitions on %s, which has no seeded value", settings.IcebergPartitionRegex, column)
		rows = append(rows, PartitionRow{column: value})
	}
	return rows
}

// PartitionMoveTarget is the row seeded row i moves to: the next seeded row, and for the last one none, so it goes
// back to row 1's partitions. Each moved row leaves its own partition: the column it set goes back to row 1's value,
// and the next row's column, if any, takes that row's value. A single seeded row therefore still moves.
func PartitionMoveTarget(rows []PartitionRow, i int) PartitionRow {
	if i+1 < len(rows) {
		return rows[i+1]
	}
	return nil
}

// PartitionRowExpected is base with row's columns set to their expected values: what the destination holds for a
// copy of row 1 that row sets. A column whose expected value is nil is not checked.
func PartitionRowExpected(base map[string]any, row PartitionRow) map[string]any {
	expected := maps.Clone(base)
	for column, value := range row {
		if value.Expected == nil {
			delete(expected, column)
			continue
		}
		expected[column] = value.Expected
	}
	return expected
}

// PartitionExpectedRows gives the expected seeded rows of a table, seeded row i under key(i): add is what the add step
// writes (base with the row's own value), moved what the update step leaves (base with the value of the row it moves
// to, see PartitionMoveTarget).
func PartitionExpectedRows(base map[string]any, rows []PartitionRow, key func(i int) any) (add, moved testutils.ExpectedRows) {
	add = make(testutils.ExpectedRows, len(rows))
	moved = make(testutils.ExpectedRows, len(rows))
	for i, row := range rows {
		add[key(i)] = PartitionRowExpected(base, row)
		target := PartitionMoveTarget(rows, i)
		moved[key(i)] = PartitionRowExpected(base, target)
	}
	return add, moved
}

// PartitionSeedKey is the row key of seeded row i, as an int: the key the SQL drivers' rows use.
func PartitionSeedKey(i int) any {
	return PartitionSeedID + i
}

// PartitionKeptIncrementalSteps are PartitionIncrementalSteps for a run that keeps its Iceberg tables between steps
// (an update type run: the update must replace rows the earlier steps wrote). Incremental writes both the insert and
// the update as "u", so the update step expects the inserted rows and the moved rows together, and every moved row
// must replace its old copy, in whatever partition that copy sits.
func (th *TestHandler) PartitionKeptIncrementalSteps() []SyncStep {
	steps := th.PartitionIncrementalSteps()
	update := &steps[len(steps)-1]
	inserted := th.ExpectedRowsForOperation(PartitionIncrementalInsertOp)
	update.Expected = addRows(inserted, update.Expected)
	update.VerifyNoDuplicates = true
	return steps
}

// PartitionRuns are the runs of a partition suite of a database driver: full load + CDC when the driver has CDC,
// full load + incremental, and the same again on Iceberg with update_type pos and dv, whose updates move every seeded
// row to another partition through positional deletes and deletion vectors.
func (th *TestHandler) PartitionRuns(hasCDC bool) []SyncRun {
	cdcSteps := th.PartitionCDCSteps()
	incrementalSteps := th.PartitionIncrementalSteps()
	keptIncrementalSteps := th.PartitionKeptIncrementalSteps()
	var runs []SyncRun
	if hasCDC {
		runs = append(runs, SyncRun{Mode: "cdc", SeedOp: PartitionAddOp, Iceberg: cdcSteps, Parquet: cdcSteps})
	}
	runs = append(runs, SyncRun{Mode: "incremental", SeedOp: PartitionAddOp, Iceberg: incrementalSteps, Parquet: incrementalSteps})
	for _, updateType := range []string{"pos", "dv"} {
		if hasCDC {
			runs = append(runs, SyncRun{Mode: "cdc", SeedOp: PartitionAddOp, UpdateType: updateType, Iceberg: cdcSteps})
		}
		runs = append(runs, SyncRun{Mode: "incremental", SeedOp: PartitionAddOp, UpdateType: updateType, KeepIcebergTables: true, Iceberg: keptIncrementalSteps})
	}
	return runs
}

// PartitionCDCSteps are a partition suite's full load and CDC steps: the seed read as "r", the standard insert, the
// move of every seeded row and the delete of the first seeded row.
func (th *TestHandler) PartitionCDCSteps() []SyncStep {
	return []SyncStep{
		{
			Name:     "Full-Refresh",
			OpSymbol: "r",
			Expected: th.ExpectedRowsForOperation(PartitionAddOp),
		},
		{
			Name:      "CDC - insert",
			Operation: "insert",
			UseState:  true,
			OpSymbol:  "c",
			Expected:  th.ExpectedRowsForOperation("insert"),
		},
		{
			// every moved row must replace its old copy, in whatever partition that copy sits
			Name:               "CDC - update",
			Operation:          PartitionCDCUpdateOp,
			UseState:           true,
			OpSymbol:           "u",
			Expected:           th.ExpectedRowsForOperation(PartitionCDCUpdateOp),
			VerifyNoDuplicates: true,
		},
		{
			Name:      "CDC - delete",
			Operation: PartitionDeleteOp,
			UseState:  true,
			OpSymbol:  "d",
		},
	}
}

// PartitionIncrementalSteps are a partition suite's full load and incremental steps: the seed read as "r", then the
// standard insert (the rows of PartitionIncrementalInsertOp) and the move of every seeded row, both read as "u".
func (th *TestHandler) PartitionIncrementalSteps() []SyncStep {
	return []SyncStep{
		{
			Name:     "Full-Refresh",
			OpSymbol: "r",
			Expected: th.ExpectedRowsForOperation(PartitionAddOp),
		},
		{
			Name:      "Incremental - insert",
			Operation: "insert",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  th.ExpectedRowsForOperation(PartitionIncrementalInsertOp),
		},
		{
			Name:      "Incremental - update",
			Operation: PartitionUpdateOp,
			UseState:  true,
			OpSymbol:  "u",
			Expected:  th.ExpectedRowsForOperation(PartitionUpdateOp),
		},
	}
}
