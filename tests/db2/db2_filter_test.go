package db2

import (
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The DB2 filter suite syncs one table per filter, all in one catalog, so one sync covers every table. DB2 has no
// CDC, so the suite runs the incremental steps (full load, then the incremental insert and update) on the Iceberg
// arrow writer and on Parquet. Every table holds the standard rows of the standard operations: "add" writes rows 1
// to 5 and row 6, "insert" writes row 7 and row 8, and "update" rewrites row 1 (db2UpdateOverrides). Rows 6 and 8
// are the filtered rows (db2FilteredOverrides: integer and smallint 0, char 'x', bool false, col_val_to_null NULL;
// row 6 has double 500234.123 and a 2021 timestamp, row 8 double 50.123 and a 2022 timestamp, see insertTestData and
// insertCDCRows). Each table's settings are the default table's with its own filter, and the cursor
// COL_CURSOR_DECIMAL:COL_TIMESTAMP, under which the incremental insert reads both row 7 and row 8 (row 8's decimal
// cursor tops every other row's) and the update reads row 1 (its decimal cursor is NULL and its timestamp is the
// newest).
//
// A table has one of three kinds of filter:
//
//   - a structured filter (filter_config): pushed down to SQL in the full load (pkg/jdbc SQLFilter) and applied in
//     the destination to the rows the incremental sync reads (typeutils.FilterRecords, drivers/abstract/incremental.go
//     WithApplyFilter), since the incremental query carries no filter (jdbc.BuildIncrementalQuery).
//   - a text filter (the selected stream's "filter" field): pushed down to SQL in the full load, where SQLFilter reads
//     every value as text and tells it apart by its form, and not applied in the destination. So the full load drops
//     row 6, and every incremental row lands, the filtered row 8 included.
//   - a filter the sync refuses (protocol/sync.go:260-286): the stream is skipped with a warning, the sync exits 0 and
//     syncs the other tables, and the table never reaches the destination (testutils.TableSpec.ExpectSkipped).
//
// The suite runs Iceberg on the arrow writer only: the legacy writer goes through the same filter code (the
// destination filters the records before the writer is chosen, destination/iceberg/iceberg.go:422).
//
// t4's catalog stream has no primary key (db2FilterDropPrimaryKeys), so its full load reads RID chunks with the
// filter (jdbc.DB2RidChunkScanQuery): the DB2 full load chunks by the catalog's key
// (drivers/db2/internal/backfill.go:40), so the source table keeps its key and t4 syncs in the same catalog as the
// other tables. It is a table of this suite only, not of TestDB2Sync, so the RID chunk query without a filter (the Azurite full load of TestDB2Sync) is left to
// the tables TestDB2Sync already has.
//
// Verify requires exactly the expected rows: a row the filter should drop that reaches the destination, or a kept row
// that does not, fails it.

// db2FilterCase is one table of the suite: its table key, its filter (a structured filter as filter_config JSON, or a
// text filter), which rows it keeps (the standard rows 1 to 5 and 7, the filtered row 6 in the full load, the
// filtered row 8 in the incremental insert), whether its catalog stream has no primary key and whether the sync skips
// its stream. Every kept table keeps the updated row 1.
type db2FilterCase struct {
	key               string
	filter            string
	textFilter        string
	dropsStandardRows bool
	keepsRow6         bool
	keepsRow8         bool
	noPrimaryKey      bool
	expectSkipped     bool
}

// db2FilterCases are the tables of the suite. The standard rows hold int and smallint
// 123, double 123.456789, timestamp 2023-01-01 12:00:00.573605, char 'c', varchar 'varchar_val', bool true,
// col_val_to_null 5, and col_null_stay and col_null_bool NULL. The update sets row 1 to smallint 321, a 2024
// timestamp, col_val_to_null NULL and col_null_bool false; its char, varchar and bool stay.
var db2FilterCases = []db2FilterCase{
	{
		// t1: one condition, a text value; drops rows 6 and 8 ('x')
		key: "t1",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_CHAR", "operator": "!=", "value": "x"}
			]
		}`,
	},
	{
		// t2: Or of a bool != false and a NULL column != 5. KNOWN BUG: the full
		// load (SQL) drops row 6, where NULL != 5 is unknown, but the incremental sync (the destination filter) keeps
		// row 8, where nil != 5 is true. The expected rows pin today's output: row 8 kept.
		key: "t2",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_BOOL", "operator": "!=", "value": false},
				{"column": "COL_NULL_STAY", "operator": "!=", "value": 5}
			]
		}`,
		keepsRow8: true,
	},
	{
		// t3: Or of a NULL bool = true and a null value with = (IS NULL in SQL):
		// the standard rows hold NULL and 5, so they are dropped; rows 6 and 8 and the updated row 1 hold
		// col_val_to_null NULL, so they are kept
		key: "t3",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_NULL_BOOL", "operator": "=", "value": true},
				{"column": "COL_VAL_TO_NULL", "operator": "=", "value": null}
			]
		}`,
		dropsStandardRows: true,
		keepsRow6:         true,
		keepsRow8:         true,
	},
	{
		// t4: no primary key in the catalog, so the full load reads RID chunks with the
		// filter. Or of a smallint above the standard rows' 123 (only the updated row 1, 321) and a double bound equal
		// to row 8's 50.123: every row is kept, row 6 (500234.123) and row 8 included
		key: "t4",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_SMALLINT", "operator": ">", "value": 123},
				{"column": "COL_DOUBLE", "operator": ">=", "value": 50.123}
			]
		}`,
		keepsRow6:    true,
		keepsRow8:    true,
		noPrimaryKey: true,
	},
	{
		// t5: And of a timestamp bound equal to the standard rows' value (no time zone) and
		// a text column against an array value, which SQL writes as the text '[x]'. Rows 6 and 8 fail the timestamp.
		key: "t5",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_TIMESTAMP", "operator": ">=", "value": "2023-01-01T12:00:00.573605"},
				{"column": "COL_VARCHAR", "operator": "!=", "value": ["x"]}
			]
		}`,
	},
	{
		// t6: text filter, one condition, a plain word: written as 'x'
		key:        "t6",
		textFilter: `COL_CHAR != x`,
		keepsRow8:  true,
	},
	{
		// t7: text filter, a quoted column name with a number, and the word null with != (IS
		// NOT NULL)
		key:        "t7",
		textFilter: `"COL_INT" >= 10 and COL_VAL_TO_NULL != null`,
		keepsRow8:  true,
	},
	{
		// t8: text filter, a bool or quoted text
		key:        "t8",
		textFilter: `COL_BOOL = true or COL_VARCHAR = "varchar_val"`,
		keepsRow8:  true,
	},
	{
		// t9: a text filter that does not parse
		key:           "t9",
		textFilter:    `COL_CHAR >`,
		expectSkipped: true,
	},
	{
		// t10: more than 2 conditions
		key: "t10",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_INT", "operator": ">=", "value": 10},
				{"column": "COL_CHAR", "operator": "!=", "value": "x"},
				{"column": "COL_BOOL", "operator": "=", "value": true}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t11: a condition with an empty column
		key: "t11",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "", "operator": "=", "value": 1}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t12: a column missing from the schema
		key: "t12",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "NO_SUCH_COLUMN", "operator": "=", "value": 1}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t13: a value the timestamp column does not take
		key: "t13",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_TIMESTAMP", "operator": "=", "value": "not-a-time"}
			]
		}`,
		expectSkipped: true,
	},
}

// db2FilterTables builds one complete table per filter case: the default table's settings with the decimal cursor
// and the case's filter, and either the destination types and the rows each step expects, or, for a table the sync
// skips, only ExpectSkipped.
func db2FilterTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(db2FilterCases))
	for _, filterCase := range db2FilterCases {
		settings := db2StreamSettings()
		settings.CursorField = "COL_CURSOR_DECIMAL:COL_TIMESTAMP"
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		if filterCase.expectSkipped {
			tables[filterCase.key] = &testutils.TableSpec{ExpectSkipped: true, StreamSettings: settings}
			continue
		}
		addedRows := testutils.ExpectedRows{}
		insertedRows := testutils.ExpectedRows{}
		if !filterCase.dropsStandardRows {
			addedRows = testutils.RowsOf(ExpectedDB2Data, testutils.Keys(1, 5))
			insertedRows = testutils.RowsOf(ExpectedDB2Data, []any{7})
		}
		if filterCase.keepsRow6 {
			filteredAddedRow := testutils.RowsOf(ExpectedFilteredDB2Data, []any{6})
			addedRows = addedRows.Merge(filteredAddedRow)
		}
		if filterCase.keepsRow8 {
			filteredInsertedRow := testutils.RowsOf(ExpectedFilteredDB2Data, []any{8})
			insertedRows = insertedRows.Merge(filteredInsertedRow)
		}
		updatedRows := testutils.RowsOf(ExpectedUpdatedDB2Data, []any{1})
		tables[filterCase.key] = &testutils.TableSpec{
			RowKey:                           db2RowKey,
			DestinationDataTypeSchema:        DB2ToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedDB2ToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":    addedRows,
				"insert": insertedRows,
				"update": updatedRows,
			},
			StreamSettings: settings,
		}
	}
	return tables
}

// db2FilterDropPrimaryKeys empties source_defined_primary_key in the catalog stream of every case without a primary
// key, before the first sync of each destination. The catalog template declares ID on every stream, and the DB2 full
// load chunks by the catalog's key: without this edit it would read the table by id chunks instead of RID chunks.
func db2FilterDropPrimaryKeys(conf *testutils.TestConfig) error {
	catalog := conf.Catalog()
	return catalog.Edit(func(doc map[string]any) error {
		for _, filterCase := range db2FilterCases {
			if !filterCase.noPrimaryKey {
				continue
			}
			tableName := conf.TableName(filterCase.key)
			streamName := testutils.NormalizeStreamName(conf.Driver, tableName)
			stream := testutils.AvailableStreamEntry(doc, conf.Namespace, streamName)
			if stream == nil {
				return fmt.Errorf("stream %q not found in namespace %q of %s", streamName, conf.Namespace, catalog)
			}
			stream["source_defined_primary_key"] = []any{}
		}
		return nil
	})
}

// db2FilterConfig is the DB2 filter suite: one table per filter case.
func db2FilterConfig(t *testing.T) *integration.TestHandler {
	conf := db2TestConfig(t)
	tables := db2FilterTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TypeMapping = DB2TypeMapping
	return cfg
}

// TestDB2FilterSync syncs every filter table in one catalog through the incremental steps, on the Iceberg arrow
// writer and on Parquet, and checks each table's rows, or, for a table whose filter the sync refuses, that it is not
// in the destination. The full load step first drops the primary key of the tables without one from the catalog.
func TestDB2FilterSync(t *testing.T) {
	t.Parallel()
	cfg := db2FilterConfig(t)
	incrementalSteps := cfg.IncrementalSteps()
	incrementalSteps[0].PreSetup = []func(*testutils.TestConfig) error{db2FilterDropPrimaryKeys}
	runs := []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: incrementalSteps, ArrowOnly: true, Parquet: incrementalSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
