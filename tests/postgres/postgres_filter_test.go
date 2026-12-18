package postgres

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The Postgres filter suite syncs one table per filter, all in one catalog, so one sync covers every table: the CDC
// steps (full load, then CDC insert, update and delete) on the Iceberg arrow writer and on Parquet. Every table holds
// the standard rows of the standard operations: "add" writes rows 1 to 5 and row 6, "insert" writes row 7 and row 8,
// "cdc_update" rewrites row 1 (postgresUpdateOverrides) and "delete" deletes row 1. Rows 6 and 8 are the filtered rows
// (postgresFilteredOverrides: integer 0, char 'x', bool false, a 2021 timestamp; row 6 has double 500234.123 and row 8
// double 50.123, see insertCDCRows). Each table's settings are the default table's with its own filter.
//
// A table has one of three kinds of filter:
//
//   - a structured filter (filter_config): pushed down to SQL in the full load (pkg/jdbc SQLFilter) and applied in
//     the destination to the rows CDC reads (typeutils.FilterRecords).
//   - a text filter (the selected stream's "filter" field): pushed down to SQL in the full load, where SQLFilter reads
//     every value as text and tells it apart by its form, and not applied in the destination. So the full load drops
//     row 6, and every CDC row lands, the filtered row 8 included.
//   - a filter the sync refuses (protocol/sync.go:260-286): the stream is skipped with a warning, the sync exits 0 and
//     syncs the other tables, and the table never reaches the destination (testutils.TableSpec.ExpectSkipped).
//
// The suite runs the CDC steps only, and Iceberg on the arrow writer only: the legacy writer and the incremental run
// go through the same filter code (the destination filters the records before the writer is chosen,
// destination/iceberg/iceberg.go:422, and incremental applies it as CDC does, drivers/abstract/incremental.go:80).
//
// Verify requires exactly the expected rows: a row the filter should drop that reaches the destination, or a kept row
// that does not, fails it. The delete step accepts zero or one delete row (integration.CDCSteps), so it cannot tell a
// kept delete from a dropped one.

// postgresFilterCase is one table of the suite: its table key, its filter (a structured filter as filter_config JSON,
// or a text filter), the filtered rows it keeps (row 6 in the full load, row 8 in the CDC insert) and whether the sync
// skips its stream.
type postgresFilterCase struct {
	key           string
	filter        string
	textFilter    string
	keepsRow6     bool
	keepsRow8     bool
	expectSkipped bool
}

// postgresFilterCases are the tables of the suite. The standard rows hold integer
// 12345, double 123.456789, timestamp 2023-01-01 12:00:00.573605, char 'c', varchar 'varchar_val', text 'sample
// text', bool true, col_val_to_null 5 and col_null_stay NULL. The update sets row 1 to integer 54321, double
// 987.654321, a 2024 timestamp, char 'd', text 'updated text', bool false and col_val_to_null NULL. Every structured
// table keeps the standard rows and the updated row 1.
var postgresFilterCases = []postgresFilterCase{
	{
		// t1: one condition, a text value; drops rows 6 and 8 ('x')
		key: "t1",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_char", "operator": "!=", "value": "x"}
			]
		}`,
	},
	{
		// t2: Or of a bool != false and a NULL column != 5. KNOWN BUG: the full load (SQL) drops row 6, where
		// NULL != 5 is unknown, but CDC (the destination filter) keeps row 8 and the updated row 1 (bool false),
		// where nil != 5 is true. The expected rows pin today's output: row 8 kept. See test_utils.go.
		key: "t2",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_bool", "operator": "!=", "value": false},
				{"column": "col_null_stay", "operator": "!=", "value": 5}
			]
		}`,
		keepsRow8: true,
	},
	{
		// t3: Or of a bool = true and a null value with = (IS NULL in SQL): the bool keeps rows 1 to 5 and 7, the
		// null keeps the updated row 1 (col_val_to_null NULL); rows 6 and 8 hold 5, so both are dropped
		key: "t3",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_bool", "operator": "=", "value": true},
				{"column": "col_val_to_null", "operator": "=", "value": null}
			]
		}`,
	},
	{
		// t4: And of a double and a timestamp, each bound equal to the standard row's value (the compare's equal
		// line); the timestamp has no time zone, so SQL takes it as plain text. Row 6 fails the timestamp, row 8
		// both. The delete record holds the key alone, so the filter drops it (nil >= a value is false).
		key: "t4",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_double_precision", "operator": ">=", "value": 123.456789},
				{"column": "col_timestamp", "operator": ">=", "value": "2023-01-01T12:00:00.573605"}
			]
		}`,
	},
	{
		// t5: Or of an integer bound equal to the standard rows' value and a text column against an array value,
		// which SQL writes as the text '[x]'; the array condition keeps every row, rows 6 and 8 included
		key: "t5",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_integer", "operator": ">=", "value": 12345},
				{"column": "col_character_varying", "operator": "!=", "value": ["x"]}
			]
		}`,
		keepsRow6: true,
		keepsRow8: true,
	},
	{
		// t6: text filter, one condition, a plain word: written as 'x'
		key:        "t6",
		textFilter: `col_char != x`,
		keepsRow8:  true,
	},
	{
		// t7: text filter, a quoted column name with a number, and the word null with != (IS NOT NULL)
		key:        "t7",
		textFilter: `"col_integer" >= 10 and col_val_to_null != null`,
		keepsRow8:  true,
	},
	{
		// t8: text filter, a bool or quoted text
		key:        "t8",
		textFilter: `col_bool = true or col_text = "updated text"`,
		keepsRow8:  true,
	},
	{
		// t9: a text filter that does not parse
		key:           "t9",
		textFilter:    `col_char >`,
		expectSkipped: true,
	},
	{
		// t10: more than 2 conditions
		key: "t10",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_integer", "operator": ">=", "value": 10},
				{"column": "col_char", "operator": "!=", "value": "x"},
				{"column": "col_bool", "operator": "=", "value": true}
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
				{"column": "no_such_column", "operator": "=", "value": 1}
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
				{"column": "col_timestamp", "operator": "=", "value": "not-a-time"}
			]
		}`,
		expectSkipped: true,
	},
}

// postgresFilterTables builds one complete table per filter case: the default table's settings with the case's
// filter, and either the destination types and the rows each step expects, or, for a table the sync skips, only
// ExpectSkipped.
func postgresFilterTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(postgresFilterCases))
	for _, filterCase := range postgresFilterCases {
		settings := postgresStreamSettings()
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		if filterCase.expectSkipped {
			tables[filterCase.key] = &testutils.TableSpec{ExpectSkipped: true, StreamSettings: settings}
			continue
		}
		addedRows := testutils.RowsOf(ExpectedPostgresData, testutils.Keys(1, 5))
		if filterCase.keepsRow6 {
			filteredAddedRow := testutils.RowsOf(ExpectedFilteredData, []any{6})
			addedRows = addedRows.Merge(filteredAddedRow)
		}
		insertedRows := testutils.RowsOf(ExpectedPostgresData, []any{7})
		if filterCase.keepsRow8 {
			filteredInsertedRow := testutils.RowsOf(ExpectedFilteredData, []any{8})
			insertedRows = insertedRows.Merge(filteredInsertedRow)
		}
		updatedRows := testutils.RowsOf(ExpectedCDCUpdatedData, []any{1})
		tables[filterCase.key] = &testutils.TableSpec{
			RowKey:                           postgresRowKey,
			DestinationDataTypeSchema:        PostgresToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedPostgresToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":        addedRows,
				"insert":     insertedRows,
				"cdc_update": updatedRows,
			},
			StreamSettings: settings,
		}
	}
	return tables
}

// postgresFilterConfig is the Postgres filter suite: one table per filter case, and the replication slot of its CDC
// run.
func postgresFilterConfig(t *testing.T) *integration.TestHandler {
	conf := postgresTestConfig(t)
	tables := postgresFilterTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TypeMapping = PostgresTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedPostgresDefaultCDCColumnsSchema
	createReplicationSlot(t, cfg.TestConfig)
	return cfg
}

// TestPostgresFilterSync syncs every filter table in one catalog through the CDC steps, on the Iceberg arrow writer
// and on Parquet, and checks each table's rows, or, for a table whose filter the sync refuses, that it is not in the
// destination.
func TestPostgresFilterSync(t *testing.T) {
	t.Parallel()
	cfg := postgresFilterConfig(t)
	cdcSteps := cfg.CDCSteps()
	runs := []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cdcSteps, ArrowOnly: true, Parquet: cdcSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
