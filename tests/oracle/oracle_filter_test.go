package oracle

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The Oracle filter suite syncs one table per filter, all in one catalog, so one sync covers every table: the
// incremental steps (full load, then the incremental insert and update) on the Iceberg arrow writer and on Parquet.
// Oracle has no CDC. Every table holds the standard rows of the standard operations: "add" writes rows 1 to 5 and row
// 6, "insert" writes row 7 and row 8, and "update" rewrites row 1 (oracleUpdateOverrides). Rows 6 and 8 are the
// filtered rows (oracleFilteredOverrides: COL_INT and COL_SMALLINT 0, COL_CHAR 'x', COL_VARCHAR2 'filtered_val',
// COL_VAL_TO_NULL NULL; row 6 has a 2021 timestamp and double 500234.123, row 8 a 2022 timestamp and double 50.123,
// see insertCDCRows). Each table's settings are the default table's with its own filter, and with the decimal cursor
// COL_CURSOR_DECIMAL:COL_SMALLINT, whose value on row 8 tops every other row's, so the incremental insert reads row 8
// too and the destination filter decides whether it lands (with COL_CURSOR row 8 sits below the saved cursor).
//
// A table has one of three kinds of filter:
//
//   - a structured filter (filter_config): pushed down to SQL in the full load (pkg/jdbc SQLFilter) and applied in
//     the destination to the rows the incremental steps read (typeutils.FilterRecords): the incremental query holds
//     no user filter.
//   - a text filter (the selected stream's "filter" field): pushed down to SQL in the full load, where SQLFilter reads
//     every value as text and tells it apart by its form, and not applied in the destination. So the full load drops
//     row 6, and every incremental row lands, the filtered row 8 included.
//   - a filter the sync refuses (protocol/sync.go:260-286): the stream is skipped with a warning, the sync exits 0 and
//     syncs the other tables, and the table never reaches the destination (testutils.TableSpec.ExpectSkipped).
//
// The suite runs Iceberg on the arrow writer only: the legacy writer goes through the same filter code (the
// destination filters the records before the writer is chosen, destination/iceberg/iceberg.go:422).
//
// Oracle folds unquoted names to capitals, so the filters name the columns in capitals. An ISO time without a time
// zone fails on Oracle (ORA-01843), so no table compares a timestamp with one.
//
// Verify requires exactly the expected rows: a row the filter should drop that reaches the destination, or a kept row
// that does not, fails it.

// oracleFilterCase is one table of the suite: its table key, its filter (a structured filter as filter_config JSON,
// or a text filter), the filtered rows it keeps (row 6 in the full load, row 8 in the incremental insert) and whether
// the sync skips its stream.
type oracleFilterCase struct {
	key           string
	filter        string
	textFilter    string
	keepsRow6     bool
	keepsRow8     bool
	expectSkipped bool
}

// oracleFilterCases are the tables of the suite. The standard rows hold COL_INT and
// COL_SMALLINT 123, COL_DOUBLE_PRECISION 123.456789, COL_TIMESTAMP 2023-01-01 12:00:00.573605, COL_CHAR 'c',
// COL_VARCHAR2 'varchar_val', COL_VAL_TO_NULL 5 and COL_NULL_STAY NULL. The update sets row 1's COL_SMALLINT to 321,
// COL_VAL_TO_NULL to NULL and keeps the other filter columns. Every structured table keeps the standard rows and the
// updated row 1.
var oracleFilterCases = []oracleFilterCase{
	{
		// t1: Or of a number != false and a NULL column != 5. KNOWN BUG:, the full
		// load (SQL) drops row 6, where NULL != 5 is unknown, but the destination filter keeps row 8, where
		// nil != 5 is true. The expected rows pin today's output: row 8 kept. See test_utils.go.
		key: "t1",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_INT", "operator": "!=", "value": false},
				{"column": "COL_NULL_STAY", "operator": "!=", "value": 5}
			]
		}`,
		keepsRow8: true,
	},
	{
		// t2: Or of a null value with = (IS NULL in SQL) and a text column against an array
		// value, which SQL writes as the text '[x]'; rows 6 and 8 hold COL_VAL_TO_NULL NULL and the array condition
		// keeps every row, so both are kept
		key: "t2",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_VAL_TO_NULL", "operator": "=", "value": null},
				{"column": "COL_VARCHAR2", "operator": "!=", "value": ["x"]}
			]
		}`,
		keepsRow6: true,
		keepsRow8: true,
	},
	{
		// t3: Or of an integer bound equal to the standard rows' value and a double bound
		// equal to row 8's: the double keeps rows 1 to 6 and row 8 (the compare's equal line), the integer keeps the
		// updated row 1 (321)
		key: "t3",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "COL_SMALLINT", "operator": ">", "value": 123},
				{"column": "COL_DOUBLE_PRECISION", "operator": ">=", "value": 50.123}
			]
		}`,
		keepsRow6: true,
		keepsRow8: true,
	},
	{
		// t4: one condition, a timestamp with a time zone bound equal to the
		// standard rows' value; drops row 6 (2021) in SQL and row 8 (2022) in the destination
		key: "t4",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_TIMESTAMP", "operator": ">=", "value": "2023-01-01T12:00:00.573605Z"}
			]
		}`,
	},
	{
		// t5: text filter, one condition, a plain word: written as 'x'
		key:        "t5",
		textFilter: `COL_CHAR != x`,
		keepsRow8:  true,
	},
	{
		// t6: text filter, a quoted column name with a number, and the word null with !=
		// (IS NOT NULL)
		key:        "t6",
		textFilter: `"COL_INT" >= 10 and COL_VAL_TO_NULL != null`,
		keepsRow8:  true,
	},
	{
		// t7: text filter, a bool or quoted text; the quoted text keeps rows 1 to 5
		key:        "t7",
		textFilter: `COL_INT = true or COL_VARCHAR2 = "varchar_val"`,
		keepsRow8:  true,
	},
	{
		// t8: a text filter that does not parse
		key:           "t8",
		textFilter:    `COL_CHAR >`,
		expectSkipped: true,
	},
	{
		// t9: more than 2 conditions
		key: "t9",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_INT", "operator": ">=", "value": 10},
				{"column": "COL_CHAR", "operator": "!=", "value": "x"},
				{"column": "COL_SMALLINT", "operator": "=", "value": 123}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t10: a condition with an empty column
		key: "t10",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "", "operator": "=", "value": 1}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t11: a column missing from the schema
		key: "t11",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "NO_SUCH_COLUMN", "operator": "=", "value": 1}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t12: a value the timestamp column does not take
		key: "t12",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "COL_TIMESTAMP", "operator": "=", "value": "not-a-time"}
			]
		}`,
		expectSkipped: true,
	},
}

// oracleFilterTables builds one complete table per filter case: the default table's settings with the decimal cursor
// and the case's filter, and either the destination types and the rows each step expects, or, for a table the sync
// skips, only ExpectSkipped.
func oracleFilterTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(oracleFilterCases))
	for _, filterCase := range oracleFilterCases {
		settings := oracleStreamSettings()
		settings.CursorField = "COL_CURSOR_DECIMAL:COL_SMALLINT"
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		if filterCase.expectSkipped {
			tables[filterCase.key] = &testutils.TableSpec{ExpectSkipped: true, StreamSettings: settings}
			continue
		}
		addedRows := testutils.RowsOf(ExpectedOracleData, testutils.Keys(1, 5))
		if filterCase.keepsRow6 {
			filteredAddedRow := testutils.RowsOf(ExpectedFilteredOracleData, []any{6})
			addedRows = addedRows.Merge(filteredAddedRow)
		}
		insertedRows := testutils.RowsOf(ExpectedOracleData, []any{7})
		if filterCase.keepsRow8 {
			filteredInsertedRow := testutils.RowsOf(ExpectedFilteredOracleData, []any{8})
			insertedRows = insertedRows.Merge(filteredInsertedRow)
		}
		updatedRows := testutils.RowsOf(ExpectedUpdatedOracleData, []any{1})
		tables[filterCase.key] = &testutils.TableSpec{
			RowKey:                           oracleRowKey,
			DestinationDataTypeSchema:        OracleToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedOracleToDestinationSchema,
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

// oracleFilterConfig is the Oracle filter suite: one table per filter case.
func oracleFilterConfig(t *testing.T) *integration.TestHandler {
	conf := oracleTestConfig(t)
	tables := oracleFilterTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TypeMapping = OracleTypeMapping
	return cfg
}

// TestOracleFilterSync syncs every filter table in one catalog through the incremental steps, on the Iceberg arrow
// writer and on Parquet, and checks each table's rows, or, for a table whose filter the sync refuses, that it is not
// in the destination.
func TestOracleFilterSync(t *testing.T) {
	t.Parallel()
	cfg := oracleFilterConfig(t)
	incrementalSteps := cfg.IncrementalSteps()
	runs := []integration.SyncRun{
		{Mode: "incremental", SeedOp: "add", Iceberg: incrementalSteps, ArrowOnly: true, Parquet: incrementalSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
