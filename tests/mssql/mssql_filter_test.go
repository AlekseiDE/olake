package mssql

import (
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The MSSQL filter suite syncs one table per filter, all in one catalog, so one sync covers every table: the CDC steps
// (full load, then CDC insert, update and delete) on the Iceberg arrow writer and on Parquet. Every table holds the
// standard rows of the standard operations: "add" writes rows 1 to 5 and row 6, "insert" writes row 7 and row 8,
// "cdc_update" rewrites row 1 (mssqlUpdateOverrides) and "delete" deletes row 6. Rows 6 and 8 are the filtered rows (mssqlFilteredOverrides:
// integer 0, bigint 0, real 0, bit false, varchar 'filtered_val' and a 2021 datetime2), which every filter of the
// suite drops in SQL. Each table's settings are the default table's with its own filter.
//
// A table has one of three kinds of filter:
//
//   - a structured filter (filter_config): pushed down to SQL in the full load (pkg/jdbc SQLFilter) and applied in
//     the destination to the rows CDC and incremental read (typeutils.FilterRecords).
//   - a text filter (the selected stream's "filter" field): pushed down to SQL in the full load, where SQLFilter reads
//     every value as text and tells it apart by its form, and not applied in the destination. So the full load drops
//     row 6, and every CDC row lands, the filtered row 8 included.
//   - a filter the sync refuses (protocol/sync.go:260-286): the stream is skipped with a warning, the sync exits 0 and
//     syncs the other tables, and the table never reaches the destination (testutils.TableSpec.ExpectSkipped).
//
// Iceberg runs on the arrow writer only: the legacy writer goes through the same filter code (the destination filters
// the records before the writer is chosen, destination/iceberg/iceberg.go:422).
//
// Verify requires exactly the expected rows: a row the filter should drop that reaches the destination, or a kept row
// that does not, fails it. The delete step accepts zero or one delete row (integration.CDCSteps), so it cannot tell a
// kept delete from a dropped one. The delete removes row 6, which the full load never wrote; its CDC record holds the
// whole row, so a structured filter drops it like row 8.

// mssqlFilterCase is one table of the suite: its table key, its filter (a structured filter as filter_config JSON, or
// a text filter), whether it keeps the filtered row 8 of the CDC insert, whether the sync skips its stream, and
// whether its catalog stream has no primary key. No filter of the suite keeps the filtered row 6 of the full load.
type mssqlFilterCase struct {
	key           string
	filter        string
	textFilter    string
	keepsRow8     bool
	expectSkipped bool
	noPrimaryKey  bool
}

// mssqlFilterCases are the tables of the suite. The standard rows hold int 10, bigint
// 19, real 12.5, bit 1, varchar 'varchar_val', datetime2 2023-01-01 12:00:00.573605, col_val_to_null 5 and
// col_null_stay NULL. The update sets row 1 to bigint 20, real 321.0, bit 0, varchar 'updated varchar', a 2024
// datetime2 and col_val_to_null NULL. Every structured table keeps the standard rows and the updated row 1.
var mssqlFilterCases = []mssqlFilterCase{
	{
		// t1: one condition, a time string without a zone, which SQL takes as plain text;
		// the bound equals the standard rows' value, and rows 6 and 8 hold 2021
		key: "t1",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_datetime2", "operator": ">=", "value": "2023-01-01T12:00:00.573605"}
			]
		}`,
	},
	{
		// t2: Or of a bit != false (1/0 in SQL) and a NULL column != 5.
		// KNOWN BUG:, the full load (SQL) drops row 6, where NULL != 5 is unknown, but CDC (the destination
		// filter) keeps row 8, where nil != 5 is true. The expected rows pin today's output: row 8 kept.
		key: "t2",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_bit", "operator": "!=", "value": false},
				{"column": "col_null_stay", "operator": "!=", "value": 5}
			]
		}`,
		keepsRow8: true,
	},
	{
		// t3: Or of a bit = true and a null value with = (IS NULL in SQL): the bit
		// keeps rows 1 to 5 and 7, the null keeps the updated row 1 (col_val_to_null NULL); rows 6 and 8 hold bit 0
		// and 5, so both are dropped
		key: "t3",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_bit", "operator": "=", "value": true},
				{"column": "col_val_to_null", "operator": "=", "value": null}
			]
		}`,
	},
	{
		// t4: And of a real bound equal to the standard rows' 12.5 and a varchar against an
		// array value, which SQL writes as the text '[x]'; rows 6 and 8 hold real 0, the updated row 1 321.0
		key: "t4",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_real", "operator": ">=", "value": 12.5},
				{"column": "col_varchar", "operator": "!=", "value": ["x"]}
			]
		}`,
	},
	{
		// t5: text filter, one condition, a plain word: written as 'filtered_val'
		key:        "t5",
		textFilter: `col_varchar != filtered_val`,
		keepsRow8:  true,
	},
	{
		// t6: text filter, a quoted column name with a number, and the word null with !=
		// (IS NOT NULL)
		key:        "t6",
		textFilter: `"col_int" >= 10 and col_val_to_null != null`,
		keepsRow8:  true,
	},
	{
		// t7: text filter, a bool (1/0 in SQL) or quoted text
		key:        "t7",
		textFilter: `col_bit = true or col_varchar = "updated varchar"`,
		keepsRow8:  true,
	},
	{
		// t8: a text filter that does not parse
		key:           "t8",
		textFilter:    `col_varchar >`,
		expectSkipped: true,
	},
	{
		// t9: more than 2 conditions
		key: "t9",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_int", "operator": ">=", "value": 10},
				{"column": "col_varchar", "operator": "!=", "value": "x"},
				{"column": "col_bit", "operator": "=", "value": true}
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
				{"column": "no_such_column", "operator": "=", "value": 1}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t12: a value the datetime2 column does not take
		key: "t12",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_datetime2", "operator": "=", "value": "not-a-time"}
			]
		}`,
		expectSkipped: true,
	},
	{
		// t13: no primary key in the catalog (mssqlClearFilterPrimaryKey), so the full load splits it by %%physloc%%
		// and adds the filter to the chunk query (jdbc.go:1108-1112): the MSSQL full load chunks by the catalog's
		// key (drivers/mssql/internal/backfill.go:47), so the source table keeps its key. One condition, a bigint
		// bound equal to row 7's 19: row 8 holds 0 and the updated row 1 20.
		key: "t13",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_bigint", "operator": ">=", "value": 19}
			]
		}`,
		noPrimaryKey: true,
	},
}

// mssqlFilterTables builds one complete table per filter case: the default table's settings with the case's filter,
// and either the destination types and the rows each step expects, or, for a table the sync skips, only
// ExpectSkipped.
func mssqlFilterTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(mssqlFilterCases))
	for _, filterCase := range mssqlFilterCases {
		settings := mssqlStreamSettings()
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		if filterCase.expectSkipped {
			tables[filterCase.key] = &testutils.TableSpec{ExpectSkipped: true, StreamSettings: settings}
			continue
		}
		addedRows := testutils.RowsOf(ExpectedMSSQLData, testutils.Keys(1, 5))
		insertedRows := testutils.RowsOf(ExpectedMSSQLData, []any{7})
		if filterCase.keepsRow8 {
			filteredInsertedRow := testutils.RowsOf(ExpectedFilteredMSSQLData(), []any{8})
			insertedRows = insertedRows.Merge(filteredInsertedRow)
		}
		updatedRows := testutils.RowsOf(ExpectedUpdatedMSSQLData, []any{1})
		tables[filterCase.key] = &testutils.TableSpec{
			RowKey:                           mssqlRowKey,
			DestinationDataTypeSchema:        MSSQLToDestinationSchema,
			UpdatedDestinationDataTypeSchema: MSSQLToDestinationSchema,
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

// mssqlFilterConfig is the MSSQL filter suite: one table per filter case.
func mssqlFilterConfig(t *testing.T) *integration.TestHandler {
	conf := mssqlTestConfig(t)
	tables := mssqlFilterTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TypeMapping = MSSQLTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedMSSQLDefaultCDCColumnsSchema
	return cfg
}

// mssqlClearFilterPrimaryKey is a PreSetup of the run's first step, after the catalog is rendered from
// the templates and before the first sync: it empties the source_defined_primary_key of the stream of every case
// without a primary key, as discover writes it for such a table. The template defaults an empty primary key to id.
func mssqlClearFilterPrimaryKey(cfg *testutils.TestConfig) error {
	return cfg.Catalog().Edit(func(doc map[string]interface{}) error {
		for _, filterCase := range mssqlFilterCases {
			if !filterCase.noPrimaryKey {
				continue
			}
			name := cfg.TableName(filterCase.key)
			stream := testutils.AvailableStreamEntry(doc, cfg.Namespace, name)
			if stream == nil {
				return fmt.Errorf("the catalog has no stream %s.%s", cfg.Namespace, name)
			}
			stream["source_defined_primary_key"] = []interface{}{}
		}
		return nil
	})
}

// TestMSSQLFilterSync syncs every filter table in one catalog through the CDC steps, on the Iceberg arrow writer and on
// Parquet, and checks each table's rows, or, for a table whose filter the sync refuses, that it is not in the
// destination. The full load step first drops the primary key of the tables without one from the catalog.
func TestMSSQLFilterSync(t *testing.T) {
	t.Parallel()
	cfg := mssqlFilterConfig(t)
	cdcSteps := cfg.CDCSteps()
	cdcSteps[0].PreSetup = []func(*testutils.TestConfig) error{mssqlClearFilterPrimaryKey}
	runs := []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cdcSteps, ArrowOnly: true, Parquet: cdcSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
