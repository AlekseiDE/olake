package mysql

import (
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The MySQL filter suite syncs one table per filter, all in one catalog, so one sync covers every table: the CDC steps
// (full load, then CDC insert, update and delete) on the Iceberg arrow writer and on Parquet. Every table holds the
// standard rows of the standard operations: "add" writes rows 1 to 5 and the filtered row 998, "insert" writes row 6 and the
// filtered row 999, the update rewrites row 1 (mysqlUpdateOverrides, after the schema evolution) and "delete"
// deletes row 1. Rows 998 and 999 are the filtered rows (mysqlFilteredOverrides: integers 0, char 'x', is_active
// 0, text 'filtered text', a 2021 created_timestamp and NULL in col_val_to_null and col_null_stay; row 998 also
// has price_double 500234.123 and row 999 price_double 50.123, see insertTestData). Each table's settings are the
// default table's with its own filter.
//
// A table has one of three kinds of filter:
//
//   - a structured filter (filter_config): pushed down to SQL in the full load (pkg/jdbc SQLFilter) and applied in
//     the destination to the rows CDC and incremental read (typeutils.FilterRecords).
//   - a text filter (the selected stream's "filter" field): pushed down to SQL in the full load, where SQLFilter reads
//     every value as text and tells it apart by its form, and not applied in the destination. So the full load drops
//     row 998, and every CDC row lands, the filtered row 999 included.
//   - a filter the sync refuses (protocol/sync.go:260-286): the stream is skipped with a warning, the sync exits 0 and
//     syncs the other tables, and the table never reaches the destination (testutils.TableSpec.ExpectSkipped).
//
// Iceberg runs on the arrow writer only: the legacy writer goes through the same filter code (the destination filters
// the records before the writer is chosen, destination/iceberg/iceberg.go:422).
//
// Verify requires exactly the expected rows: a row the filter should drop that reaches the destination, or a kept row
// that does not, fails it. The delete step accepts zero or one delete row (integration.CDCSteps), so it cannot tell a
// kept delete from a dropped one.

// mysqlFilterCase is one table of the suite: its table key, its filter (a structured filter as filter_config JSON,
// or a text filter), the filtered rows it keeps (row 998 in the full load, row 999 in the CDC insert), whether the
// sync skips its stream, and whether its catalog stream has no primary key.
type mysqlFilterCase struct {
	key           string
	filter        string
	textFilter    string
	keepsRow998   bool
	keepsRow999   bool
	expectSkipped bool
	noPrimaryKey  bool
}

// mysqlFilterCases are the tables of the suite. The standard rows hold id_int 100,
// price_double 123.456, created_timestamp 2023-01-01 12:00:00.573605, name_char 'c', name_text 'text_val',
// is_active 1, col_val_to_null 5 and col_null_stay NULL. The update sets row 1 to id_int 200, price_double 654.321,
// a 2024 created_timestamp, name_char 'X', name_text 'updated text', is_active 0 and col_val_to_null NULL. Every
// structured table keeps the standard rows and the updated row 1.
var mysqlFilterCases = []mysqlFilterCase{
	{
		// t1: Or of an integer bound equal to the standard rows' value and a NULL column != 5.
		// The integer keeps rows 1 to 6 (100 = 100) and the updated row 1 (200), and drops the filtered rows (0).
		// KNOWN BUG: the full load (SQL) drops row 998, where NULL != 5 is unknown, but CDC (the destination
		// filter) keeps row 999, where nil != 5 is true. The expected rows pin today's output: row 999 kept.
		key: "t1",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "id_int", "operator": ">=", "value": 100},
				{"column": "col_null_stay", "operator": "!=", "value": 5}
			]
		}`,
		keepsRow999: true,
	},
	{
		// t2: Or of a null value with = (IS NULL in SQL) and a bool value on the
		// TINYINT(1) is_active (TRUE in SQL, 1 in the destination). The null keeps the filtered rows and the updated
		// row 1 (col_val_to_null NULL); the bool keeps rows 1 to 6, whose col_val_to_null 5 is not null.
		key: "t2",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_val_to_null", "operator": "=", "value": null},
				{"column": "is_active", "operator": "=", "value": true}
			]
		}`,
		keepsRow998: true,
		keepsRow999: true,
	},
	{
		// t3: no primary key in the catalog (mysqlDropPrimaryKeys), so the full load reads it with LIMIT/OFFSET: the
		// MySQL full load chunks by the catalog's key (drivers/mysql/internal/backfill.go:64), so the source table
		// keeps its key. And of a double and a timestamp, each bound equal to the standard row's value; the
		// timestamp has no time zone, so SQL takes it as plain text in the sync's UTC session, where the standard
		// row's 12:00 IST (the server's zone) is 06:30. Row 998 fails the timestamp, and the CDC
		// insert's row 999 fails the double.
		key: "t3",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "price_double", "operator": ">=", "value": 123.456},
				{"column": "created_timestamp", "operator": ">=", "value": "2023-01-01T06:30:00.573605"}
			]
		}`,
		noPrimaryKey: true,
	},
	{
		// t4: one condition, a text column against an array value, which SQL writes as the text
		// '[x]'; it keeps every row, the filtered rows included
		key: "t4",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "name_text", "operator": "!=", "value": ["x"]}
			]
		}`,
		keepsRow998: true,
		keepsRow999: true,
	},
	{
		// t5: text filter, one condition, a plain word: written as 'x'
		key:         "t5",
		textFilter:  `name_char != x`,
		keepsRow999: true,
	},
	{
		// t6: text filter, a quoted column name with a number, and the word null with !=
		// (IS NOT NULL)
		key:         "t6",
		textFilter:  `"id_int" >= 10 and col_val_to_null != null`,
		keepsRow999: true,
	},
	{
		// t7: text filter, a bool or quoted text
		key:         "t7",
		textFilter:  `is_active = true or name_text = "updated text"`,
		keepsRow999: true,
	},
	{
		// t8: a text filter that does not parse
		key:           "t8",
		textFilter:    `name_char >`,
		expectSkipped: true,
	},
	{
		// t9: more than 2 conditions
		key: "t9",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "id_int", "operator": ">=", "value": 10},
				{"column": "name_char", "operator": "!=", "value": "x"},
				{"column": "is_active", "operator": "=", "value": true}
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
		// t12: a binary value that is not hex. MySQL has no other bad-value table: this one enters that
		// skip branch.
		key: "t12",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "data_varbinary", "operator": "=", "value": "zz"}
			]
		}`,
		expectSkipped: true,
	},
}

// mysqlFilterTables builds one complete table per filter case: the default table's settings with the case's filter,
// and either the destination types and the rows each step expects, or, for a table the sync skips, only
// ExpectSkipped.
func mysqlFilterTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(mysqlFilterCases))
	for _, filterCase := range mysqlFilterCases {
		settings := mysqlStreamSettings()
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		if filterCase.expectSkipped {
			tables[filterCase.key] = &testutils.TableSpec{ExpectSkipped: true, StreamSettings: settings}
			continue
		}
		addedRows := testutils.RowsOf(ExpectedMySQLData, testutils.Keys(1, 5))
		if filterCase.keepsRow998 {
			filteredAddedRow := testutils.RowsOf(ExpectedFilteredData, []any{998})
			addedRows = addedRows.Merge(filteredAddedRow)
		}
		insertedRows := testutils.RowsOf(ExpectedMySQLData, []any{6})
		if filterCase.keepsRow999 {
			filteredInsertedRow := testutils.RowsOf(ExpectedFilteredData, []any{999})
			insertedRows = insertedRows.Merge(filteredInsertedRow)
		}
		updatedRows := testutils.RowsOf(ExpectedUpdatedData(), []any{1})
		tables[filterCase.key] = &testutils.TableSpec{
			RowKey:                           mysqlRowKey,
			DestinationDataTypeSchema:        MySQLToDestinationSchema,
			UpdatedDestinationDataTypeSchema: EvolvedMySQLToDestinationSchema,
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

// mysqlFilterConfig is the MySQL filter suite: one table per filter case.
func mysqlFilterConfig(t *testing.T) *integration.TestHandler {
	conf := mysqlTestConfig(t)
	tables := mysqlFilterTables()
	cfg := integration.NewHandler(t, conf, tables)
	cfg.TypeMapping = MySQLTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedMySQLDefaultCDCColumnsSchema
	return cfg
}

// mysqlDropPrimaryKeys drops source_defined_primary_key, which the template sets to id, from the catalog stream of
// every case without a primary key, before the first sync of each destination.
func mysqlDropPrimaryKeys(conf *testutils.TestConfig) error {
	catalog := conf.Catalog()
	for _, filterCase := range mysqlFilterCases {
		if !filterCase.noPrimaryKey {
			continue
		}
		tableName := conf.TableName(filterCase.key)
		dropCatalogKey := func(doc map[string]interface{}) error {
			stream := testutils.AvailableStreamEntry(doc, conf.Namespace, tableName)
			if stream == nil {
				return fmt.Errorf("stream %q not found in namespace %q of %s", tableName, conf.Namespace, catalog)
			}
			delete(stream, "source_defined_primary_key")
			return nil
		}
		if err := catalog.Edit(dropCatalogKey); err != nil {
			return fmt.Errorf("failed to drop the catalog primary key of %s: %w", tableName, err)
		}
	}
	return nil
}

// TestMySQLFilterSync syncs every filter table in one catalog through the CDC steps, on the Iceberg arrow writer and on
// Parquet, and checks each table's rows, or, for a table whose filter the sync refuses, that it is not in the
// destination. The full load step first drops the primary key of the tables without one from the catalog.
func TestMySQLFilterSync(t *testing.T) {
	t.Parallel()
	cfg := mysqlFilterConfig(t)
	cdcSteps := cfg.CDCSteps()
	cdcSteps[0].PreSetup = []func(*testutils.TestConfig) error{mysqlDropPrimaryKeys}
	runs := []integration.SyncRun{
		{Mode: "cdc", SeedOp: "add", Iceberg: cdcSteps, ArrowOnly: true, Parquet: cdcSteps},
	}
	cfg.TestCommonSync(t, runs)
	if !testutils.KeepTestData() {
		cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
	}
}
