package s3

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The S3 filter suite syncs one table per filter for one variant of each file format (Parquet, CSV, JSON and XML),
// all tables of a variant in one catalog, so one sync covers every table of it: the incremental steps (full load,
// then the incremental insert and update) on the Iceberg arrow writer and on Parquet. Every table holds the standard
// files of the standard operations (setExpectedRows): "add" uploads rows 1 to 6, "insert" rows 7 to 9, and the update
// step uploads rows 13 to 15 ("evolve-schema") and 10 to 12 ("update"), which carry updatedValues. Each table's
// settings are the default table's (s3StreamSettings) with its own filter.
//
// S3 seeds no filtered rows: every row of a file holds the same values but its id (and, in the text formats, the
// mixed_col and optional_col values that follow the id, mixedValue and jsonlFile). So a filter drops rows by their
// id, or by mixed_col, and every other condition compares the seed and the updated values with a bound below, equal
// to or above them.
//
// A table has one of three kinds of filter:
//
//   - a structured filter (filter_config): S3 has no query to push it down into, so the destination applies it to the
//     rows of every step, the full load included (constants.FullRefreshPostReadFilterDrivers, typeutils.FilterRecords).
//   - a text filter (the selected stream's "filter" field): the destination skips every text filter
//     (utils/typeutils/filter.go:28) and S3 has no pushdown, so every row lands.
//   - a filter the sync refuses (protocol/sync.go:260-286): the stream is skipped with a warning, the sync exits 0 and
//     syncs the other tables, and the table never reaches the destination (testutils.TableSpec.ExpectSkipped).
//
// The text and the refused filters run in the Parquet suite alone: the file format does not change the code they
// reach (protocol/sync.go and the destination's text filter check). The suite runs Iceberg on the arrow writer only:
// the legacy writer goes through the same filter code (the destination filters the records before the writer is
// chosen, destination/iceberg/iceberg.go:417). The CSVSemicolon, JSONArray and ParquetInMemory variants are left out:
// they change how the driver parses a file, not the values the filter sees.
//
// Verify requires exactly the expected rows: a row the filter should drop that reaches the destination, or a kept row
// that does not, fails it.

// s3FilterCase is one table of the suite: its table key, its filter (a structured filter as filter_config JSON, or a
// text filter), the ids of the rows it drops and whether the sync skips its stream.
type s3FilterCase struct {
	key           string
	filter        string
	textFilter    string
	droppedRows   []any
	expectSkipped bool
}

// s3FilterCases are the tables of the suite by variant name. The seed rows (1 to 9) hold str_col "test_string", bool_col true, float_col 99.99 and ts_col
// 2024-06-15T10:30:00Z (Parquet: 2024-06-15T10:30:00.123456Z, the micro seed), with int_null_col NULL in Parquet; the
// updated rows (10 to 15) hold "updated_string", false, 11.11, 2025-01-20T08:45:00Z and int_null_col 5. In the text
// formats null_col is NULL on every row, optional_col is missing from every third row (id%3 == 0) and holds str_col's
// value elsewhere, and mixed_col holds 42, "text" and true by id%3 (1, 2, 0).
var s3FilterCases = map[string][]s3FilterCase{
	"Parquet": {
		{
			// t1: And of an integer != (ids below, equal to and above 7) and a timestamp >= whose bound
			// is the seed's own value and below the updated one; drops row 7. The bound
			// carries the micro seed's fraction: Parquet's ts_col is the micro column (makeParquetRow), so the
			// bound 2024-06-15T10:30:00Z would never be equal.
			key: "t1",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "id", "operator": "!=", "value": 7},
					{"column": "ts_col", "operator": ">=", "value": "2024-06-15T10:30:00.123456Z"}
				]
			}`,
			droppedRows: []any{7},
		},
		{
			// t2: Or of an integer != and a NULL column = 5 (nil against a value): rows other than 8 pass on the
			// first condition, row 8 tries both and fails
			key: "t2",
			filter: `{
				"logical_operator": "Or",
				"conditions": [
					{"column": "id", "operator": "!=", "value": 8},
					{"column": "int_null_col", "operator": "=", "value": 5}
				]
			}`,
			droppedRows: []any{8},
		},
		{
			// t3: And of a bool and a double, each >= a bound below the seed and equal to the
			// updated value; keeps every row
			key: "t3",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "bool_col", "operator": ">=", "value": false},
					{"column": "float_col", "operator": ">=", "value": 11.11}
				]
			}`,
		},
		{
			// t4: Or of a null value with = and a bool <= true: the seed rows pass on NULL = null, the updated
			// rows hold 5 (a value against null) and pass on false <= true; keeps every row
			key: "t4",
			filter: `{
				"logical_operator": "Or",
				"conditions": [
					{"column": "int_null_col", "operator": "=", "value": null},
					{"column": "bool_col", "operator": "<=", "value": true}
				]
			}`,
		},
		{
			// t5: one condition, a timestamp below the bound on every row; keeps every row
			key: "t5",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "ts_col", "operator": "<", "value": "2026-01-01T00:00:00Z"}
				]
			}`,
		},
		{
			// t6: text filter, one condition, a plain column name; the destination skips it, so every
			// row lands
			key:        "t6",
			textFilter: `str_col != x`,
		},
		{
			// t7: text filter, and, a quoted column name; the destination skips it
			key:        "t7",
			textFilter: `"str_col" != "" and float_col < 100`,
		},
		{
			// t8: a text filter that does not parse
			key:           "t8",
			textFilter:    `str_col >`,
			expectSkipped: true,
		},
		{
			// t9: more than 2 conditions
			key: "t9",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "id", "operator": ">=", "value": 1},
					{"column": "str_col", "operator": "!=", "value": "x"},
					{"column": "bool_col", "operator": "=", "value": true}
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
			// t12: a value the timestamp column does not take
			key: "t12",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "ts_col", "operator": "=", "value": "not-a-time"}
				]
			}`,
			expectSkipped: true,
		},
	},
	"CSV": {
		{
			// t1: And of a double id != 7 (ids below, equal to and above it) and a timestamp >= the
			// seed's own value and below the updated one; drops row 7
			key: "t1",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "id", "operator": "!=", "value": 7},
					{"column": "ts_col", "operator": ">=", "value": "2024-06-15T10:30:00Z"}
				]
			}`,
			droppedRows: []any{7},
		},
		{
			// t2: Or of a string != "42" and a NULL column = "a": the "text" and "true" rows pass on the
			// first condition, the "42" rows (id%3 == 1) try both and fail
			key: "t2",
			filter: `{
				"logical_operator": "Or",
				"conditions": [
					{"column": "mixed_col", "operator": "!=", "value": "42"},
					{"column": "null_col", "operator": "=", "value": "a"}
				]
			}`,
			droppedRows: []any{1, 4, 7, 10, 13},
		},
		{
			// t3: And of a bool >= false and NULL = null; keeps
			// every row
			key: "t3",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "bool_col", "operator": ">=", "value": false},
					{"column": "null_col", "operator": "=", "value": null}
				]
			}`,
		},
		{
			// t4: And of a bool <= true and a value != null; keeps
			// every row
			key: "t4",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "bool_col", "operator": "<=", "value": true},
					{"column": "str_col", "operator": "!=", "value": null}
				]
			}`,
		},
		{
			// t5: one condition, a timestamp below the bound on every row; keeps every row
			key: "t5",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "ts_col", "operator": "<", "value": "2026-01-01T00:00:00Z"}
				]
			}`,
		},
	},
	"JSON": {
		{
			// t1: And of a double id != 7 and a timestamp >= the seed's own value and below
			// the updated one; drops row 7
			key: "t1",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "id", "operator": "!=", "value": 7},
					{"column": "ts_col", "operator": ">=", "value": "2024-06-15T10:30:00Z"}
				]
			}`,
			droppedRows: []any{7},
		},
		{
			// t2: Or of a double id != 9 and a missing field = "x": rows other than 9 pass on the first
			// condition, row 9 (no optional_col) tries both and fails
			key: "t2",
			filter: `{
				"logical_operator": "Or",
				"conditions": [
					{"column": "id", "operator": "!=", "value": 9},
					{"column": "optional_col", "operator": "=", "value": "x"}
				]
			}`,
			droppedRows: []any{9},
		},
		{
			// t3: And of a bool >= false and a timestamp below the
			// bound; keeps every row
			key: "t3",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "bool_col", "operator": ">=", "value": false},
					{"column": "ts_col", "operator": "<", "value": "2026-01-01T00:00:00Z"}
				]
			}`,
		},
		{
			// t4: Or of a missing field = null (true on the rows without optional_col) and a bool
			// <= true; keeps every row
			key: "t4",
			filter: `{
				"logical_operator": "Or",
				"conditions": [
					{"column": "optional_col", "operator": "=", "value": null},
					{"column": "bool_col", "operator": "<=", "value": true}
				]
			}`,
		},
		{
			// t5: Or of a missing field = null and a string != "zzz": the rows without optional_col (the bool
			// mixed_col rows) pass on the first condition, so no bool meets the string; on Iceberg the raw number 42
			// meets a string, and "text" a string; keeps every row
			key: "t5",
			filter: `{
				"logical_operator": "Or",
				"conditions": [
					{"column": "optional_col", "operator": "=", "value": null},
					{"column": "mixed_col", "operator": "!=", "value": "zzz"}
				]
			}`,
		},
	},
	"XML": {
		{
			// t1: And of a string id != "7" and a timestamp >= the seed's own value and below the
			// updated one (on Parquet; Iceberg sees the text); drops row 7
			key: "t1",
			filter: `{
				"logical_operator": "And",
				"conditions": [
					{"column": "id", "operator": "!=", "value": "7"},
					{"column": "ts_col", "operator": ">=", "value": "2024-06-15T10:30:00Z"}
				]
			}`,
			droppedRows: []any{7},
		},
		{
			// t2: Or of a string id != "9" and a missing field = "x": rows other than 9 pass on the first
			// condition, row 9 (no optional_col) tries both and fails
			key: "t2",
			filter: `{
				"logical_operator": "Or",
				"conditions": [
					{"column": "id", "operator": "!=", "value": "9"},
					{"column": "optional_col", "operator": "=", "value": "x"}
				]
			}`,
			droppedRows: []any{9},
		},
		{
			// t3: Or of a missing field = null (true on the rows without optional_col) and a
			// timestamp below the bound; keeps every row
			key: "t3",
			filter: `{
				"logical_operator": "Or",
				"conditions": [
					{"column": "optional_col", "operator": "=", "value": null},
					{"column": "ts_col", "operator": "<", "value": "2026-01-01T00:00:00Z"}
				]
			}`,
		},
	},
}

// s3FilterTables builds one complete table per filter case of the variant: the default table's settings with the
// case's filter, and either the destination types and the rows each step expects (setExpectedRows without the rows
// the filter drops), or, for a table the sync skips, only ExpectSkipped.
func s3FilterTables(variant S3TestVariant) map[string]*testutils.TableSpec {
	cases := s3FilterCases[variant.Name]
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, filterCase := range cases {
		settings := s3StreamSettings(variant)
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		if filterCase.expectSkipped {
			tables[filterCase.key] = &testutils.TableSpec{ExpectSkipped: true, StreamSettings: settings}
			continue
		}
		spec := &testutils.TableSpec{
			DestinationDataTypeSchema:        variant.DestinationSchema,
			UpdatedDestinationDataTypeSchema: variant.UpdatedDestinationSchema,
			StreamSettings:                   settings,
		}
		variant.setExpectedRows(spec)
		for _, rows := range spec.ExpectedRowsByOperation {
			for _, key := range filterCase.droppedRows {
				delete(rows, key)
			}
		}
		tables[filterCase.key] = spec
	}
	return tables
}

// s3FilterConfig is the S3 filter suite of one variant: one table per filter case of the variant, and the variant's
// standard ExecuteQuery.
func s3FilterConfig(t *testing.T, variant S3TestVariant) *integration.TestHandler {
	config := s3TestConfig(t, variant)
	tables := s3FilterTables(variant)
	cfg := integration.NewHandler(t, config, tables)
	cfg.TypeMapping = S3TypeMapping
	return cfg
}

// TestS3FilterSync syncs every filter table of the Parquet, CSV, JSON and XML variants, each variant's tables in one
// catalog, through the incremental steps on the Iceberg arrow writer and on Parquet, and checks each table's rows, or,
// for a table whose filter the sync refuses, that it is not in the destination.
func TestS3FilterSync(t *testing.T) {
	t.Parallel()
	for _, variant := range S3TestVariants {
		if _, ok := s3FilterCases[variant.Name]; !ok {
			continue
		}
		t.Run(variant.Name, func(t *testing.T) {
			t.Parallel()
			cfg := s3FilterConfig(t, variant)
			incrementalSteps := cfg.IncrementalSteps()
			runs := []integration.SyncRun{
				{Mode: "incremental", SeedOp: "add", Iceberg: incrementalSteps, ArrowOnly: true, Parquet: incrementalSteps},
			}
			cfg.TestCommonSync(t, runs)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}
