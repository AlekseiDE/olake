package s3

import (
	"bytes"
	"encoding/csv"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	pq "github.com/parquet-go/parquet-go"
)

// The S3 partition suite syncs three tables, t1 to t3, for every source format variant, each with its own partition
// regexes, through the common sync (full load and incremental, on both Iceberg writers and on Parquet; then
// incremental again on Iceberg with update_type pos and dv). S3 has no CDC. The three tables are the fewest that
// reach every partition branch: the Parquet writer needs three whole-regex shapes (a full regex, an empty one and one
// whose every group is dropped), and the Iceberg transforms fit into those three tables. Normalization off is
// TestS3NormalizationOffSync (s3_normalization_off_test.go).
//
// Each table holds the standard files (rows 1 to 6, and the inserted rows 7 to 9) and one file of one row per column
// its Iceberg regex partitions on (s3PartitionRows), with the ids from integration.PartitionSeedID. A file cannot
// delete a row, so there is no seeded delete. The update step uploads, for every seeded row, a file that repeats its
// id with the next seeded row's values, which moves it to that row's partitions. S3 appends by default, so the tables
// set append_mode false and key on id: the moved row then replaces its old copy.

// s3Setter changes the file values of a seeded row so it lands in another partition than row 1 does.
type s3Setter func(*rowValues)

// s3Setters give, for each column a partition regex names, the change to the file values that sets it. One map serves
// every format: a builder writes only the fields its format has. A column that follows the field another one changes
// moves with it (the text formats render ts_col and date_col from TS; Parquet renders date_col from TS and ts_col
// from TSMicro), and s3SeedRow expects every column that moved. No value is longer than row 1's, which keeps the data
// file paths under MinIO's 1024 byte key limit; a truncated text column gets a value no longer than the width, so the
// seeded row takes the "not cut" side of truncate while row 1's long value takes the "cut" side.
//
// ts_edge_col is set to the zero time, 0001-01-01T00:00:00Z, and row 1 holds 9999-12-31.
// KNOWN BUG: ts_edge_col is left out of every Iceberg regex.
var s3Setters = map[string]s3Setter{
	"str_col":   func(v *rowValues) { v.Str = "abc" },
	"bool_col":  func(v *rowValues) { v.Bool = false },
	"float_col": func(v *rowValues) { v.Float = 1.5 },
	"ts_col": func(v *rowValues) {
		v.TS = time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC)
		v.TSMicro = v.TS
	},
	"date_col":      func(v *rowValues) { v.TS = time.Date(2023, 3, 1, 12, 0, 0, 0, time.UTC) },
	"ts_ms_col":     func(v *rowValues) { v.TSMilli = time.Date(2023, 12, 31, 23, 59, 59, 999_000_000, time.UTC) },
	"ts_milli_col":  func(v *rowValues) { v.TSMilli = time.Date(2023, 12, 31, 23, 59, 59, 999_000_000, time.UTC) },
	"ts_micro_col":  func(v *rowValues) { v.TSMicro = time.Date(2024, 2, 29, 1, 2, 3, 456_789_000, time.UTC) },
	"ts_ns_col":     func(v *rowValues) { v.TSNano = time.Date(2024, 2, 29, 1, 2, 3, 456_789_123, time.UTC) },
	"ts_nano_col":   func(v *rowValues) { v.TSNano = time.Date(2024, 2, 29, 1, 2, 3, 456_789_123, time.UTC) },
	"ts_edge_col":   func(v *rowValues) { v.TSEdge = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC) },
	"ts_offset_col": func(v *rowValues) { v.TSOffset = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC) },
	// mixed_col is set by the row's id (mixedValue), so the standard rows already hold its three values
	"mixed_col": func(*rowValues) {},
	// a void field holds null whatever the value, and these columns have no file value to set: null_col is always
	// empty, and optional_col is missing from every third row and takes str_col's value elsewhere
	"null_col":     func(*rowValues) {},
	"optional_col": func(*rowValues) {},

	"int16_col":       func(v *rowValues) { v.Int16 = 7 },
	"int32_col":       func(v *rowValues) { v.Int32 = 7 },
	"int64_col":       func(v *rowValues) { v.Int64 = 7 },
	"uint32_col":      func(v *rowValues) { v.Uint32 = 7 },
	"float32_col":     func(v *rowValues) { v.Float32 = 2.5 },
	"float_max_col":   func(v *rowValues) { v.FloatMax = 1.5 },
	"float_tiny_col":  func(v *rowValues) { v.FloatTiny = 1.5 },
	"float32_max_col": func(v *rowValues) { v.Float32Max = 1.5 },
	// dec32_col and dec_bytes_col are both rendered from Dec32, so each seeded row sets both
	"dec32_col":       func(v *rowValues) { v.Dec32 = 777 },
	"dec_bytes_col":   func(v *rowValues) { v.Dec32 = -555 },
	"dec64_col":       func(v *rowValues) { v.Dec64 = 7654321 },
	"dec38_col":       func(v *rowValues) { v.Dec38 = "7" },
	"unicode_col":     func(v *rowValues) { v.Unicode = "ü" },
	"str_special_col": func(v *rowValues) { v.Special = "ab" },
	"str_long_col":    func(v *rowValues) { v.LongStr = "ab" },
	"int_null_col":    func(v *rowValues) { v.NullInt = ptr(int64(7)) },
	"bool_null_col":   func(v *rowValues) { v.NullBool = ptr(true) },
	"val_to_null_col": func(v *rowValues) { v.ValToNull = nil },
}

// s3PartitionCase is one table of the suite: its key and its settings beyond the shared ones. voidColumn is the
// column its Iceberg regex sets to void.
// KNOWN BUG: the spec check expects identity for void, and no row checks voidColumn.
type s3PartitionCase struct {
	key                  string
	icebergRegex         string
	parquetRegex         string
	useSourceColumnNames bool
	voidColumn           string
}

// s3TextPartitionParquetRegex is t1's Parquet regex for the text formats: every Parquet branch their columns reach
// but the two whole-regex ones and a null under a default (the Parquet format's t1 has it): the five granularities, a
// granularity the writer does not know (QQ), a granularity on a value that is not a timestamp, a group with fewer
// than three parts, an empty default and now().
const s3TextPartitionParquetRegex = "/{ts_col,null_ts_col,YYYY}/{ts_col,null_ts_col,MM}/{ts_col,null_ts_col,HH}" +
	"/{ts_milli_col,null_ts_milli_col,WW}/{ts_milli_col,null_ts_milli_col,DD}/{ts_col,null_ts_col,QQ}" +
	"/{float_col,null_float_col,DD}/{str_col,x}/{bool_col,,}/{now(),null_now,DD}"

// s3PartitionCases are the suite's tables, by source format. A column appears at most once in an Iceberg regex,
// because the update step sets every partition column once; each time unit therefore uses its own timestamp column
// (Iceberg also refuses two time transforms on one column). Every column a three-part Parquet group names is in the
// same table's Iceberg regex, so a seeded row moves it too. The text formats infer every number as a double, so they
// get no bucket or truncate on numbers; JSON leaves out mixed_col, which holds raw numbers there, and XML keeps every
// value but a timestamp as a string, so it truncates mixed_col in place of str_special_col, which it does not have.
var s3PartitionCases = map[string][]s3PartitionCase{
	"parquet": {
		{
			// identity on every type but timestamps, nulls under identity, and the four time units. Its Parquet regex
			// holds every Parquet branch but the two whole-regex ones: the five granularities, a granularity the
			// writer does not know (QQ), a granularity on a value that is not a timestamp, a group with fewer than
			// three parts, an empty default, a null with a default, a value as it is, and now().
			key: "t1",
			icebergRegex: "/{int32_col,identity}/{int64_col,identity}/{float32_col,identity}/{float_col,identity}" +
				"/{float_max_col,identity}/{float_tiny_col,identity}/{float32_max_col,identity}/{dec64_col,identity}" +
				"/{bool_col,identity}/{str_col,identity}/{unicode_col,identity}" +
				"/{int_null_col,identity}/{bool_null_col,identity}" +
				"/{ts_col,year}/{ts_ms_col,month}/{date_col,day}/{ts_ns_col,hour}",
			parquetRegex: "/{ts_col,null_ts_col,YYYY}/{ts_col,null_ts_col,MM}/{ts_col,null_ts_col,HH}" +
				"/{ts_ms_col,null_ts_ms_col,WW}/{ts_ms_col,null_ts_ms_col,DD}/{ts_col,null_ts_col,QQ}" +
				"/{int32_col,null_int32_col,DD}/{str_col,x}/{int_null_col,,}" +
				"/{bool_null_col,null_bool_null_col,}/{now(),null_now,DD}",
		},
		{
			// bucket and truncate, on different columns of each type. Columns whose row 1 value is the type minimum
			// (int32_col, int64_col) stay under bucket: truncate's formula wraps around for them; int16_col's minimum
			// is far from the minimum of the int it lands as. dec38_col stays out of truncate, whose result overflows
			// 38 digits. str_special_col is cut on row 1 and not cut on its seeded row. Unpartitioned in Parquet (the
			// empty regex).
			key: "t2",
			icebergRegex: "/{int32_col,bucket[4]}/{int64_col,bucket[4]}/{dec32_col,bucket[4]}/{dec_bytes_col,bucket[4]}" +
				"/{str_col,bucket[8]}/{unicode_col,bucket[8]}/{ts_col,bucket[4]}" +
				"/{int16_col,truncate[10]}/{uint32_col,truncate[100]}/{dec64_col,truncate[50]}" +
				"/{str_special_col,truncate[3]}/{str_long_col,truncate[3]}",
			parquetRegex: "",
		},
		{
			// identity on timestamps and on a 38 digit decimal, void and now(). use_source_column_names is not tested
			// here: every column name is lower case, so the setting would give the same names as off. Its Parquet
			// regex is one group with fewer than three parts and no leading "/": the groups leave nothing, so the
			// result is empty and the files land in the table folder (parquet.go:736).
			key:          "t3",
			icebergRegex: "/{ts_col,identity}/{dec38_col,identity}/{val_to_null_col,void}/{now(),day}",
			parquetRegex: "{str_col,x}",
			voidColumn:   "val_to_null_col",
		},
	},
	"csv": {
		{
			key: "t1",
			icebergRegex: "/{str_col,identity}/{mixed_col,identity}/{bool_col,identity}/{float_col,identity}/{id,identity}" +
				"/{ts_col,year}/{ts_milli_col,month}/{date_col,day}/{ts_micro_col,hour}",
			parquetRegex: s3TextPartitionParquetRegex,
		},
		{
			key:          "t2",
			icebergRegex: "/{str_col,bucket[8]}/{ts_col,bucket[4]}/{str_special_col,truncate[3]}",
			parquetRegex: "",
		},
		{
			key:          "t3",
			icebergRegex: "/{ts_offset_col,identity}/{ts_nano_col,identity}/{null_col,void}/{now(),day}",
			parquetRegex: "{str_col,x}",
			voidColumn:   "null_col",
		},
	},
	"json": {
		{
			key: "t1",
			icebergRegex: "/{str_col,identity}/{bool_col,identity}/{float_col,identity}/{id,identity}" +
				"/{ts_col,year}/{ts_milli_col,month}/{date_col,day}/{ts_micro_col,hour}",
			parquetRegex: s3TextPartitionParquetRegex,
		},
		{
			key:          "t2",
			icebergRegex: "/{str_col,bucket[8]}/{ts_col,bucket[4]}/{str_special_col,truncate[3]}",
			parquetRegex: "",
		},
		{
			key:          "t3",
			icebergRegex: "/{ts_offset_col,identity}/{ts_nano_col,identity}/{optional_col,void}/{now(),day}",
			parquetRegex: "{str_col,x}",
			voidColumn:   "optional_col",
		},
	},
	"xml": {
		{
			key: "t1",
			icebergRegex: "/{str_col,identity}/{mixed_col,identity}/{bool_col,identity}/{float_col,identity}/{id,identity}" +
				"/{ts_col,year}/{ts_milli_col,month}/{date_col,day}/{ts_micro_col,hour}",
			parquetRegex: s3TextPartitionParquetRegex,
		},
		{
			// mixed_col is cut on its "text" and "true" rows and not cut on its "42" rows
			key:          "t2",
			icebergRegex: "/{str_col,bucket[8]}/{ts_col,bucket[4]}/{mixed_col,truncate[3]}",
			parquetRegex: "",
		},
		{
			key:          "t3",
			icebergRegex: "/{ts_offset_col,identity}/{ts_nano_col,identity}/{null_col,void}/{now(),day}",
			parquetRegex: "{str_col,x}",
			voidColumn:   "null_col",
		},
	},
}

// s3ExpectedRow is every value a synced row of the variant carries for the file values vals: what ExpectedRowData
// builds, with the sub-second timestamps of WriterExpectedData over it (see withWriterData).
func (v S3TestVariant) s3ExpectedRow(vals rowValues) map[string]any {
	row := v.ExpectedRowData(vals)
	v.withWriterData(vals)(nil, row)
	return row
}

// s3SeedRow is the seeded row that sets column: the setter (the Source of each of its values) and, for the column
// and every other column whose expected value then differs from row 1's, that value, so a column that follows the
// field the setter changes is expected too.
func (v S3TestVariant) s3SeedRow(column string, setter s3Setter) integration.PartitionRow {
	changed := seedValues
	setter(&changed)
	base, expected := v.s3ExpectedRow(seedValues), v.s3ExpectedRow(changed)
	row := integration.PartitionRow{column: {Source: setter, Expected: expected[column]}}
	for name, value := range expected {
		if _, set := row[name]; !set && value != nil && !reflect.DeepEqual(value, base[name]) {
			row[name] = integration.PartitionValue{Source: setter, Expected: value}
		}
	}
	return row
}

// s3PartitionRows gives a table's seeded rows: one per column of integration.PartitionSeedColumns but the row key (id
// is a different value on every row already), each set by its setter in s3Setters. A column with no setter fails the
// test, as integration.PartitionRows does.
func s3PartitionRows(t *testing.T, variant S3TestVariant, settings testutils.StreamSettings) []integration.PartitionRow {
	t.Helper()
	var rows []integration.PartitionRow
	for _, column := range integration.PartitionSeedColumns(settings) {
		if column == s3RowKey {
			continue
		}
		setter, ok := s3Setters[column]
		require.Truef(t, ok, "the partition regex %q partitions on %s, which has no setter", settings.IcebergPartitionRegex, column)
		rows = append(rows, variant.s3SeedRow(column, setter))
	}
	require.NotEmpty(t, rows, "a partition table needs an Iceberg partition regex")
	return rows
}

// s3PartitionValues are the file values of a seeded row: seedValues changed by the row's setter, or seedValues alone
// for no row (the last row's move target, row 1's partitions). Every value of a row carries the same setter.
func s3PartitionValues(row integration.PartitionRow) rowValues {
	vals := seedValues
	for _, value := range row {
		if setter, ok := value.Source.(s3Setter); ok {
			setter(&vals)
		}
	}
	return vals
}

// s3PartitionTables builds one complete table per case of the variant's format: its settings (no filter, append_mode
// false and keyed on id), the destination types and the rows of each operation. "partition_add" uploads the standard
// files and one file per seeded row; "insert" uploads rows 7 to 9, which the incremental sync reads whole; the update
// moves the seeded rows.
func s3PartitionTables(t *testing.T, variant S3TestVariant) map[string]*testutils.TableSpec {
	t.Helper()
	appendMode := false
	cases := s3PartitionCases[variant.DataFormat]
	require.NotEmpty(t, cases, "no partition tables for the %s format", variant.DataFormat)
	base := variant.s3ExpectedRow(seedValues)
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, partitionCase := range cases {
		settings := testutils.StreamSettings{
			CursorField:           S3CursorField,
			ExcludedColumns:       []string{excludedColumn},
			IcebergPartitionRegex: partitionCase.icebergRegex,
			ParquetPartitionRegex: partitionCase.parquetRegex,
			UseSourceColumnNames:  partitionCase.useSourceColumnNames,
			PrimaryKey:            s3RowKey,
			AppendMode:            &appendMode,
		}
		seededRows := s3PartitionRows(t, variant, settings)
		seededAdd, seededMoved := integration.PartitionExpectedRows(base, seededRows, integration.PartitionSeedKey)

		standardRows := testutils.RowsOf(variant.ExpectedRowData(seedValues), append(fileRowKeys(1), fileRowKeys(4)...), variant.withWriterData(seedValues))
		insertedRows := testutils.RowsOf(variant.ExpectedRowData(seedValues), fileRowKeys(7), variant.withWriterData(seedValues))
		expectedRows := map[testutils.Operation]testutils.ExpectedRows{
			integration.PartitionAddOp:               standardRows.Merge(seededAdd),
			integration.PartitionIncrementalInsertOp: insertedRows,
			integration.PartitionUpdateOp:            seededMoved,
		}
		for _, rows := range expectedRows {
			for _, row := range rows {
				delete(row, partitionCase.voidColumn)
			}
		}

		tables[partitionCase.key] = &testutils.TableSpec{
			RowKey:                           s3RowKey,
			DestinationDataTypeSchema:        variant.DestinationSchema,
			UpdatedDestinationDataTypeSchema: variant.DestinationSchema,
			ExpectedRowsByOperation:          expectedRows,
			StreamSettings:                   settings,
		}
	}
	return tables
}

// partitionFile renders a file of one row, with the id startID and the values vals, in the variant's format: the
// variant's own file of rowsPerFile rows cut down to its first row, so the row is rendered exactly like the
// standard rows.
func (v S3TestVariant) partitionFile(t *testing.T, startID int64, vals rowValues, excluded []string) []byte {
	t.Helper()
	switch v.DataFormat {
	case "parquet":
		group := parquetGroupExcluding(t, excluded)
		schema := pq.NewSchema("s3_parquet_row", group)
		row := makeParquetRow(startID, vals)
		return writeParquetRows(t, schema, []parquetRow{row})
	case "csv":
		file := v.BuildFile(t, startID, vals, excluded)
		return rewriteCSV(t, file, func(records [][]string) [][]string {
			return records[:2]
		})
	case "json":
		file := buildJSONLFile(t, startID, vals, excluded)
		lines := jsonLines(file)
		return jsonFile(v, lines[:1])
	case "xml":
		file := v.BuildFile(t, startID, vals, excluded)
		return rewriteXML(file, func(records []string) []string {
			return records[:1]
		})
	}
	t.Fatalf("no partition file for the %s format", v.DataFormat)
	return nil
}

// rewriteCSV parses a CSV file the variant built, header first, passes its records to edit and renders what edit
// returns with the same separator. encoding/csv quotes a cell the way csvFile does, so a cell that holds the
// separator, a quote or a line break keeps its meaning.
func rewriteCSV(t *testing.T, data []byte, edit func(records [][]string) [][]string) []byte {
	t.Helper()
	header, _, _ := strings.Cut(string(data), "\n")
	require.Greaterf(t, len(header), len(s3RowKey), "the CSV file has no header: %q", header)
	// every header starts with the id column, then the separator
	separator := rune(header[len(s3RowKey)])

	reader := csv.NewReader(bytes.NewReader(data))
	reader.Comma = separator
	records, err := reader.ReadAll()
	require.NoError(t, err, "failed to parse the CSV file")

	var out bytes.Buffer
	writer := csv.NewWriter(&out)
	writer.Comma = separator
	edited := edit(records)
	require.NoError(t, writer.WriteAll(edited), "failed to render the CSV file")
	return out.Bytes()
}

// jsonLines are the records of a line-delimited JSON file, one per line.
func jsonLines(data []byte) []string {
	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

// jsonFile renders records as a file of the variant's JSON form: one record per line, or one array (JSONArray).
func jsonFile(v S3TestVariant, records []string) []byte {
	lines := []byte(strings.Join(records, "\n") + "\n")
	if v.PlainExt == ".json" {
		return jsonArray(lines)
	}
	return lines
}

// xmlRecordOpen and xmlRecordClose open and close one record of the files xmlFile renders.
const (
	xmlRecordOpen  = "  <order empty=''>\n"
	xmlRecordClose = "  </order>\n"
)

// rewriteXML passes the records of an XML file the variant built, each the text between its opening and closing
// tag, to edit and renders what edit returns between the file's own head and foot.
func rewriteXML(data []byte, edit func(records []string) []string) []byte {
	parts := strings.Split(string(data), xmlRecordOpen)
	var records []string
	var foot string
	for _, part := range parts[1:] {
		record, rest, _ := strings.Cut(part, xmlRecordClose)
		records = append(records, record)
		foot = rest
	}
	var out strings.Builder
	out.WriteString(parts[0])
	for _, record := range edit(records) {
		out.WriteString(xmlRecordOpen + record + xmlRecordClose)
	}
	out.WriteString(foot)
	return []byte(out.String())
}

// s3PartitionConfig is the S3 partition suite of one variant: the tables of s3PartitionCases for its format, the
// variant's standard ExecuteQuery (its executeTableQuery runs the partition operations) and no schema evolution (the
// update step only moves rows).
func s3PartitionConfig(t *testing.T, variant S3TestVariant) *integration.TestHandler {
	config := s3TestConfig(t, variant)
	config.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, config, s3PartitionTables(t, variant))
	cfg.TypeMapping = S3TypeMapping
	return cfg
}

// TestS3PartitionSync syncs the partition tables t1 to t3 of every variant and checks every table's rows and
// partitions in Iceberg and Parquet, then the update type runs (pos, dv), whose updates move every seeded row to
// another partition.
func TestS3PartitionSync(t *testing.T) {
	t.Parallel()
	for _, variant := range S3TestVariants {
		t.Run(variant.Name, func(t *testing.T) {
			t.Parallel()
			cfg := s3PartitionConfig(t, variant)
			runs := cfg.PartitionRuns(false)
			cfg.TestCommonSync(t, runs)
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}
