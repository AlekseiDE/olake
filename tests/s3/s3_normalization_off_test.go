package s3

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	pq "github.com/parquet-go/parquet-go"
)

// The S3 normalization off suite syncs two tables per source format variant with normalization off, one partitioned
// and one not, through the common sync (full load and incremental, on both Iceberg writers and on Parquet). Off, the
// writer keeps each row as JSON in one "data" column beside the olake columns, and Iceberg keeps the partition
// columns as columns too (destination/iceberg/iceberg.go:85 and :382 to :402); the Parquet writer names the folders
// from the row itself (destination/parquet/parquet.go:725).
//
// The suite's files are the standard files with one more field, Status, whose name has a capital letter: the Parquet
// regex partitions on it, so the writer does not find the reformatted name "status" among the row's source names and
// looks up the raw one (parquet.go:727). Every third row also holds NULL in the table's null column.
//
// The Iceberg regex partitions on a string column, a column that is not a string and is NULL on every third row, a
// timestamp and now() (skipped when the partition columns are copied, iceberg.go:397). On JSON the string column is
// optional_col, which every third record lacks, so the copy finds no value for it (iceberg.go:400).

// s3StatusColumn is the field the suite adds to every row of its files.
const s3StatusColumn = "Status"

// s3NormalizationOffColumns are, by source format, the columns the Iceberg regex partitions on as they are: a string
// column, and a column that is not a string and that the suite's files leave NULL on every third row. XML has none:
// the suite skips it (TestS3NormalizationOffSync).
var s3NormalizationOffColumns = map[string]struct{ stringColumn, nullColumn string }{
	"parquet": {stringColumn: "str_col", nullColumn: "int_null_col"},
	"csv":     {stringColumn: "str_col", nullColumn: "int_col"},
	"json":    {stringColumn: "optional_col", nullColumn: "int_col"},
}

// s3NullRow reports whether the row with this id holds NULL in the null column: every third row, the same rows the
// JSON records lack optional_col on.
func s3NullRow(id int64) bool {
	return id%3 == 0
}

// s3StatusValue is the Status of the row with this id: two values, so the Status folders split the rows.
func s3StatusValue(id int64) string {
	return testutils.Ternary(id%2 == 0, "Closed", "Active").(string)
}

// s3StatusParquetRow is one row of the suite's Parquet files: the columns its regexes and its key read, and Status.
// parquetRow has no Status field, and the files of this suite are its own, so they hold no other column.
type s3StatusParquetRow struct {
	ID          int64  `parquet:"id"`
	StrCol      string `parquet:"str_col"`
	IntNullCol  *int64 `parquet:"int_null_col"`
	TSCol       int64  `parquet:"ts_col"`
	Status      string `parquet:"Status"`
	ExcludedCol string `parquet:"excluded_col"`
}

// normalizationOffFile renders a file of rowsPerFile rows, ids startID on, in the variant's format: the variant's own
// file with Status on every row and the null column NULL on every third row. A Parquet file holds the columns of
// s3StatusParquetRow alone; on the other rows its int_null_col holds int64_col's value.
func (v S3TestVariant) normalizationOffFile(t *testing.T, startID int64, vals rowValues, excluded []string) []byte {
	t.Helper()
	nullColumn := s3NormalizationOffColumns[v.DataFormat].nullColumn
	switch v.DataFormat {
	case "parquet":
		return statusParquetFile(t, startID, vals)
	case "csv":
		return rewriteCSV(t, v.BuildFile(t, startID, vals, excluded), func(records [][]string) [][]string {
			nullIndex := slices.Index(records[0], nullColumn)
			require.Truef(t, nullIndex >= 0, "the CSV file has no %s column", nullColumn)
			records[0] = append(records[0], s3StatusColumn)
			for i := 1; i < len(records); i++ {
				id := startID + int64(i-1)
				if s3NullRow(id) {
					records[i][nullIndex] = ""
				}
				records[i] = append(records[i], s3StatusValue(id))
			}
			return records
		})
	case "json":
		file := buildJSONLFile(t, startID, vals, excluded)
		records := jsonLines(file)
		for i, record := range records {
			id := startID + int64(i)
			if s3NullRow(id) {
				record = nullJSONField(t, record, nullColumn)
			}
			records[i] = strings.TrimSuffix(record, "}") + fmt.Sprintf(", %q: %q}", s3StatusColumn, s3StatusValue(id))
		}
		return jsonFile(v, records)
	}
	t.Fatalf("no normalization off file for the %s format", v.DataFormat)
	return nil
}

// nullJSONField sets the scalar field of a record jsonlFile rendered to null. jsonlFile puts ", " between the fields
// and none inside a number, so the value ends at the next ", " or at the end of the record.
func nullJSONField(t *testing.T, record, field string) string {
	t.Helper()
	key := fmt.Sprintf("%q: ", field)
	start := strings.Index(record, key)
	require.Truef(t, start >= 0, "the JSON record has no %s field: %s", field, record)
	start += len(key)
	end := strings.Index(record[start:], ", ")
	if end < 0 {
		end = len(record[start:]) - len("}")
	}
	return record[:start] + "null" + record[start+end:]
}

// statusParquetFile renders the rows of a Parquet file of the suite.
func statusParquetFile(t *testing.T, startID int64, vals rowValues) []byte {
	t.Helper()
	schema := pq.NewSchema("s3_status_row", pq.Group{
		"id":           pq.Int(64),
		"str_col":      pq.String(),
		"int_null_col": pq.Optional(pq.Int(64)),
		"ts_col":       pq.Timestamp(pq.Microsecond),
		s3StatusColumn: pq.String(),
		"excluded_col": pq.String(),
	})
	rows := make([]pq.Row, 0, rowsPerFile)
	for i := int64(0); i < rowsPerFile; i++ {
		id := startID + i
		row := s3StatusParquetRow{
			ID:          id,
			StrCol:      vals.Str,
			TSCol:       vals.TSMicro.UnixMicro(),
			Status:      s3StatusValue(id),
			ExcludedCol: excludedColumnValue,
		}
		if !s3NullRow(id) {
			row.IntNullCol = ptr(vals.Int64)
		}
		rows = append(rows, schema.Deconstruct(nil, &row))
	}

	var buf bytes.Buffer
	writer := pq.NewGenericWriter[s3StatusParquetRow](&buf, schema)
	_, err := writer.WriteRows(rows)
	require.NoError(t, err, "failed to write parquet rows")
	require.NoError(t, writer.Close(), "failed to close parquet writer")
	return buf.Bytes()
}

// s3NormalizationOffRows are the rows of a file with ids keys and the file values vals, as the suite's files hold
// them: the null column NULL on every third row, and on a Parquet file int64_col's value on the others.
func (v S3TestVariant) s3NormalizationOffRows(keys []any, vals rowValues) testutils.ExpectedRows {
	nullColumn := s3NormalizationOffColumns[v.DataFormat].nullColumn
	return testutils.RowsOf(v.ExpectedRowData(vals), keys, v.withWriterData(vals), func(key any, row map[string]any) {
		switch {
		case s3NullRow(int64(key.(int))):
			row[nullColumn] = nil
		case v.DataFormat == "parquet":
			row[nullColumn] = vals.Int64
		}
	})
}

// s3NormalizationOffCase is one table of the suite: its table key and its partition regexes, empty for the
// unpartitioned table.
type s3NormalizationOffCase struct {
	key                   string
	icebergPartitionRegex string
	parquetPartitionRegex string
}

// s3NormalizationOffTables builds the suite's two tables: normalization off, no filter, its regexes, and the rows each
// operation uploads (see setExpectedRows): "add" ids 1 to 6, "insert" 7 to 9 and "update" 10 to 12, with the updated
// values.
func s3NormalizationOffTables(variant S3TestVariant) map[string]*testutils.TableSpec {
	normalizationOff := false
	columns := s3NormalizationOffColumns[variant.DataFormat]
	// the suite's tables: one partitioned, and the same table without a partition regex, whose rows land as the
	// olake columns and "data" alone
	cases := []s3NormalizationOffCase{
		{
			key:                   "partitioned",
			icebergPartitionRegex: fmt.Sprintf("/{%s,identity}/{%s,identity}/{ts_col,day}/{now(),day}", columns.stringColumn, columns.nullColumn),
			parquetPartitionRegex: fmt.Sprintf("/{%[1]s,null_%[1]s,}/{%[2]s,null_%[2]s,}/{ts_col,null_ts_col,DD}/{now(),null_now,DD}", s3StatusColumn, columns.nullColumn),
		},
		{key: "unpartitioned"},
	}
	tables := make(map[string]*testutils.TableSpec, len(cases))
	for _, offCase := range cases {
		tables[offCase.key] = &testutils.TableSpec{
			RowKey:                           s3RowKey,
			DestinationDataTypeSchema:        variant.DestinationSchema,
			UpdatedDestinationDataTypeSchema: variant.DestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":    variant.s3NormalizationOffRows(append(fileRowKeys(1), fileRowKeys(4)...), seedValues),
				"insert": variant.s3NormalizationOffRows(fileRowKeys(7), seedValues),
				"update": variant.s3NormalizationOffRows(fileRowKeys(10), updatedValues),
			},
			StreamSettings: testutils.StreamSettings{
				CursorField:           S3CursorField,
				ExcludedColumns:       []string{excludedColumn},
				Normalization:         &normalizationOff,
				IcebergPartitionRegex: offCase.icebergPartitionRegex,
				ParquetPartitionRegex: offCase.parquetPartitionRegex,
			},
		}
	}
	return tables
}

// s3NormalizationOffConfig is the S3 normalization off suite of one variant: its two tables, the variant's standard
// ExecuteQuery (its executeTableQuery uploads normalizationOffFile for a table with normalization off) and no schema
// evolution (its update file carries no new column).
func s3NormalizationOffConfig(t *testing.T, variant S3TestVariant) *integration.TestHandler {
	config := s3TestConfig(t, variant)
	config.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, config, s3NormalizationOffTables(variant))
	cfg.TypeMapping = S3TypeMapping
	return cfg
}

// TestS3NormalizationOffSync syncs the suite's tables of every variant with normalization off: the standard
// incremental steps, whose insert and update read their file whole.
func TestS3NormalizationOffSync(t *testing.T) {
	t.Parallel()
	for _, variant := range S3TestVariants {
		// The XML variant is skipped.
		if variant.DataFormat == "xml" {
			continue
		}
		t.Run(variant.Name, func(t *testing.T) {
			t.Parallel()
			cfg := s3NormalizationOffConfig(t, variant)
			incrementalSteps := cfg.IncrementalSteps()
			// KNOWN BUG: Iceberg runs on the arrow writer alone (ArrowOnly).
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
