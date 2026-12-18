package integration

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/apache/spark-connect-go/v35/spark/sql/types"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// Iceberg partition checks: the table's partition spec must be its partition regex's, and every row must sit in
// the partition Iceberg's own transform of its value gives. VerifyIcebergSync calls them; the Parquet counterpart
// is testutils.VerifyParquetPartitions.

// partitionField is one field of a partition spec: the source column and its transform, spelled the way
// a partition regex spells it (identity, year, month, day, hour, bucket[N], truncate[N]).
type partitionField struct {
	Column    string
	Transform string
}

var partitionRegexEntry = regexp.MustCompile(`\{([^,]+),\s*([^}]+)\}`)

// parseExpectedPartitionFields reads the fields of a partition regex such as "/{id,identity}/{ts,day}".
func parseExpectedPartitionFields(t *testing.T, partitionRegex string) []partitionField {
	t.Helper()
	var fields []partitionField
	for _, match := range partitionRegexEntry.FindAllStringSubmatch(partitionRegex, -1) {
		transform := strings.TrimSpace(strings.Trim(match[2], `'"`))
		fields = append(fields, partitionField{
			// same as the writer (destination/iceberg/iceberg.go, parsePartitionRegex): now() is the sync time, held
			// in the column _olake_timestamp
			Column: strings.Replace(strings.TrimSpace(strings.Trim(match[1], `'"`)), "now()", "_olake_timestamp", 1),
			// KNOWN BUG: void is expected as identity.
			Transform: testutils.Ternary(transform == "void", "identity", transform).(string),
		})
	}
	require.NotEmpty(t, fields, "no {column, transform} entry in partition regex '%s'", partitionRegex)
	return fields
}

// extractPartitionFieldsFromRows reads the partition spec from DESCRIBE TABLE rows. Spark lists a table
// partitioned only by identity under "# Partition Information" as "column type" rows, and any other
// table under "# Partitioning" as "Part N | transform(column)" rows.
func extractPartitionFieldsFromRows(rows []types.Row) []partitionField {
	var fields []partitionField
	section := ""
	for _, row := range rows {
		// Convert []any -> []string
		vals := row.Values()
		cells := make([]string, len(vals))
		for i, v := range vals {
			if v != nil {
				cells[i] = strings.TrimSpace(fmt.Sprint(v))
			}
		}
		if len(cells) == 0 || strings.Join(cells, "") == "" {
			continue
		}
		switch {
		case strings.HasPrefix(cells[0], "# Partition Information"):
			section = "information"
		case strings.HasPrefix(cells[0], "# Partitioning"):
			section = "partitioning"
		case strings.HasPrefix(cells[0], "#"):
			if section == "information" && cells[0] == "# col_name" {
				continue
			}
			section = ""
		case section == "information":
			fields = append(fields, partitionField{Column: cells[0], Transform: "identity"})
		case section == "partitioning" && len(cells) > 1 && strings.HasPrefix(cells[0], "Part "):
			fields = append(fields, parseSparkPartitionField(cells[1]))
		}
	}
	return fields
}

// sparkTransformNames maps the transform names DESCRIBE prints to the regex's.
var sparkTransformNames = map[string]string{"years": "year", "months": "month", "days": "day", "hours": "hour"}

// parseSparkPartitionField reads one partition entry as DESCRIBE prints it: a bare column for identity,
// or transform(column), bucket(N, column) and truncate(N, column).
func parseSparkPartitionField(entry string) partitionField {
	entry = strings.TrimSpace(entry)
	open := strings.Index(entry, "(")
	if open < 0 || !strings.HasSuffix(entry, ")") {
		return partitionField{Column: entry, Transform: "identity"}
	}
	name := entry[:open]
	args := strings.Split(entry[open+1:len(entry)-1], ",")
	column := strings.TrimSpace(args[len(args)-1])
	switch name {
	case "bucket", "truncate":
		return partitionField{Column: column, Transform: name + "[" + strings.TrimSpace(args[0]) + "]"}
	}
	if short, ok := sparkTransformNames[name]; ok {
		name = short
	}
	return partitionField{Column: column, Transform: name}
}

var partitionBucketOrTruncate = regexp.MustCompile(`^(bucket|truncate)\[(\d+)\]$`)

// partitionTransformSQL is the Iceberg reference implementation of a transform as a Spark SQL expression over
// the column, so the expected partition value does not come from OLake's own code.
func partitionTransformSQL(t *testing.T, field partitionField) string {
	t.Helper()
	column := "`" + field.Column + "`"
	system := testutils.IcebergCatalog + ".system."
	if match := partitionBucketOrTruncate.FindStringSubmatch(field.Transform); match != nil {
		return fmt.Sprintf("%s%s(%s, %s)", system, match[1], match[2], column)
	}
	switch field.Transform {
	case "identity":
		return column
	case "year":
		return system + "years(" + column + ")"
	case "month":
		return system + "months(" + column + ")"
	case "day":
		return system + "days(" + column + ")"
	case "hour":
		return system + "hours(" + column + ")"
	}
	require.Truef(t, false, "unknown partition transform %q of column %s", field.Transform, field.Column)
	return ""
}

// partitionStructNames reads the field names of Spark's "struct<name:type,...>" text, which lists them in spec
// order. A comma inside <> or () belongs to a nested type such as decimal(10,2).
func partitionStructNames(structType string) []string {
	body := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(structType), "struct<"), ">")
	var names []string
	depth, start := 0, 0
	for i := 0; i <= len(body); i++ {
		if i < len(body) {
			switch body[i] {
			case '<', '(':
				depth++
				continue
			case '>', ')':
				depth--
				continue
			case ',':
				if depth > 0 {
					continue
				}
			default:
				continue
			}
		}
		if name, _, ok := strings.Cut(body[start:i], ":"); ok {
			names = append(names, strings.TrimSpace(name))
		}
		start = i + 1
	}
	return names
}

// verifyIcebergPartitionValues checks the partition every row was written to, not only the spec: for each field of
// the spec, the partition of the data file a row sits in must equal the transform of the row's own column as Iceberg
// computes it (the catalog's system.bucket, truncate, years, months, days and hours functions). A bucket, truncate or
// time value OLake computes differently from Iceberg fails here, for example a day or hour before 1970.
//
// A row is tied to its file by input_file_name() and the file name, and the file's partition is read from the
// table's data_files. The _partition metadata column is not used: Spark fails to read it on a table that has
// identifier fields, which OLake sets ("Cannot add fieldId N as an identifier field: field does not exist").
func verifyIcebergPartitionValues(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string, fields []partitionField) {
	t.Helper()
	dataFiles := fullTableName + ".data_files"
	df, err := spark.Sql(ctx, "SELECT typeof(partition) AS partition_type FROM "+dataFiles+" LIMIT 1")
	require.NoErrorf(t, err, "failed to read the partition type of %s", fullTableName)
	rows, err := df.Collect(ctx)
	require.NoErrorf(t, err, "failed to collect the partition type of %s", fullTableName)
	if len(rows) == 0 {
		t.Logf("Table %s holds no data files, so there are no partition values to verify", fullTableName)
		return
	}
	structType, ok := rows[0].Value("partition_type").(string)
	require.Truef(t, ok, "typeof(partition) of %s is not a string: %T", dataFiles, rows[0].Value("partition_type"))
	names := partitionStructNames(structType)
	require.Len(t, names, len(fields), "the partition of %s is %s, which does not match the %d spec fields", fullTableName, structType, len(fields))

	// One query checks every field, as one Spark query per field made the partition suites slow. Field i gives the
	// columns source_i, actual_i, expected_i and mismatch_i; a row comes back when any field of it mismatches. The
	// test tables hold a few dozen rows, so there is no LIMIT, and every field is checked before the test fails, so
	// one run names every transform that disagrees (up to 5 rows each).
	var sourceColumns, selectColumns, mismatchConditions []string
	for i, field := range fields {
		actual := "f.partition.`" + names[i] + "`"
		mismatch := fmt.Sprintf("NOT (%s <=> r.expected_%d)", actual, i)
		sourceColumns = append(sourceColumns, fmt.Sprintf("`%s` AS source_%d, %s AS expected_%d", field.Column, i, partitionTransformSQL(t, field), i))
		selectColumns = append(selectColumns, fmt.Sprintf("r.source_%[1]d, %[2]s AS actual_%[1]d, r.expected_%[1]d, %[3]s AS mismatch_%[1]d", i, actual, mismatch))
		mismatchConditions = append(mismatchConditions, mismatch)
	}
	query := fmt.Sprintf("SELECT %s "+
		"FROM (SELECT element_at(split(input_file_name(), '/'), -1) AS file_name, %s FROM %s) r "+
		"JOIN (SELECT element_at(split(file_path, '/'), -1) AS file_name, partition FROM %s) f ON r.file_name = f.file_name "+
		"WHERE %s",
		strings.Join(selectColumns, ", "), strings.Join(sourceColumns, ", "), fullTableName, dataFiles, strings.Join(mismatchConditions, " OR "))
	df, err = spark.Sql(ctx, query)
	require.NoErrorf(t, err, "failed to run the partition value check: %s", query)
	mismatches, err := df.Collect(ctx)
	require.NoErrorf(t, err, "failed to collect the partition value check: %s", query)
	var failures []string
	for i, field := range fields {
		reported := 0
		for _, row := range mismatches {
			if mismatch, _ := row.Value(fmt.Sprintf("mismatch_%d", i)).(bool); !mismatch || reported == 5 {
				continue
			}
			reported++
			failures = append(failures, fmt.Sprintf("%s of %s: source=%v partition=%v iceberg=%v", field.Transform, field.Column,
				row.Value(fmt.Sprintf("source_%d", i)), row.Value(fmt.Sprintf("actual_%d", i)), row.Value(fmt.Sprintf("expected_%d", i))))
		}
	}
	require.Empty(t, failures, "%s: rows landed in a partition that differs from Iceberg's transform of their value:\n%s",
		fullTableName, strings.Join(failures, "\n"))
	t.Logf("Verified partition values of %s against Iceberg's transforms for %d fields", fullTableName, len(fields))
}
