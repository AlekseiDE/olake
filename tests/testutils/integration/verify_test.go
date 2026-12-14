package integration

import (
	"maps"
	"slices"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql/types"
)

func TestBinaryExpectations(t *testing.T) {
	typeMapping := map[string]string{"binary(16)": "fixed[16]", "blob": "binary", "varchar": "string"}
	declared := map[string]string{"data_fixed_binary": "binary(16)", "data_blob": "blob", "name": "varchar"}
	want := map[string]string{"data_fixed_binary": "fixed[16]", "data_blob": "binary"}
	if got := binaryExpectations(declared, typeMapping); !maps.Equal(got, want) {
		t.Fatalf("binaryExpectations = %v, want %v", got, want)
	}
	for expected, spark := range map[string]string{"fixed[16]": "binary", "binary": "binary", "bigint": "bigint"} {
		if got := sparkTypeOf(expected); got != spark {
			t.Errorf("sparkTypeOf(%q) = %q, want %q", expected, got, spark)
		}
	}
	for expected, kind := range map[string]string{"fixed[16]": "FIXED_LEN_BYTE_ARRAY(16)", "binary": "BYTE_ARRAY"} {
		if got := parquetKindOf(expected); got != kind {
			t.Errorf("parquetKindOf(%q) = %q, want %q", expected, got, kind)
		}
	}
	for _, bad := range []string{"fixed[]", "fixed[0]", "fixed[x]", "fixed[16"} {
		if _, ok := fixedBinaryWidth(bad); ok {
			t.Errorf("fixedBinaryWidth(%q) accepted a malformed width", bad)
		}
	}
}

// describeRow is a DESCRIBE TABLE row for the partition parser tests.
type describeRow []any

func (r describeRow) At(i int) any {
	if i < 0 || i >= len(r) {
		return nil
	}
	return r[i]
}
func (r describeRow) Value(string) any     { return nil }
func (r describeRow) Values() []any        { return r }
func (r describeRow) Len() int             { return len(r) }
func (r describeRow) FieldNames() []string { return nil }

func TestExtractPartitionFieldsFromRows(t *testing.T) {
	rows := func(rs ...describeRow) []types.Row {
		out := make([]types.Row, len(rs))
		for i, r := range rs {
			out[i] = r
		}
		return out
	}
	tests := []struct {
		name string
		rows []types.Row
		want []partitionField
	}{
		{
			name: "identity only: Partition Information section lists column rows",
			rows: rows(
				describeRow{"id", "bigint", ""},
				describeRow{"# Partition Information", "", ""},
				describeRow{"# col_name", "data_type", "comment"},
				describeRow{"id", "bigint", ""},
				describeRow{"name", "string", ""},
				describeRow{"", "", ""},
				describeRow{"# Metadata Columns", "", ""},
				describeRow{"_spec_id", "int", ""},
			),
			want: []partitionField{{"id", "identity"}, {"name", "identity"}},
		},
		{
			name: "transforms: Partitioning section lists Part N rows",
			rows: rows(
				describeRow{"id", "bigint", ""},
				describeRow{"# Partitioning", "", ""},
				describeRow{"Part 0", "id", ""},
				describeRow{"Part 1", "days(ts)", ""},
				describeRow{"Part 2", "bucket(16, name)", ""},
				describeRow{"Part 3", "truncate(4, code)", ""},
				describeRow{"", "", ""},
				describeRow{"# Metadata Columns", "", ""},
			),
			want: []partitionField{{"id", "identity"}, {"ts", "day"}, {"name", "bucket[16]"}, {"code", "truncate[4]"}},
		},
		{
			name: "unpartitioned: no partition section",
			rows: rows(describeRow{"id", "bigint", ""}, describeRow{"name", "string", ""}),
			want: nil,
		},
		{
			name: "rows outside the partition section are not fields",
			rows: rows(
				describeRow{"# Partitioning", "", ""},
				describeRow{"Part 0", "years(ts)", ""},
				describeRow{"# Detailed Table Information", "", ""},
				describeRow{"Part 1", "ignored", ""},
				describeRow{"Name", "tbl", ""},
			),
			want: []partitionField{{"ts", "year"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := extractPartitionFieldsFromRows(tt.rows); !slices.Equal(got, tt.want) {
				t.Fatalf("extractPartitionFieldsFromRows = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseSparkPartitionField(t *testing.T) {
	for entry, want := range map[string]partitionField{
		"id":                {"id", "identity"},
		"years(ts)":         {"ts", "year"},
		"months(ts)":        {"ts", "month"},
		"days(ts)":          {"ts", "day"},
		"hours(ts)":         {"ts", "hour"},
		"bucket(8, id)":     {"id", "bucket[8]"},
		"truncate(10, col)": {"col", "truncate[10]"},
		"  days(ts)  ":      {"ts", "day"},
	} {
		if got := parseSparkPartitionField(entry); got != want {
			t.Errorf("parseSparkPartitionField(%q) = %v, want %v", entry, got, want)
		}
	}
}
