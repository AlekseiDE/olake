package integration

import (
	"reflect"
	"slices"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql/types"
)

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

func TestPartitionStructNames(t *testing.T) {
	got := partitionStructNames("struct<a_bucket:int,b:decimal(10,2),c_day:date,d:struct<x:int,y:int>>")
	want := []string{"a_bucket", "b", "c_day", "d"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := partitionStructNames("struct<>"); len(got) != 0 {
		t.Fatalf("empty struct gave %v", got)
	}
}

func TestPartitionTransformSQL(t *testing.T) {
	cases := map[partitionField]string{
		{Column: "c", Transform: "identity"}:     "`c`",
		{Column: "c", Transform: "bucket[8]"}:    "olake_iceberg.system.bucket(8, `c`)",
		{Column: "c", Transform: "truncate[10]"}: "olake_iceberg.system.truncate(10, `c`)",
		{Column: "c", Transform: "year"}:         "olake_iceberg.system.years(`c`)",
		{Column: "c", Transform: "month"}:        "olake_iceberg.system.months(`c`)",
		{Column: "c", Transform: "day"}:          "olake_iceberg.system.days(`c`)",
		{Column: "c", Transform: "hour"}:         "olake_iceberg.system.hours(`c`)",
	}
	for field, want := range cases {
		if got := partitionTransformSQL(t, field); got != want {
			t.Errorf("%+v: got %s, want %s", field, got, want)
		}
	}
}
