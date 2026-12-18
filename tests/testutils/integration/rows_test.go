package integration

import (
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

func TestMatchRows(t *testing.T) {
	base := map[string]any{"v": "a"}
	byID := RowExpectation{KeyColumn: "id", Expected: testutils.RowsOf(base, testutils.Keys(1, 3))}
	row := func(id any) map[string]any { return map[string]any{"id": id, "v": "a"} }

	tests := []struct {
		name    string
		rows    RowExpectation
		actual  []map[string]any
		wantErr string
	}{
		{"exact rows in any order", byID, []map[string]any{row(int64(3)), row(int32(1)), row(float64(2))}, ""},
		{"a row written twice hides a lost row", byID, []map[string]any{row(1), row(2), row(2)}, "written twice"},
		{"a row lost", byID, []map[string]any{row(1), row(2)}, "missing the expected rows with key id = 3"},
		{"a row not expected", byID, []map[string]any{row(1), row(2), row(3), row(4)}, "id = 4 is not expected"},
		{"a row without the key column", byID, []map[string]any{{"v": "a"}}, `no key column "id"`},
		{"no RowKey", RowExpectation{Expected: byID.Expected}, []map[string]any{row(1)}, "no RowKey"},
		{"a string key matches an integer expected key", byID, []map[string]any{row("1"), row("2"), row("3")}, ""},
		{
			"a string key, such as an _olake_id",
			RowExpectation{KeyColumn: "_olake_id", Expected: testutils.RowsOf(base, []any{"a1", "b2"})},
			[]map[string]any{{"_olake_id": "b2"}, {"_olake_id": "a1"}},
			"",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			matched, err := tc.rows.matchRows(tc.actual, "Iceberg")
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if len(matched) != len(tc.actual) {
					t.Fatalf("matched %d rows, want %d", len(matched), len(tc.actual))
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got error %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestRowsOfCopiesBase(t *testing.T) {
	base := map[string]any{"v": "a"}
	rows := testutils.RowsOf(base, []any{1, 2}, func(key any, row map[string]any) { row["n"] = key })
	if rows[1]["n"] != 1 || rows[2]["n"] != 2 {
		t.Fatalf("each row must get its own override, got %v", rows)
	}
	if _, changed := base["n"]; changed {
		t.Fatalf("RowsOf must not change the base row, got %v", base)
	}
	merged := rows.Merge(testutils.RowsOf(base, []any{3}))
	if len(merged) != 3 || len(rows) != 2 {
		t.Fatalf("Merge must add the other rows without changing the receiver, got %d and %d rows", len(merged), len(rows))
	}
}
