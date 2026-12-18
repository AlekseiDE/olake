package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

// SelectTablesWith must apply each table's regex and excluded column, and keep only the tables it
// was given.
func TestSelectTablesKeepsOnlyGivenTables(t *testing.T) {
	doc := map[string]interface{}{
		"streams": []interface{}{
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_s", "namespace": "ns", "selectable_columns": []interface{}{"id", "x"}}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_events_s", "namespace": "ns", "selectable_columns": []interface{}{"event_id", "y"}}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_other_s", "namespace": "ns"}},
		},
		"selected_streams": map[string]interface{}{"ns": []interface{}{
			map[string]interface{}{"stream_name": "test_table_olake_s"},
			map[string]interface{}{"stream_name": "test_table_olake_events_s"},
			map[string]interface{}{"stream_name": "test_table_olake_other_s"},
		}},
	}
	dir := t.TempDir()
	raw, _ := json.Marshal(doc)
	if err := os.WriteFile(filepath.Join(dir, "streams.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
	settings := testutils.StreamSettings{IcebergPartitionRegex: "/{id,identity}", ParquetPartitionRegex: "/{id,null_id,}", ExcludedColumns: []string{"x"}}
	cfg.Tables = map[string]*testutils.TableSpec{
		"":       {ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{"add": rowOf("a")}, StreamSettings: settings},
		"events": {ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{"add": rowOf("b")}, StreamSettings: settings},
	}
	th := &TestHandler{TestConfig: cfg}

	if err := th.SelectTablesWith(th.TableSpecs(), false, "iceberg"); err != nil {
		t.Fatal(err)
	}
	read, err := cfg.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	entries := read["selected_streams"].(map[string]interface{})["ns"].([]interface{})
	if len(entries) != 2 {
		t.Fatalf("only the two requested tables may stay selected, got %v", entries)
	}
	byName := map[string]map[string]interface{}{}
	for _, raw := range entries {
		entry := raw.(map[string]interface{})
		byName[entry["stream_name"].(string)] = entry
	}
	for name, entry := range byName {
		if got := entry["partition_regex"]; got != "/{id,identity}" {
			t.Errorf("%s must use its own regex, got %v", name, got)
		}
	}
	cols := func(name string) interface{} {
		return byName[name]["selected_columns"].(map[string]interface{})["columns"]
	}
	if got := cols("test_table_olake_s"); len(got.([]interface{})) != 1 || got.([]interface{})[0] != "id" {
		t.Errorf("the default table must drop x, got %v", got)
	}
	if got := cols("test_table_olake_events_s"); len(got.([]interface{})) != 2 {
		t.Errorf("the events table has no column x, so it keeps both, got %v", got)
	}
}

// Each table is selected with its own settings.
func TestSelectTablesUsesPerTableSettings(t *testing.T) {
	doc := map[string]interface{}{
		"streams": []interface{}{
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_s", "namespace": "ns", "selectable_columns": []interface{}{"id", "x"}}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_events_s", "namespace": "ns", "selectable_columns": []interface{}{"event_id", "y"}}},
		},
		"selected_streams": map[string]interface{}{"ns": []interface{}{
			map[string]interface{}{"stream_name": "test_table_olake_s"},
			map[string]interface{}{"stream_name": "test_table_olake_events_s"},
		}},
	}
	dir := t.TempDir()
	raw, _ := json.Marshal(doc)
	if err := os.WriteFile(filepath.Join(dir, "streams.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
	cfg.Tables = map[string]*testutils.TableSpec{
		"": {ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{"add": rowOf("a")},
			StreamSettings: testutils.StreamSettings{IcebergPartitionRegex: "/{id,identity}", ExcludedColumns: []string{"x"}}},
		"events": {ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{"add": rowOf("b")},
			StreamSettings: testutils.StreamSettings{IcebergPartitionRegex: "/{event_id,bucket[4]}", ExcludedColumns: []string{"y"}}},
	}
	th := &TestHandler{TestConfig: cfg}
	if err := th.SelectTablesWith(th.TableSpecs(), false, "iceberg"); err != nil {
		t.Fatal(err)
	}
	read, err := cfg.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]map[string]interface{}{}
	for _, raw := range read["selected_streams"].(map[string]interface{})["ns"].([]interface{}) {
		entry := raw.(map[string]interface{})
		byName[entry["stream_name"].(string)] = entry
	}
	if got := byName["test_table_olake_s"]["partition_regex"]; got != "/{id,identity}" {
		t.Errorf("the default table uses its own regex, got %v", got)
	}
	if got := byName["test_table_olake_events_s"]["partition_regex"]; got != "/{event_id,bucket[4]}" {
		t.Errorf("the events table uses its own regex, got %v", got)
	}
	eventsCols := byName["test_table_olake_events_s"]["selected_columns"].(map[string]interface{})["columns"].([]interface{})
	if len(eventsCols) != 1 || eventsCols[0] != "event_id" {
		t.Errorf("the events table drops its own excluded column y, got %v", eventsCols)
	}
}

// A table's normalization setting reaches both places the catalog takes it from: the rendered template value and the
// selected stream entry. A table that sets nothing stays on.
func TestTableNormalizationReachesTheCatalog(t *testing.T) {
	normalizationOff := false
	doc := map[string]interface{}{
		"streams": []interface{}{
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_s", "namespace": "ns"}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "test_table_olake_raw_s", "namespace": "ns"}},
		},
		"selected_streams": map[string]interface{}{"ns": []interface{}{
			map[string]interface{}{"stream_name": "test_table_olake_s"},
			map[string]interface{}{"stream_name": "test_table_olake_raw_s"},
		}},
	}
	dir := t.TempDir()
	raw, _ := json.Marshal(doc)
	if err := os.WriteFile(filepath.Join(dir, "streams.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
	cfg.Tables = map[string]*testutils.TableSpec{
		"":    {ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{"add": rowOf("a")}},
		"raw": {ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{"add": rowOf("b")}, StreamSettings: testutils.StreamSettings{Normalization: &normalizationOff}},
	}
	th := &TestHandler{TestConfig: cfg}

	for _, table := range th.catalogTablesWithSettings("iceberg") {
		want := table.Key != "raw"
		if table.Normalization == nil || *table.Normalization != want {
			t.Errorf("rendered table %q: normalization = %v, want %v", table.Key, table.Normalization, want)
		}
	}

	if err := th.SelectTablesWith(th.TableSpecs(), false, "iceberg"); err != nil {
		t.Fatal(err)
	}
	read, err := cfg.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range read["selected_streams"].(map[string]interface{})["ns"].([]interface{}) {
		entry := raw.(map[string]interface{})
		want := entry["stream_name"] != "test_table_olake_raw_s"
		if entry["normalization"] != want {
			t.Errorf("selected stream %v: normalization = %v, want %v", entry["stream_name"], entry["normalization"], want)
		}
	}
}
