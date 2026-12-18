package testutils

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestTableName(t *testing.T) {
	cfg := &TestConfig{Driver: "postgres", Suite: "sync_x"}
	if got, want := cfg.TableName("postgres"), "test_table_olake_postgres_sync_x"; got != want {
		t.Fatalf("driver table name = %q, want %q", got, want)
	}
	if got, want := cfg.TableName("events"), "test_table_olake_events_sync_x"; got != want {
		t.Fatalf("keyed table name = %q, want %q", got, want)
	}
}

// twoStreamCatalog is a streams v1 document with two tables, both selected.
func twoStreamCatalog(t *testing.T, namespace string) *TestConfig {
	t.Helper()
	doc := map[string]interface{}{
		"streams": []interface{}{
			map[string]interface{}{"stream": map[string]interface{}{"name": "t_a", "namespace": namespace, "selectable_columns": []interface{}{"id", "skip_a"}}},
			map[string]interface{}{"stream": map[string]interface{}{"name": "t_b", "namespace": namespace, "selectable_columns": []interface{}{"id", "skip_b"}}},
		},
		"selected_streams": map[string]interface{}{
			namespace: []interface{}{
				map[string]interface{}{"stream_name": "t_a"},
				map[string]interface{}{"stream_name": "t_b"},
			},
		},
	}
	dir := t.TempDir()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "streams.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return &TestConfig{Driver: "postgres", StreamsV1: true, TestWorkingDir: dir}
}

func selectedByName(t *testing.T, cfg *TestConfig, namespace string) map[string]map[string]interface{} {
	t.Helper()
	doc, err := cfg.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]map[string]interface{}{}
	selected, _ := doc["selected_streams"].(map[string]interface{})
	entries, _ := selected[namespace].([]interface{})
	for _, raw := range entries {
		entry := raw.(map[string]interface{})
		out[entry["stream_name"].(string)] = entry
	}
	return out
}

func TestUpdateSelectedStreamsKeepsEveryRequestedStreamWithItsOwnSettings(t *testing.T) {
	cfg := twoStreamCatalog(t, "ns")
	err := UpdateSelectedStreams(cfg, "ns", []StreamSelection{
		{Name: "t_a", PartitionRegex: "/{id,identity}", StreamSettings: StreamSettings{ExcludedColumns: []string{"skip_a"}}},
		{Name: "t_b", StreamSettings: StreamSettings{FilterConfig: `{"logical_operator":"And","conditions":[]}`}},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := selectedByName(t, cfg, "ns")
	if len(got) != 2 {
		t.Fatalf("both streams must stay selected, got %v", got)
	}
	if got["t_a"]["partition_regex"] != "/{id,identity}" || got["t_b"]["partition_regex"] != "" {
		t.Fatalf("partition regex is per stream: %v", got)
	}
	if got["t_a"]["normalization"] != true || got["t_b"]["normalization"] != true {
		t.Fatalf("normalization must be on for every selected stream: %v", got)
	}
	columns := got["t_a"]["selected_columns"].(map[string]interface{})["columns"]
	if !reflect.DeepEqual(columns, []interface{}{"id"}) {
		t.Fatalf("t_a must drop skip_a, got %v", columns)
	}
	if _, ok := got["t_b"]["selected_columns"]; ok {
		t.Fatalf("t_b excludes nothing, so it must keep every column: %v", got["t_b"])
	}
	if filter, _ := got["t_b"]["filter_config"].(map[string]interface{}); filter["logical_operator"] != "And" {
		t.Fatalf("filter is per stream: %v", got["t_b"]["filter_config"])
	}
}

// A stream is selected with normalization on unless its own settings turn it off; the other streams keep theirs.
func TestUpdateSelectedStreamsWritesEachStreamsNormalization(t *testing.T) {
	on, off := true, false
	for _, tc := range []struct {
		name    string
		setting *bool
		want    bool
	}{
		{"not set is on", nil, true},
		{"set on", &on, true},
		{"set off", &off, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := twoStreamCatalog(t, "ns")
			err := UpdateSelectedStreams(cfg, "ns", []StreamSelection{
				{Name: "t_a", StreamSettings: StreamSettings{Normalization: tc.setting}},
				{Name: "t_b"},
			})
			if err != nil {
				t.Fatal(err)
			}
			got := selectedByName(t, cfg, "ns")
			if got["t_a"]["normalization"] != tc.want {
				t.Errorf("t_a normalization = %v, want %v", got["t_a"]["normalization"], tc.want)
			}
			if got["t_b"]["normalization"] != true {
				t.Errorf("t_b sets nothing, so its normalization must stay on, got %v", got["t_b"]["normalization"])
			}
		})
	}
}

// The catalog render writes a stream's text filter (${filter}); a selection leaves it as it is.
func TestUpdateSelectedStreamsKeepsAStreamsTextFilter(t *testing.T) {
	cfg := twoStreamCatalog(t, "ns")
	textFilter := `age > 18 and status = "active"`
	err := cfg.Catalog().Edit(func(doc map[string]interface{}) error {
		SelectedStreamEntry(doc, "ns", "t_a")["filter"] = textFilter
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	selections := []StreamSelection{{Name: "t_a"}, {Name: "t_b"}}
	if err := UpdateSelectedStreams(cfg, "ns", selections); err != nil {
		t.Fatal(err)
	}
	got := selectedByName(t, cfg, "ns")
	if got["t_a"]["filter"] != textFilter {
		t.Errorf("t_a filter = %v, want the rendered %q", got["t_a"]["filter"], textFilter)
	}
	if _, set := got["t_b"]["filter"]; set {
		t.Errorf("t_b has no text filter, so its entry must have no filter field, got %v", got["t_b"]["filter"])
	}
}

func TestUpdateSelectedStreamsDropsTheStreamsNotRequested(t *testing.T) {
	cfg := twoStreamCatalog(t, "ns")
	if err := UpdateSelectedStreams(cfg, "ns", []StreamSelection{{Name: "t_b"}}); err != nil {
		t.Fatal(err)
	}
	got := selectedByName(t, cfg, "ns")
	if _, ok := got["t_a"]; ok || len(got) != 1 {
		t.Fatalf("only t_b may stay selected, got %v", got)
	}
	doc, _ := cfg.Catalog().Read()
	if streams := doc["streams"].([]interface{}); len(streams) != 2 {
		t.Fatalf("streams[] must keep every entry, got %d", len(streams))
	}
}

func TestUpdateSelectedStreamsFailsOnAnUnknownStream(t *testing.T) {
	cfg := twoStreamCatalog(t, "ns")
	err := UpdateSelectedStreams(cfg, "ns", []StreamSelection{{Name: "t_a"}, {Name: "missing"}})
	if err == nil {
		t.Fatal("an unknown stream must be an error")
	}
	if got := selectedByName(t, cfg, "ns"); len(got) != 2 {
		t.Fatalf("a failed selection must leave the catalog untouched, got %v", got)
	}
}

// A setting placeholder renders the test's value when one is set, else the default the template
// writes after ":-", else empty. A cursor_field, filter_config or filter that renders empty is left out of
// the catalog, and a filter_config that renders as text becomes the object it spells.
func TestRenderCatalogSettingPlaceholders(t *testing.T) {
	dir := t.TempDir()
	tmpl := `{"selected_streams":{"ns":[{"partition_regex":"${partition_regex:-}","stream_name":"t_${table}_${suite}","sync_mode":"${sync_mode:-cdc}","cursor_field":"${cursor_field}","filter_config":"${filter_config}","filter":"${filter}"}]},"streams":[{"stream":{"name":"t_${table}_${suite}","namespace":"ns","cursor_field":"${cursor_field:-id}"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "streams.template.json"), []byte(tmpl), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &TestConfig{Driver: "a", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
	catalog, err := cfg.RenderCatalog("", []CatalogTable{{Key: "a"},
		{Key: "b", PartitionRegex: `/{x "q",identity}`, SyncMode: "incremental", CursorField: "ts", FilterConfig: `{"logical_operator":"And","conditions":[]}`, TextFilter: `"id" >= 10`}})
	if err != nil {
		t.Fatal(err)
	}
	doc, err := catalog.Read()
	if err != nil {
		t.Fatal(err)
	}
	defaults, set := SelectedStreamEntry(doc, "ns", "t_a_s"), SelectedStreamEntry(doc, "ns", "t_b_s")
	if defaults["partition_regex"] != "" || defaults["sync_mode"] != "cdc" {
		t.Fatalf("defaults = %v, want an empty partition_regex and sync_mode cdc", defaults)
	}
	for _, key := range []string{"cursor_field", "filter_config", "filter"} {
		if _, has := defaults[key]; has {
			t.Fatalf("an unset %s must be left out, got %v", key, defaults)
		}
	}
	if AvailableStreamEntry(doc, "ns", "t_a_s")["cursor_field"] != "id" || AvailableStreamEntry(doc, "ns", "t_b_s")["cursor_field"] != "ts" {
		t.Fatalf("stream cursor_field: want the default id and the set ts, got %v", doc["streams"])
	}
	if set["partition_regex"] != `/{x "q",identity}` || set["sync_mode"] != "incremental" || set["cursor_field"] != "ts" || set["filter"] != `"id" >= 10` {
		t.Fatalf("set = %v, want the values the table set", set)
	}
	if filter, ok := set["filter_config"].(map[string]interface{}); !ok || filter["logical_operator"] != "And" {
		t.Fatalf("filter_config = %v, want the JSON object", set["filter_config"])
	}

	if _, err := cfg.RenderCatalog("", []CatalogTable{{Key: "a", FilterConfig: "not json"}}); err == nil {
		t.Fatal("a filter config that is not a JSON object must fail the render")
	}
	if err := os.WriteFile(filepath.Join(dir, "streams.template.json"), []byte(`{"streams":[],"x":"${nope:-1}"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.RenderCatalog("", []CatalogTable{{Key: "a"}}); err == nil {
		t.Fatal("an unknown placeholder must fail the render")
	}
	if _, err := cfg.RenderCatalog("", nil); err == nil {
		t.Fatal("a render with no table must fail")
	}
}

// ${namespace:-default} renders the template's namespace unless the table names another: on the
// stream and as the key its selected entry sits under.
func TestRenderCatalogNamespacePlaceholder(t *testing.T) {
	dir := t.TempDir()
	tmpl := `{"selected_streams":{"${namespace:-public}":[{"stream_name":"t_${table}_${suite}"}]},"streams":[{"stream":{"name":"t_${table}_${suite}","namespace":"${namespace:-public}"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "streams.template.json"), []byte(tmpl), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &TestConfig{Driver: "a", Suite: "s", StreamsV1: true, TestWorkingDir: dir}
	catalog, err := cfg.RenderCatalog("", []CatalogTable{{Key: "a"}, {Key: "b", Namespace: "sales"}})
	if err != nil {
		t.Fatal(err)
	}
	doc, err := catalog.Read()
	if err != nil {
		t.Fatal(err)
	}
	if AvailableStreamEntry(doc, "public", "t_a_s") == nil || SelectedStreamEntry(doc, "public", "t_a_s") == nil {
		t.Fatalf("the default namespace must hold t_a_s: %v", doc)
	}
	if AvailableStreamEntry(doc, "sales", "t_b_s") == nil || SelectedStreamEntry(doc, "sales", "t_b_s") == nil {
		t.Fatalf("the set namespace must hold t_b_s: %v", doc)
	}
}

// Settings that are not text render as text inside the template's string and come out typed:
// booleans, lists of names, and nothing at all when unset with no default.
func TestRenderCatalogTypedSettingPlaceholders(t *testing.T) {
	dir := t.TempDir()
	tmpl := `{"selected_streams":{"ns":[{"stream_name":"t_${table}_${suite}","normalization":"${normalization:-false}","update_type":"${update_type}","append_mode":"${append_mode}","dedup_keys":"${dedup_keys}"}]},"streams":[{"stream":{"name":"t_${table}_${suite}","namespace":"ns","source_defined_primary_key":"${primary_key:-k1,k2}"}},{"stream":{"name":"none_${table}","namespace":"ns","source_defined_primary_key":"${primary_key:-}"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "streams.template.json"), []byte(tmpl), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &TestConfig{Driver: "a", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
	on, off := true, false
	catalog, err := cfg.RenderCatalog("", []CatalogTable{{Key: "a"},
		{Key: "b", Normalization: &on, UpdateType: "dv", AppendMode: &off, DedupKeys: []string{"x", "y"}, PrimaryKey: []string{"id"}}})
	if err != nil {
		t.Fatal(err)
	}
	doc, err := catalog.Read()
	if err != nil {
		t.Fatal(err)
	}
	defaults, set := SelectedStreamEntry(doc, "ns", "t_a_s"), SelectedStreamEntry(doc, "ns", "t_b_s")
	if defaults["normalization"] != false {
		t.Fatalf("normalization = %v, want the default false as a boolean", defaults["normalization"])
	}
	for _, key := range []string{"update_type", "append_mode", "dedup_keys"} {
		if _, has := defaults[key]; has {
			t.Fatalf("an unset %s must be left out, got %v", key, defaults)
		}
	}
	if set["normalization"] != true || set["append_mode"] != false || set["update_type"] != "dv" {
		t.Fatalf("set = %v, want normalization true, append_mode false, update_type dv", set)
	}
	if !reflect.DeepEqual(set["dedup_keys"], []interface{}{"x", "y"}) {
		t.Fatalf("dedup_keys = %v, want [x y]", set["dedup_keys"])
	}
	keysOf := func(stream string) interface{} {
		return AvailableStreamEntry(doc, "ns", stream)["source_defined_primary_key"]
	}
	if !reflect.DeepEqual(keysOf("t_a_s"), []interface{}{"k1", "k2"}) || !reflect.DeepEqual(keysOf("t_b_s"), []interface{}{"id"}) {
		t.Fatalf("primary keys = %v / %v, want [k1 k2] and [id]", keysOf("t_a_s"), keysOf("t_b_s"))
	}
	if !reflect.DeepEqual(keysOf("none_a"), []interface{}{}) {
		t.Fatalf("an empty primary key default must render an empty list, got %v", keysOf("none_a"))
	}
}

// selected_streams.template.json holds only the entries under their namespace; the render puts the
// "selected_streams" level around them, so the file olake reads has it.
func TestRenderCatalogWrapsSelectedStreams(t *testing.T) {
	dir := t.TempDir()
	available := `{"streams":[{"stream":{"name":"t_${table}_${suite}","namespace":"${namespace:-ns}"}}]}`
	selected := `{"${namespace:-ns}":[{"partition_regex":"${partition_regex:-}","stream_name":"t_${table}_${suite}","sync_mode":"${sync_mode:-cdc}","cursor_field":"${cursor_field}"}]}`
	for name, text := range map[string]string{"available_streams.template.json": available, "selected_streams.template.json": selected} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := &TestConfig{Driver: "a", Suite: "s", Namespace: "ns", TestWorkingDir: dir}
	catalog, err := cfg.RenderCatalog("", []CatalogTable{{Key: "a"}, {Key: "b", PartitionRegex: "/{x,identity}", SyncMode: "incremental", CursorField: "id"}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "selected_streams.json"))
	if err != nil {
		t.Fatal(err)
	}
	var written map[string]map[string][]map[string]interface{}
	if err := json.Unmarshal(raw, &written); err != nil {
		t.Fatalf("selected_streams.json: %v", err)
	}
	if len(written) != 1 || len(written["selected_streams"]["ns"]) != 2 {
		t.Fatalf("selected_streams.json = %s, want the selected_streams level around two entries in ns", raw)
	}
	doc, err := catalog.Read()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]interface{}{"partition_regex": "", "stream_name": "t_a_s", "sync_mode": "cdc"}
	if got := SelectedStreamEntry(doc, "ns", "t_a_s"); !reflect.DeepEqual(got, want) {
		t.Fatalf("default entry = %v, want %v", got, want)
	}
	want = map[string]interface{}{"partition_regex": "/{x,identity}", "stream_name": "t_b_s", "sync_mode": "incremental", "cursor_field": "id"}
	if got := SelectedStreamEntry(doc, "ns", "t_b_s"); !reflect.DeepEqual(got, want) {
		t.Fatalf("set entry = %v, want %v", got, want)
	}
}

// A stream names one partition regex per destination, and each destination reads its own.
func TestDestinationPartitionRegexPicksTheDestinationsRegex(t *testing.T) {
	settings := StreamSettings{IcebergPartitionRegex: "/{id,identity}/{ts,day}", ParquetPartitionRegex: "/{ts,,DD}"}
	if got := settings.DestinationPartitionRegex("iceberg"); got != "/{id,identity}/{ts,day}" {
		t.Fatalf("iceberg regex = %q", got)
	}
	if got := settings.DestinationPartitionRegex("parquet"); got != "/{ts,,DD}" {
		t.Fatalf("parquet regex = %q", got)
	}
	if got := settings.PartitionColumns("iceberg"); len(got) != 2 || got[0] != "id" || got[1] != "ts" {
		t.Fatalf("iceberg partition columns = %v", got)
	}
	if got := settings.PartitionColumns("parquet"); len(got) != 1 || got[0] != "ts" {
		t.Fatalf("parquet partition columns = %v", got)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("an unknown destination type must panic")
		}
	}()
	settings.DestinationPartitionRegex("delta")
}
