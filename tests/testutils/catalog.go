package testutils

import (
	"fmt"
	"strconv"
	"strings"
)

// The catalog files in a suite's working directory
const (
	AvailableStreamsFile = "available_streams.json"
	SelectedStreamsFile  = "selected_streams.json"
	// StreamsFile is the streams v1 catalog
	StreamsFile = "streams.json"
)

// CatalogFiles is one catalog in a suite's working directory: the available_streams.json +
// selected_streams.json pair, or streams.json under streams v1. Either way the harness reads and
// edits it as a single {"streams": [...], "selected_streams": {...}} document, the shape both
// formats share.
type CatalogFiles struct {
	streamsV1 bool
	streams   string
	available string
	selected  string
}

// Catalog is the working catalog discover writes and sync reads.
func (c *TestConfig) Catalog() CatalogFiles {
	return c.catalogNamed("")
}

// catalogNamed is the catalog whose files carry prefix ahead of their usual names.
func (c *TestConfig) catalogNamed(prefix string) CatalogFiles {
	return CatalogFiles{
		streamsV1: c.StreamsV1,
		streams:   c.GetFilePath(prefix + StreamsFile),
		available: c.GetFilePath(prefix + AvailableStreamsFile),
		selected:  c.GetFilePath(prefix + SelectedStreamsFile),
	}
}

// RenderCatalog renders the committed catalog templates into the catalog whose files carry prefix
// ahead of their usual names, an empty prefix being the working catalog, and returns it. A template
// holds one stream, named with ${table}; it is rendered once for every table and the streams are
// joined into one catalog. At least one table is required.
//
// selected_streams.template.json holds only what sits inside "selected_streams" -- the entries,
// under their namespace -- and the render puts that level around it.
func (c *TestConfig) RenderCatalog(prefix string, tables []CatalogTable) (CatalogFiles, error) {
	if len(tables) == 0 {
		return CatalogFiles{}, fmt.Errorf("rendering the catalog of driver %q suite %q needs at least one table", c.Driver, c.Suite)
	}
	files := []string{AvailableStreamsFile, SelectedStreamsFile}
	if c.StreamsV1 {
		files = []string{StreamsFile}
	}
	for _, file := range files {
		var doc map[string]interface{}
		for _, table := range tables {
			rendered, err := c.renderTemplate(catalogTemplate(file), table)
			if err != nil {
				return CatalogFiles{}, err
			}
			other, err := ParseJSONDoc(rendered)
			if err != nil {
				return CatalogFiles{}, fmt.Errorf("failed to parse the rendered %s: %s", file, err)
			}
			if file == SelectedStreamsFile {
				other = map[string]interface{}{"selected_streams": other}
			}
			if err := settleRenderedSettings(other); err != nil {
				return CatalogFiles{}, fmt.Errorf("failed to render %s for table %s: %s", file, table.Key, err)
			}
			if doc == nil {
				doc = other
				continue
			}
			joinCatalog(doc, other)
		}
		if err := writeJSONDoc(c.GetFilePath(prefix+file), doc); err != nil {
			return CatalogFiles{}, err
		}
	}
	return c.catalogNamed(prefix), nil
}

// settleRenderedSettings finishes the settings a placeholder cannot spell on its own. A
// placeholder sits inside a JSON string, so a setting that is not text renders as text first and is
// given its type here:
//   - cursor_field, update_type, filter_config, filter, normalization, append_mode and dedup_keys that
//     rendered empty are dropped, because olake leaves an unset one out of the catalog;
//   - normalization and append_mode become booleans, filter_config the JSON object it spells,
//     dedup_keys and source_defined_primary_key the list of their comma-separated names.
func settleRenderedSettings(doc map[string]interface{}) error {
	names := func(text string) []interface{} {
		list := []interface{}{}
		for _, name := range strings.Split(text, ",") {
			if name = strings.TrimSpace(name); name != "" {
				list = append(list, name)
			}
		}
		return list
	}
	settle := func(entry map[string]interface{}) error {
		for _, key := range []string{"cursor_field", "update_type", "filter_config", "filter", "normalization", "append_mode", "dedup_keys"} {
			if entry[key] == "" {
				delete(entry, key)
			}
		}
		for _, key := range []string{"normalization", "append_mode"} {
			if text, isText := entry[key].(string); isText {
				value, err := strconv.ParseBool(text)
				if err != nil {
					return fmt.Errorf("%s %q is not true or false", key, text)
				}
				entry[key] = value
			}
		}
		if text, isText := entry["dedup_keys"].(string); isText {
			entry["dedup_keys"] = names(text)
		}
		if text, isText := entry["source_defined_primary_key"].(string); isText {
			entry["source_defined_primary_key"] = names(text)
		}
		if filter, isText := entry["filter_config"].(string); isText {
			parsed, err := ParseJSONDoc([]byte(filter))
			if err != nil {
				return fmt.Errorf("filter config %q is not a JSON object: %s", filter, err)
			}
			entry["filter_config"] = parsed
		}
		return nil
	}
	streams, _ := doc["streams"].([]interface{})
	for _, raw := range streams {
		wrapper, _ := raw.(map[string]interface{})
		if stream, ok := wrapper["stream"].(map[string]interface{}); ok {
			if err := settle(stream); err != nil {
				return err
			}
		}
	}
	selected, _ := doc["selected_streams"].(map[string]interface{})
	for _, entries := range selected {
		list, _ := entries.([]interface{})
		for _, raw := range list {
			if entry, ok := raw.(map[string]interface{}); ok {
				if err := settle(entry); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// joinCatalog appends to doc the streams[] entries and the selected_streams entries of other that
// doc does not hold yet. A template can carry a stream with no ${table} in its name (MSSQL's
// systranschemas); it renders the same for every table, so it is kept once.
func joinCatalog(doc, other map[string]interface{}) {
	streams, _ := other["streams"].([]interface{})
	for _, raw := range streams {
		wrapper, _ := raw.(map[string]interface{})
		stream, _ := wrapper["stream"].(map[string]interface{})
		if stream != nil && AvailableStreamEntry(doc, fmt.Sprint(stream["namespace"]), fmt.Sprint(stream["name"])) != nil {
			continue
		}
		existing, _ := doc["streams"].([]interface{})
		doc["streams"] = append(existing, raw)
	}
	otherSelected, ok := other["selected_streams"].(map[string]interface{})
	if !ok {
		return
	}
	selected, ok := doc["selected_streams"].(map[string]interface{})
	if !ok {
		doc["selected_streams"] = otherSelected
		return
	}
	for namespace, entries := range otherSelected {
		more, _ := entries.([]interface{})
		for _, raw := range more {
			entry, _ := raw.(map[string]interface{})
			if entry != nil && SelectedStreamEntry(doc, namespace, fmt.Sprint(entry["stream_name"])) != nil {
				continue
			}
			existing, _ := selected[namespace].([]interface{})
			selected[namespace] = append(existing, raw)
		}
	}
}

// catalogTemplate names the committed template a catalog file renders from.
func catalogTemplate(file string) string {
	return strings.TrimSuffix(file, ".json") + ".template.json"
}

// CatalogArgs points olake at the config's working catalog.
func (c *TestConfig) CatalogArgs() []string {
	if c.StreamsV1 {
		return []string{"--catalog", ContainerPath(StreamsFile)}
	}
	return []string{"--available-streams", ContainerPath(AvailableStreamsFile), "--selected-streams", ContainerPath(SelectedStreamsFile)}
}

func (f CatalogFiles) String() string {
	if f.streamsV1 {
		return f.streams
	}
	return fmt.Sprintf("%s + %s", f.available, f.selected)
}

// Read loads the catalog as a single {"streams", "selected_streams"} document.
func (f CatalogFiles) Read() (map[string]interface{}, error) {
	if f.streamsV1 {
		return readJSONDoc(f.streams)
	}
	available, err := readJSONDoc(f.available)
	if err != nil {
		return nil, err
	}
	selected, err := readJSONDoc(f.selected)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"streams":          available["streams"],
		"selected_streams": selected["selected_streams"],
	}, nil
}

// Write stores a {"streams", "selected_streams"} document as the catalog.
func (f CatalogFiles) Write(doc map[string]interface{}) error {
	if f.streamsV1 {
		return writeJSONDoc(f.streams, doc)
	}
	if err := writeJSONDoc(f.available, map[string]interface{}{"streams": doc["streams"]}); err != nil {
		return err
	}
	return writeJSONDoc(f.selected, map[string]interface{}{"selected_streams": doc["selected_streams"]})
}

// Edit reads the catalog, applies edit to it, and writes it back.
func (f CatalogFiles) Edit(edit func(doc map[string]interface{}) error) error {
	doc, err := f.Read()
	if err != nil {
		return err
	}
	if err := edit(doc); err != nil {
		return err
	}
	return f.Write(doc)
}

// AvailableStreamEntry returns the "stream" object of the streams[] entry for namespace.name, nil when absent.
func AvailableStreamEntry(doc map[string]interface{}, namespace, name string) map[string]interface{} {
	entries, _ := doc["streams"].([]interface{})
	for _, raw := range entries {
		wrapper, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		stream, ok := wrapper["stream"].(map[string]interface{})
		if ok && stream["namespace"] == namespace && stream["name"] == name {
			return stream
		}
	}
	return nil
}

// SelectedStreamEntry returns the selected_streams entry for namespace.name, nil when absent.
func SelectedStreamEntry(doc map[string]interface{}, namespace, name string) map[string]interface{} {
	selected, _ := doc["selected_streams"].(map[string]interface{})
	entries, _ := selected[namespace].([]interface{})
	for _, raw := range entries {
		entry, ok := raw.(map[string]interface{})
		if ok && fmt.Sprint(entry["stream_name"]) == name {
			return entry
		}
	}
	return nil
}
