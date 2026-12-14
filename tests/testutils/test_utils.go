package testutils

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils/constants"
)

const (
	SyncTimeout = 10 * time.Minute

	KeepTestDataEnvVar = "OLAKE_TEST_KEEP_DATA"
)

// ExecuteQueryFn drives the driver's source: the suites call it with an operation name, and the
// driver's own implementation knows what that means for its source. A source-wide operation (such
// as "drop-all") runs once; a table operation (such as "create" or "add") runs on every table in
// cfg.Tables, in key order (see TableKeys), named with cfg.TableName(tableKey). A driver that needs
// more of a table (MySQL's PrimaryKey) reads cfg.Tables[tableKey].
type ExecuteQueryFn func(ctx context.Context, t *testing.T, cfg *TestConfig, operation string)

// TableSpec is one source table of a suite: its key, the data a verify expects of it, and its
// stream settings. The suites hold them in TestConfig.Tables, keyed by table key.
type TableSpec struct {
	// Key is the table's part of its name (see TestConfig.TableName): lowercase letters, digits
	// and underscores. The integration handler's tables() fills it from the key of the Tables map
	// on every spec it returns; the entry stored in Tables keeps the zero value. Do not set it.
	//
	// Shared harness code never names a table by key: it runs on every table in Tables. Driver tests
	// that mean their default table use their <driver>DefaultTableKey constant.
	Key                              string
	ExpectedData                     map[string]interface{}
	ExpectedUpdatedData              map[string]interface{}
	ExpectedCDCUpdatedData           map[string]interface{} // expected row after the CDC update when CDC leaves columns out; nil means use ExpectedUpdatedData
	DestinationDataTypeSchema        map[string]string
	UpdatedDestinationDataTypeSchema map[string]string
	// StreamSettings are this table's stream settings: what the catalog selects the table with, the
	// cursor its incremental syncs read, and what the verify expects of it. An empty field means "none".
	StreamSettings
}

// TestConfig holds the configuration for a single test suite run per driver
type TestConfig struct {
	Driver     string
	DataFormat string

	// Suite is the unique identifier for the test suite running.
	// This is used to isolate test data and resources for concurrent test runs.
	Suite string

	// ImagePlatform overrides the platform the driver image runs under, for images that exist
	// only for amd64 and run emulated elsewhere.
	ImagePlatform string

	// ContainerEnv holds KEY=VALUE pairs set in every olake container this config runs.
	ContainerEnv []string

	// DriverVersion identifies the driver revision to run the test against.
	// It can be a released version or a commit ID. Defaults to the local codebase.
	DriverVersion string

	// OlakeRootPath is the repo the tests run from, the directory `make docker.<driver>.build`
	// runs in and the committed fixtures are read from. Resolved by setupWorkingDir.
	OlakeRootPath string

	// TestWorkingDir is this config's private /tmp working dir, the folder where we run olake
	// commands and expect the generated files. Every file the suite reads or writes lives in it and
	// is addressed by name through GetFilePath, so there is no path to keep a field for.
	TestWorkingDir string

	// SeedExcludedColumns names the columns this suite must leave out of its seed data entirely --
	// columns the binary under test cannot sync at any price. The backward-compatibility runner
	// fills it in per baseline from its rules; every other suite leaves it empty, so a driver's
	// ExecuteQuery reads it and seeds everything by default.
	SeedExcludedColumns []string `json:"-"`

	// SourceBaseConfig is the working copy of source.json, parsed: the suite's own credentials,
	// database and prefixes, after isolateSuiteConfigs renamed what it isolates. ExecuteQuery connects with
	// it, so the harness and olake always drive the same source.
	SourceBaseConfig SourceConfig `json:"-"`

	// DestinationDB is the namespace this suite's syncs write to, read out of the catalog once
	// IsolateDestinationDB has suffixed it with the suite.
	DestinationDB string

	SkipSchemaEvolution bool

	// StreamsV1 runs olake against the deprecated streams.json (--catalog) instead of
	// available_streams.json + selected_streams.json. Remove with streams v1 support.
	StreamsV1 bool

	// Driver shape: the same for every suite this driver runs, so it is declared once here
	// rather than per test.
	Namespace    string
	ExecuteQuery ExecuteQueryFn `json:"-"`
	// Tables are the tables the suite drives, keyed by table key. A table operation of ExecuteQuery runs
	// on all of them, in key order. Every suite
	// sets them: integration.NewHandler, the compatibility suite for each side, and the driver tests for
	// memory, performance and their own suites.
	Tables map[string]*TableSpec `json:"-"`
}

type TestConfigOption func(*TestConfig)

// NewTestConfig builds a driver's config from what a suite cannot derive for itself: the source it
// reads and the namespace it drives. dataFormat names the driver's testdata subdirectory, for the
// drivers that have one.
func NewTestConfig(t *testing.T, driver constants.DriverType, namespace string, executeQuery ExecuteQueryFn, opts ...TestConfigOption) (*TestConfig, error) {
	t.Helper()
	cfg := &TestConfig{
		Driver:       string(driver),
		Namespace:    namespace,
		ExecuteQuery: executeQuery,
	}

	for _, opt := range opts {
		opt(cfg)
	}

	err := cfg.setup(t)
	if err != nil {
		return nil, err
	}

	return cfg, nil
}

func WithDriverVersion(version string) TestConfigOption {
	return func(c *TestConfig) {
		c.DriverVersion = version
	}
}

func WithImagePlatform(platform string) TestConfigOption {
	return func(c *TestConfig) {
		c.ImagePlatform = platform
	}
}

func WithDataFormat(dataFormat string) TestConfigOption {
	return func(c *TestConfig) {
		c.DataFormat = dataFormat
	}
}

// WithStreamsV1 runs the suite against streams.json (--catalog). Remove with streams v1 support.
func WithStreamsV1() TestConfigOption {
	return func(c *TestConfig) {
		c.StreamsV1 = true
	}
}

func (c *TestConfig) generateSuiteName(t *testing.T) {
	t.Helper()
	nonSuiteChars := regexp.MustCompile(`[^a-z0-9]+`)
	suite := strings.ToLower(t.Name())
	suite = strings.TrimPrefix(suite, "test")
	suite = strings.TrimPrefix(suite, string(c.Driver))
	c.Suite = strings.Trim(nonSuiteChars.ReplaceAllString(suite, "_"), "_")
}

// setup initializes the derived fields of the TestConfig and does the steup for configuring the test isolation like isolated configs
func (c *TestConfig) setup(t *testing.T) error {
	t.Helper()

	c.generateSuiteName(t)
	c.addTimingLogsMiddleware()

	if err := c.setupWorkingDir(t); err != nil {
		return err
	}
	if err := c.pullOrBuildDriverImage(t); err != nil {
		return err
	}
	if err := c.isolateSuiteConfigs(); err != nil {
		return err
	}

	sourceConfig, err := ReadSourceConfig(c.GetFilePath("source.json"))
	if err != nil {
		return fmt.Errorf("failed to read the source config of driver %q suite %q: %s", c.Driver, c.Suite, err)
	}
	c.SourceBaseConfig = sourceConfig
	t.Logf("test config: %s", c)

	return nil
}

func (c *TestConfig) String() string {
	config, _ := json.MarshalIndent(c, "", "  ")
	return string(config)
}

// pullOrBuildDriverImage just sets the driver image in case  builds the driver image against current codebase
func (c *TestConfig) pullOrBuildDriverImage(t *testing.T) (err error) {
	if c.DriverVersion == "" {
		c.DriverVersion = GetCurrentDriverVersion()
	}
	return c.resolveImage(t)
}

// resolveImage turns a version string into an image ref present on the local daemon:
//
//	"local"                            -> built from current code
//	"latest", "v0.6.5"                 -> olakego/source-<driver>:<spec>, pulled
//	"9f3c1ab", "sha:9f3c1ab"           -> built from a detached worktree at that commit
func (c *TestConfig) resolveImage(t *testing.T) error {
	if c.DriverVersion == defaultDriverVersion {
		return buildDriverImage(t, c)
	}
	// A commit id is abbreviated on the way in, and that short form becomes the image tag.
	if commitID, ok := ResolveToCommit(c.OlakeRootPath, c.DriverVersion); ok {
		c.DriverVersion = commitID
		return buildImageFromCommit(t, c, commitID)
	}

	return ensureImagePresent(t, c.GetDriverImage(), c.ImagePlatform)
}

func (c *TestConfig) addTimingLogsMiddleware() {
	executeFunc := c.ExecuteQuery
	c.ExecuteQuery = func(ctx context.Context, t *testing.T, cfg *TestConfig, operation string) {
		defer TrackPhaseTiming(t, c.Driver, fmt.Sprintf("query %q", operation))()
		executeFunc(ctx, t, cfg, operation)
	}
}

// TableKeys are the keys of the config's tables in key order: the tables a table operation of
// ExecuteQuery runs on. It fails the test when the config has no tables, so a table operation can
// never quietly run on none; every suite gives its config at least its default table.
func (c *TestConfig) TableKeys(t *testing.T) []string {
	t.Helper()
	if len(c.Tables) == 0 {
		t.Fatalf("the %s config has no tables: set cfg.Tables (at least the default table) before a table operation", c.Driver)
	}
	return slices.Sorted(maps.Keys(c.Tables))
}

// SetExecuteQuery replaces the config's query function, timed like the one NewTestConfig was
// given, for a suite that can only build its function once the config exists.
func (c *TestConfig) SetExecuteQuery(executeQuery ExecuteQueryFn) {
	c.ExecuteQuery = executeQuery
	c.addTimingLogsMiddleware()
}

// UniqueID identifies this run among every suite that can be running beside it: the driver and the
// suite itself. Everything a suite must not share is named after it.
func (c *TestConfig) UniqueID() string {
	return Combine(c.withSuite(c.Driver))
}

func (c *TestConfig) withSuite(base string) string {
	return Combine(base, c.Suite)
}

// TestTableName is the source table a suite drives. The suite suffix is what keeps concurrent
// suites off each other's table -- without it they race the same DROP/CREATE.
func (c *TestConfig) TableName(tableKey string) string {
	return Combine("test_table_olake", tableKey, c.Suite)
}

// CatalogTables returns a CatalogTable for every table in Tables, in key order, holding only its key:
// rendered with them, the catalog takes the template's defaults.
func (c *TestConfig) CatalogTables() []CatalogTable {
	tables := make([]CatalogTable, 0, len(c.Tables))
	for _, key := range slices.Sorted(maps.Keys(c.Tables)) {
		tables = append(tables, CatalogTable{Key: key})
	}
	return tables
}

// TableNames returns the source table name of every table in Tables, in key order.
func (c *TestConfig) TableNames() []string {
	names := make([]string, 0, len(c.Tables))
	for _, key := range slices.Sorted(maps.Keys(c.Tables)) {
		names = append(names, c.TableName(key))
	}
	return names
}

// PartitionColumns are the source columns the stream's partition regex names: the first token of
// each "{column,transform}" group.
func (s StreamSettings) PartitionColumns() []string {
	var columns []string
	for _, group := range partitionGroup.FindAllStringSubmatch(s.PartitionRegex, -1) {
		column, _, _ := strings.Cut(group[1], ",")
		if column = strings.TrimSpace(column); column != "" {
			columns = append(columns, column)
		}
	}
	return columns
}

var partitionGroup = regexp.MustCompile(`\{([^}]*)\}`)

func (c *TestConfig) GetDriverImage() string {
	return fmt.Sprintf("olakego/source-%s:%s", c.Driver, c.DriverVersion)
}

// GetFilePath addresses a file in the suite's working directory by name -- the configs, the
// catalog, state and stats all live there, and the container reads them under the same names.
func (c *TestConfig) GetFilePath(fileName string) string {
	return filepath.Join(c.TestWorkingDir, fileName)
}

// GetFixturePath addresses a committed fixture in the driver's testdata directory, for the one
// thing a run must outlive its working directory: the benchmark history the perf suite appends to.
// Everything else a suite reads is the working copy setupWorkingDir made, via GetFilePath.
func (c *TestConfig) GetFixturePath(fileName string, dataFormat ...string) string {
	return filepath.Join(c.OlakeRootPath, "tests", c.Driver, "testdata", filepath.Join(dataFormat...), fileName)
}

// setupWorkingDir gives the suite a private working directory holding its own copy of every config
// the driver container reads, so the repo fixtures stay read-only and concurrent suites never share
// a writable file. The shared fixtures land first and the driver's own overwrite them by name, so a
// driver overrides a common config just by committing a file of the same name.
func (c *TestConfig) setupWorkingDir(t *testing.T) (err error) {
	c.TestWorkingDir = t.TempDir()

	c.OlakeRootPath, err = RepoRoot()
	if err != nil {
		return fmt.Errorf("failed to determine the repo root; the tests run from a git checkout: %s", err)
	}

	// static committed files(called fixtures) are copied into the working dir.
	// It contains the source and destination configs, the catalog and the initial state
	commonFixturesDir := filepath.Join(c.OlakeRootPath, "tests/testdata")
	if err := CopyDirFiles(commonFixturesDir, c.TestWorkingDir); err != nil {
		return fmt.Errorf("failed to copy the fixtures of %s into %s: %s", commonFixturesDir, c.TestWorkingDir, err)
	}
	entries, err := os.ReadDir(commonFixturesDir)
	if err != nil {
		return fmt.Errorf("failed to read %s: %s", commonFixturesDir, err)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		subdir := filepath.Join(commonFixturesDir, entry.Name())
		if err := CopyDirFiles(subdir, c.TestWorkingDir); err != nil {
			return fmt.Errorf("failed to copy the fixtures of %s into %s: %s", subdir, c.TestWorkingDir, err)
		}
	}
	driverFixturesDir := filepath.Join(c.OlakeRootPath, "tests", c.Driver, "testdata", c.DataFormat)
	if err := CopyDirFiles(driverFixturesDir, c.TestWorkingDir); err != nil {
		return fmt.Errorf("failed to copy the fixtures of %s into %s: %s", driverFixturesDir, c.TestWorkingDir, err)
	}
	return nil
}

// isolateSuiteConfigs derives every config the driver container reads from its committed base, so the base
// files stay untouched, and retargets the copies at the names this suite owns. The catalog is not one of
// them: it needs the suite's tables, so integration.NewHandler renders it once they are known.
func (c *TestConfig) isolateSuiteConfigs() error {
	enableArrowWrites := func(destinationConf map[string]interface{}) error {
		writer, ok := destinationConf["writer"].(map[string]interface{})
		if !ok {
			return fmt.Errorf("no writer object in iceberg_s3_destination.json")
		}
		writer["arrow_writes"] = true

		return nil
	}

	err := CopyJSONWithEdit(c.GetFilePath("iceberg_s3_destination.json"), c.GetFilePath("iceberg_s3_destination_arrow.json"), enableArrowWrites)
	if err != nil {
		return fmt.Errorf("failed to derive the arrow destination config of driver %q suite %q: %s", c.Driver, c.Suite, err)
	}

	if err := c.getOrRenderConfig("source.template.json", "source.json"); err != nil {
		return fmt.Errorf("failed to isolate the source config of driver %q for suite %q: %s", c.Driver, c.Suite, err)
	}

	return nil
}

// getOrRenderConfig checks if we need to get the configFile provided by the caller or render it from committed template.
// NOTE: Currently all the tests use templates except PerformanceTests which provides the configs directly.
func (c *TestConfig) getOrRenderConfig(template, configPath string) error {
	_, err := os.Stat(c.GetFilePath(configPath))
	if errors.Is(err, os.ErrNotExist) {
		return c.RenderConfig(template, configPath)
	} else if err != nil {
		return err
	}

	return nil
}

// RenderConfig expands the placeholders of the committed template and writes the result to outputFile
func (c *TestConfig) RenderConfig(template, outputFile string) error {
	// No table: a config template names no table, so ${table} has nothing to render.
	expanded, err := c.renderTemplate(template, CatalogTable{})
	if err != nil {
		return err
	}
	return WriteHostFile(c.GetFilePath(outputFile), expanded)
}

// CatalogTable is one table a catalog template is rendered for: its key and the values its
// placeholders take. A value left empty renders the default the template gives its placeholder.
type CatalogTable struct {
	Key            string   // ${table}, ${TABLE}
	Namespace      string   // ${namespace}
	PartitionRegex string   // ${partition_regex}
	SyncMode       string   // ${sync_mode}
	CursorField    string   // ${cursor_field}
	FilterConfig   string   // ${filter_config}: the filter as a JSON object, in text
	Normalization  *bool    // ${normalization}; nil renders the template's default
	UpdateType     string   // ${update_type}
	AppendMode     *bool    // ${append_mode}; nil renders the template's default
	DedupKeys      []string // ${dedup_keys}
	PrimaryKey     []string // ${primary_key}
}

// boolText spells an optional bool the way a placeholder renders it; nil is unset.
func boolText(value *bool) string {
	if value == nil {
		return ""
	}
	return strconv.FormatBool(*value)
}

// renderTemplate expands the placeholders of the committed template for table.
func (c *TestConfig) renderTemplate(template string, table CatalogTable) ([]byte, error) {
	raw, err := os.ReadFile(c.GetFilePath(template))
	if err != nil {
		return nil, fmt.Errorf("failed to read %s: %s", template, err)
	}
	expanded, err := c.expandPlaceholders(raw, table)
	if err != nil {
		return nil, fmt.Errorf("failed to expand %s: %s", template, err)
	}
	return expanded, nil
}

// placeholder matches the ${name} and ${name:-default} forms alone: the source configs carry
// credentials, and a secret holding a bare $ has to survive rendering untouched.
var placeholder = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}`)

// expandPlaceholders substitutes the placeholders a committed config is spelled with, so the file
// reads as what it renders:
//   - ${suite} and ${table} are the suite and the table key; ${SUITE} and ${TABLE} spell them in
//     upper case, for the drivers whose identifiers are uppercase.
//   - ${namespace}, ${partition_regex}, ${sync_mode}, ${cursor_field}, ${filter_config},
//     ${normalization}, ${update_type}, ${append_mode}, ${dedup_keys} and ${primary_key} are a
//     table's namespace and settings (see CatalogTable).
//     A test that sets one gets its value; otherwise ${name:-default} renders the default written in
//     the template, and ${name} renders empty. They sit inside JSON strings, so a value is escaped
//     for one.
func (c *TestConfig) expandPlaceholders(raw []byte, table CatalogTable) ([]byte, error) {
	settings := map[string]string{
		"namespace":       table.Namespace,
		"partition_regex": table.PartitionRegex,
		"sync_mode":       table.SyncMode,
		"cursor_field":    table.CursorField,
		"filter_config":   table.FilterConfig,
		"normalization":   boolText(table.Normalization),
		"update_type":     table.UpdateType,
		"append_mode":     boolText(table.AppendMode),
		"dedup_keys":      strings.Join(table.DedupKeys, ","),
		"primary_key":     strings.Join(table.PrimaryKey, ","),
	}
	var unknown []string
	expanded := placeholder.ReplaceAllFunc(raw, func(match []byte) []byte {
		groups := placeholder.FindSubmatch(match)
		switch name := string(groups[1]); name {
		case "suite":
			return []byte(c.Suite)
		case "SUITE":
			return []byte(strings.ToUpper(c.Suite))
		case "table":
			return []byte(table.Key)
		case "TABLE":
			return []byte(strings.ToUpper(table.Key))
		default:
			value, known := settings[name]
			if !known {
				unknown = append(unknown, name)
				return match
			}
			if value == "" {
				return groups[3] // the template's default, already written as JSON string text
			}
			quoted, _ := json.Marshal(value)
			return quoted[1 : len(quoted)-1]
		}
	})
	if len(unknown) > 0 {
		return nil, fmt.Errorf("undefined placeholder(s) %s: a config can only carry ${suite}, ${SUITE}, ${table}, ${TABLE} and the settings of a CatalogTable", strings.Join(unknown, ", "))
	}
	return expanded, nil
}

// The helpers below edit the driver's config/catalog files on the host; the container sees the
// changes through the /testdata mount.

// EditJSONFile reads path, applies edit to the decoded document, and writes it back.
func EditJSONFile(path string, edit func(doc map[string]interface{}) error) error {
	doc, err := readJSONDoc(path)
	if err != nil {
		return err
	}
	if err := edit(doc); err != nil {
		return err
	}
	return writeJSONDoc(path, doc)
}

// readJSONDoc reads and decodes the JSON object at path.
func readJSONDoc(path string) (map[string]interface{}, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read %s: %s", path, err)
	}
	doc, err := ParseJSONDoc(raw)
	if err != nil {
		return nil, fmt.Errorf("failed to parse %s: %s", path, err)
	}
	return doc, nil
}

// writeJSONDoc encodes doc as indented JSON and writes it to path.
func writeJSONDoc(path string, doc map[string]interface{}) error {
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal %s: %s", path, err)
	}
	return WriteHostFile(path, out)
}

// WriteHostFile writes to the shared /testdata mount, unlinking first. DockerRunArgs runs the
// container as the test user, but as root when it cannot look the user up. On Linux the test user
// can replace a root-owned file a previous run left behind, but cannot truncate it.
func WriteHostFile(path string, data []byte) error {
	_ = os.Remove(path)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// NormalizeStreamName uppercases the stream name for drivers whose catalogs store
// uppercase identifiers (e.g. Oracle).
func NormalizeStreamName(driver, streamName string) string {
	return Ternary(slices.Contains(constants.UppercaseStreamDrivers, constants.DriverType(driver)), strings.ToUpper(streamName), streamName).(string)
}

// IsolateDestinationDB suffixes every stream's destination_database with the suite and records it as
// DestinationDB: the driver writes a baked destination_database verbatim, ignoring the prefix flag.
func (c *TestConfig) IsolateDestinationDB() error {
	return c.Catalog().Edit(func(doc map[string]interface{}) error {
		entries, _ := doc["streams"].([]interface{})
		for _, entry := range entries {
			wrapper, ok := entry.(map[string]interface{})
			if !ok {
				continue
			}
			stream, ok := wrapper["stream"].(map[string]interface{})
			if !ok {
				continue
			}
			destinationDB, ok := stream["destination_database"].(string)
			if !ok || destinationDB == "" {
				continue
			}
			destinationDB = c.withSuite(destinationDB)
			stream["destination_database"] = destinationDB
			c.DestinationDB = strings.ReplaceAll(destinationDB, ":", "_")
		}
		return nil
	})
}

// StreamSettings are the settings of one stream: its partition regex, its filter config, the columns
// left out of it, and the cursor its incremental syncs read. Empty fields mean none.
type StreamSettings struct {
	PartitionRegex  string
	FilterConfig    string
	ExcludedColumns []string
	// CursorField is the cursor_field an incremental sync of the stream sets, "primary:fallback"
	// when it has a fallback. UpdateSelectedStreams does not write it: the incremental cases do.
	CursorField string
	// PrimaryKey is the column the stream is keyed on, when the suite needs another than the
	// driver's default. The catalog render writes it, and ExecuteQuery reads it from
	// cfg.Tables[tableKey], for a driver that creates its source table with it (MySQL).
	PrimaryKey string
}

// StreamSelection is one table's entry for UpdateSelectedStreams: the stream to keep selected, with the
// settings that apply to that stream alone.
type StreamSelection struct {
	Name string
	StreamSettings
}

// UpdateSelectedStreams rewrites selected_streams so only the given streams stay selected, with
// normalization enabled and each stream's own partition regex, filter config and excluded columns
// applied. It must be one edit for all streams: it replaces the namespace's selection, so a second
// call for another stream would drop the first. A stream missing from selected_streams is an error.
func UpdateSelectedStreams(config *TestConfig, namespace string, selections []StreamSelection) error {
	if len(selections) == 0 {
		return nil
	}
	selectionByStream := make(map[string]StreamSelection, len(selections))
	for _, selection := range selections {
		selectionByStream[NormalizeStreamName(config.Driver, selection.Name)] = selection
	}
	notFound := make(map[string]bool, len(selectionByStream))
	for name := range selectionByStream {
		notFound[name] = true
	}

	return config.Catalog().Edit(func(doc map[string]interface{}) error {
		selected, _ := doc["selected_streams"].(map[string]interface{})
		nsStreams, _ := selected[namespace].([]interface{})
		kept := make([]interface{}, 0, len(nsStreams))
		for _, raw := range nsStreams {
			stream, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			streamName := fmt.Sprint(stream["stream_name"])
			selection, wanted := selectionByStream[streamName]
			if !wanted {
				continue
			}
			var filter interface{} = map[string]interface{}{}
			if selection.FilterConfig != "" {
				if err := json.Unmarshal([]byte(selection.FilterConfig), &filter); err != nil {
					return fmt.Errorf("failed to parse filter config of stream %s: %s", selection.Name, err)
				}
			}
			delete(notFound, streamName)
			stream["normalization"] = true
			stream["partition_regex"] = selection.PartitionRegex
			stream["filter_config"] = filter
			excluded := make(map[string]bool, len(selection.ExcludedColumns))
			for _, column := range selection.ExcludedColumns {
				if column != "" {
					excluded[column] = true
				}
			}
			if len(excluded) > 0 {
				excludeColumns(doc, namespace, streamName, stream, excluded)
			}
			kept = append(kept, stream)
		}
		if len(notFound) > 0 {
			return fmt.Errorf("streams %v not found in namespace %q", slices.Sorted(maps.Keys(notFound)), namespace)
		}
		doc["selected_streams"] = map[string]interface{}{namespace: kept}
		return nil
	})
}

// excludeColumns drops the excluded columns from a selected stream's selected_columns. A
// selected_streams entry discover writes under streams v2 leaves selected_columns unset, which
// selects every column, so the list is then built from the stream's selectable_columns. A catalog
// with neither, from an older build, is left as it is.
func excludeColumns(doc map[string]interface{}, namespace, streamName string, stream map[string]interface{}, excluded map[string]bool) {
	if selectedColumns, ok := stream["selected_columns"].(map[string]interface{}); ok {
		if columns, ok := selectedColumns["columns"].([]interface{}); ok {
			selectedColumns["columns"] = withoutColumns(columns, excluded)
		}
		return
	}
	available := AvailableStreamEntry(doc, namespace, streamName)
	if available == nil {
		return
	}
	columns, ok := available["selectable_columns"].([]interface{})
	if !ok {
		return
	}
	stream["selected_columns"] = map[string]interface{}{"columns": withoutColumns(columns, excluded), "sync_new_columns": true}
}

func withoutColumns(columns []interface{}, excluded map[string]bool) []interface{} {
	remaining := make([]interface{}, 0, len(columns))
	for _, column := range columns {
		if !excluded[fmt.Sprint(column)] {
			remaining = append(remaining, column)
		}
	}
	return remaining
}

func CopyFile(src, dst string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("failed to read %s: %s", src, err)
	}
	return WriteHostFile(dst, data)
}

// SaveStateFile copies state.json to the checkpoint state file.
func SaveStateFile(config *TestConfig) error {
	return CopyFile(config.GetFilePath("state.json"), config.GetFilePath("state_checkpoint.json"))
}

// RestoreStateFile replaces state.json with the previously saved checkpoint backup.
func RestoreStateFile(config *TestConfig) error {
	return CopyFile(config.GetFilePath("state_checkpoint.json"), config.GetFilePath("state.json"))
}

// syncTestCase represents a test case for sync operations
// RenderOlakeFailure formats a failed sync's exit, translating the one code worth translating: 137 is
// SIGKILL, which in this harness almost always means the --memory cap or the docker VM OOM-killed
func RenderOlakeFailure(code int, err error, out []byte) error {
	hint := ""
	if code == 137 {
		hint = " [exit 137 = SIGKILL: the container was OOM-killed -- see the --memory cap and the docker VM's total memory]"
	}
	if err != nil {
		return fmt.Errorf("sync failed (%d)%s: %s\n%s", code, hint, err, out)
	}
	return fmt.Errorf("sync failed (%d)%s\n%s", code, hint, out)
}

// KeepTestData reports whether the test suite should keep the source data after a run, for debugging.
func KeepTestData() bool {
	return strings.EqualFold(os.Getenv(KeepTestDataEnvVar), "true")
}
