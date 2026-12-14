package integration

import (
	"context"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

const (
	icebergDestinationFile      = "iceberg_s3_destination.json"
	icebergArrowDestinationFile = "iceberg_s3_destination_arrow.json"
	parquetS3DestinationFile    = "parquet_s3_destination.json"
	parquetAzureDestinationFile = "parquet_azure_destination.json"
)

type TestHandler struct {
	*testutils.TestConfig

	// icebergDestination is the destination config the next iceberg sync runs against, which is how
	// IcebergWriter selects between the legacy and the arrow writer.
	icebergDestination      string
	DefaultCDCColumnsSchema map[string]string
	TypeMapping             map[string]string
	ParquetTypeMapping      map[string]string
	DedupKeys               []string
	UpsertAddOp             string
	UpsertUpdateOp          string
	SkipTombstone           bool
	MultiTableSource        *MultiTableSource // the driver's source access for TestMultiTableCDC; nil for drivers that do not run it
}

// ExpectedData is every table's ExpectedData.
func (th *TestHandler) ExpectedData() map[string]map[string]interface{} {
	return th.rows(func(spec testutils.TableSpec) map[string]interface{} { return spec.ExpectedData })
}

// ExpectedUpdatedData is every table's ExpectedUpdatedData.
func (th *TestHandler) ExpectedUpdatedData() map[string]map[string]interface{} {
	return th.rows(func(spec testutils.TableSpec) map[string]interface{} { return spec.ExpectedUpdatedData })
}

// ExpectedCDCUpdatedData is every table's ExpectedCDCUpdatedData, else its ExpectedUpdatedData.
func (th *TestHandler) ExpectedCDCUpdatedData() map[string]map[string]interface{} {
	return th.rows(func(spec testutils.TableSpec) map[string]interface{} {
		return testutils.Ternary(spec.ExpectedCDCUpdatedData != nil, spec.ExpectedCDCUpdatedData, spec.ExpectedUpdatedData).(map[string]interface{})
	})
}

// rows picks one expected row per table, keyed by testutils.TableSpec.Key, reading the field pick names. An
// entry is nil when the table leaves that field unset; verify accepts a nil row only for a delete
// ("d") and fails any other op.
func (th *TestHandler) rows(pick func(testutils.TableSpec) map[string]interface{}) map[string]map[string]interface{} {
	rows := map[string]map[string]interface{}{}
	for _, spec := range th.tables() {
		rows[spec.Key] = pick(spec)
	}
	return rows
}

var tableKeyPattern = regexp.MustCompile(`^[a-z0-9_]+$`)

// NewHandler builds a driver's handler from its config and the tables it drives, keyed by table
// key, and fails the test when the tables are unusable: none, a key spelled outside [a-z0-9_], a
// nil table, or a keyed table the rendered catalog has no stream for. The tables hold only their
// settings here; a suite that verifies rows sets each table's expected data before it runs.
func NewHandler(t *testing.T, cfg *testutils.TestConfig, tables map[string]*testutils.TableSpec) *TestHandler {
	t.Helper()
	// The config keeps its own copy: suites assign into cfg.Tables[key] after construction.
	own := make(map[string]*testutils.TableSpec, len(tables))
	for key, spec := range tables {
		if spec != nil {
			copied := *spec
			own[key] = &copied
		} else {
			own[key] = nil
		}
	}
	cfg.Tables = own
	th := &TestHandler{TestConfig: cfg}
	if err := th.validateTableKeys(); err != nil {
		t.Fatalf("invalid tables for the %s suite: %s", cfg.Driver, err)
	}
	// The suite's working catalog, rendered once its tables are known: one stream for every table.
	if _, err := th.RenderCatalog("", th.catalogTables(false)); err != nil {
		t.Fatalf("failed to render the catalog of the %s suite: %s", cfg.Driver, err)
	}
	if err := th.validateTables(); err != nil {
		t.Fatalf("invalid tables for the %s suite: %s", cfg.Driver, err)
	}
	return th
}

// validateTableKeys fails when the handler has no table, a key spelled outside [a-z0-9_], or a nil table.
func (th *TestHandler) validateTableKeys() error {
	if len(th.Tables) == 0 {
		return fmt.Errorf("a handler needs at least one table")
	}
	for _, key := range slices.Sorted(maps.Keys(th.Tables)) {
		spec := th.Tables[key]
		if !tableKeyPattern.MatchString(key) {
			return fmt.Errorf("table key %q must hold only lowercase letters, digits and underscores", key)
		}
		if spec == nil {
			return fmt.Errorf("table %q is nil", key)
		}
	}
	return nil
}

func (th *TestHandler) validateTables() error {
	if err := th.validateTableKeys(); err != nil {
		return err
	}
	// Every table's stream is rendered from the same committed template (see RenderCatalog), so
	// the source tables must share its schema. Every table needs its stream in the catalog.
	doc, err := th.Catalog().Read()
	if err != nil {
		return fmt.Errorf("failed to read the catalog %s: %w", th.Catalog(), err)
	}
	for _, spec := range th.tables() {
		name := testutils.NormalizeStreamName(th.Driver, th.TableName(spec.Key))
		if testutils.AvailableStreamEntry(doc, th.Namespace, name) == nil {
			return fmt.Errorf("table %q needs a stream named %q in namespace %q of %s", spec.Key, name, th.Namespace, th.Catalog())
		}
	}
	return nil
}

// tables returns the handler's tables in key order, so the order is stable
// and every run drives them in the same order. A handler must have at least one: a bare
// TestHandler literal with no Tables is a mistake, so it fails loudly here instead of quietly
// driving an empty table. Build handlers with NewHandler.
func (th *TestHandler) tables() []testutils.TableSpec {
	if len(th.Tables) == 0 {
		panic("integration.TestHandler has no Tables: build it with integration.NewHandler(t, cfg, map[string]*testutils.TableSpec{...}), or list its Tables")
	}
	specs := make([]testutils.TableSpec, 0, len(th.Tables))
	for _, key := range slices.Sorted(maps.Keys(th.Tables)) {
		entry := th.Tables[key]
		if entry == nil {
			panic(fmt.Sprintf("integration.TestHandler has a nil table %q: build it with integration.NewHandler(t, cfg, map[string]*testutils.TableSpec{...}), which rejects nil entries", key))
		}
		spec := *entry
		spec.Key = key
		specs = append(specs, spec)
	}
	return specs
}

// catalogTables lists the handler's tables for a render. withSettings fills
// each table's placeholders with what the suite sets: its partition regex and filter, normalization
// on, and the suite's primary key and dedup keys when it has them. Without it they render the
// template's defaults.
func (th *TestHandler) catalogTables(withSettings bool) []testutils.CatalogTable {
	var list []testutils.CatalogTable
	for _, spec := range th.tables() {
		table := testutils.CatalogTable{Key: spec.Key}
		if withSettings {
			settings := spec.StreamSettings
			normalized, upsert := true, false
			table.PartitionRegex = settings.PartitionRegex
			table.FilterConfig = settings.FilterConfig
			table.Normalization = &normalized
			if settings.PrimaryKey != "" {
				table.PrimaryKey = []string{settings.PrimaryKey}
			}
			if len(th.DedupKeys) > 0 {
				table.AppendMode = &upsert
				table.DedupKeys = th.DedupKeys
			}
		}
		list = append(list, table)
	}
	return list
}

// resetTable drops, creates and seeds every table, then resets the catalog so the scenario starts fresh
func (th *TestHandler) resetTable(ctx context.Context, t *testing.T) {
	th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
	th.ExecuteQuery(ctx, t, th.TestConfig, "create")
	th.ExecuteQuery(ctx, t, th.TestConfig, testutils.Ternary(len(th.DedupKeys) > 0, testutils.Ternary(th.UpsertAddOp != "", th.UpsertAddOp, "upsert_add"), "add").(string))
	th.resetCatalog(t)
}

// resetCatalog renders the catalog from its templates with the suite's settings and empties the table
// index, so a scenario never inherits another scenario's catalog edits or index entries. Only the
// handler's tables stay selected: that is how a suite that drives one table of a larger template
// leaves the others out.
func (th *TestHandler) resetCatalog(t *testing.T) {
	t.Helper()
	_, err := th.RenderCatalog("", th.catalogTables(true))
	require.NoError(t, err, "failed to render the catalog")
	require.NoError(t, th.IsolateDestinationDB(), "failed to isolate the destination database in the catalog")
	for _, spec := range th.tables() {
		name := th.TableName(spec.Key)
		if primaryKey := spec.PrimaryKey; primaryKey != "" {
			require.NoError(t, updateStreamPrimaryKey(th.TestConfig, th.Namespace, name, primaryKey), "failed to key the stream on %s in the catalog", primaryKey)
		}
		if len(th.DedupKeys) > 0 {
			require.NoError(t, setStreamUpsert(th.TestConfig, th.Namespace, name, th.DedupKeys), "failed to set stream upsert")
		}
	}
	require.NoError(t, th.selectTablesWith(th.tables(), false), "failed to enable normalization and partition regex in the catalog")
	require.NoError(t, os.RemoveAll(th.tableIndexHostDir()), "failed to clear table index")
}

// scenarioState tracks one scenario's tables across its cases. One sync covers every table, so a
// failed sync ends the scenario, but a table whose verify failed only drops out of the later
// cases: the others still hold state that sync wrote.
type scenarioState struct {
	th         *TestHandler
	syncFailed bool
	failed     map[string]bool // table keys whose verify failed
}

func (th *TestHandler) newScenario() *scenarioState {
	return &scenarioState{th: th, failed: map[string]bool{}}
}

// active are the tables still being driven.
func (s *scenarioState) active() []testutils.TableSpec {
	var specs []testutils.TableSpec
	for _, spec := range s.th.tables() {
		if !s.failed[spec.Key] {
			specs = append(specs, spec)
		}
	}
	return specs
}

// activeTableNames are the source table names of the tables still being driven.
func (s *scenarioState) activeTableNames() []string {
	var names []string
	for _, spec := range s.active() {
		names = append(names, s.th.TableName(spec.Key))
	}
	return names
}

// runCase runs one csase as a subtest and reports whether the scenario must stop: the sync failed,
// no table is left, or the case failed for a reason other than a table's verify (a later case
// would build on state the failed one never wrote).
func (s *scenarioState) runCase(t *testing.T, name string, fn func(t *testing.T)) (stop bool) {
	before := len(s.failed)
	if t.Run(name, fn) {
		return false
	}
	if s.syncFailed || len(s.active()) == 0 || len(s.failed) == before {
		t.Logf("stopping this scenario after %q failed; the remaining cases depend on the state it did not write", name)
		return true
	}
	t.Logf("%q failed for some tables; the other tables continue", name)
	return false
}

// runSyncAndVerify runs one sync for every active table, then verifies each against its own
// expected row of the given kind. A failed sync is returned; a failed verify is recorded on the
// scenario and leaves the other tables to be verified.
func (th *TestHandler) runSyncAndVerify(
	ctx context.Context,
	t *testing.T,
	scenario *scenarioState,
	useState bool,
	destinationType string,
	operation string,
	opSymbol string,
	expected map[string]map[string]interface{},
	isCDC bool,
) error {
	active := scenario.active()
	if useState && operation != "" {
		th.ExecuteQuery(ctx, t, th.TestConfig, operation)
	}
	if err := testutils.RunSync(ctx, t, th.TestConfig, th.destinationFile(destinationType), useState); err != nil {
		scenario.syncFailed = true
		return err
	}
	t.Logf("Sync successful for %s driver", th.Driver)

	// Each table is verified in its own subtest, so a failed table is marked and the others are
	// still verified; later cases skip a marked table (see scenarioState.active).
	for _, spec := range active {
		verify := func(t *testing.T) {
			th.verifyTable(t, spec, th.TableName(spec.Key), destinationType, operation, opSymbol, expected[spec.Key], isCDC)
		}
		if !t.Run(testutils.Combine("table", spec.Key), verify) {
			scenario.failed[spec.Key] = true
		}
	}
	return nil
}

// verifyTable verifies one synced table in the destination against the expected row, with the
// schemas and settings of its spec.
func (th *TestHandler) verifyTable(
	t *testing.T,
	spec testutils.TableSpec,
	testTable string,
	destinationType string,
	operation string,
	opSymbol string,
	schema map[string]interface{},
	isCDC bool,
) {
	t.Helper()
	// Use evolved schema only for CDC "update" operation (where schema evolution is expected)
	// Incremental "insert" uses opSymbol "u" but doesn't have schema evolution
	evolvedSchema := operation == "update" || operation == "upsert_update" || operation == "upsert_column_update" || operation == "upsert_update_repartition" || operation == "upsert_update_partition_1"
	datatypeSchema := testutils.Ternary(evolvedSchema, spec.UpdatedDestinationDataTypeSchema, spec.DestinationDataTypeSchema).(map[string]string)

	// Verification reads the destination back through Spark Connect (with retries), a real slice of
	// sync wall-clock; time it as its own phase.
	defer testutils.TrackPhaseTiming(t, th.Driver, destinationType+" verify")()
	settings := spec.StreamSettings

	switch destinationType {
	case "iceberg":
		VerifyIcebergSync(t, testTable, th.DestinationDB, datatypeSchema, th.TypeMapping, th.DefaultCDCColumnsSchema, schema, opSymbol, settings.PartitionRegex, th.Driver, isCDC, settings.ExcludedColumns)
	case "parquet":
		typeMapping := th.TypeMapping
		if th.ParquetTypeMapping != nil {
			typeMapping = th.ParquetTypeMapping
		}
		VerifyParquetSync(t, testTable, th.DestinationDB, datatypeSchema, typeMapping, th.DefaultCDCColumnsSchema, schema, opSymbol, th.Driver, isCDC, settings.ExcludedColumns)
	}
}

// destinationFile names the destination config a sync of this kind runs against. The iceberg one
// is whichever writer variant IcebergWriter selected, defaulting to the committed base config.
func (th *TestHandler) destinationFile(destinationType string) string {
	if destinationType == "parquet" {
		return parquetS3DestinationFile
	}
	if th.icebergDestination == "" {
		return icebergDestinationFile
	}
	return th.icebergDestination
}

// IcebergDestinationFile names the iceberg destination config the next sync runs against, for
// suites whose expectations depend on which writer that config selects.
func (th *TestHandler) IcebergDestinationFile() string {
	return th.destinationFile("iceberg")
}

func (th *TestHandler) IcebergWriter(
	ctx context.Context,
	t *testing.T,
	useArrowWriter bool,
	testFunc func(context.Context, *testing.T) error,
) error {
	// Writer variants are separate config files, so no suite ever edits one in place; SyncArgs
	// hands whichever is named here to --destination.
	previous := th.icebergDestination
	th.icebergDestination = testutils.Ternary(useArrowWriter, icebergArrowDestinationFile, icebergDestinationFile).(string)
	defer func() { th.icebergDestination = previous }()

	return testFunc(ctx, t)
}

type syncTestCase struct {
	name                     string
	operation                string
	useState                 bool
	opSymbol                 string
	expected                 map[string]map[string]interface{}   // each table's expected row, keyed by table key
	preSetup                 []func(*testutils.TestConfig) error // host-side actions executed before the sync
	verifyNoDuplicates       bool                                // if true, assert COUNT(*) == COUNT(DISTINCT _olake_id) after sync
	expectedRowCountByOpType int64                               // when > 0, assert COUNT(DISTINCT _olake_id) == this value (catches over-sync and under-sync)
}

// updateStreamsConfig runs updateStreamConfig on every table's stream. An incremental stream reads its own table's
// cursor; any other mode clears cursor_field.
func (th *TestHandler) updateStreamsConfig(syncMode string) error {
	for _, spec := range th.tables() {
		cursorField := testutils.Ternary(syncMode == "incremental", spec.CursorField, "").(string)
		if err := updateStreamConfig(th.TestConfig, th.Namespace, th.TableName(spec.Key), syncMode, cursorField); err != nil {
			return fmt.Errorf("failed to set sync mode %s on %s: %w", syncMode, th.TableName(spec.Key), err)
		}
	}
	return nil
}

// deleteParquetFiles deletes the parquet data files of each of specs' tables from the destination.
func (th *TestHandler) deleteParquetFiles(t *testing.T, specs []testutils.TableSpec) error {
	for _, spec := range specs {
		if err := testutils.DeleteParquetFiles(t, th.DestinationDB, th.TableName(spec.Key)); err != nil {
			return fmt.Errorf("failed to delete parquet files of %s: %w", th.TableName(spec.Key), err)
		}
	}
	return nil
}

// updateStreamConfig sets sync_mode and cursor_field for the stream identified by namespace+name:
// on its selected_streams entry, which takes priority over streams[], or on streams[] under
// streams v1, whose selected_streams has no such fields.
func updateStreamConfig(config *testutils.TestConfig, namespace, streamName, syncMode, cursorField string) error {
	edit := func(entry map[string]interface{}) {
		entry["sync_mode"] = syncMode
		entry["cursor_field"] = cursorField
	}
	if config.StreamsV1 {
		return editStream(config, namespace, streamName, edit)
	}
	return editSelectedStream(config, namespace, streamName, edit)
}

// updateStreamPrimaryKey sets source_defined_primary_key on the stream identified by
// namespace+name in streams[], for a suite whose table is keyed on a column other than the one
// the committed catalog template declares.
func updateStreamPrimaryKey(config *testutils.TestConfig, namespace, streamName, primaryKey string) error {
	return editStream(config, namespace, streamName, func(stream map[string]interface{}) {
		stream["source_defined_primary_key"] = []interface{}{primaryKey}
	})
}

// editStream applies edit to the stream identified by namespace+name in streams[].
func editStream(config *testutils.TestConfig, namespace, streamName string, edit func(stream map[string]interface{})) error {
	// in case of Oracle, the stream names are in uppercase in the catalog
	streamName = testutils.NormalizeStreamName(config.Driver, streamName)
	catalog := config.Catalog()
	return catalog.Edit(func(doc map[string]interface{}) error {
		stream := testutils.AvailableStreamEntry(doc, namespace, streamName)
		if stream == nil {
			return fmt.Errorf("stream %q not found in namespace %q of %s", streamName, namespace, catalog)
		}
		edit(stream)
		return nil
	})
}

// editSelectedStream applies edit to the selected_streams entry identified by namespace+name.
func editSelectedStream(config *testutils.TestConfig, namespace, streamName string, edit func(entry map[string]interface{})) error {
	streamName = testutils.NormalizeStreamName(config.Driver, streamName)
	catalog := config.Catalog()
	return catalog.Edit(func(doc map[string]interface{}) error {
		entry := testutils.SelectedStreamEntry(doc, namespace, streamName)
		if entry == nil {
			return fmt.Errorf("stream %q not selected in namespace %q of %s", streamName, namespace, catalog)
		}
		edit(entry)
		return nil
	})
}
