package compatibility

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

const (
	syncModeCDC         = "cdc"
	syncModeIncremental = "inc"
)

// compatibilitySyncMode is one sync mode of a writer group, run once per side. Each pair gets its own
// destination namespace through its subtest-derived suite, so every scenario's output survives to be compared.
type compatibilitySyncMode struct {
	name string
	kind string
	// emptyFinalState marks a sync mode whose LAST case writes no output; both sides ending empty is
	// then the asserted outcome, for every other sync mode it is a failure no row diff would catch.
	emptyFinalState bool
}

// compatibilityGroup is one destination writer's scenarios. Groups are the parallelism unit.
type compatibilityGroup struct {
	compatibilityGroupSpec
	syncModes []compatibilitySyncMode
}

type compatibilityGroupSpec struct {
	name string
	// destination is the writer this group's syncs target; destinationFile is the destination
	// config they run against.
	destination     string
	destinationFile string
}

// outputComparisonCheckpoint holds both sides after every sync case until their outputs are
// compared. Any participant failing stops the other two instead of leaving them blocked.
type outputComparisonCheckpoint struct {
	synced   chan struct{}
	compared chan struct{}
	stopped  chan struct{}
	stop     func()
}

// syncCase is one sync of a scenario: the DML that precedes it and whether it reads state.
type syncCase struct {
	operation string
	useState  bool
}

// compatibilityGroupSpecs is the writer-group fan-out: one group per destination writer, each
// naming the destination config its syncs run against.
func compatibilityGroupSpecs() []compatibilityGroupSpec {
	return []compatibilityGroupSpec{
		{name: "legacy", destination: "iceberg", destinationFile: "iceberg_s3_destination.json"},
		{name: "arrow", destination: "iceberg", destinationFile: "iceberg_s3_destination_arrow.json"},
		{name: "pq", destination: "parquet", destinationFile: "parquet_s3_destination.json"},
	}
}

func compatibilitySyncModeGroups(driver string) []compatibilityGroup {
	// Same fan-out as TestSync, and the same two skips.
	cdc := !slices.Contains(constants.SkipCDCDrivers, constants.DriverType(driver))
	inc := driver != string(constants.Kafka)
	cdcCases := syncCasesForDriver(driver, syncModeCDC)
	cdcEndsOnDelete := cdcCases[len(cdcCases)-1].operation == "delete"

	var groups []compatibilityGroup
	for _, spec := range compatibilityGroupSpecs() {
		var syncModes []compatibilitySyncMode
		if cdc {
			// A parquet CDC scenario that ends on a delete-only batch holds only that case's files,
			// none -- so both sides ending empty is its verified outcome.
			syncModes = append(syncModes, compatibilitySyncMode{name: "cdc", kind: syncModeCDC, emptyFinalState: spec.destination == "parquet" && cdcEndsOnDelete})
		}
		if inc {
			syncModes = append(syncModes, compatibilitySyncMode{name: "inc", kind: syncModeIncremental})
		}
		if len(syncModes) == 0 {
			continue
		}
		groups = append(groups, compatibilityGroup{compatibilityGroupSpec: spec, syncModes: syncModes})
	}
	return groups
}

// syncCasesForDriver is the sequence of operations TestSync runs
func syncCasesForDriver(driver, kind string) []syncCase {
	switch {
	case kind == syncModeIncremental:
		return []syncCase{{operation: "", useState: false}, {operation: "insert", useState: true}, {operation: "update", useState: true}}
	case driver == string(constants.Kafka):
		// Kafka is strict-CDC: no stateless full load, and no deletes to replay.
		return []syncCase{{operation: "", useState: false}, {operation: "update", useState: true}}
	default:
		return []syncCase{
			{operation: "", useState: false},
			{operation: "insert", useState: true},
			{operation: "update", useState: true},
			{operation: "delete", useState: true},
		}
	}
}

// prepareSourceTable seeds the side's source tables and builds its catalog before the first stateless
// sync. The catalog is what the baseline's discover writes for the seeded table, because a pipeline
// upgrades on the streams.json its older build discovered, never on one this build would write.
func prepareSourceTable(
	t *testing.T,
	cfg *testutils.TestConfig,
	group compatibilityGroup,
	v compatibilitySyncMode,
	policies *assertionPolicies,
) {
	ctx := t.Context()
	tableKeys := sideTableKeys(cfg)
	tables := cfg.TableNames()
	t.Logf("compatibility side %q: source tables %v", cfg.Suite, tables)

	// The driver's own ExecuteQuery reads this, so a column a rule excluded for this baseline
	// never reaches the seed DDL or DML.
	cfg.SeedExcludedColumns = policies.seedExcluded

	// Dropped when the side finishes all its cases; t.Context() is already canceled by then.
	if !testutils.KeepTestData() {
		t.Cleanup(func() { cfg.ExecuteQuery(context.Background(), t, cfg, "drop") })
	}

	// Seed the source: the same reset every TestSync scenario starts from.
	cfg.ExecuteQuery(ctx, t, cfg, "drop")
	cfg.ExecuteQuery(ctx, t, cfg, "create")
	cfg.ExecuteQuery(ctx, t, cfg, "add")

	discoverCatalog(t, cfg)

	// Stream selection on the discovered catalog. No filter and no column selection: this
	// suite compares what a sync produces, and either would only narrow both sides equally.
	selections := make([]testutils.StreamSelection, 0, len(tableKeys))
	for _, key := range tableKeys {
		settings := cfg.Tables[key].StreamSettings
		selections = append(selections, testutils.StreamSelection{Name: cfg.TableName(key), PartitionRegex: settings.DestinationPartitionRegex(group.destination), StreamSettings: testutils.StreamSettings{ExcludedColumns: policies.seedExcluded}})
	}
	require.NoError(t, testutils.UpdateSelectedStreams(cfg, cfg.Namespace, selections), "failed to select the compatibility streams")
	if v.kind == syncModeIncremental {
		require.NoError(t, setIncrementalMode(cfg), "failed to patch streams.json for incremental")
	}
	logSelectedStreams(t, cfg)

	destinationDB, err := discoveredDestinationDB(cfg)
	require.NoError(t, err, "failed to read the destination database from the discovered catalog")
	cfg.DestinationDB = destinationDB

	// Whatever a previous invocation of this same test name left behind, cleared up front; the
	// scenarios themselves never clear, so the candidate binary meets the table the baseline made.
	clearDestination(t, group, cfg.DestinationDB, tables)
}

// discoverCatalog regenerates the side's streams.json by running discover on the side's current
// image, the baseline's, so both builds read the catalog the older build wrote for the seeded source.
// The destination database prefix is the side's UniqueID, the one its syncs pass too, so discover
// names a namespace no other side writes to.
func discoverCatalog(t *testing.T, cfg *testutils.TestConfig) {
	t.Helper()
	catalog := cfg.GetFilePath("streams.json")
	if err := os.Remove(catalog); err != nil && !errors.Is(err, os.ErrNotExist) {
		require.NoError(t, err, "failed to clear the rendered catalog before discover")
	}
	code, out, err := testutils.RunOlake(t.Context(), t, cfg, testutils.DiscoverArgs("--destination-database-prefix", cfg.UniqueID())...)
	if err != nil || code != 0 {
		t.Fatalf("discover on %s failed: %s", cfg.GetDriverImage(), testutils.RenderOlakeFailure(code, err, out))
	}
	_, err = os.Stat(catalog)
	require.NoError(t, err, "discover on %s did not generate streams.json", cfg.GetDriverImage())
}

// performOlakeVersionUpgrade moves a side onto version and re-runs discover there with its streams.json as --catalog, so
// that image merges the catalog the baseline wrote. A side already on version is left as it is.
func performOlakeVersionUpgrade(t *testing.T, cfg *testutils.TestConfig, version string) {
	t.Helper()
	if cfg.DriverVersion == version {
		return
	}
	cfg.DriverVersion = version
	args := testutils.DiscoverArgs("--catalog", testutils.ContainerPath("streams.json"), "--destination-database-prefix", cfg.UniqueID())
	code, out, err := testutils.RunOlake(t.Context(), t, cfg, args...)
	if err != nil || code != 0 {
		t.Fatalf("discover --catalog on %s failed: %s", cfg.GetDriverImage(), testutils.RenderOlakeFailure(code, err, out))
	}
	logSelectedStreams(t, cfg)
}

// logSelectedStreams logs only the side's selected_streams, the part of the catalog its syncs act on.
func logSelectedStreams(t *testing.T, cfg *testutils.TestConfig) {
	t.Helper()
	raw, err := os.ReadFile(cfg.GetFilePath("streams.json"))
	require.NoError(t, err, "failed to read streams.json")
	var catalog map[string]any
	require.NoError(t, json.Unmarshal(raw, &catalog), "failed to parse streams.json")
	selected, err := json.Marshal(catalog["selected_streams"])
	require.NoError(t, err, "failed to encode selected_streams")
	t.Logf("compatibility side %q: selected_streams from discover on %s: %s", cfg.Suite, cfg.GetDriverImage(), selected)
}

// discoveredDestinationDB returns the namespace the side's seeded tables write to, as named by the
// destination_database the baseline's discover wrote for their streams. Every table's stream must
// name the same one. A stream is matched ignoring case, since a driver whose source upper-cases
// identifiers discovers the table in upper case.
func discoveredDestinationDB(cfg *testutils.TestConfig) (string, error) {
	raw, err := os.ReadFile(cfg.GetFilePath("streams.json"))
	if err != nil {
		return "", err
	}
	doc, err := testutils.ParseJSONDoc(raw)
	if err != nil {
		return "", err
	}
	entries, _ := doc["streams"].([]any)
	destinationDB := ""
	for _, key := range sideTableKeys(cfg) {
		table := cfg.TableName(key)
		found := ""
		for _, entry := range entries {
			wrapper, _ := entry.(map[string]any)
			stream, _ := wrapper["stream"].(map[string]any)
			name, _ := stream["name"].(string)
			if !strings.EqualFold(name, table) || stream["namespace"] != cfg.Namespace {
				continue
			}
			if db, _ := stream["destination_database"].(string); db != "" {
				found = strings.ReplaceAll(db, ":", "_")
				break
			}
		}
		if found == "" {
			return "", fmt.Errorf("stream %s.%s has no destination_database in the discovered catalog", cfg.Namespace, table)
		}
		if destinationDB != "" && found != destinationDB {
			return "", fmt.Errorf("stream %s.%s writes to %s, another table of the side to %s", cfg.Namespace, table, found, destinationDB)
		}
		destinationDB = found
	}
	return destinationDB, nil
}

func newOutputComparisonCheckpoint() *outputComparisonCheckpoint {
	stopped := make(chan struct{})
	return &outputComparisonCheckpoint{
		synced:   make(chan struct{}),
		compared: make(chan struct{}),
		stopped:  stopped,
		stop:     sync.OnceFunc(func() { close(stopped) }),
	}
}

// sideDone reports a side's case finished and waits for its comparison; false means the run stopped.
func (b *outputComparisonCheckpoint) sideDone() bool {
	select {
	case b.synced <- struct{}{}:
	case <-b.stopped:
		return false
	}
	select {
	case <-b.compared:
		return true
	case <-b.stopped:
		return false
	}
}

// bothDone waits for both sides to finish the current case; false means one of them failed.
func (b *outputComparisonCheckpoint) bothDone() bool {
	for range 2 {
		select {
		case <-b.synced:
		case <-b.stopped:
			return false
		}
	}
	return true
}

// release lets both sides move on to the next case.
func (b *outputComparisonCheckpoint) release() {
	for range 2 {
		select {
		case b.compared <- struct{}{}:
		case <-b.stopped:
			return
		}
	}
}

func (b *outputComparisonCheckpoint) stopIfFailed(t *testing.T) {
	if t.Failed() {
		b.stop()
	}
}

// runSync seeds, syncs and tears down one side of a sync mode on its own config. pick routes each
// sync to a driver version: the reference side always answers the baseline, the upgrade side
// hands stateful syncs to the candidate.
func runSync(
	t *testing.T,
	cfg *testutils.TestConfig,
	group compatibilityGroup,
	syncCase syncCase,
) {
	t.Helper()

	ctx := t.Context()

	if syncCase.operation == "update" && !cfg.SkipSchemaEvolution {
		cfg.ExecuteQuery(ctx, t, cfg, "evolve-schema")
	}
	if syncCase.useState && syncCase.operation != "" {
		cfg.ExecuteQuery(ctx, t, cfg, syncCase.operation)
	}

	// Successive syncs write the same parquet column with different types, which Spark refuses
	// to read together (CANNOT_MERGE_SCHEMAS; F2 in docs/backward-compatibility.md) -- so a
	// parquet sync mode holds, and compares, only its last case's files.
	if group.destination == "parquet" {
		for _, table := range cfg.TableNames() {
			require.NoErrorf(t, testutils.DeleteParquetFiles(t, cfg.DestinationDB, table), "failed to clear parquet files of %s before %q", table, syncCase.operation)
		}
	}

	t.Logf("running %s sync on image %s", testutils.Ternary(syncCase.useState, "stateful", "stateless").(string), cfg.GetDriverImage())

	if err := testutils.RunSync(ctx, t, cfg, group.destinationFile, syncCase.useState); err != nil {
		summary, output, _ := strings.Cut(err.Error(), "\n")
		t.Fatalf("%s\n%s", testutils.Red(summary), output)
	}
}

// setIncrementalMode patches every table's stream in the catalog to incremental with that table's
// cursor (cfg.Tables[key].CursorField), the same edit TestSync's incremental scenarios make.
func setIncrementalMode(cfg *testutils.TestConfig) error {
	return testutils.EditJSONFile(cfg.GetFilePath("streams.json"), func(doc map[string]interface{}) error {
		entries, _ := doc["streams"].([]interface{})
		for _, key := range sideTableKeys(cfg) {
			streamName := testutils.NormalizeStreamName(cfg.Driver, cfg.TableName(key))
			cursorField := cfg.Tables[key].CursorField
			found := false
			for _, raw := range entries {
				wrapper, ok := raw.(map[string]interface{})
				if !ok {
					continue
				}
				stream, ok := wrapper["stream"].(map[string]interface{})
				if !ok {
					continue
				}
				if stream["name"] == streamName && stream["namespace"] == cfg.Namespace {
					stream["sync_mode"] = "incremental"
					if cursorField != "" {
						stream["cursor_field"] = cursorField
					}
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("stream %s.%s not found in streams.json", cfg.Namespace, streamName)
			}
		}
		return nil
	})
}

// clearDestination drops whatever a previous invocation of this test name left at the sync mode's
// destination; missing tables and empty prefixes are simply nothing to clear.
func clearDestination(t *testing.T, group compatibilityGroup, db string, tables []string) {
	switch group.destination {
	case "iceberg":
		testutils.DropIcebergTables(t, tables, db)
	case "parquet":
		if err := testutils.DeleteParquetTables(t, db, tables); err != nil {
			t.Logf("could not clear parquet files under %s (likely absent): %s", db, err)
		}
	}
}
