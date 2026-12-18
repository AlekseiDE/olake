package integration

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/parquet-go/parquet-go"
)

// The clear-destination suite checks `olake clear-destination` (protocol/clear.go) without a source and without a
// sync. It writes three destination tables itself, one row each, with the names the catalog gives the suite's three
// streams, and a state file that holds every stream. Then it clears the first stream, and after that all three:
//
//   - the destination: a cleared stream's table is gone (Iceberg drops it, destination/iceberg/iceberg.go:577;
//     Parquet deletes its folder, destination/parquet/parquet.go:743), and a stream that is not cleared keeps its
//     table, which still answers a query with its one row.
//   - the state, which the command rewrites (drivers/abstract/abstract.go ClearState): a cleared stream leaves the
//     global streams list and loses its stream entry. The global state value (the LSN, the binlog position, the
//     consumer group) stays, even when every stream is cleared, and the other streams' entries stay as they were.
//
// The second clear selects the stream the first one already dropped, so it also checks that clearing a table that is
// not there does not fail (the Java writer logs "does not exist" and goes on). It reads the state the first clear
// wrote, so it also checks that the command writes a state it can read again.

// ClearDestinationTables are the tables of the clear-destination suite, keyed by table key. They hold no rows and no
// settings: the suite never syncs them, it writes their destination tables itself. The first clear selects the first
// table in key order, clear_a, and the second clear all three. It builds a new map on every call.
func ClearDestinationTables() map[string]*testutils.TableSpec {
	return map[string]*testutils.TableSpec{
		"clear_a": {},
		"clear_b": {},
		"clear_c": {},
	}
}

// clearDestinationStream is one stream of the suite as the catalog names it: its ID in the state, its namespace and
// name, its destination table, its selected_streams entry, and the cursor value its dummy stream state holds.
type clearDestinationStream struct {
	id        string
	namespace string
	name      string
	table     string
	selected  map[string]any
	cursor    int
}

// clearDestinationRow is the one row the suite writes into each Parquet table.
type clearDestinationRow struct {
	ID int64 `parquet:"id"`
}

// clearDestination is one destination the suite clears: its subtest name, the destination config the command reads,
// and how the suite writes, counts, finds and drops a table there.
type clearDestination struct {
	name            string
	destinationFile string
	create          func(ctx context.Context, t *testing.T, spark sql.SparkSession, db, table string)
	count           func(ctx context.Context, t *testing.T, spark sql.SparkSession, db, table string) int64
	exists          func(ctx context.Context, t *testing.T, spark sql.SparkSession, db, table string) bool
	drop            func(t *testing.T, db string, tables []string)
}

// clearDestinations are the destinations the suite clears: Iceberg, through the arrow writer's config, and Parquet on
// MinIO. Both writers' drops run the same Go code (destination.DropStreams), so one Iceberg config is enough.
var clearDestinations = []clearDestination{
	{
		name:            "Iceberg",
		destinationFile: "iceberg_s3_destination_arrow.json",
		create:          createClearDestinationIcebergTable,
		count:           countClearDestinationIcebergRows,
		exists:          clearDestinationIcebergTableExists,
		drop: func(t *testing.T, db string, tables []string) {
			testutils.DropIcebergTables(t, tables, db)
		},
	},
	{
		name:            "Parquet",
		destinationFile: "parquet_s3_destination.json",
		create:          createClearDestinationParquetTable,
		count:           countClearDestinationParquetRows,
		exists:          clearDestinationParquetTableExists,
		drop: func(t *testing.T, db string, tables []string) {
			require.NoError(t, testutils.DeleteParquetTables(t, db, tables), "failed to delete the parquet tables of %s", db)
		},
	},
}

// TestClearDestination runs the clear-destination suite on every destination: it writes the three tables and the
// state, clears the first stream, then all three, and checks the destination and the state after each clear.
// globalState is the driver's global state value, written under "global" with every stream's ID; nil writes a state
// with stream entries only, as the drivers without a global state keep it.
func (th *TestHandler) TestClearDestination(t *testing.T, globalState map[string]any) {
	require.NoError(t, th.IsolateDestinationDB(), "failed to isolate the destination database in the catalog")
	streams := th.clearDestinationStreams(t)
	for _, destination := range clearDestinations {
		t.Run(destination.name, func(t *testing.T) {
			th.runClearDestination(t, destination, streams, globalState)
		})
	}
}

// clearDestinationStreams reads the suite's streams out of the catalog, in table key order.
func (th *TestHandler) clearDestinationStreams(t *testing.T) []clearDestinationStream {
	t.Helper()
	doc, err := th.Catalog().Read()
	require.NoError(t, err, "failed to read the catalog %s", th.Catalog())
	streams := []clearDestinationStream{}
	for index, spec := range th.TableSpecs() {
		name := testutils.NormalizeStreamName(th.Driver, th.TableName(spec.TableKey))
		available := testutils.AvailableStreamEntry(doc, th.Namespace, name)
		require.NotNil(t, available, "the catalog has no stream %s.%s", th.Namespace, name)
		selected := testutils.SelectedStreamEntry(doc, th.Namespace, name)
		require.NotNil(t, selected, "the catalog does not select the stream %s.%s", th.Namespace, name)
		table, _ := available["destination_table"].(string)
		streams = append(streams, clearDestinationStream{
			id:        fmt.Sprintf("%s.%s", th.Namespace, name),
			namespace: th.Namespace,
			name:      name,
			table:     testutils.Ternary(table == "", name, table).(string),
			selected:  selected,
			cursor:    index + 1,
		})
	}
	return streams
}

// runClearDestination runs the suite on one destination.
func (th *TestHandler) runClearDestination(t *testing.T, destination clearDestination, streams []clearDestinationStream, globalState map[string]any) {
	ctx := t.Context()
	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "failed to connect to Spark")
	tables := make([]string, 0, len(streams))
	for _, stream := range streams {
		tables = append(tables, stream.table)
	}
	// A run that failed part way leaves its tables behind; the suite starts from none.
	destination.drop(t, th.DestinationDB, tables)

	for _, stream := range streams {
		destination.create(ctx, t, spark, th.DestinationDB, stream.table)
		// The lookup the clear checks use must find the table, or "the clear dropped it" would hold for any table.
		require.Truef(t, destination.exists(ctx, t, spark, th.DestinationDB, stream.table), "the %s table %s must be found before the clear", destination.name, stream.table)
		rows := destination.count(ctx, t, spark, th.DestinationDB, stream.table)
		require.Equal(t, int64(1), rows, "%s table %s must hold its one row before the clear", destination.name, stream.table)
	}
	initialState := clearDestinationState(streams, globalState)
	th.writeClearDestinationState(t, initialState)

	// The first clear: the first stream in key order only.
	clearedStreams := streams[:1]
	keptStreams := streams[1:]
	th.runClearDestinationCommand(ctx, t, destination, clearedStreams)
	for _, stream := range clearedStreams {
		require.Falsef(t, destination.exists(ctx, t, spark, th.DestinationDB, stream.table), "the first clear must drop the %s table %s", destination.name, stream.table)
	}
	for _, stream := range keptStreams {
		rows := destination.count(ctx, t, spark, th.DestinationDB, stream.table)
		require.Equal(t, int64(1), rows, "the first clear must keep the %s table %s and its one row", destination.name, stream.table)
	}
	stateAfterFirstClear := clearDestinationState(keptStreams, globalState)
	th.verifyClearDestinationState(t, stateAfterFirstClear, "the first clear")

	// The second clear: every stream, the one the first clear dropped included.
	th.runClearDestinationCommand(ctx, t, destination, streams)
	for _, stream := range streams {
		require.Falsef(t, destination.exists(ctx, t, spark, th.DestinationDB, stream.table), "the second clear must drop the %s table %s", destination.name, stream.table)
	}
	stateAfterSecondClear := clearDestinationState(nil, globalState)
	th.verifyClearDestinationState(t, stateAfterSecondClear, "the second clear")

	if !testutils.KeepTestData() {
		destination.drop(t, th.DestinationDB, tables)
	}
}

// runClearDestinationCommand selects only streams in the catalog and runs clear-destination against destination.
func (th *TestHandler) runClearDestinationCommand(ctx context.Context, t *testing.T, destination clearDestination, streams []clearDestinationStream) {
	t.Helper()
	entries := make([]any, 0, len(streams))
	for _, stream := range streams {
		entries = append(entries, stream.selected)
	}
	err := th.Catalog().Edit(func(doc map[string]any) error {
		doc["selected_streams"] = map[string]any{th.Namespace: entries}
		return nil
	})
	require.NoError(t, err, "failed to select the streams to clear in the catalog")
	args := testutils.ClearArgs(th.TestConfig, destination.destinationFile)
	code, out, err := testutils.RunOlake(ctx, t, th.TestConfig, args...)
	if err != nil || code != 0 {
		t.Fatalf("clear-destination on %s failed: %v", destination.name, testutils.RenderOlakeFailure(code, err, out))
	}
}

// clearDestinationState is the state that holds streams: a stream entry for each, with its dummy cursor, and, when
// globalState is set, the global state with every stream's ID.
func clearDestinationState(streams []clearDestinationStream, globalState map[string]any) map[string]any {
	entries := []any{}
	ids := []any{}
	for _, stream := range streams {
		entry := map[string]any{
			"namespace": stream.namespace,
			"stream":    stream.name,
			"sync_mode": stream.selected["sync_mode"],
			"state":     map[string]any{"cursor": stream.cursor},
		}
		entries = append(entries, entry)
		ids = append(ids, stream.id)
	}
	state := map[string]any{"type": "STREAM"}
	if len(entries) > 0 {
		state["streams"] = entries
	}
	if globalState != nil {
		state["type"] = "GLOBAL"
		state["global"] = map[string]any{"state": globalState, "streams": ids}
	}
	return state
}

// writeClearDestinationState writes state as the suite's state.json.
func (th *TestHandler) writeClearDestinationState(t *testing.T, state map[string]any) {
	t.Helper()
	raw, err := json.MarshalIndent(state, "", "  ")
	require.NoError(t, err, "failed to marshal the state")
	require.NoError(t, testutils.WriteHostFile(th.GetFilePath("state.json"), raw), "failed to write the state")
}

// verifyClearDestinationState fails unless the state.json the command wrote equals expected. The global streams list
// is a set, written in no fixed order, so both sides are compared with it sorted.
func (th *TestHandler) verifyClearDestinationState(t *testing.T, expected map[string]any, after string) {
	t.Helper()
	raw, err := os.ReadFile(th.GetFilePath("state.json"))
	require.NoError(t, err, "failed to read the state after %s", after)
	actual := normalizeClearDestinationState(t, raw)
	expectedRaw, err := json.Marshal(expected)
	require.NoError(t, err, "failed to marshal the expected state")
	want := normalizeClearDestinationState(t, expectedRaw)
	require.Equal(t, want, actual, "the state after %s\nstate.json: %s", after, raw)
}

// normalizeClearDestinationState decodes a state and sorts its global streams list.
func normalizeClearDestinationState(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var state map[string]any
	require.NoError(t, json.Unmarshal(raw, &state), "failed to decode the state %s", raw)
	global, ok := state["global"].(map[string]any)
	if !ok {
		return state
	}
	ids, _ := global["streams"].([]any)
	slices.SortFunc(ids, func(left, right any) int {
		return cmp.Compare(fmt.Sprint(left), fmt.Sprint(right))
	})
	return state
}

// createClearDestinationIcebergTable creates the Iceberg table db.table with one row.
func createClearDestinationIcebergTable(ctx context.Context, t *testing.T, spark sql.SparkSession, db, table string) {
	t.Helper()
	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, db, table)
	queries := []string{
		fmt.Sprintf("CREATE NAMESPACE IF NOT EXISTS %s.%s", testutils.IcebergCatalog, db),
		fmt.Sprintf("CREATE TABLE %s (id BIGINT) USING iceberg", fullTableName),
		fmt.Sprintf("INSERT INTO %s VALUES (1)", fullTableName),
	}
	for _, query := range queries {
		t.Logf("Executing query: %s", query)
		_, err := spark.Sql(ctx, query)
		require.NoError(t, err, "failed to run %s", query)
	}
}

// countClearDestinationIcebergRows counts the rows of the Iceberg table db.table; the query fails the test when the
// table cannot be read.
func countClearDestinationIcebergRows(ctx context.Context, t *testing.T, spark sql.SparkSession, db, table string) int64 {
	t.Helper()
	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, db, table)
	refreshTable(ctx, t, spark, fullTableName)
	return countSpark(ctx, t, spark, fmt.Sprintf("SELECT count(*) AS cnt FROM %s", fullTableName))
}

// clearDestinationIcebergTableExists says whether Iceberg has the table db.table.
func clearDestinationIcebergTableExists(ctx context.Context, t *testing.T, spark sql.SparkSession, db, table string) bool {
	t.Helper()
	query := fmt.Sprintf("SHOW TABLES IN %s.%s LIKE '%s'", testutils.IcebergCatalog, db, table)
	t.Logf("Executing query: %s", query)
	frame, err := spark.Sql(ctx, query)
	require.NoError(t, err, "failed to list the Iceberg tables of %s", db)
	rows, err := frame.Collect(ctx)
	require.NoError(t, err, "failed to read the Iceberg tables of %s", db)
	return len(rows) > 0
}

// createClearDestinationParquetTable writes one Parquet data file with one row into the folder of db.table.
func createClearDestinationParquetTable(ctx context.Context, t *testing.T, _ sql.SparkSession, db, table string) {
	t.Helper()
	var file bytes.Buffer
	rows := []clearDestinationRow{{ID: 1}}
	require.NoError(t, parquet.Write(&file, rows), "failed to build the parquet file of %s", table)
	client, err := testutils.NewMinIOClient()
	require.NoError(t, err, "failed to connect to MinIO")
	err = testutils.PutParquetTableObject(ctx, client, db, table, "clear.parquet", file.Bytes())
	require.NoError(t, err, "failed to write the parquet file of %s", table)
}

// countClearDestinationParquetRows counts the rows of the Parquet table db.table through a Spark view over its data
// files; the view fails the test when the table has none.
func countClearDestinationParquetRows(ctx context.Context, t *testing.T, spark sql.SparkSession, db, table string) int64 {
	t.Helper()
	viewName := fmt.Sprintf("`%s_view_%d`", table, time.Now().UnixNano())
	require.NoError(t, testutils.CreateParquetView(ctx, t, spark, viewName, db, table), "failed to read the parquet table %s", table)
	return countSpark(ctx, t, spark, fmt.Sprintf("SELECT count(*) AS cnt FROM %s", viewName))
}

// clearDestinationParquetTableExists says whether the folder of the Parquet table db.table holds any object.
func clearDestinationParquetTableExists(ctx context.Context, t *testing.T, _ sql.SparkSession, db, table string) bool {
	t.Helper()
	client, err := testutils.NewMinIOClient()
	require.NoError(t, err, "failed to connect to MinIO")
	objects, err := testutils.ParquetTableObjects(ctx, client, db, table)
	require.NoError(t, err, "failed to list the parquet folder of %s", table)
	return len(objects) > 0
}
