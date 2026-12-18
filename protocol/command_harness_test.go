package protocol

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/types"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

// commandTestConfig is the source config the command tests write; a source needs a host.
type commandTestConfig struct {
	Host string `json:"host"`
}

func (c *commandTestConfig) Validate() error {
	if c.Host == "" {
		return errors.New("host is required")
	}
	return nil
}

// commandTestSource is the source behind the command tests: each stream is one table read in a
// single chunk, and an incremental read finds the rows in changes.
type commandTestSource struct {
	config    *commandTestConfig
	setupErr  error
	streams   []*types.Stream
	rows      map[string][]map[string]any
	maxCursor any
	changes   map[string][]map[string]any
	readErr   error
}

func (s *commandTestSource) GetConfigRef() abstract.Config {
	s.config = &commandTestConfig{}
	return s.config
}
func (s *commandTestSource) Spec() any                   { return commandTestConfig{} }
func (s *commandTestSource) Type() string                { return string(constants.Postgres) }
func (s *commandTestSource) Setup(context.Context) error { return s.setupErr }
func (s *commandTestSource) SetupState(*types.State)     {}
func (s *commandTestSource) MaxConnections() int         { return 1 }
func (s *commandTestSource) MaxRetries() int             { return 0 }
func (s *commandTestSource) CDCSupported() bool          { return false }
func (s *commandTestSource) ChangeStreamConfig() (bool, bool, bool) {
	return false, false, false
}
func (s *commandTestSource) GetStreamNames(context.Context) ([]types.StreamID, error) {
	ids := make([]types.StreamID, 0, len(s.streams))
	for _, stream := range s.streams {
		ids = append(ids, types.StreamID{Namespace: stream.Namespace, Name: stream.Name})
	}
	return ids, nil
}
func (s *commandTestSource) ProduceSchema(_ context.Context, id types.StreamID) (*types.Stream, error) {
	for _, stream := range s.streams {
		if stream.Namespace == id.Namespace && stream.Name == id.Name {
			return stream, nil
		}
	}
	return nil, errors.New("stream not in source")
}
func (s *commandTestSource) GetOrSplitChunks(context.Context, *destination.WriterPool, types.StreamInterface) (*types.Set[types.Chunk], error) {
	return types.NewSet(types.Chunk{}), nil
}
func (s *commandTestSource) ChunkIterator(ctx context.Context, stream types.StreamInterface, _ types.Chunk, processFn abstract.BackfillMsgFn) error {
	for _, row := range s.rows[stream.ID()] {
		if err := processFn(ctx, row, 0); err != nil {
			return err
		}
	}
	return nil
}
func (s *commandTestSource) FetchMaxCursorValues(context.Context, types.StreamInterface) (any, any, error) {
	return s.maxCursor, nil, nil
}
func (s *commandTestSource) StreamIncrementalChanges(ctx context.Context, stream types.StreamInterface, processFn abstract.BackfillMsgFn) error {
	for _, row := range s.changes[stream.ID()] {
		if err := processFn(ctx, row, 0); err != nil {
			return err
		}
	}
	return s.readErr
}
func (s *commandTestSource) PreCDC(context.Context, []types.StreamInterface) error { return nil }
func (s *commandTestSource) StreamChanges(context.Context, int, map[string]any, abstract.CDCMsgFn) (any, error) {
	return nil, errors.New("the command test source has no change stream")
}
func (s *commandTestSource) PostCDC(context.Context, int) error { return nil }

// commandTestDestination is the destination type the command tests' destination.json names.
const commandTestDestination types.DestinationType = "protocol-command-test"

// commandTestTables is the fake destination: rows land on a commit, and dropped tables are logged.
type commandTestTables struct {
	checkErr error
	dropErr  error

	mu      sync.Mutex
	rows    map[string][]string
	dropped []string
}

// rowsOf returns a stream's committed rows as "<id>/<_op_type>".
func (t *commandTestTables) rowsOf(streamID string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.rows[streamID]
}

type commandTestWriter struct {
	destination.Writer // the calls the commands never make
	tables             *commandTestTables
	streamID           string
	pending            []types.RawRecord
}

func (w *commandTestWriter) Check(context.Context) error { return w.tables.checkErr }
func (w *commandTestWriter) Setup(_ context.Context, stream types.StreamInterface, _ any, _ *destination.Options) (any, *types.MetadataState, error) {
	w.streamID = stream.ID()
	return nil, nil, nil
}
func (w *commandTestWriter) FlattenAndCleanData(_ context.Context, records []types.RawRecord) (bool, []types.RawRecord, any, error) {
	return false, records, nil, nil
}
func (w *commandTestWriter) Write(_ context.Context, records []types.RawRecord) error {
	w.pending = append(w.pending, records...)
	return nil
}
func (w *commandTestWriter) Close(ctx context.Context, _ any) error {
	select {
	case <-ctx.Done():
		return nil
	default:
	}
	w.tables.mu.Lock()
	defer w.tables.mu.Unlock()
	for _, record := range w.pending {
		w.tables.rows[w.streamID] = append(w.tables.rows[w.streamID], fmt.Sprintf("%v/%v", record.Data["id"], record.OlakeColumns[constants.OpType]))
	}
	return nil
}
func (w *commandTestWriter) DropStreams(_ context.Context, streams []types.StreamInterface) error {
	w.tables.mu.Lock()
	defer w.tables.mu.Unlock()
	for _, stream := range streams {
		w.tables.dropped = append(w.tables.dropped, stream.ID())
	}
	return w.tables.dropErr
}

// registerCommandTestDestination makes destination.json files of type commandTestDestination
// write to tables for the rest of the test.
func registerCommandTestDestination(t *testing.T, tables *commandTestTables) {
	t.Helper()
	tables.rows = map[string][]string{}
	destination.RegisteredWriters[commandTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return &commandTestWriter{tables: tables}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, commandTestDestination) })
}

// runCLI runs `olake <args>` like a driver's main, with dir as the config folder. The root hook may
// run once per process, so this sets the folder's file paths and clears what an earlier run left.
func runCLI(t *testing.T, source *commandTestSource, dir string, args ...string) error {
	t.Helper()
	catalog, state, destinationConfig, syncID = nil, nil, nil, ""
	root := CreateRootCommand(false, source)
	rootHook := root.PersistentPreRunE
	root.PersistentPreRunE = nil
	t.Cleanup(func() { root.PersistentPreRunE = rootHook })
	resetCLIFlags(t, root)

	loadedStateVersion := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = loadedStateVersion })
	t.Setenv(constants.IndexDBDir, dir)
	viper.Set(constants.ConfigFolder, dir)
	for key, file := range map[string]string{
		constants.StatePath:                      "state.json",
		constants.StreamsPath:                    "streams.json",
		constants.AvailableStreamsPath:           "available_streams.json",
		constants.SelectedStreamsPath:            "selected_streams.json",
		constants.DifferencePath:                 "difference_streams.json",
		constants.DifferenceAvailableStreamsPath: "difference_available_streams.json",
		constants.DifferenceSelectedStreamsPath:  "difference_selected_streams.json",
	} {
		viper.Set(key, filepath.Join(dir, file))
	}

	// cobra hands a subcommand the root's context only while it has none, so a later run would
	// inherit an earlier test's canceled one
	for _, cmd := range root.Commands() {
		cmd.SetContext(t.Context())
	}
	root.SetArgs(args)
	return root.ExecuteContext(t.Context())
}

// resetCLIFlags puts every flag back to its default: a parsed flag keeps its value across runs.
func resetCLIFlags(t *testing.T, root *cobra.Command) {
	t.Helper()
	reset := func(flag *pflag.Flag) {
		if slice, isSlice := flag.Value.(pflag.SliceValue); isSlice {
			require.NoError(t, slice.Replace(nil))
		} else {
			require.NoError(t, flag.Value.Set(flag.DefValue))
		}
		flag.Changed = false
	}
	root.PersistentFlags().VisitAll(reset)
	for _, cmd := range root.Commands() {
		cmd.Flags().VisitAll(reset)
	}
}

// testLogFile returns the newest olake.log under testLogDir and its size, "" before the first log
// line. The newest is the one the logger writes: TestRootCmd's root hook restarts it in a new file.
func testLogFile(t *testing.T) (string, int64) {
	t.Helper()
	logFiles, err := filepath.Glob(filepath.Join(testLogDir, "logs", "*", "olake.log"))
	require.NoError(t, err)
	if len(logFiles) == 0 {
		return "", 0
	}
	newest := logFiles[len(logFiles)-1]
	info, err := os.Stat(newest)
	require.NoError(t, err)
	return newest, info.Size()
}

// loggedMessages returns the JSON messages logged past offset, where testLogFile left off.
func loggedMessages(t *testing.T, offset int64) []map[string]any {
	t.Helper()
	logFile, _ := testLogFile(t)
	if logFile == "" {
		return nil
	}
	file, err := os.Open(logFile)
	require.NoError(t, err)
	defer file.Close()
	_, err = file.Seek(offset, io.SeekStart)
	require.NoError(t, err)

	var messages []map[string]any
	lines := bufio.NewScanner(file)
	lines.Buffer(make([]byte, 0, 1<<20), 1<<24)
	for lines.Scan() {
		var entry struct {
			Message any `json:"message"`
		}
		if json.Unmarshal(lines.Bytes(), &entry) == nil {
			if message, isObject := entry.Message.(map[string]any); isObject {
				messages = append(messages, message)
			}
		}
	}
	require.NoError(t, lines.Err())
	return messages
}

// writeTestFile writes content under dir, marshaling it to JSON unless it is already a string.
func writeTestFile(t *testing.T, dir, name string, content any) string {
	t.Helper()
	data, isString := content.(string)
	if !isString {
		encoded, err := json.Marshal(content)
		require.NoError(t, err)
		data = string(encoded)
	}
	filePath := filepath.Join(dir, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(filePath), 0o750))
	require.NoError(t, os.WriteFile(filePath, []byte(data), 0o600))
	return filePath
}

// commandTestStreams are the source's tables: db.a can be read incrementally on id or updated,
// db.b only in full.
func commandTestStreams() []*types.Stream {
	a := types.NewStream("a", "db", nil).WithPrimaryKey("id").WithCursorField("id", "updated").WithSyncMode(types.FULLREFRESH, types.INCREMENTAL)
	a.UpsertField("id", types.Int64, false, false)
	a.UpsertField("updated", types.Int64, true, false)
	b := types.NewStream("b", "db", nil).WithPrimaryKey("id").WithSyncMode(types.FULLREFRESH)
	b.UpsertField("id", types.Int64, false, false)
	return []*types.Stream{a, b}
}

// savedState is the state file a run left in dir: its version and each stream's entries, keyed
// "<namespace>.<stream>"; nil when the run saved no state.
type savedState struct {
	Version int `json:"version"`
	Streams []struct {
		Stream    string                     `json:"stream"`
		Namespace string                     `json:"namespace"`
		State     map[string]json.RawMessage `json:"state"`
	} `json:"streams"`
}

func readSavedState(t *testing.T, dir string) *savedState {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(t, err)
	saved := &savedState{}
	require.NoError(t, json.Unmarshal(raw, saved))
	return saved
}

// cursors returns each saved stream's value under key as JSON, keyed "<namespace>.<stream>".
func (s *savedState) cursors(key string) map[string]string {
	if s == nil {
		return nil
	}
	values := map[string]string{}
	for _, stream := range s.Streams {
		values[stream.Namespace+"."+stream.Stream] = string(stream.State[key])
	}
	return values
}
