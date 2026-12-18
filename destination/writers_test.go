package destination

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/pkg/indexdb"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
)

// prefixWriter writes what it is given and logs each call flush makes, with the ids it was given.
// Flattening drops the records whose id is in filter. The embedded interface supplies the calls
// flush never makes.
type prefixWriter struct {
	Writer
	filter   map[int]bool
	writeErr error
	calls    []string
}

func (w *prefixWriter) FlattenAndCleanData(_ context.Context, records []types.RawRecord) (bool, []types.RawRecord, any, error) {
	kept := make([]types.RawRecord, 0, len(records))
	for _, record := range records {
		if !w.filter[record.Data["id"].(int)] {
			kept = append(kept, record)
		}
	}
	return false, kept, nil, nil
}

func (w *prefixWriter) Write(_ context.Context, records []types.RawRecord) error {
	w.calls = append(w.calls, fmt.Sprintf("write %v", ids(records)))
	return w.writeErr
}

// recoveringWriter hands the batch over prefix records at a time, as a writer that recovers
// values does.
type recoveringWriter struct {
	*prefixWriter
	prefix int
	err    error
}

func (w *recoveringWriter) RecoverUnavailableValues(_ context.Context, records []types.RawRecord) (int, error) {
	w.calls = append(w.calls, fmt.Sprintf("recover %v", ids(records)))
	return min(w.prefix, len(records)), w.err
}

func ids(records []types.RawRecord) []int {
	list := []int{}
	for _, record := range records {
		list = append(list, record.Data["id"].(int))
	}
	return list
}

func TestFlushWritesRecoveredPrefixesInOrder(t *testing.T) {
	testCases := []struct {
		name             string
		prefix           int // records each RecoverUnavailableValues hands over; 0 for a writer that recovers nothing
		recoverErr       error
		writeErr         error
		filter           map[int]bool
		expectedCalls    []string
		expectedFiltered int64
		expectedReleased int // the first records cleared once written
		expectedErr      string
	}{
		{
			name:             "a writer that recovers nothing writes the batch in one call",
			expectedCalls:    []string{"write [0 1 2 3 4]"},
			expectedReleased: 5,
		},
		{
			name:   "a recovering writer writes each prefix before recovering the rest",
			prefix: 2,
			expectedCalls: []string{
				"recover [0 1 2 3 4]", "write [0 1]",
				"recover [2 3 4]", "write [2 3]",
				"recover [4]", "write [4]",
			},
			expectedReleased: 5,
		},
		{
			name:   "records filtered out of every prefix are counted once",
			prefix: 2,
			filter: map[int]bool{1: true, 4: true},
			expectedCalls: []string{
				"recover [0 1 2 3 4]", "write [0]",
				"recover [2 3 4]", "write [2 3]",
				"recover [4]", "write []",
			},
			expectedFiltered: 2,
			expectedReleased: 5,
		},
		{
			name:          "a failed recovery fails the flush before its prefix is written",
			prefix:        2,
			recoverErr:    errors.New("index unavailable"),
			expectedCalls: []string{"recover [0 1 2 3 4]"},
			expectedErr:   "failed to recover unavailable values: index unavailable",
		},
		{
			name:          "a failed write fails the flush before the rest is recovered",
			prefix:        2,
			writeErr:      errors.New("upload failed"),
			expectedCalls: []string{"recover [0 1 2 3 4]", "write [0 1]"},
			expectedErr:   "failed to write records: upload failed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			base := &prefixWriter{filter: tc.filter, writeErr: tc.writeErr}
			var writer Writer = base
			if tc.prefix > 0 {
				writer = &recoveringWriter{prefixWriter: base, prefix: tc.prefix, err: tc.recoverErr}
			}
			thread := &WriterThread{writer: writer, stats: &Stats{}, threadID: "test-thread"}
			var buf []types.RawRecord
			for id := range 5 {
				buf = append(buf, types.RawRecord{Data: map[string]any{"id": id}})
			}

			err := thread.flush(context.Background(), buf)

			assert.Equal(t, tc.expectedCalls, base.calls)
			for idx, record := range buf {
				assert.Equal(t, idx < tc.expectedReleased, record.Data == nil, "record %d is released once written", idx)
			}
			if tc.expectedErr != "" {
				require.EqualError(t, err, tc.expectedErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expectedFiltered, thread.stats.RecordsFiltered.Load())
		})
	}
}

// dropTestDestination is the destination type TestDropStreams registers.
const dropTestDestination types.DestinationType = "destination-drop-test"

// droppingWriter logs each stream it drops into events, then fails the drop with dropErr.
type droppingWriter struct {
	Writer
	dropErr error
	events  *[]string
}

func (w droppingWriter) DropStreams(_ context.Context, streams []types.StreamInterface) error {
	for _, stream := range streams {
		*w.events = append(*w.events, "drop "+stream.ID())
	}
	return w.dropErr
}

func TestDropStreams(t *testing.T) {
	t.Setenv(constants.IndexDBDir, t.TempDir())
	tableLocked := errors.New("table is locked")
	catalogDown := errors.New("catalog unreachable")
	streams := []types.StreamInterface{
		types.NewStream("a", "db", nil).Wrap(0),
		types.NewStream("b", "db", nil).Wrap(0),
	}

	testCases := []struct {
		name        string
		destination types.DestinationType
		streams     []types.StreamInterface
		startErr    error
		dropErr     error
		// wantEvents are the destination's starts, drops and shutdowns, in order
		wantEvents []string
		wantErr    string
		wantCode   string
	}{
		{
			name:        "no stream to drop leaves the destination untouched",
			destination: dropTestDestination,
		},
		{
			name:        "the streams are dropped, then the destination shuts down",
			destination: dropTestDestination,
			streams:     streams,
			wantEvents:  []string{"start", "drop db.a", "drop db.b", "shutdown"},
		},
		{
			name:        "a failed drop is reported, and the destination still shuts down",
			destination: dropTestDestination,
			streams:     streams,
			dropErr:     tableLocked,
			wantEvents:  []string{"start", "drop db.a", "drop db.b", "shutdown"},
			wantErr:     "failed to drop streams: table is locked",
		},
		{
			name:        "a destination that fails to start drops nothing",
			destination: dropTestDestination,
			streams:     streams,
			startErr:    catalogDown,
			wantEvents:  []string{"start"},
			wantErr:     "failed to initialize destination: catalog unreachable",
		},
		{
			name:        "a destination type no writer serves is refused",
			destination: "no-such-destination",
			streams:     streams,
			wantErr:     "invalid destination type has been passed [no-such-destination]",
			wantCode:    "destination.type_invalid",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var events []string
			RegisteredWriters[dropTestDestination] = func(any) (Writer, func(context.Context), error) {
				events = append(events, "start")
				if tc.startErr != nil {
					return nil, nil, tc.startErr
				}
				return droppingWriter{dropErr: tc.dropErr, events: &events}, func(context.Context) { events = append(events, "shutdown") }, nil
			}
			t.Cleanup(func() { delete(RegisteredWriters, dropTestDestination) })

			err := DropStreams(t.Context(), &types.WriterConfig{Type: tc.destination}, tc.streams)

			assert.Equal(t, tc.wantEvents, events)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantCode != "" {
					assert.Equal(t, tc.wantCode, errs.From(err).Code)
				}
				return
			}
			require.NoError(t, err)
		})
	}
}

// poolTestDestination is the destination type the pool tests serve with poolTestWriter.
const poolTestDestination types.DestinationType = "destination-pool-test"

// poolTestEvents logs what the pool tests' destination was asked to do, in order.
type poolTestEvents struct {
	mu     sync.Mutex
	events []string
}

func (e *poolTestEvents) add(format string, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, fmt.Sprintf(format, args...))
}

func (e *poolTestEvents) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.events...)
}

// poolTestWriter is the destination behind the pool tests: a call whose error field is set fails
// with it. Schemas are strings, so a test can tell which call produced the one a thread is handed.
type poolTestWriter struct {
	Writer
	events     *poolTestEvents
	setupErr   error
	flattenErr error
	evolve     bool
	evolveErr  error
	writeErr   error
	panicWrite bool
	closeErr   error
}

func (w *poolTestWriter) Check(context.Context) error { return nil }

func (w *poolTestWriter) Setup(_ context.Context, stream types.StreamInterface, schema any, opts *Options) (any, *types.MetadataState, error) {
	w.events.add("setup %s schema=%v indexed=%t", stream.ID(), schema, opts.TableIndex != nil)
	if w.setupErr != nil {
		return nil, nil, w.setupErr
	}
	return "table schema", &types.MetadataState{ID: "thread-1"}, nil
}

func (w *poolTestWriter) FlattenAndCleanData(_ context.Context, records []types.RawRecord) (bool, []types.RawRecord, any, error) {
	return w.evolve, records, "record schema", w.flattenErr
}

func (w *poolTestWriter) EvolveSchema(_ context.Context, tableSchema, recordSchema any) (any, error) {
	w.events.add("evolve %v with %v", tableSchema, recordSchema)
	if w.evolveErr != nil {
		return nil, w.evolveErr
	}
	return "evolved schema", nil
}

func (w *poolTestWriter) Write(_ context.Context, records []types.RawRecord) error {
	if w.panicWrite {
		panic("encoder bug")
	}
	w.events.add("write %v", ids(records))
	return w.writeErr
}

func (w *poolTestWriter) Close(ctx context.Context, _ any) error {
	w.events.add("close canceled=%t", ctx.Err() != nil)
	return w.closeErr
}

// servePoolTestWriter serves destinationType with writer for the rest of t, logging its shutdown.
// The pool's own start fails with poolStartErr, and each thread's start with threadStartErr.
func servePoolTestWriter(t *testing.T, destinationType types.DestinationType, writer *poolTestWriter, poolStartErr, threadStartErr error) {
	t.Helper()
	previous, registered := RegisteredWriters[destinationType]
	RegisteredWriters[destinationType] = func(config any) (Writer, func(context.Context), error) {
		if config == nil {
			return writer, nil, threadStartErr
		}
		if poolStartErr != nil {
			return nil, nil, poolStartErr
		}
		return writer, func(context.Context) { writer.events.add("shutdown") }, nil
	}
	t.Cleanup(func() {
		delete(RegisteredWriters, destinationType)
		if registered {
			RegisteredWriters[destinationType] = previous
		}
	})
}

// poolTestStreams returns shop.orders set to write positional deletes, which on Iceberg need a table index.
func poolTestStreams() *types.ConfiguredStream {
	orders := types.NewStream("orders", "shop", nil).Wrap(0)
	position, appendMode := string(types.UpdateTypePosition), false
	orders.StreamMetadata.UpdateType = &position
	orders.StreamMetadata.AppendMode = &appendMode
	return orders
}

func poolTestRecord(id int) types.RawRecord {
	return types.RawRecord{Data: map[string]any{"id": id}}
}

func TestNewWriterPool(t *testing.T) {
	catalogDown := errors.New("catalog unreachable")
	testCases := []struct {
		name        string
		destination types.DestinationType
		startErr    error
		// indexDirIsFile points the index folder at a file, so no index can open
		indexDirIsFile bool
		wantErr        string
		wantEvents     []string
	}{
		{
			name:        "a positional-delete stream on Iceberg gets a table index its threads share",
			destination: types.Iceberg,
			wantEvents:  []string{"setup shop.orders schema=<nil> indexed=true"},
		},
		{
			name:        "a stream on another destination gets no index",
			destination: poolTestDestination,
			wantEvents:  []string{"setup shop.orders schema=<nil> indexed=false"},
		},
		{
			name:        "a destination that fails to start",
			destination: poolTestDestination,
			startErr:    catalogDown,
			wantErr:     "failed to initialize destination: catalog unreachable",
		},
		{
			name:           "an index that cannot open fails the pool and shuts the destination down",
			destination:    types.Iceberg,
			indexDirIsFile: true,
			wantErr:        "failed to create stream index directory",
			wantEvents:     []string{"shutdown"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			indexDir := t.TempDir()
			if tc.indexDirIsFile {
				indexDir = filepath.Join(indexDir, "index-file")
				require.NoError(t, os.WriteFile(indexDir, nil, 0o600))
			}
			t.Setenv(constants.IndexDBDir, indexDir)
			writer := &poolTestWriter{events: &poolTestEvents{}}
			servePoolTestWriter(t, tc.destination, writer, tc.startErr, nil)
			orders := poolTestStreams()

			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: tc.destination, WriterConfig: map[string]any{}}, []types.StreamInterface{orders}, 10)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, pool)
				assert.Equal(t, tc.wantEvents, writer.events.list())
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { pool.Shutdown(context.Background()) })
			_, _, err = pool.NewWriter(t.Context(), orders)
			require.NoError(t, err)
			assert.Equal(t, tc.wantEvents, writer.events.list())
		})
	}
}

func TestWriterPoolShutdown(t *testing.T) {
	testCases := []struct {
		name        string
		destination types.DestinationType
		wantEvents  []string
	}{
		{
			name:        "closes the stream's table index and shuts the destination down",
			destination: types.Iceberg,
			wantEvents:  []string{"shutdown"},
		},
		{
			name:        "a destination without an index only shuts down",
			destination: poolTestDestination,
			wantEvents:  []string{"shutdown"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(constants.IndexDBDir, t.TempDir())
			writer := &poolTestWriter{events: &poolTestEvents{}}
			servePoolTestWriter(t, tc.destination, writer, nil, nil)
			orders := poolTestStreams()
			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: tc.destination, WriterConfig: map[string]any{}}, []types.StreamInterface{orders}, 10)
			require.NoError(t, err)

			pool.Shutdown(context.Background())

			assert.Equal(t, tc.wantEvents, writer.events.list())
			// pebble refuses to open an index this process still holds, so this proves it was closed
			index, err := indexdb.Open(orders)
			require.NoError(t, err)
			require.NoError(t, index.Close())
		})
	}
}

func TestWriterPoolNewWriter(t *testing.T) {
	notReady := errors.New("JVM not ready")
	tableLocked := errors.New("table is locked")
	testCases := []struct {
		name           string
		stream         types.StreamInterface
		threads        int
		threadStartErr error
		setupErr       error
		wantState      *types.MetadataState
		wantEvents     []string
		wantErr        string
	}{
		{
			name:      "each thread gets the 2PC state, and later threads the first thread's table schema",
			stream:    poolTestStreams(),
			threads:   2,
			wantState: &types.MetadataState{ID: "thread-1"},
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "a stream the pool was not built for",
			stream:  types.NewStream("refunds", "shop", nil).Wrap(0),
			threads: 1,
			wantErr: "failed to get stream artifacts for stream[shop.refunds]",
		},
		{
			name:           "a thread whose writer cannot start",
			stream:         poolTestStreams(),
			threads:        1,
			threadStartErr: notReady,
			wantErr:        "failed to setup writer thread: failed to initialize writer: JVM not ready",
		},
		{
			name:       "a table the writer cannot set up",
			stream:     poolTestStreams(),
			threads:    1,
			setupErr:   tableLocked,
			wantEvents: []string{"setup shop.orders schema=<nil> indexed=false"},
			wantErr:    "failed to setup writer thread: failed to create writer thread: table is locked",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			writer := &poolTestWriter{events: &poolTestEvents{}, setupErr: tc.setupErr}
			servePoolTestWriter(t, poolTestDestination, writer, nil, tc.threadStartErr)
			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: poolTestDestination, WriterConfig: map[string]any{}}, []types.StreamInterface{poolTestStreams()}, 10)
			require.NoError(t, err)

			var state *types.MetadataState
			for range tc.threads {
				if _, state, err = pool.NewWriter(t.Context(), tc.stream); err != nil {
					break
				}
			}

			assert.Equal(t, tc.wantEvents, writer.events.list())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, state)
		})
	}
}

func TestWriterThreadPush(t *testing.T) {
	diskFull := errors.New("disk full")
	testCases := []struct {
		name        string
		batchSize   int64
		records     int
		sourceBytes int64
		canceled    bool
		writeErr    error
		wantWrites  []string
		wantRead    int64
		wantBytes   int64
		wantErr     string
	}{
		{
			name:        "a full batch is written while reading goes on, the rest at close",
			batchSize:   2,
			records:     3,
			sourceBytes: 10,
			wantWrites:  []string{"write [1 2]", "write [3]"},
			wantRead:    3,
			wantBytes:   30,
		},
		{
			name:      "a canceled read pushes nothing",
			batchSize: 2,
			records:   1,
			canceled:  true,
			wantErr:   context.Canceled.Error(),
		},
		{
			name:      "a failed batch write stops the pushes after it",
			batchSize: 1,
			records:   100,
			writeErr:  diskFull,
			wantErr:   "failed to write records: disk full",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			writer := &poolTestWriter{events: &poolTestEvents{}, writeErr: tc.writeErr}
			servePoolTestWriter(t, poolTestDestination, writer, nil, nil)
			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: poolTestDestination, WriterConfig: map[string]any{}}, []types.StreamInterface{poolTestStreams()}, tc.batchSize)
			require.NoError(t, err)
			thread, _, err := pool.NewWriter(t.Context(), poolTestStreams())
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			// a failed write cancels the flush group in the background, so pushes go on until one sees it
			for id := 1; id <= tc.records && err == nil; id++ {
				err = thread.Push(ctx, poolTestRecord(id), tc.sourceBytes)
				if err == nil && tc.writeErr != nil {
					time.Sleep(time.Millisecond)
				}
			}

			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, thread.Close(t.Context(), nil))
			var writes []string
			for _, event := range writer.events.list() {
				if strings.HasPrefix(event, "write") {
					writes = append(writes, event)
				}
			}
			assert.Equal(t, tc.wantWrites, writes)
			assert.Equal(t, tc.wantRead, pool.GetStats().ReadCount.Load())
			assert.Equal(t, tc.wantBytes, pool.GetStats().BytesRead.Load())
		})
	}
}

func TestWriterThreadClose(t *testing.T) {
	badRecord := errors.New("bad record")
	columnClash := errors.New("column type clash")
	commitRefused := errors.New("commit refused")
	testCases := []struct {
		name       string
		writer     *poolTestWriter
		aborted    bool
		wantErr    string
		wantEvents []string
		// wantRead is the read count left once the thread closed: it drops what never committed
		wantRead int64
	}{
		{
			name:   "writes what is left, then commits",
			writer: &poolTestWriter{},
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "write [1 2]", "close canceled=false",
				"setup shop.orders schema=table schema indexed=false",
			},
			wantRead: 2,
		},
		{
			name:   "a schema change is evolved into the stream's schema before the write",
			writer: &poolTestWriter{evolve: true},
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "evolve table schema with record schema", "write [1 2]", "close canceled=false",
				"setup shop.orders schema=evolved schema indexed=false",
			},
			wantRead: 2,
		},
		{
			name:    "records the writer cannot flatten fail the close and are not counted",
			writer:  &poolTestWriter{flattenErr: badRecord},
			wantErr: "failed to flush data while closing: failed to flatten and clean data: bad record",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "a schema change that cannot be evolved fails the close",
			writer:  &poolTestWriter{evolve: true, evolveErr: columnClash},
			wantErr: "failed to flush data while closing: failed to evolve schema: column type clash",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "evolve table schema with record schema", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "a writer that panics fails the close instead of the process",
			writer:  &poolTestWriter{panicWrite: true},
			wantErr: "failed to flush data while closing: panic recovered in flush: encoder bug",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
		{
			name:    "an aborted close releases the writer without writing or committing",
			writer:  &poolTestWriter{closeErr: commitRefused},
			aborted: true,
			wantErr: "failed to close writer: commit refused",
			wantEvents: []string{
				"setup shop.orders schema=<nil> indexed=false", "close canceled=true",
				"setup shop.orders schema=table schema indexed=false",
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tc.writer.events = &poolTestEvents{}
			servePoolTestWriter(t, poolTestDestination, tc.writer, nil, nil)
			pool, err := NewWriterPool(t.Context(), &types.WriterConfig{Type: poolTestDestination, WriterConfig: map[string]any{}}, []types.StreamInterface{poolTestStreams()}, 10)
			require.NoError(t, err)
			thread, _, err := pool.NewWriter(t.Context(), poolTestStreams())
			require.NoError(t, err)
			for id := 1; id <= 2; id++ {
				require.NoError(t, thread.Push(t.Context(), poolTestRecord(id), 0))
			}
			closeCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.aborted {
				cancel()
			}

			err = thread.Close(closeCtx, nil)
			// the next thread shows which schema the stream kept
			_, _, nextErr := pool.NewWriter(t.Context(), poolTestStreams())
			require.NoError(t, nextErr)

			assert.Equal(t, tc.wantEvents, tc.writer.events.list())
			assert.Equal(t, tc.wantRead, pool.GetStats().ReadCount.Load())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}
