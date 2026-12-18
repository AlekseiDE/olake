package arrowwriter

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/internal"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
)

// row and change make the rows and records of a users table.
var row, change = destinationtest.IcebergRow, destinationtest.IcebergChange

// deleteModes are the modes the JVM takes for each update type.
var deleteModes = map[types.UpdateType]proto.IcebergPayload_DeleteMode{
	types.UpdateTypeEquality:       proto.IcebergPayload_DELETE_MODE_EQUALITY,
	types.UpdateTypePosition:       proto.IcebergPayload_DELETE_MODE_POSITION,
	types.UpdateTypeDeletionVector: proto.IcebergPayload_DELETE_MODE_DELETION_VECTOR,
}

// usersStream is a users stream of updateType.
func usersStream(updateType types.UpdateType, dedupKeys []string) *types.ConfiguredStream {
	streamUpdateType := string(updateType)
	return &types.ConfiguredStream{
		Stream:         types.NewStream("users", "public", nil),
		StreamMetadata: types.StreamMetadata{UpdateType: &streamUpdateType, DedupKeys: dedupKeys},
	}
}

// openWriter opens a writer and its JVM session for the thread of options. As in a sync, a backfill thread appends and
// any other upserts.
func openWriter(t *testing.T, table *destinationtest.IcebergTable, stream *types.ConfiguredStream, partitionInfo []internal.PartitionInfo, options *destination.Options) *ArrowWriter {
	t.Helper()
	session := &proto.IcebergPayload_Metadata{ThreadId: options.ThreadID, Upsert: !options.Backfill, DeleteMode: deleteModes[stream.GetUpdateType()]}
	for _, partition := range partitionInfo {
		session.PartitionFields = append(session.PartitionFields, &proto.IcebergPayload_PartitionField{Field: partition.SchemaField, Transform: partition.Transform})
	}
	table.OpenSession(t, session)
	w, err := New(t.Context(), options, partitionInfo, table.Schema, stream, table, !options.Backfill, types.NewStreamIndexThread(options.TableIndex))
	require.NoError(t, err)
	return w
}

// newTestWriter returns a writer on a table whose row 0 an earlier sync committed, and its index thread (nil in eq or append mode).
func newTestWriter(t *testing.T, updateType types.UpdateType, upsertMode bool, partitionInfo []internal.PartitionInfo) (*ArrowWriter, *destinationtest.IcebergTable, *types.StreamIndexThread) {
	t.Helper()

	table := destinationtest.NewIcebergTable(t, map[string]string{"payload": "string"})
	stream := usersStream(updateType, nil)
	var tableIndex types.StreamIndex
	if upsertMode && updateType.NeedsTableIndex(types.Iceberg) {
		tableIndex = &destinationtest.MemoryIndex{}
	}
	earlier := openWriter(t, table, stream, partitionInfo, &destination.Options{ThreadID: table.Namespace + "_backfill", Backfill: true, TableIndex: tableIndex})
	require.NoError(t, earlier.Write(t.Context(), []types.RawRecord{testRecord("0", "r", "committed")}))
	require.NoError(t, earlier.Close(t.Context(), nil))
	w := openWriter(t, table, stream, partitionInfo, &destination.Options{ThreadID: table.Namespace, Backfill: !upsertMode, TableIndex: tableIndex})
	return w, table, w.indexThread
}

func testRecord(id, op, payload string) types.RawRecord {
	return types.RawRecord{Data: map[string]any{"payload": payload}, OlakeColumns: map[string]any{
		constants.OlakeID: id, constants.OpType: op, constants.OlakeTimestamp: time.Now().UTC()}}
}

// assertPageIndex checks every column chunk of an uploaded parquet file has the page index Java
// reads single rows by.
func assertPageIndex(t *testing.T, data []byte) {
	t.Helper()

	reader, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	for group := range reader.NumRowGroups() {
		rowGroup := reader.MetaData().RowGroup(group)
		for column := range rowGroup.NumColumns() {
			chunk, err := rowGroup.ColumnChunk(column)
			require.NoError(t, err)
			assert.NotNil(t, chunk.GetOffsetIndexLocation(), "offset index of row group %d column %d", group, column)
			assert.NotNil(t, chunk.GetColumnIndexLocation(), "column index of row group %d column %d", group, column)
		}
	}
}

// Every location the index hands out holds its row's latest version, whether or not a read closed
// the open file between two batches, and the positional deletes point at the versions replaced.
func TestEnsureReadableKeepsPositions(t *testing.T) {
	testCases := []struct {
		name          string
		read          string           // the row a read asks for between the two batches
		wantFiles     int              // data files at Close
		wantPositions map[string]int64 // each row's position in its file at Close
	}{
		{
			name:          "reading a row in the open file closes it, and the next batch starts a new one",
			read:          "1",
			wantFiles:     2,
			wantPositions: map[string]int64{"1": 0, "2": 1, "3": 2, "4": 2},
		},
		{
			name:          "reading a row in a committed file leaves the open file taking the next batch",
			read:          "0",
			wantFiles:     1,
			wantPositions: map[string]int64{"1": 3, "2": 4, "3": 2, "4": 5},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			w, table, index := newTestWriter(t, types.UpdateTypePosition, true, nil)
			require.NoError(t, w.Write(ctx, []types.RawRecord{testRecord("1", "c", "a"), testRecord("2", "c", "b"), testRecord("3", "c", "c")}))
			read, found, err := index.Lookup(tc.read)
			require.NoError(t, err)
			require.True(t, found, "row %s is indexed", tc.read)
			require.NoError(t, w.EnsureReadable(ctx, []string{read.FilePath}))
			require.NoError(t, w.Write(ctx, []types.RawRecord{testRecord("1", "u", "a2"), testRecord("2", "u", "b2"), testRecord("4", "c", "d")}))

			require.NoError(t, w.Close(ctx, nil))

			files := table.Files(t)
			assert.Len(t, files.Data, 1+tc.wantFiles, "the committed file and this sync's")
			for _, data := range files.Data {
				assertPageIndex(t, data)
			}
			for id, payload := range map[string]string{"1": "a2", "2": "b2", "3": "c", "4": "d"} {
				location, found, err := index.Lookup(id)
				require.NoError(t, err)
				require.True(t, found, "row %s is indexed", id)
				assert.Equal(t, tc.wantPositions[id], location.Position, "position of row %s", id)
				assert.Equal(t, []any{id, payload}, []any{files.Rows[location][constants.OlakeID], files.Rows[location]["payload"]}, "row %s at its location", id)
			}
			var deleted [][]any
			for _, location := range files.DeletedRows {
				deleted = append(deleted, []any{files.Rows[location][constants.OlakeID], files.Rows[location]["payload"]})
			}
			assert.ElementsMatch(t, [][]any{{"1", "a"}, {"2", "b"}}, deleted, "the versions rows 1 and 2 replaced")
		})
	}
}

// Only the open files a read names are uploaded: other partitions keep writing to theirs, and a
// file that is not open, or a partition left without one by schema evolution, uploads nothing.
func TestEnsureReadableUploadsNamedOpenFiles(t *testing.T) {
	testCases := []struct {
		name         string
		evolve       bool     // schema evolution uploads every open file before the read
		read         []string // ids of the rows the read asks for
		wantUploaded []string // ids of the rows whose files are uploaded once EnsureReadable returns
	}{
		{
			name:         "only the named partition's file is uploaded",
			read:         []string{"1"},
			wantUploaded: []string{"1"},
		},
		{
			name:         "every named file is uploaded",
			read:         []string{"1", "2"},
			wantUploaded: []string{"1", "2"},
		},
		{
			name: "a row in a file an earlier sync committed uploads nothing",
			read: []string{"0"},
		},
		{
			name:         "a partition schema evolution left without an open file is skipped",
			evolve:       true,
			read:         []string{"1"},
			wantUploaded: []string{"1", "2"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			w, table, index := newTestWriter(t, types.UpdateTypePosition, true, []internal.PartitionInfo{{Field: "payload", SchemaField: "payload", Transform: "identity"}})
			require.NoError(t, w.Write(ctx, []types.RawRecord{testRecord("1", "c", "a"), testRecord("2", "c", "b")}))
			filesOf := func(ids []string) []string {
				var paths []string
				for _, id := range ids {
					location, found, err := index.Lookup(id)
					require.NoError(t, err)
					require.True(t, found, "row %s is indexed", id)
					paths = append(paths, location.FilePath)
				}
				return paths
			}
			if tc.evolve {
				require.NoError(t, w.EvolveSchema(ctx, w.schema))
			}

			require.NoError(t, w.EnsureReadable(ctx, filesOf(tc.read)))

			assert.ElementsMatch(t, filesOf(append(tc.wantUploaded, "0")), table.StoredData(t), "row 0's committed file and the uploaded ones")
		})
	}
}

// In eq mode a row's first change in a sync gets an equality delete ("c" gets none), and a repeat deletes the previous row by position.
func TestExtractEqModeDeletes(t *testing.T) {
	type change struct{ op, id string }
	testCases := []struct {
		name              string
		upsertMode        bool
		ops               []change
		equalityDeletes   []string
		positionalDeletes []int64 // positions in the sync's only data file
	}{
		{
			name:       "steady-state inserts write no deletes",
			upsertMode: true,
			ops:        []change{{"c", "1"}, {"c", "2"}},
		},
		{
			name:              "repeated insert of same id in same sync deletes the earlier insert by position",
			upsertMode:        true,
			ops:               []change{{"c", "1"}, {"c", "1"}},
			positionalDeletes: []int64{0},
		},
		{
			name:              "insert then update in same sync deletes the insert by position",
			upsertMode:        true,
			ops:               []change{{"c", "1"}, {"u", "1"}},
			positionalDeletes: []int64{0},
		},
		{
			name:              "insert then delete in same sync deletes the insert by position",
			upsertMode:        true,
			ops:               []change{{"c", "1"}, {"d", "1"}},
			positionalDeletes: []int64{0},
		},
		{
			name:            "overlap-window insert writes equality delete",
			upsertMode:      true,
			ops:             []change{{"i", "1"}},
			equalityDeletes: []string{"1"},
		},
		{
			name:              "overlap-window insert then update keeps equality delete and deletes the insert by position",
			upsertMode:        true,
			ops:               []change{{"i", "1"}, {"u", "1"}},
			equalityDeletes:   []string{"1"},
			positionalDeletes: []int64{0},
		},
		{
			name:            "update and delete write equality deletes",
			upsertMode:      true,
			ops:             []change{{"u", "1"}, {"d", "2"}},
			equalityDeletes: []string{"1", "2"},
		},
		{
			name:              "delete then re-insert in same sync keeps only the re-insert",
			upsertMode:        true,
			ops:               []change{{"d", "1"}, {"c", "1"}},
			equalityDeletes:   []string{"1"},
			positionalDeletes: []int64{0},
		},
		{
			name:              "repeated updates keep only the latest by position",
			upsertMode:        true,
			ops:               []change{{"u", "1"}, {"u", "1"}, {"u", "1"}},
			equalityDeletes:   []string{"1"},
			positionalDeletes: []int64{0, 1},
		},
		{
			name:              "interleaved changes to inserted ids delete each previous occurrence",
			upsertMode:        true,
			ops:               []change{{"c", "1"}, {"c", "2"}, {"u", "1"}, {"d", "2"}, {"u", "1"}},
			positionalDeletes: []int64{0, 1, 2},
		},
		{
			name:       "snapshot rows are not tracked",
			upsertMode: true,
			ops:        []change{{"r", "1"}, {"r", "1"}},
		},
		{
			name: "append mode writes no deletes",
			ops:  []change{{"u", "1"}, {"u", "1"}, {"d", "2"}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, table, _ := newTestWriter(t, types.UpdateTypeEquality, tc.upsertMode, nil)
			records := make([]types.RawRecord, 0, len(tc.ops))
			for _, c := range tc.ops {
				records = append(records, testRecord(c.id, c.op, ""))
			}

			require.NoError(t, w.Write(t.Context(), records))
			require.NoError(t, w.Close(t.Context(), nil))

			files := table.Files(t)
			assert.ElementsMatch(t, tc.equalityDeletes, files.DeletedIDs)
			var positionalDeletes []int64
			for _, deleted := range files.DeletedRows {
				positionalDeletes = append(positionalDeletes, deleted.Position)
				assert.Contains(t, files.Rows, deleted)
				assert.NotEqual(t, "committed", files.Rows[deleted]["payload"], "a positional delete must not reach the committed file")
			}
			assert.Equal(t, tc.positionalDeletes, positionalDeletes)
			for _, stored := range files.Rows {
				assert.NotEqual(t, "i", stored[constants.OpType], "op type i must be normalised to c")
			}
		})
	}
}

// A duplicate arriving after the data file rolled points its positional delete at the earlier file and row.
func TestExtractDuplicateAcrossDataFiles(t *testing.T) {
	// Every batch fills its files. No other test runs meanwhile: only subtests are parallel, and each test waits for its own.
	dataFileSize, deleteFileSize := targetDataFileSize, targetDeleteFileSize
	targetDataFileSize, targetDeleteFileSize = 1, 1
	t.Cleanup(func() { targetDataFileSize, targetDeleteFileSize = dataFileSize, deleteFileSize })
	ctx := t.Context()
	w, table, _ := newTestWriter(t, types.UpdateTypeEquality, true, nil)

	require.NoError(t, w.Write(ctx, []types.RawRecord{testRecord("2", "c", "x"), testRecord("1", "c", "a")}))
	require.NoError(t, w.Write(ctx, []types.RawRecord{testRecord("1", "u", "b")}))
	require.NoError(t, w.Close(ctx, nil))

	files := table.Files(t)
	assert.Len(t, files.Data, 3, "the committed file and one per batch")
	assert.Empty(t, files.DeletedIDs)
	require.Len(t, files.DeletedRows, 1)
	assert.Equal(t, int64(1), files.DeletedRows[0].Position)
	assert.Equal(t, row("1", "c", map[string]any{"payload": "a"}), files.Rows[files.DeletedRows[0]])
	assert.ElementsMatch(t, []map[string]any{
		row("0", "r", map[string]any{"payload": "committed"}),
		row("2", "c", map[string]any{"payload": "x"}),
		row("1", "u", map[string]any{"payload": "b"}),
	}, files.Live)
}

// brokenSchemas is a server whose file schemas a writer cannot use, which the writer JVM never sends.
type brokenSchemas map[string]string

func (b brokenSchemas) SendClientRequest(context.Context, any) (any, error) {
	return &proto.ArrowIngestResponse{IcebergSchemas: b}, nil
}

func TestNew(t *testing.T) {
	testCases := []struct {
		name string
		// server answers in place of the writer JVM when set.
		server internal.ServerClient
		// noSession leaves out the JVM session a sync opens before the writer.
		noSession bool
		wantErr   string
	}{
		{
			name: "opens a writer on the thread's session",
		},
		{
			name:      "a thread without a session fails",
			noSession: true,
			wantErr:   "failed to initialize",
		},
		{
			name:    "a data file schema that is no JSON fails",
			server:  brokenSchemas{fileTypeData: "{"},
			wantErr: "failed to parse data schema field IDs",
		},
		{
			name:    "an equality delete schema that is no JSON fails",
			server:  brokenSchemas{fileTypeData: "{}", fileTypeEqualityDelete: "{"},
			wantErr: "failed to parse delete schema field IDs",
		},
		{
			name:    "an equality delete schema without the olake id fails",
			server:  brokenSchemas{fileTypeData: "{}", fileTypeEqualityDelete: "{}"},
			wantErr: "_olake_id field not found in delete schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			table := destinationtest.NewIcebergTable(t, nil)
			if !tc.noSession {
				table.OpenSession(t, &proto.IcebergPayload_Metadata{ThreadId: table.Namespace, Upsert: true, DeleteMode: proto.IcebergPayload_DELETE_MODE_EQUALITY})
			}
			server := tc.server
			if server == nil {
				server = table
			}

			_, err := New(t.Context(), &destination.Options{ThreadID: table.Namespace}, nil, table.Schema, usersStream(types.UpdateTypeEquality, nil), server, true, nil)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestArrowWriterWrite(t *testing.T) {
	by := func(transform string, columns ...string) []internal.PartitionInfo {
		partitions := make([]internal.PartitionInfo, 0, len(columns))
		for _, column := range columns {
			partitions = append(partitions, internal.PartitionInfo{Field: column, SchemaField: column, Transform: transform})
		}
		return partitions
	}
	price, _ := new(big.Rat).SetString("-1234567890123456789012345678.0123456789")
	payload := func(value string) map[string]any { return map[string]any{"payload": value} }
	payloadColumn := map[string]string{"payload": "string"}
	// Each upsert case changes the same committed rows, out of their order and row 1 twice in one batch. The writer edits
	// its records, so each case makes its own.
	committed := func() []types.RawRecord {
		return []types.RawRecord{change("1", "r", payload("a")), change("2", "r", payload("b")), change("3", "r", payload("c"))}
	}
	changes := func() []types.RawRecord {
		return []types.RawRecord{change("3", "i", payload("c2")), change("1", "u", payload("a2")), change("2", "d", payload("b")), change("4", "c", payload("d")), change("1", "u", payload("a3"))}
	}
	newest := []map[string]any{row("1", "u", payload("a3")), row("2", "d", payload("b")), row("3", "c", payload("c2")), row("4", "c", payload("d"))}
	testCases := []struct {
		name string
		// columns are the table's columns besides the olake ones.
		columns       map[string]string
		updateType    types.UpdateType
		dedupKeys     []string
		partitionInfo []internal.PartitionInfo
		// unpartitioned opens the table without the partitions the writer is given.
		unpartitioned bool
		// failingIndex names the stream index method that fails.
		failingIndex string
		// committed are the records a backfill committed before the batch.
		committed []types.RawRecord
		// backfill writes the batch as a backfill does, which appends.
		backfill bool
		// sessionClosed ends the thread's JVM session before the batch.
		sessionClosed bool
		records       []types.RawRecord
		// want are the table's live rows once the batch is committed.
		want []map[string]any
		// wantPartition are the values the data file is partitioned by, and wantFolder the start of the folder they name.
		wantPartition map[string]any
		wantFolder    string
		wantErr       string
	}{
		{
			// Not partitioned by digest: Iceberg's Java library stores a fixed partition value in a form only it can read.
			name:       "stores the value of every column type, partitioned by each of them and the sync day",
			updateType: types.UpdateTypeEquality,
			columns: map[string]string{
				"flag":                   "boolean",
				"small":                  "int",
				"big":                    "long",
				"ratio":                  "float",
				"share":                  "double",
				"price":                  "decimal(38, 10)",
				"seen":                   "timestamptz",
				"label":                  "string",
				"blob":                   "binary",
				"digest":                 "fixed[4]",
				"missing":                "long",
				constants.OlakeTimestamp: "timestamptz",
			},
			partitionInfo: append(by("identity", "flag", "small", "big", "ratio", "share", "price", "seen", "label", "blob", "missing"),
				by("day", constants.OlakeTimestamp)...),
			records: []types.RawRecord{
				change("1", "c", map[string]any{
					"flag":   true,
					"small":  int32(7),
					"big":    int64(42),
					"ratio":  float32(1.5),
					"share":  2.5,
					"price":  decimalValue(t, types.DecimalOf(38, 10), price.FloatString(10)),
					"seen":   time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC),
					"label":  "abc",
					"blob":   []byte{0xff, 0x00, 0x80},
					"digest": []byte{0xff, 0x00, 0x80, 0x41},
				}),
			},
			want: []map[string]any{
				row("1", "c", map[string]any{
					"flag":                   true,
					"small":                  7.0,
					"big":                    42.0,
					"ratio":                  1.5,
					"share":                  2.5,
					"price":                  price.FloatString(10),
					"seen":                   "2024-01-02 03:04:05.123456Z",
					"label":                  "abc",
					"blob":                   "/wCA",
					"digest":                 "/wCAQQ==",
					"missing":                nil,
					constants.OlakeTimestamp: "2024-03-05 07:08:09Z",
				}),
			},
			wantPartition: map[string]any{
				"flag":                 true,
				"small":                int32(7),
				"big":                  int64(42),
				"ratio":                float32(1.5),
				"share":                2.5,
				"price":                price,
				"seen":                 time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC),
				"label":                "abc",
				"blob":                 []byte{0xff, 0x00, 0x80},
				"missing":              nil,
				"_olake_timestamp_day": time.Date(2024, 3, 5, 0, 0, 0, 0, time.UTC),
			},
			wantFolder: "flag=true/small=7/big=42/ratio=1.5/share=2.5/",
		},
		{
			// The expected partition is the one Iceberg's Java library gives this row when the legacy writer stores it.
			name:       "partitions by the bucket, truncated value and time unit that Iceberg's Java library computes",
			updateType: types.UpdateTypeEquality,
			columns: map[string]string{
				"small":  "int",
				"big":    "long",
				"price":  "decimal(9, 2)",
				"label":  "string",
				"blob":   "binary",
				"digest": "fixed[4]",
				"born":   "timestamptz",
				"joined": "timestamptz",
				"seen":   "timestamptz",
			},
			partitionInfo: slices.Concat(
				by("bucket[16]", "small", "big", "price", "label", "blob", "digest", "born"),
				by("truncate[10]", "small", "big", "price"),
				by("truncate[2]", "label", "blob"),
				by("year", "born"),
				by("month", "joined"),
				by("hour", "seen"),
			),
			records: []types.RawRecord{
				change("1", "c", map[string]any{
					"small":  int32(-7),
					"big":    int64(-7),
					"price":  decimalValue(t, types.DecimalOf(9, 2), "-14.25"),
					"label":  "日本語",
					"blob":   []byte{0xff, 0x00, 0x80},
					"digest": []byte{0xff, 0x00, 0x80, 0x41},
					"born":   time.Date(1960, 2, 29, 1, 30, 0, 123456000, time.UTC),
					"joined": time.Date(1969, 11, 30, 23, 59, 59, 999999000, time.UTC),
					"seen":   time.Date(2024, 1, 2, 3, 59, 59, 999999000, time.UTC),
				}),
			},
			want: []map[string]any{
				row("1", "c", map[string]any{
					"small":  -7.0,
					"big":    -7.0,
					"price":  "-14.25",
					"label":  "日本語",
					"blob":   "/wCA",
					"digest": "/wCAQQ==",
					"born":   "1960-02-29 01:30:00.123456Z",
					"joined": "1969-11-30 23:59:59.999999Z",
					"seen":   "2024-01-02 03:59:59.999999Z",
				}),
			},
			wantPartition: map[string]any{
				"small_bucket":  int32(5),
				"big_bucket":    int32(5),
				"price_bucket":  int32(14),
				"label_bucket":  int32(7),
				"blob_bucket":   int32(5),
				"digest_bucket": int32(7),
				"born_bucket":   int32(13),
				"small_trunc":   int32(-10),
				"big_trunc":     int64(-10),
				"price_trunc":   big.NewRat(-143, 10),
				"label_trunc":   "日本",
				"blob_trunc":    []byte{0xff, 0x00},
				"born_year":     int32(-10),
				"joined_month":  int32(-2),
				"seen_hour":     int32(473379),
			},
			wantFolder: "small_bucket=5/big_bucket=5/price_bucket=14/label_bucket=7/blob_bucket=5/digest_bucket=7/born_bucket=13/" +
				"small_trunc=-10/big_trunc=-10/price_trunc=-14.30/label_trunc=%E6%97%A5%E6%9C%AC/blob_trunc=%2FwA%3D/" +
				"born_year=1960/joined_month=1969-11/seen_hour=2024-01-02-03/",
		},
		{
			name:       "an equality upsert leaves only the newest version of each changed row",
			updateType: types.UpdateTypeEquality,
			columns:    payloadColumn,
			committed:  committed(),
			records:    changes(),
			want:       newest,
		},
		{
			name:       "a positional upsert leaves only the newest version of each changed row, indexed where it is stored",
			updateType: types.UpdateTypePosition,
			columns:    payloadColumn,
			committed:  committed(),
			records:    changes(),
			want:       newest,
		},
		{
			name:       "a deletion vector upsert leaves only the newest version of each changed row, indexed where it is stored",
			updateType: types.UpdateTypeDeletionVector,
			columns:    payloadColumn,
			committed:  committed(),
			records:    changes(),
			want:       newest,
		},
		{
			name:          "an upsert of a partitioned table deletes the version another partition holds by its position",
			updateType:    types.UpdateTypePosition,
			columns:       payloadColumn,
			partitionInfo: by("identity", "payload"),
			committed:     committed(),
			records:       changes(),
			want:          newest,
		},
		{
			name:          "deletion vectors of a partitioned table delete the version another partition holds",
			updateType:    types.UpdateTypeDeletionVector,
			columns:       payloadColumn,
			partitionInfo: by("identity", "payload"),
			committed:     committed(),
			records:       changes(),
			want:          newest,
		},
		{
			name:       "a dedup stream stores a new row's first update as an insert and its next one as an update",
			updateType: types.UpdateTypePosition,
			dedupKeys:  []string{"id"},
			records:    []types.RawRecord{change("1", "u", nil), change("2", "u", nil), change("2", "u", nil)},
			want:       []map[string]any{row("1", "c", nil), row("2", "u", nil)},
		},
		{
			name:       "a stream without dedup keys keeps a new row's update an update",
			updateType: types.UpdateTypePosition,
			records:    []types.RawRecord{change("1", "u", nil)},
			want:       []map[string]any{row("1", "u", nil)},
		},
		{
			name:       "a backfill appends every record",
			updateType: types.UpdateTypeEquality,
			backfill:   true,
			records:    []types.RawRecord{change("1", "r", nil), change("1", "r", nil)},
			want:       []map[string]any{row("1", "r", nil), row("1", "r", nil)},
		},
		{
			name:         "a backfill indexes its rows without looking them up",
			updateType:   types.UpdateTypePosition,
			backfill:     true,
			failingIndex: "Lookup",
			records:      []types.RawRecord{change("1", "r", nil), change("2", "r", nil)},
			want:         []map[string]any{row("1", "r", nil), row("2", "r", nil)},
		},
		{
			name:          "a partition column the table lacks fails",
			updateType:    types.UpdateTypeEquality,
			partitionInfo: by("identity", "region"),
			unpartitioned: true,
			records:       []types.RawRecord{change("1", "c", nil)},
			wantErr:       "not in schema",
		},
		{
			name:          "a partition value its transform cannot read fails",
			updateType:    types.UpdateTypeEquality,
			columns:       map[string]string{"small": "int"},
			partitionInfo: by("identity", "small"),
			records:       []types.RawRecord{change("1", "c", map[string]any{"small": "seven"})},
			wantErr:       "failed to get transformed value",
		},
		{
			name:       "a value its column's type cannot hold fails",
			updateType: types.UpdateTypeEquality,
			columns:    map[string]string{"small": "int"},
			records:    []types.RawRecord{change("1", "c", map[string]any{"small": "seven"})},
			wantErr:    "failed to create arrow record",
		},
		{
			name:          "a JVM that hands out no file path fails",
			updateType:    types.UpdateTypeEquality,
			sessionClosed: true,
			records:       []types.RawRecord{change("1", "c", nil)},
			wantErr:       "failed to allocate file path",
		},
		{
			name:         "a stream index that cannot look a row up fails",
			updateType:   types.UpdateTypePosition,
			failingIndex: "Lookup",
			records:      []types.RawRecord{change("1", "u", nil)},
			wantErr:      "failed to look up row",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The cases share one writer JVM, each in a namespace of its own.
			t.Parallel()
			table := destinationtest.NewIcebergTable(t, tc.columns)
			stream := usersStream(tc.updateType, tc.dedupKeys)
			index := &destinationtest.MemoryIndex{}
			var tableIndex types.StreamIndex
			if tc.updateType.NeedsTableIndex(types.Iceberg) {
				tableIndex = index
			}
			partitionInfo := tc.partitionInfo
			if tc.unpartitioned {
				partitionInfo = nil
			}
			backfill := openWriter(t, table, stream, partitionInfo, &destination.Options{ThreadID: table.Namespace + "_backfill", Backfill: true, TableIndex: tableIndex})
			require.NoError(t, backfill.Write(t.Context(), tc.committed))
			require.NoError(t, backfill.Close(t.Context(), nil))
			w := openWriter(t, table, stream, partitionInfo, &destination.Options{ThreadID: table.Namespace, Backfill: tc.backfill, TableIndex: tableIndex})
			w.partitionInfo = tc.partitionInfo
			index.Failing = tc.failingIndex
			if tc.sessionClosed {
				table.CloseSession(t, table.Namespace)
			}

			err := w.Write(t.Context(), tc.records)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Close(t.Context(), nil))
			files := table.Files(t)
			require.ElementsMatch(t, tc.want, files.Live)
			if tc.updateType == types.UpdateTypePosition && tc.partitionInfo == nil {
				require.True(t, slices.IsSortedFunc(files.DeletedRows, func(a, b types.RowLocation) int {
					return cmp.Or(cmp.Compare(a.FilePath, b.FilePath), cmp.Compare(a.Position, b.Position))
				}), "a positional delete file is sorted by file and position: %v", files.DeletedRows)
			}
			if tableIndex != nil {
				require.Equal(t, files.Locations, index.Rows)
			}
			for path, partition := range files.Partitions {
				if tc.wantPartition != nil {
					require.Equal(t, tc.wantPartition, partition)
					require.Contains(t, path, "/users/data/"+tc.wantFolder)
				}
			}
		})
	}
}

func TestArrowWriterClose(t *testing.T) {
	testCases := []struct {
		name       string
		updateType types.UpdateType
		// session is the update type the JVM session has when it is not the writer's.
		session types.UpdateType
		// record is what the writer holds when it closes.
		record types.RawRecord
		// other are the changes another writer commits meanwhile.
		other []types.RawRecord
		// sessionClosed ends the thread's JVM session before the close.
		sessionClosed bool
		// failingIndex names the stream index method that fails.
		failingIndex string
		// state is the sync's state the close commits with the files.
		state any
		// want are the table's live rows, and wantState the sync's state it holds, once the writer is closed.
		want      []map[string]any
		wantState string
		// wantIndexed is whether the close moves the stream index to the record; otherwise it stays as it was.
		wantIndexed bool
		wantErr     string
	}{
		{
			name:        "commits the batch and moves the stream index to its rows",
			updateType:  types.UpdateTypePosition,
			record:      change("1", "u", nil),
			want:        []map[string]any{row("1", "u", nil)},
			wantIndexed: true,
		},
		{
			name:       "commits the sync's state with the files",
			updateType: types.UpdateTypeEquality,
			record:     change("1", "u", nil),
			state:      map[string]any{"lsn": "0/16"},
			want:       []map[string]any{row("1", "u", nil)},
			wantState:  `"lsn":"0/16"`,
		},
		{
			name:       "a commit on top of another writer's leaves the stream index for the next sync to catch up",
			updateType: types.UpdateTypePosition,
			record:     change("1", "u", nil),
			other:      []types.RawRecord{change("2", "c", nil)},
			want:       []map[string]any{row("1", "u", nil), row("2", "c", nil)},
		},
		{
			name:       "a row another writer changed since the stream index's snapshot fails the commit",
			updateType: types.UpdateTypePosition,
			record:     change("1", "u", nil),
			other:      []types.RawRecord{change("1", "d", nil)},
			wantErr:    "failed to commit arrow files",
		},
		{
			name:          "an equality delete file the JVM refuses fails",
			updateType:    types.UpdateTypeEquality,
			record:        change("1", "u", nil),
			sessionClosed: true,
			wantErr:       "failed to upload equalityDelete file",
		},
		{
			name:          "a positional delete file the JVM refuses fails",
			updateType:    types.UpdateTypePosition,
			record:        change("1", "u", nil),
			sessionClosed: true,
			wantErr:       "failed to upload positionalDelete file",
		},
		{
			name:          "a data file the JVM refuses fails",
			updateType:    types.UpdateTypeEquality,
			record:        change("2", "c", nil),
			sessionClosed: true,
			wantErr:       "failed to upload data file",
		},
		{
			name:       "deletion vectors the JVM refuses fail",
			updateType: types.UpdateTypeDeletionVector,
			session:    types.UpdateTypePosition,
			record:     change("1", "u", nil),
			wantErr:    "failed to send deletion vector rows",
		},
		{
			name:         "a stream index that cannot report its checkpoint fails",
			updateType:   types.UpdateTypePosition,
			record:       change("1", "u", nil),
			failingIndex: "LastCommittedSnapshot",
			wantErr:      "failed to get last committed snapshot ID",
		},
		{
			name:         "a stream index that cannot take the thread's rows fails",
			updateType:   types.UpdateTypePosition,
			record:       change("1", "u", nil),
			failingIndex: "Commit",
			wantErr:      "failed to apply stream index",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			table := destinationtest.NewIcebergTable(t, nil)
			stream := usersStream(cmp.Or(tc.session, tc.updateType), nil)
			index := &destinationtest.MemoryIndex{}
			// write opens a writer, has it write records and leaves them uncommitted.
			write := func(thread string, backfill bool, index *destinationtest.MemoryIndex, records ...types.RawRecord) *ArrowWriter {
				var tableIndex types.StreamIndex
				if tc.updateType.NeedsTableIndex(types.Iceberg) {
					tableIndex = index
				}
				w := openWriter(t, table, stream, nil, &destination.Options{ThreadID: table.Namespace + thread, Backfill: backfill, TableIndex: tableIndex})
				w.deleteMode = tc.updateType
				require.NoError(t, w.Write(t.Context(), records))
				return w
			}
			require.NoError(t, write("_backfill", true, index, change("1", "r", nil)).Close(t.Context(), nil))
			before := maps.Clone(index.Rows)
			w := write("_cdc", false, index, tc.record)
			if tc.other != nil {
				otherIndex := &destinationtest.MemoryIndex{Rows: maps.Clone(index.Rows), SnapshotID: index.SnapshotID}
				require.NoError(t, write("_other", false, otherIndex, tc.other...).Close(t.Context(), nil))
			}
			if tc.sessionClosed {
				table.CloseSession(t, table.Namespace+"_cdc")
			}
			index.Failing = tc.failingIndex

			err := w.Close(t.Context(), tc.state)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Equal(t, before, index.Rows)
				return
			}
			require.NoError(t, err)
			files := table.Files(t)
			require.ElementsMatch(t, tc.want, files.Live)
			if tc.wantIndexed {
				require.Equal(t, files.Locations, index.Rows)
			} else {
				require.Equal(t, before, index.Rows)
			}
			next := table.OpenSession(t, &proto.IcebergPayload_Metadata{ThreadId: table.Namespace + "_next", DeleteMode: deleteModes[tc.updateType]})
			require.Contains(t, next.GetOlake_2PcState(), tc.wantState)
		})
	}
}

func TestArrowWriterEvolveSchema(t *testing.T) {
	testCases := []struct {
		name string
		// columns and evolved are the table's columns before and after the evolution, besides the olake ones.
		columns map[string]string
		evolved map[string]string
		// before and after are the records written on either side of the evolution.
		before []types.RawRecord
		after  []types.RawRecord
		// sessionClosed ends the thread's JVM session before the evolution.
		sessionClosed bool
		want          []map[string]any
		wantErr       string
	}{
		{
			name:    "a new column is filled from the next batch on",
			evolved: map[string]string{"email": "string"},
			before:  []types.RawRecord{change("1", "c", nil)},
			after:   []types.RawRecord{change("2", "c", map[string]any{"email": "b@example.com"})},
			want:    []map[string]any{row("1", "c", nil), row("2", "c", map[string]any{"email": "b@example.com"})},
		},
		{
			name:    "a widened column takes a value only its new type holds",
			columns: map[string]string{"visits": "int"},
			evolved: map[string]string{"visits": "long"},
			before:  []types.RawRecord{change("1", "c", map[string]any{"visits": int32(7)})},
			after:   []types.RawRecord{change("2", "c", map[string]any{"visits": int64(1) << 40})},
			want:    []map[string]any{row("1", "c", map[string]any{"visits": 7.0}), row("2", "c", map[string]any{"visits": float64(1 << 40)})},
		},
		{
			name:          "a JVM that refuses the open files fails",
			before:        []types.RawRecord{change("1", "c", nil)},
			sessionClosed: true,
			wantErr:       "failed to flush writers during schema evolution",
		},
		{
			name:          "a JVM that refuses the evolved file schemas fails",
			sessionClosed: true,
			wantErr:       "failed to reinitialize with evolved schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			table := destinationtest.NewIcebergTable(t, tc.columns)
			w := openWriter(t, table, usersStream(types.UpdateTypeEquality, nil), nil, &destination.Options{ThreadID: table.Namespace})
			require.NoError(t, w.Write(t.Context(), tc.before))
			evolved := destinationtest.IcebergSchema(tc.evolved)
			table.EvolveSchema(t, table.Namespace, evolved)
			if tc.sessionClosed {
				table.CloseSession(t, table.Namespace)
			}

			err := w.EvolveSchema(t.Context(), evolved)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Write(t.Context(), tc.after))
			require.NoError(t, w.Close(t.Context(), nil))
			require.ElementsMatch(t, tc.want, table.Files(t).Live)
		})
	}
}
