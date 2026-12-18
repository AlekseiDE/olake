package legacywriter

import (
	"fmt"
	"maps"
	"testing"
	"time"
	"unsafe"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func decimalValue(t *testing.T, dataType types.DataType, text string) typeutils.Decimal {
	t.Helper()
	value, err := typeutils.ReformatDecimal(dataType, text)
	require.NoError(t, err)
	return value
}

func TestToProtoFieldValue(t *testing.T) {
	sample := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	raw := []byte{0xff, 0x00, 0x80, 0x41}

	testCases := []struct {
		name    string
		iceType string
		value   any
		want    any
		wantErr bool
		// reusesValue checks that the string reaches the proto without a copy
		reusesValue bool
	}{
		{
			name:    "boolean",
			iceType: "boolean",
			value:   true,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BoolValue{BoolValue: true},
		},
		{
			name:    "int",
			iceType: "int",
			value:   int32(7),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_IntValue{IntValue: 7},
		},
		{
			name:    "long",
			iceType: "long",
			value:   int64(42),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: 42},
		},
		{
			name:    "float",
			iceType: "float",
			value:   float32(1.5),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_FloatValue{FloatValue: 1.5},
		},
		{
			name:    "double",
			iceType: "double",
			value:   2.5,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_DoubleValue{DoubleValue: 2.5},
		},
		{
			name:    "timestamptz travels as epoch micros",
			iceType: "timestamptz",
			value:   sample,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: sample.UnixMicro()},
		},
		{
			name:    "decimal travels as its exact text",
			iceType: "decimal(38, 10)",
			value:   decimalValue(t, types.DecimalOf(38, 10), "-1234567890123456789012345678.0123456789"),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: "-1234567890123456789012345678.0123456789"},
		},
		{
			name:    "decimal into a double column",
			iceType: "double",
			value:   decimalValue(t, types.DecimalOf(10, 2), "2.50"),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_DoubleValue{DoubleValue: 2.5},
		},
		{
			name:    "bytes into a binary column",
			iceType: "binary",
			value:   raw,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: raw},
		},
		{
			name:    "text into a binary column travels as its bytes",
			iceType: "binary",
			value:   "abc",
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: []byte("abc")},
		},
		{
			name:    "bytes of the exact width",
			iceType: "fixed[4]",
			value:   raw,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: raw},
		},
		{
			name:    "a value narrower than the column is rejected",
			iceType: "fixed[6]",
			value:   raw,
			wantErr: true,
		},
		{
			name:    "a value wider than the column is rejected",
			iceType: "fixed[2]",
			value:   raw,
			wantErr: true,
		},
		{
			name:    "a number into a binary column travels as its text",
			iceType: "binary",
			value:   42,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: []byte("42")},
		},
		{
			name:    "utf-8 bytes into a string column become text",
			iceType: "string",
			value:   []byte("abc"),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: fmt.Sprintf("%v", []byte("abc"))},
		},
		{
			name:    "a number into a string column becomes text",
			iceType: "string",
			value:   42,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: "42"},
		},
		{
			name:    "a date written as text is its days from 1970",
			iceType: "date",
			value:   "2024-01-02",
			want:    &proto.IcebergPayload_IceRecord_FieldValue_IntValue{IntValue: 19724},
		},
		{
			name:    "a date is its days from 1970",
			iceType: "date",
			value:   typeutils.NewDate(sample),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_IntValue{IntValue: 19724},
		},
		{
			name:    "a date before 1970 counts back",
			iceType: "date",
			value:   typeutils.NewDate(time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC)),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_IntValue{IntValue: -1},
		},
		{
			name:    "a timestamp without zone is its wall clock as micros",
			iceType: "timestamp",
			value:   typeutils.NewDateTime(time.Date(2024, 1, 2, 3, 4, 5, 0, time.FixedZone("IST", 19800))),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: sample.UnixMicro()},
		},
		{
			name:    "a wall clock into a timestamptz column is read as UTC",
			iceType: "timestamptz",
			value:   typeutils.NewDateTime(sample),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: sample.UnixMicro()},
		},
		{
			name:    "a date into a timestamptz column is its midnight UTC",
			iceType: "timestamptz",
			value:   typeutils.NewDate(sample),
			want:    &proto.IcebergPayload_IceRecord_FieldValue_LongValue{LongValue: time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC).UnixMicro()},
		},
		{
			name:    "a value that is not a date is rejected",
			iceType: "date",
			value:   true,
			wantErr: true,
		},
		{
			name:        "unicode text with a NUL byte is reused as is",
			iceType:     "string",
			value:       "héllo 世界\x00🙂",
			want:        &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: "héllo 世界\x00🙂"},
			reusesValue: true,
		},
		{
			name:    "text into a fixed column travels as its bytes",
			iceType: "fixed[3]",
			value:   "abc",
			want:    &proto.IcebergPayload_IceRecord_FieldValue_BytesValue{BytesValue: []byte("abc")},
		},
		{
			name:    "bytes that are not utf-8",
			iceType: "string",
			value:   raw,
			want:    &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: fmt.Sprintf("%v", raw)},
		},
		{
			name:    "a value that is not a boolean is rejected",
			iceType: "boolean",
			value:   map[string]any{"a": 1},
			wantErr: true,
		},
		{
			name:    "a value that is not an int is rejected",
			iceType: "int",
			value:   "abc",
			wantErr: true,
		},
		{
			name:    "a value that is not a long is rejected",
			iceType: "long",
			value:   "abc",
			wantErr: true,
		},
		{
			name:    "a value that is not a float is rejected",
			iceType: "float",
			value:   "abc",
			wantErr: true,
		},
		{
			name:    "a value that is not a double is rejected",
			iceType: "double",
			value:   "abc",
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fv, err := toProtoFieldValue(tc.iceType, tc.value)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, fv.GetValue())
			if tc.reusesValue {
				assert.Same(t, unsafe.StringData(tc.value.(string)), unsafe.StringData(fv.GetStringValue()))
			}
		})
	}
}

func TestRawDataColumnBuffer(t *testing.T) {
	record := types.RawRecord{
		Data:         map[string]any{"blob": []byte{0xff, 0x00}},
		OlakeColumns: map[string]any{constants.OlakeID: "abc"},
	}
	protoSchema := []*proto.IcebergPayload_SchemaField{
		{Key: constants.OlakeID, IceType: "string"},
		{Key: constants.StringifiedData, IceType: "string"},
		{Key: "absent", IceType: "string"},
	}

	values, err := RawDataColumnBuffer(record, protoSchema)
	require.NoError(t, err)
	require.Len(t, values, 3)

	assert.Equal(t, &proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: "abc"}, values[0].GetValue())
	assert.Equal(t,
		&proto.IcebergPayload_IceRecord_FieldValue_StringValue{StringValue: `{"blob":"/wA="}`},
		values[1].GetValue(),
		"the denormalized column is json, so raw bytes travel base64 encoded and stay valid utf-8")
	assert.Nil(t, values[2], "a schema field the record does not carry is sent unset")
}

// row and change make the rows and records of a users table.
var row, change = destinationtest.IcebergRow, destinationtest.IcebergChange

// openWriter opens a writer and its JVM session for the thread of options. As in a sync, a backfill thread appends, and
// any other upserts: by position when it has a stream index, else by equality.
func openWriter(t *testing.T, table *destinationtest.IcebergTable, dedupKeys []string, options *destination.Options) *LegacyWriter {
	t.Helper()
	deleteMode := proto.IcebergPayload_DELETE_MODE_EQUALITY
	if options.TableIndex != nil {
		deleteMode = proto.IcebergPayload_DELETE_MODE_POSITION
	}
	table.OpenSession(t, &proto.IcebergPayload_Metadata{ThreadId: options.ThreadID, Upsert: !options.Backfill, DeleteMode: deleteMode})
	stream := &types.ConfiguredStream{
		Stream:         types.NewStream("users", "public", nil),
		StreamMetadata: types.StreamMetadata{DedupKeys: dedupKeys},
	}
	return New(options, table.Schema, stream, table, !options.Backfill, types.NewStreamIndexThread(options.TableIndex))
}

// commit writes records and commits them, as the thread of options does.
func commit(t *testing.T, table *destinationtest.IcebergTable, options *destination.Options, records []types.RawRecord) {
	t.Helper()
	w := openWriter(t, table, nil, options)
	require.NoError(t, w.Write(t.Context(), records))
	require.NoError(t, w.Close(t.Context(), nil))
}

func TestLegacyWriterWrite(t *testing.T) {
	testCases := []struct {
		name string
		// columns are the table's columns besides the olake ones.
		columns   map[string]string
		dedupKeys []string
		// index is the stream index of a positional upsert; nil upserts by equality.
		index *destinationtest.MemoryIndex
		// committed are the records a backfill committed before the batch.
		committed []types.RawRecord
		records   []types.RawRecord
		// want are the table's live rows once the batch is committed.
		want    []map[string]any
		wantErr string
	}{
		{
			name: "stores the value of every column type",
			columns: map[string]string{
				"flag":    "boolean",
				"small":   "int",
				"big":     "long",
				"ratio":   "float",
				"share":   "double",
				"price":   "decimal(38, 10)",
				"seen":    "timestamptz",
				"label":   "string",
				"blob":    "binary",
				"digest":  "fixed[4]",
				"missing": "string",
			},
			records: []types.RawRecord{
				change("1", "c", map[string]any{
					"flag":   true,
					"small":  int32(7),
					"big":    int64(42),
					"ratio":  float32(1.5),
					"share":  2.5,
					"price":  decimalValue(t, types.DecimalOf(38, 10), "-1234567890123456789012345678.0123456789"),
					"seen":   time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC),
					"label":  "abc",
					"blob":   []byte{0xff, 0x00, 0x80},
					"digest": []byte{0xff, 0x00, 0x80, 0x41},
				}),
			},
			want: []map[string]any{
				row("1", "c", map[string]any{
					"flag":    true,
					"small":   7.0,
					"big":     42.0,
					"ratio":   1.5,
					"share":   2.5,
					"price":   "-1234567890123456789012345678.0123456789",
					"seen":    "2024-01-02 03:04:05.123456Z",
					"label":   "abc",
					"blob":    "/wCA",
					"digest":  "/wCAQQ==",
					"missing": nil,
				}),
			},
		},
		{
			name:      "an equality upsert leaves only the newest version of each changed row",
			committed: []types.RawRecord{change("1", "r", nil), change("2", "r", nil), change("3", "r", nil)},
			records:   []types.RawRecord{change("1", "u", nil), change("2", "d", nil), change("3", "i", nil), change("4", "c", nil)},
			want:      []map[string]any{row("1", "u", nil), row("2", "d", nil), row("3", "c", nil), row("4", "c", nil)},
		},
		{
			name:      "a positional upsert leaves only the newest version of each changed row, indexed where it is stored",
			index:     &destinationtest.MemoryIndex{},
			committed: []types.RawRecord{change("1", "r", nil), change("2", "r", nil), change("3", "r", nil)},
			records:   []types.RawRecord{change("1", "u", nil), change("2", "d", nil), change("3", "i", nil), change("4", "c", nil)},
			want:      []map[string]any{row("1", "u", nil), row("2", "d", nil), row("3", "c", nil), row("4", "c", nil)},
		},
		{
			name:      "a dedup stream stores a new row's first update as an insert and its next one as an update",
			dedupKeys: []string{"id"},
			index:     &destinationtest.MemoryIndex{},
			records:   []types.RawRecord{change("1", "u", nil), change("2", "u", nil), change("2", "u", nil)},
			want:      []map[string]any{row("1", "c", nil), row("2", "u", nil)},
		},
		{
			name:    "a record without data is skipped and the rows after it are still indexed where they are stored",
			index:   &destinationtest.MemoryIndex{},
			records: []types.RawRecord{{OlakeColumns: row("1", "c", nil)}, change("2", "c", nil)},
			want:    []map[string]any{row("2", "c", nil)},
		},
		{
			name:    "a stream index that cannot look a row up fails",
			index:   &destinationtest.MemoryIndex{Failing: "Lookup"},
			records: []types.RawRecord{change("1", "u", nil)},
			wantErr: "failed to look up row[1] in index",
		},
		{
			name:    "a value its column's type cannot hold fails",
			columns: map[string]string{"small": "int"},
			records: []types.RawRecord{change("1", "c", map[string]any{"small": "seven"})},
			wantErr: "field[small]",
		},
		{
			name:    "a batch the JVM rejects fails",
			records: []types.RawRecord{change("1", "unknown", nil)},
			wantErr: "failed to send batch",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The cases share one writer JVM, each in a namespace of its own.
			t.Parallel()
			table := destinationtest.NewIcebergTable(t, tc.columns)
			var index types.StreamIndex
			if tc.index != nil {
				index = tc.index
			}
			commit(t, table, &destination.Options{ThreadID: table.Namespace + "_backfill", Backfill: true, TableIndex: index}, tc.committed)
			w := openWriter(t, table, tc.dedupKeys, &destination.Options{ThreadID: table.Namespace + "_cdc", TableIndex: index})

			err := w.Write(t.Context(), tc.records)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Close(t.Context(), nil))
			files := table.Files(t)
			require.ElementsMatch(t, tc.want, files.Live)
			if tc.index != nil {
				require.Equal(t, files.Locations, tc.index.Rows)
			}
		})
	}
}

func TestLegacyWriterEvolveSchema(t *testing.T) {
	testCases := []struct {
		name string
		// columns and evolved are the table's columns before and after the evolution, besides the olake ones.
		columns map[string]string
		evolved map[string]string
		// before and after are the records written on either side of the evolution.
		before types.RawRecord
		after  types.RawRecord
		want   []map[string]any
	}{
		{
			name:    "a new column is filled from the next batch on",
			evolved: map[string]string{"email": "string"},
			before:  change("1", "c", nil),
			after:   change("2", "c", map[string]any{"email": "b@example.com"}),
			want:    []map[string]any{row("1", "c", nil), row("2", "c", map[string]any{"email": "b@example.com"})},
		},
		{
			name:    "a widened column takes a value only its new type holds",
			columns: map[string]string{"visits": "int"},
			evolved: map[string]string{"visits": "long"},
			before:  change("1", "c", map[string]any{"visits": int32(7)}),
			after:   change("2", "c", map[string]any{"visits": int64(1) << 40}),
			want:    []map[string]any{row("1", "c", map[string]any{"visits": 7.0}), row("2", "c", map[string]any{"visits": float64(1 << 40)})},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			table := destinationtest.NewIcebergTable(t, tc.columns)
			thread := table.Namespace + "_cdc"
			w := openWriter(t, table, nil, &destination.Options{ThreadID: thread})
			require.NoError(t, w.Write(t.Context(), []types.RawRecord{tc.before}))
			evolved := destinationtest.IcebergSchema(tc.evolved)
			table.EvolveSchema(t, thread, evolved)

			require.NoError(t, w.EvolveSchema(t.Context(), evolved))
			require.NoError(t, w.Write(t.Context(), []types.RawRecord{tc.after}))
			require.NoError(t, w.Close(t.Context(), nil))
			require.ElementsMatch(t, tc.want, table.Files(t).Live)
		})
	}
}

func TestLegacyWriterClose(t *testing.T) {
	testCases := []struct {
		name string
		// other are the changes another writer commits while this one holds its update of row 1.
		other []types.RawRecord
		// state is the sync's state the close commits with the batch, and wantState what the table then holds of it.
		state     any
		want      []map[string]any
		wantState string
		// wantIndexed is whether the close moves the stream index to the updated row; otherwise it stays as it was.
		wantIndexed bool
		wantErr     string
	}{
		{
			name:        "commits the batch and moves the stream index to its rows",
			want:        []map[string]any{row("1", "u", nil)},
			wantIndexed: true,
		},
		{
			name:        "commits the sync's state with the batch",
			state:       map[string]any{"lsn": "0/16"},
			want:        []map[string]any{row("1", "u", nil)},
			wantState:   `"lsn":"0/16"`,
			wantIndexed: true,
		},
		{
			name:  "a commit on top of another writer's leaves the stream index for the next sync to catch up",
			other: []types.RawRecord{change("2", "c", nil)},
			want:  []map[string]any{row("1", "u", nil), row("2", "c", nil)},
		},
		{
			name:    "a row another writer changed since the stream index's snapshot fails the commit",
			other:   []types.RawRecord{change("1", "d", nil)},
			wantErr: "failed to send commit message",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			table := destinationtest.NewIcebergTable(t, nil)
			index := &destinationtest.MemoryIndex{}
			commit(t, table, &destination.Options{ThreadID: table.Namespace + "_backfill", Backfill: true, TableIndex: index}, []types.RawRecord{change("1", "r", nil)})
			before := maps.Clone(index.Rows)
			w := openWriter(t, table, nil, &destination.Options{ThreadID: table.Namespace + "_cdc", TableIndex: index})
			require.NoError(t, w.Write(t.Context(), []types.RawRecord{change("1", "u", nil)}))
			if tc.other != nil {
				otherIndex := &destinationtest.MemoryIndex{Rows: maps.Clone(index.Rows), SnapshotID: index.SnapshotID}
				commit(t, table, &destination.Options{ThreadID: table.Namespace + "_other", TableIndex: otherIndex}, tc.other)
			}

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
			next := table.OpenSession(t, &proto.IcebergPayload_Metadata{ThreadId: table.Namespace + "_next", DeleteMode: proto.IcebergPayload_DELETE_MODE_POSITION})
			require.Contains(t, next.GetOlake_2PcState(), tc.wantState)
		})
	}
}
