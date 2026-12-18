package iceberg

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/goccy/go-json"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/internal"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestIsValidTypeForColumn(t *testing.T) {
	testCases := []struct {
		name       string
		columnType string
		valueType  string
		valid      bool
	}{
		{
			name:       "timestamptz column of an older sync takes a date",
			columnType: "timestamptz",
			valueType:  "date",
			valid:      true,
		},
		{
			name:       "timestamptz column of an older sync takes a timestamp without zone",
			columnType: "timestamptz",
			valueType:  "timestamp",
			valid:      true,
		},
		{
			name:       "date column takes a date",
			columnType: "date",
			valueType:  "date",
			valid:      true,
		},
		{
			name:       "date column rejects a timestamp, which iceberg v2 cannot promote it to",
			columnType: "date",
			valueType:  "timestamp",
			valid:      false,
		},
		{
			name:       "timestamp column rejects a timestamptz",
			columnType: "timestamp",
			valueType:  "timestamptz",
			valid:      false,
		},
		{
			name:       "date column rejects a timestamptz, whose time of day it would drop",
			columnType: "date",
			valueType:  "timestamptz",
			valid:      false,
		},
		{
			name:       "timestamp column takes a date",
			columnType: "timestamp",
			valueType:  "date",
			valid:      true,
		},
		{
			name:       "string column takes a date",
			columnType: "string",
			valueType:  "date",
			valid:      true,
		},
		{
			name:       "binary column accepts bytes",
			columnType: "binary",
			valueType:  "binary",
			valid:      true,
		},
		{
			name:       "fixed column accepts fixed bytes of the same width",
			columnType: "fixed[16]",
			valueType:  "fixed[16]",
			valid:      true,
		},
		{
			name:       "fixed column accepts width-less bytes, since a value cannot reveal a width",
			columnType: "fixed[16]",
			valueType:  "binary",
			valid:      true,
		},
		{
			name:       "binary column accepts fixed bytes of any width",
			columnType: "binary",
			valueType:  "fixed[16]",
			valid:      true,
		},
		{
			name:       "fixed column rejects a different width",
			columnType: "fixed[16]",
			valueType:  "fixed[32]",
			valid:      false,
		},
		{
			name:       "string column rejects bytes",
			columnType: "string",
			valueType:  "binary",
			valid:      false,
		},
		{
			name:       "binary column accepts text as its bytes",
			columnType: "binary",
			valueType:  "string",
			valid:      true,
		},
		{
			name:       "fixed column rejects text",
			columnType: "fixed[16]",
			valueType:  "string",
			valid:      false,
		},
		{
			name:       "iceberg promotes int to long",
			columnType: "int",
			valueType:  "long",
			valid:      true,
		},
		{
			name:       "an int fits a long column as it is",
			columnType: "long",
			valueType:  "int",
			valid:      true,
		},
		{
			name:       "float column accepts double",
			columnType: "float",
			valueType:  "double",
			valid:      true,
		},
		{
			name:       "double column accepts float",
			columnType: "double",
			valueType:  "float",
			valid:      true,
		},
		{
			name:       "anything fits a string column",
			columnType: "string",
			valueType:  "int",
			valid:      true,
		},
		{
			name:       "int column rejects string",
			columnType: "int",
			valueType:  "string",
			valid:      false,
		},
		{
			name:       "boolean column rejects int",
			columnType: "boolean",
			valueType:  "int",
			valid:      false,
		},
		{
			name:       "timestamptz column accepts timestamptz",
			columnType: "timestamptz",
			valueType:  "timestamptz",
			valid:      true,
		},
		{
			name:       "timestamptz column rejects string",
			columnType: "timestamptz",
			valueType:  "string",
			valid:      false,
		},
		{
			name:       "a column type olake does not map keeps its own value type and rejects string",
			columnType: "date",
			valueType:  "string",
			valid:      false,
		},
		{
			name:       "decimal column accepts a narrower decimal of its scale",
			columnType: "decimal(12, 2)",
			valueType:  "decimal(10, 2)",
			valid:      true,
		},
		{
			name:       "iceberg widens a decimal's precision",
			columnType: "decimal(10, 2)",
			valueType:  "decimal(12, 2)",
			valid:      true,
		},
		{
			name:       "decimal column holds a smaller scale exactly",
			columnType: "decimal(11, 3)",
			valueType:  "decimal(10, 2)",
			valid:      true,
		},
		{
			name:       "decimal column rejects a larger scale",
			columnType: "decimal(10, 2)",
			valueType:  "decimal(10, 3)",
			valid:      false,
		},
		{
			name:       "decimal column rejects double",
			columnType: "decimal(10, 2)",
			valueType:  "double",
			valid:      false,
		},
		{
			name:       "double column accepts decimal",
			columnType: "double",
			valueType:  "decimal(10, 2)",
			valid:      true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.valid, isValidTypeForColumn(tc.columnType, tc.valueType))
		})
	}
}

func TestIsPromotionRequired(t *testing.T) {
	testCases := []struct {
		name     string
		oldType  string
		newType  string
		required bool
	}{
		{
			name:     "int widens to long",
			oldType:  "int",
			newType:  "long",
			required: true,
		},
		{
			name:     "a decimal widens its precision",
			oldType:  "decimal(10, 2)",
			newType:  "decimal(12, 2)",
			required: true,
		},
		{
			name:     "a narrower decimal needs nothing",
			oldType:  "decimal(12, 2)",
			newType:  "decimal(10, 2)",
			required: false,
		},
		{
			name:     "a decimal never changes its scale",
			oldType:  "decimal(10, 2)",
			newType:  "decimal(12, 3)",
			required: false,
		},
		{
			name:     "a double never becomes a decimal",
			oldType:  "double",
			newType:  "decimal(10, 2)",
			required: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.required, isPromotionRequired(tc.oldType, tc.newType))
		})
	}
}

// TestParseSchema reads the schema the java writer prints.
func TestParseSchema(t *testing.T) {
	testCases := []struct {
		name   string
		schema string
		want   map[string]string
	}{
		{
			name:   "an identifier field ends in (id)",
			schema: "table {\n  1: _olake_id: required string (id)\n}",
			want:   map[string]string{"_olake_id": "string"},
		},
		{
			name:   "a decimal type holds a space",
			schema: "table {\n  2: price: optional decimal(10, 2)\n}",
			want:   map[string]string{"price": "decimal(10, 2)"},
		},
		{
			name:   "a documented field ends in its doc",
			schema: "table {\n  3: qty: optional long (units sold)\n}",
			want:   map[string]string{"qty": "long"},
		},
		{
			name:   "a fixed type",
			schema: "table {\n  4: digest: optional fixed[16]\n}",
			want:   map[string]string{"digest": "fixed[16]"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			schema, err := parseSchema(tc.schema)
			assert.NoError(t, err)
			assert.Equal(t, tc.want, schema)
		})
	}
}

// olakeColumns are the columns OLake adds to every table, with the types the writer reports back.
var olakeColumns = map[string]string{
	constants.OlakeID:        "string",
	constants.OpType:         "string",
	constants.OlakeTimestamp: "timestamptz",
	constants.CdcTimestamp:   "timestamptz",
}

// writers are the two ways to write a table, by the value of arrow_writes that picks each.
var writers = map[string]bool{"legacy": false, "arrow": true}

// createdBy is the library that a Parquet file names as its writer, by the value of arrow_writes.
var createdBy = map[bool]string{false: "parquet-mr", true: "parquet-go"}

// newIceberg returns the destination on the shared JVM, with the Arrow writer or the legacy one.
func newIceberg(t *testing.T, arrow bool) *Iceberg {
	return &Iceberg{config: &Config{UseArrowWrites: arrow}, server: sharedJVM(t)}
}

// commitUsers commits changes to the stream's table, as the thread of options does.
func commitUsers(t *testing.T, arrow bool, stream *types.ConfiguredStream, options *destination.Options, changes ...types.RawRecord) {
	t.Helper()
	i := newIceberg(t, arrow)
	_, _, err := i.Setup(t.Context(), stream, nil, options)
	require.NoError(t, err)
	_, records, _, err := i.FlattenAndCleanData(t.Context(), testCopyRecords(changes))
	require.NoError(t, err)
	require.NoError(t, i.Write(t.Context(), records))
	require.NoError(t, i.Close(t.Context(), nil))
}

func TestIcebergSetup(t *testing.T) {
	normalized := map[string]string{"id": "long", "name": "string"}
	testCases := []struct {
		name           string
		normalization  bool
		partitionRegex string
		// updateType is the stream's update_type, and previousType the one its earlier syncs had when that differs.
		updateType   string
		previousType string
		canceled     bool
		// committed are the rows a backfill committed to the table before Setup, and changes what a sync without the
		// stream index committed after it.
		committed []types.RawRecord
		changes   []types.RawRecord
		// index is the stream index the thread syncs, nil without one; indexed has it hold the backfill already.
		index   *destinationtest.MemoryIndex
		indexed bool
		// want is the table's schema besides the olake columns, as the writer reports it back.
		want map[string]string
		// wantRebuilt is whether Setup emptied the stream index first, and wantDeleted the rows it deletes by position.
		wantRebuilt bool
		wantDeleted int
		wantErr     string
	}{
		{
			name:          "leaves a stream index that is at the table's snapshot as it is",
			normalization: true,
			updateType:    "pos",
			index:         &destinationtest.MemoryIndex{Rows: map[string]types.RowLocation{}},
			want:          normalized,
		},
		{
			name:          "rebuilds a stream index that has not indexed the table's rows",
			normalization: true,
			updateType:    "pos",
			committed:     []types.RawRecord{userChange(1, "r"), userChange(2, "r")},
			index:         &destinationtest.MemoryIndex{},
			want:          normalized,
			wantRebuilt:   true,
		},
		{
			name:          "adds to a stream index only the rows committed since its snapshot",
			normalization: true,
			updateType:    "pos",
			committed:     []types.RawRecord{userChange(1, "r"), userChange(2, "r")},
			changes:       []types.RawRecord{userChange(3, "c")},
			index:         &destinationtest.MemoryIndex{},
			indexed:       true,
			want:          normalized,
		},
		{
			name:          "a stream that moves to positional deletes rewrites the table's equality deletes",
			normalization: true,
			updateType:    "pos",
			previousType:  "eq",
			committed:     []types.RawRecord{userChange(1, "r"), userChange(2, "r")},
			changes:       []types.RawRecord{userChange(1, "u")},
			index:         &destinationtest.MemoryIndex{},
			want:          normalized,
			wantRebuilt:   true,
			wantDeleted:   1,
		},
		{
			name:          "a stream that moves to deletion vectors rewrites the table's equality deletes",
			normalization: true,
			updateType:    "dv",
			previousType:  "eq",
			committed:     []types.RawRecord{userChange(1, "r"), userChange(2, "r")},
			changes:       []types.RawRecord{userChange(1, "u")},
			index:         &destinationtest.MemoryIndex{},
			want:          normalized,
			wantRebuilt:   true,
			wantDeleted:   1,
		},
		{
			name: "creates a table that keeps each record in one data column",
			want: map[string]string{constants.StringifiedData: "string"},
		},
		{
			name:          "creates a column for each field when normalization is on",
			normalization: true,
			want:          normalized,
		},
		{
			name:           "a table partitioned without normalization keeps its partition column",
			partitionRegex: "/{id,identity}",
			want:           map[string]string{constants.StringifiedData: "string", "id": "long"},
		},
		{
			name:           "partitions a normalized table by a transform of the sync time",
			normalization:  true,
			partitionRegex: "/{now(),day}/{name,identity}",
			want:           normalized,
		},
		{
			name:           "a partition regex without a column and transform pair fails",
			normalization:  true,
			partitionRegex: "/id/day",
			wantErr:        "failed to parse partition regex",
		},
		{
			name:          "a canceled setup fails",
			normalization: true,
			canceled:      true,
			wantErr:       "failed to load or create table",
		},
		{
			name:          "a stream of an update type the writer does not know fails",
			normalization: true,
			updateType:    "unknown",
			wantErr:       "failed to load or create table",
		},
		{
			name:          "a stream index that cannot report its checkpoint fails",
			normalization: true,
			updateType:    "pos",
			index:         &destinationtest.MemoryIndex{Failing: "LastCommittedSnapshot"},
			wantErr:       "failed to read stream index checkpoint",
		},
		{
			name:          "a stream index that cannot be emptied fails",
			normalization: true,
			updateType:    "pos",
			committed:     []types.RawRecord{userChange(1, "r")},
			index:         &destinationtest.MemoryIndex{Failing: "Truncate"},
			wantErr:       "failed to empty stream index",
		},
		{
			name:          "a stream index that cannot take the table's rows fails",
			normalization: true,
			updateType:    "pos",
			committed:     []types.RawRecord{userChange(1, "r")},
			index:         &destinationtest.MemoryIndex{Failing: "Commit"},
			wantErr:       "failed to checkpoint stream index",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The cases share one writer JVM, each in a namespace of its own.
			t.Parallel()
			table := destinationtest.NewIcebergTable(t, nil)
			stream := usersStream(table.Namespace, tc.normalization, usersColumns)
			stream.StreamMetadata.PartitionRegex = tc.partitionRegex
			updateType := cmp.Or(tc.previousType, tc.updateType, "eq")
			stream.StreamMetadata.UpdateType = &updateType
			if tc.committed != nil {
				backfill := &destination.Options{ThreadID: table.Namespace + "_backfill", Backfill: true}
				if tc.indexed {
					backfill.TableIndex = tc.index
				}
				commitUsers(t, false, stream, backfill, tc.committed...)
			}
			if tc.changes != nil {
				commitUsers(t, false, stream, &destination.Options{ThreadID: table.Namespace + "_changes"}, tc.changes...)
			}
			updateType = cmp.Or(tc.updateType, "eq")
			options := &destination.Options{ThreadID: table.Namespace, Backfill: true}
			if tc.index != nil {
				options.TableIndex = tc.index
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			i := newIceberg(t, false)
			got, _, err := i.Setup(ctx, stream, nil, options)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			// Close ends the writer session Setup opened in the shared JVM.
			require.NoError(t, i.Close(t.Context(), nil))
			require.Equal(t, withColumns(olakeColumns, tc.want), got)
			if tc.index != nil {
				files := table.Files(t)
				require.Len(t, files.DeletedRows, tc.wantDeleted)
				require.Empty(t, files.DeletedIDs)
				require.Equal(t, files.Locations, tc.index.Rows)
				require.Equal(t, tc.wantRebuilt, tc.index.Truncated)
				require.Equal(t, len(tc.committed) > 0, tc.index.SnapshotID != 0)
			}
		})
	}
}

func TestIcebergFlattenAndCleanData(t *testing.T) {
	testCases := []struct {
		name          string
		normalization bool
		// schema is the table's schema the writer thread holds.
		schema map[string]string
		// filter is the stream's filter config, which the batch is filtered with; legacyFilter is
		// the filter text older catalogs hold.
		filter       *types.FilterConfig
		legacyFilter string
		// partitionInfo are the table's partition fields, read from the raw record without normalization.
		partitionInfo []internal.PartitionInfo
		records       []types.RawRecord
		wantChange    bool
		wantRecords   []map[string]any
		wantSchema    map[string]string
		wantErr       string
	}{
		{
			name:          "a batch that fits the table needs no change and drops its nulls",
			normalization: true,
			schema:        map[string]string{"id": "long", "name": "string", constants.OpType: "string"},
			records: []types.RawRecord{
				{
					Data:         map[string]any{"id": int64(1), "name": "a", "note": nil},
					OlakeColumns: map[string]any{constants.OpType: "r"},
				},
			},
			wantRecords: []map[string]any{
				{"id": int64(1), "name": "a", constants.OpType: "r"},
			},
			wantSchema: map[string]string{"id": "long", "name": "string", constants.OpType: "string"},
		},
		{
			name:          "a new column is a change typed from its value",
			normalization: true,
			schema:        map[string]string{"id": "long"},
			records: []types.RawRecord{
				{Data: map[string]any{"id": int64(1), "price": 9.5}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"id": int64(1), "price": 9.5},
			},
			wantSchema: map[string]string{"id": "long", "price": "double"},
		},
		{
			name:          "an int column widens to long for a long value",
			normalization: true,
			schema:        map[string]string{"n": "int"},
			records: []types.RawRecord{
				{Data: map[string]any{"n": int64(5)}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"n": int64(5)},
			},
			wantSchema: map[string]string{"n": "long"},
		},
		{
			name:          "a float column widens to double for a double value",
			normalization: true,
			schema:        map[string]string{"f": "float"},
			records: []types.RawRecord{
				{Data: map[string]any{"f": 1.5}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"f": 1.5},
			},
			wantSchema: map[string]string{"f": "double"},
		},
		{
			name:          "a long column stays long for an int value",
			normalization: true,
			schema:        map[string]string{"n": "long"},
			records: []types.RawRecord{
				{Data: map[string]any{"n": int32(5)}},
			},
			wantRecords: []map[string]any{
				{"n": int32(5)},
			},
			wantSchema: map[string]string{"n": "long"},
		},
		{
			name:          "a value that would retype a column fails",
			normalization: true,
			schema:        map[string]string{"n": "long"},
			records: []types.RawRecord{
				{Data: map[string]any{"n": "text"}},
			},
			wantErr: "failed to validate schema for field[n]",
		},
		{
			name:          "a new column with values of two types takes their common type",
			normalization: true,
			schema:        map[string]string{},
			records: []types.RawRecord{
				{Data: map[string]any{"v": int32(1)}},
				{Data: map[string]any{"v": 1.5}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"v": int32(1)},
				{"v": 1.5},
			},
			wantSchema: map[string]string{"v": "double"},
		},
		{
			name:          "nested values become JSON text under the destination column name",
			normalization: true,
			schema:        map[string]string{},
			records: []types.RawRecord{
				{Data: map[string]any{"User Info": map[string]any{"age": 30}}},
			},
			wantChange: true,
			wantRecords: []map[string]any{
				{"user_info": `{"age":30}`},
			},
			wantSchema: map[string]string{"user_info": "string"},
		},
		{
			name:          "a filter keeps only the matching records",
			normalization: true,
			schema:        map[string]string{"id": "long"},
			filter: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "id",
						Operator: ">",
						Value:    float64(1),
					},
				},
			},
			records: []types.RawRecord{
				{Data: map[string]any{"id": int64(1)}},
				{Data: map[string]any{"id": int64(2)}},
			},
			wantRecords: []map[string]any{
				{"id": int64(2)},
			},
			wantSchema: map[string]string{"id": "long"},
		},
		{
			name:   "without normalization a record is kept as JSON text beside its olake columns",
			schema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string"},
			records: []types.RawRecord{
				{
					Data:         map[string]any{"id": 1, "name": "a"},
					OlakeColumns: map[string]any{constants.OpType: "c"},
				},
			},
			wantRecords: []map[string]any{
				{constants.StringifiedData: `{"id":1,"name":"a"}`, constants.OpType: "c"},
			},
			wantSchema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string"},
		},
		{
			name:   "without normalization a record keeps its partition columns beside its JSON text",
			schema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string", "created_at": "string"},
			partitionInfo: []internal.PartitionInfo{
				{
					Field:       constants.OlakeTimestamp,
					SchemaField: constants.OlakeTimestamp,
					Transform:   "day",
				},
				{
					Field:       "Created At",
					SchemaField: "created_at",
					Transform:   "identity",
				},
			},
			records: []types.RawRecord{
				{
					Data:         map[string]any{"id": 1, "Created At": "2024-03-05"},
					OlakeColumns: map[string]any{constants.OpType: "c"},
				},
			},
			wantRecords: []map[string]any{
				{constants.StringifiedData: `{"Created At":"2024-03-05","id":1}`, constants.OpType: "c", "created_at": "2024-03-05"},
			},
			wantSchema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string", "created_at": "string"},
		},
		{
			name:   "without normalization a record that is no JSON fails",
			schema: map[string]string{constants.StringifiedData: "string", constants.OpType: "string"},
			records: []types.RawRecord{
				{
					Data:         map[string]any{"price": math.Inf(1)},
					OlakeColumns: map[string]any{constants.OpType: "c"},
				},
			},
			wantErr: "failed to pre-shape raw records",
		},
		{
			name:          "a filter that does not parse fails",
			normalization: true,
			schema:        map[string]string{"id": "long"},
			legacyFilter:  "id >",
			records: []types.RawRecord{
				{Data: map[string]any{"id": int64(1)}},
			},
			wantErr: "failed to parse stream filter",
		},
		{
			name:          "a filter on a column the batch does not have fails",
			normalization: true,
			schema:        map[string]string{"id": "long"},
			filter: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "region",
						Operator: ">",
						Value:    float64(1),
					},
				},
			},
			records: []types.RawRecord{
				{Data: map[string]any{"id": int64(1)}},
			},
			wantErr: "failed to filter records",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := types.NewStream("users", "public", nil).Wrap(0)
			stream.StreamMetadata.Normalization = &tc.normalization
			stream.StreamMetadata.FilterConfig = tc.filter
			stream.StreamMetadata.Filter = tc.legacyFilter
			i := &Iceberg{
				options:       &destination.Options{ApplyFilter: tc.filter != nil || tc.legacyFilter != ""},
				stream:        stream,
				schema:        tc.schema,
				partitionInfo: tc.partitionInfo,
			}

			change, records, schema, err := i.FlattenAndCleanData(t.Context(), tc.records)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantChange, change)
			gotRecords := make([]map[string]any, 0, len(records))
			for _, record := range records {
				gotRecords = append(gotRecords, record.Data)
			}
			require.Equal(t, tc.wantRecords, gotRecords)
			require.Equal(t, tc.wantSchema, schema)
		})
	}
}

// usersColumns are the columns of the users stream the writer tests sync.
var usersColumns = map[string]types.DataType{"id": types.Int64, "name": types.String}

// usersStream is a users stream of columns and the olake columns, synced into namespace.
func usersStream(namespace string, normalization bool, columns map[string]types.DataType) *types.ConfiguredStream {
	stream := types.NewStream("users", "public", nil)
	for column, dataType := range columns {
		stream.UpsertField(column, dataType, column != "id", false)
	}
	stream.UpsertField(constants.OlakeID, types.String, false, true)
	stream.UpsertField(constants.OpType, types.String, false, true)
	stream.UpsertField(constants.OlakeTimestamp, types.TimestampMicro, false, true)
	stream.UpsertField(constants.CdcTimestamp, types.TimestampMicro, true, true)
	configured := stream.Wrap(0)
	configured.StreamMetadata.DestinationDatabase = namespace
	configured.StreamMetadata.Normalization = &normalization
	return configured
}

// openUsersTable opens a writer session on the stream's table in the shared JVM, as the sync thread threadID does.
func openUsersTable(t *testing.T, arrow bool, stream *types.ConfiguredStream, threadID string) (*Iceberg, map[string]string, *types.MetadataState) {
	t.Helper()
	i := newIceberg(t, arrow)
	schema, state, err := i.Setup(t.Context(), stream, nil, &destination.Options{ThreadID: threadID, Backfill: true})
	require.NoError(t, err)
	return i, schema.(map[string]string), state
}

// withColumns returns schema with columns set over it.
func withColumns(schema map[string]string, columns map[string]string) map[string]string {
	merged := maps.Clone(schema)
	maps.Copy(merged, columns)
	return merged
}

// ownCheckTable puts the table Check makes in a namespace beside the test's own namespace. When the test ends it closes
// the session Check leaves open in thread and drops that namespace.
func ownCheckTable(t *testing.T, namespace, thread string) {
	t.Helper()
	previousPrefix := viper.Get(constants.DestinationDatabasePrefix)
	viper.Set(constants.DestinationDatabasePrefix, namespace)
	server := sharedJVM(t)
	t.Cleanup(func() {
		viper.Set(constants.DestinationDatabasePrefix, previousPrefix)
		ctx := context.Background()
		_, err := server.SendClientRequest(ctx, &proto.IcebergPayload{
			Type:     proto.IcebergPayload_CLOSE_SESSION,
			Metadata: &proto.IcebergPayload_Metadata{ThreadId: thread},
		})
		assert.NoError(t, err)
		assert.NoError(t, destinationtest.IcebergJVM.Drop(ctx, namespace+"_test_olake"))
	})
}

func TestIcebergCheck(t *testing.T) {
	testCases := []struct {
		name     string
		canceled bool
		wantErr  string
	}{
		{
			name: "creates the check table and writes a record to it",
		},
		{
			name:     "a canceled check fails",
			canceled: true,
			wantErr:  "failed to create or get table",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			table := destinationtest.NewIcebergTable(t, nil)
			server := sharedJVM(t)
			server.defaultServerID = table.Namespace
			ownCheckTable(t, table.Namespace, server.defaultServerID)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := (&Iceberg{config: &Config{}, server: server}).Check(ctx)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			// Check leaves its record uncommitted, where no reader sees it.
			_, err = server.SendClientRequest(t.Context(), &proto.IcebergPayload{
				Type:     proto.IcebergPayload_COMMIT,
				Metadata: &proto.IcebergPayload_Metadata{ThreadId: server.defaultServerID},
			})
			require.NoError(t, err)
			table.Namespace += "_test_olake"
			table.Name = table.Namespace
			rows := table.Files(t).Live
			require.Len(t, rows, 1)
			require.Equal(t, `{"name":"olake"}`, rows[0][constants.StringifiedData])
		})
	}
}

func TestIcebergEvolveSchema(t *testing.T) {
	columns := map[string]types.DataType{"id": types.Int64, "n": types.Int32, "f": types.Float32, "name": types.String}
	testCases := []struct {
		name          string
		normalization bool
		// batch are the columns of the records' schema that differ from the table's.
		batch map[string]string
		// notAColumnMap and batchNotAColumnMap hand EvolveSchema a table or batch schema that is no column map.
		notAColumnMap      bool
		batchNotAColumnMap bool
		// want are the columns of the evolved schema that differ from the table's.
		want    map[string]string
		wantErr string
	}{
		{
			name:          "adds a column the batch brings",
			normalization: true,
			batch:         map[string]string{"price": "double"},
			want:          map[string]string{"price": "double"},
		},
		{
			name:          "widens an int column to long",
			normalization: true,
			batch:         map[string]string{"n": "long"},
			want:          map[string]string{"n": "long"},
		},
		{
			name:          "widens a float column to double",
			normalization: true,
			batch:         map[string]string{"f": "double"},
			want:          map[string]string{"f": "double"},
		},
		{
			name:          "a batch of the table's schema keeps it",
			normalization: true,
		},
		{
			name:          "a narrower type keeps the wider column",
			normalization: true,
			batch:         map[string]string{"id": "int"},
		},
		{
			name:          "a narrower type beside a new column does not narrow the table",
			normalization: true,
			batch:         map[string]string{"id": "int", "price": "double"},
			want:          map[string]string{"price": "double"},
		},
		{
			name:          "a retyped column keeps the table's type",
			normalization: true,
			batch:         map[string]string{"name": "long"},
		},
		{
			name:          "a retyped column beside a new column fails",
			normalization: true,
			batch:         map[string]string{"name": "long", "price": "double"},
			wantErr:       "Cannot change column type: name: string -> long",
		},
		{
			name:  "a stream without normalization keeps its schema",
			batch: map[string]string{"price": "double"},
		},
		{
			name:          "a table schema that is no column map fails",
			normalization: true,
			notAColumnMap: true,
			wantErr:       "failed to convert globalSchema",
		},
		{
			name:               "a batch schema that is no column map fails",
			normalization:      true,
			batchNotAColumnMap: true,
			wantErr:            "failed to convert newSchemaMap",
		},
	}
	for _, tc := range testCases {
		for writer, arrow := range writers {
			t.Run(tc.name+" with the "+writer+" writer", func(t *testing.T) {
				t.Parallel()
				dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
				i, table, _ := openUsersTable(t, arrow, usersStream(dest.Database, tc.normalization, columns), dest.Database)
				t.Cleanup(func() { _ = i.Close(context.Background(), nil) })
				var global, batch any = table, withColumns(table, tc.batch)
				if tc.notAColumnMap {
					global = []string{"id"}
				}
				if tc.batchNotAColumnMap {
					batch = []string{"id"}
				}

				got, err := i.EvolveSchema(t.Context(), global, batch)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					return
				}
				require.NoError(t, err)
				require.Equal(t, withColumns(table, tc.want), got)
			})
		}
	}
}

func TestIcebergDropStreams(t *testing.T) {
	// The table is first made with an extra column, which a table made again after a drop no longer has.
	withExtra := map[string]types.DataType{"id": types.Int64, "name": types.String, "extra": types.String}
	testCases := []struct {
		name string
		// created makes the table before the drop.
		created bool
		// dropped hands DropStreams the users stream; otherwise it gets none.
		dropped  bool
		canceled bool
		// want are the user columns of the table made again after the drop.
		want    map[string]string
		wantErr string
	}{
		{
			name:    "drops the table of each stream",
			created: true,
			dropped: true,
			want:    map[string]string{"id": "long", "name": "string"},
		},
		{
			name:    "no streams drop nothing",
			created: true,
			want:    map[string]string{"id": "long", "name": "string", "extra": "string"},
		},
		{
			name:    "dropping a table that does not exist succeeds",
			dropped: true,
			want:    map[string]string{"id": "long", "name": "string"},
		},
		{
			name:     "a canceled drop fails",
			dropped:  true,
			canceled: true,
			wantErr:  "failed to drop table",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dest := testhandler.New(t).Destination(destinationtest.IcebergJVM)
			if tc.created {
				created, _, _ := openUsersTable(t, false, usersStream(dest.Database, true, withExtra), dest.Database+"_create")
				require.NoError(t, created.Close(t.Context(), nil))
			}
			var streams []types.StreamInterface
			if tc.dropped {
				streams = append(streams, usersStream(dest.Database, true, usersColumns))
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := (&Iceberg{config: &Config{}, server: sharedJVM(t)}).DropStreams(ctx, streams)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			reopened, table, _ := openUsersTable(t, false, usersStream(dest.Database, true, usersColumns), dest.Database+"_reopen")
			t.Cleanup(func() { _ = reopened.Close(context.Background(), nil) })
			require.Equal(t, withColumns(olakeColumns, tc.want), table)
		})
	}
}

func TestIcebergClose(t *testing.T) {
	committed := true
	testCases := []struct {
		name string
		// metadata is the sync's state Close commits with the batch.
		metadata any
		canceled bool
		// wantState is the 2PC state the next session on the table reads back, given the closed thread's id.
		wantState func(thread string) types.MetadataState
		wantErr   string
	}{
		{
			name: "a backfill thread's close marks the thread committed",
			wantState: func(thread string) types.MetadataState {
				return types.MetadataState{FullRefreshCommittedIDs: []string{thread}, DedupInserts: &committed}
			},
		},
		{
			name: "a change stream's close commits its position with the batch",
			metadata: &types.MetadataState{
				State: map[string]any{"lsn": "0/16"},
			},
			wantState: func(thread string) types.MetadataState {
				return types.MetadataState{ID: thread, State: map[string]any{"lsn": "0/16"}}
			},
		},
		{
			name:     "a canceled close aborts the batch and commits nothing",
			canceled: true,
			wantState: func(string) types.MetadataState {
				return types.MetadataState{}
			},
			wantErr: "context canceled",
		},
	}
	for _, tc := range testCases {
		for writer, arrow := range writers {
			t.Run(tc.name+" with the "+writer+" writer", func(t *testing.T) {
				t.Parallel()
				table := destinationtest.NewIcebergTable(t, nil)
				stream := usersStream(table.Namespace, true, usersColumns)
				thread := table.Namespace + "_writer"
				i, schema, _ := openUsersTable(t, arrow, stream, thread)
				_, records, _, err := i.FlattenAndCleanData(t.Context(), []types.RawRecord{userChange(1, "r")})
				require.NoError(t, err)
				require.NoError(t, i.Write(t.Context(), records))
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.canceled {
					cancel()
				}

				err = i.Close(ctx, tc.metadata)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					require.Empty(t, table.Files(t).Live)
				} else {
					require.NoError(t, err)
					require.Equal(t, []map[string]any{userRow(1, "r")}, table.Files(t).Live)
				}
				_, err = i.EvolveSchema(t.Context(), schema, schema)
				require.ErrorContains(t, err, "No active session for thread "+thread)
				reopened, _, state := openUsersTable(t, arrow, stream, table.Namespace+"_reader")
				t.Cleanup(func() { _ = reopened.Close(context.Background(), nil) })
				require.Equal(t, tc.wantState(thread), *state)
			})
		}
	}
}

// userChange is a change stream record of the users row id, synced with op.
func userChange(id int64, op string) types.RawRecord {
	return types.RawRecord{
		Data: map[string]any{"id": id, "name": "user " + strconv.FormatInt(id, 10)},
		OlakeColumns: map[string]any{
			constants.OlakeID:        strconv.FormatInt(id, 10),
			constants.OpType:         op,
			constants.OlakeTimestamp: time.Date(2024, 3, 5, 7, 8, 9, 0, time.UTC),
		},
	}
}

// userRow is how the table stores userChange.
func userRow(id int64, op string) map[string]any {
	return map[string]any{
		constants.OlakeID:        strconv.FormatInt(id, 10),
		constants.OpType:         op,
		constants.OlakeTimestamp: "2024-03-05 07:08:09Z",
		constants.CdcTimestamp:   nil,
		"id":                     float64(id),
		"name":                   "user " + strconv.FormatInt(id, 10),
	}
}

func TestIcebergWrite(t *testing.T) {
	// The table has no city column until a batch brings it.
	cityChange, cityRow := userChange(3, "c"), userRow(3, "c")
	cityChange.Data["city"], cityRow["city"] = "Pune", "Pune"
	// Every case changes a table whose rows 1 and 2 a backfill committed.
	testCases := []struct {
		name           string
		updateType     string
		partitionRegex string
		dedupKeys      []string
		changes        []types.RawRecord
		// failing names the stream index method that fails once the table is open.
		failing string
		want    []map[string]any
		// wantPartitions are the partition values of each data file, of a partitioned table only.
		wantPartitions []map[string]any
		wantErr        string
	}{
		{
			name:       "an update and an insert leave each row once when old versions are deleted by id",
			updateType: "eq",
			changes:    []types.RawRecord{userChange(1, "u"), userChange(3, "c")},
			want:       []map[string]any{userRow(1, "u"), userRow(2, "r"), userRow(3, "c")},
		},
		{
			name:       "an update and an insert leave each row once when old versions are deleted by position",
			updateType: "pos",
			changes:    []types.RawRecord{userChange(1, "u"), userChange(3, "c")},
			want:       []map[string]any{userRow(1, "u"), userRow(2, "r"), userRow(3, "c")},
		},
		{
			name:       "an update and an insert leave each row once when old versions are deleted by a deletion vector",
			updateType: "dv",
			changes:    []types.RawRecord{userChange(1, "u"), userChange(3, "c")},
			want:       []map[string]any{userRow(1, "u"), userRow(2, "r"), userRow(3, "c")},
		},
		{
			name:           "a partitioned table keeps the rows of each partition in files of their own",
			updateType:     "pos",
			partitionRegex: "/{id,identity}",
			changes:        []types.RawRecord{userChange(1, "u"), userChange(3, "c")},
			want:           []map[string]any{userRow(1, "u"), userRow(2, "r"), userRow(3, "c")},
			wantPartitions: []map[string]any{
				{"id": int64(1)},
				{"id": int64(2)},
				{"id": int64(1)},
				{"id": int64(3)},
			},
		},
		{
			name:           "both writers give a row the same bucket, truncated value and hour",
			updateType:     "eq",
			partitionRegex: "/{id,bucket[16]}/{id,truncate[2]}/{name,bucket[16]}/{name,truncate[5]}/{now(),hour}",
			changes:        []types.RawRecord{userChange(3, "c")},
			want:           []map[string]any{userRow(1, "r"), userRow(2, "r"), userRow(3, "c")},
			wantPartitions: []map[string]any{
				{"id_bucket": int32(4), "id_trunc": int64(0), "name_bucket": int32(8), "name_trunc": "user ", "_olake_timestamp_hour": int32(474895)},
				{"id_bucket": int32(4), "id_trunc": int64(2), "name_bucket": int32(13), "name_trunc": "user ", "_olake_timestamp_hour": int32(474895)},
				{"id_bucket": int32(3), "id_trunc": int64(2), "name_bucket": int32(7), "name_trunc": "user ", "_olake_timestamp_hour": int32(474895)},
			},
		},
		{
			name:       "a column that a batch brings is stored with its rows",
			updateType: "pos",
			changes:    []types.RawRecord{cityChange},
			want:       []map[string]any{userRow(1, "r"), userRow(2, "r"), cityRow},
		},
		{
			name:       "an update of a row the table lacks is stored as an insert when the stream dedups",
			updateType: "pos",
			dedupKeys:  []string{"id"},
			changes:    []types.RawRecord{userChange(9, "u")},
			want:       []map[string]any{userRow(1, "r"), userRow(2, "r"), userRow(9, "c")},
		},
		{
			name:       "an update of a row the table lacks stays an update when the stream does not dedup",
			updateType: "pos",
			changes:    []types.RawRecord{userChange(9, "u")},
			want:       []map[string]any{userRow(1, "r"), userRow(2, "r"), userRow(9, "u")},
		},
		{
			name:       "an empty batch changes no row",
			updateType: "pos",
			want:       []map[string]any{userRow(1, "r"), userRow(2, "r")},
		},
		{
			name:       "a stream index that cannot report its checkpoint fails the commit",
			updateType: "pos",
			changes:    []types.RawRecord{userChange(1, "u")},
			failing:    "LastCommittedSnapshot",
			wantErr:    "failed to get last committed snapshot ID",
		},
		{
			name:       "a stream index that cannot take the batch's rows fails the commit",
			updateType: "pos",
			changes:    []types.RawRecord{userChange(1, "u")},
			failing:    "Commit",
			wantErr:    "failed to apply stream index",
		},
	}
	for _, tc := range testCases {
		for writer, arrow := range writers {
			t.Run(tc.name+" with the "+writer+" writer", func(t *testing.T) {
				t.Parallel()
				table := destinationtest.NewIcebergTable(t, nil)
				stream := usersStream(table.Namespace, true, usersColumns)
				stream.StreamMetadata.UpdateType = &tc.updateType
				stream.StreamMetadata.PartitionRegex = tc.partitionRegex
				stream.StreamMetadata.DedupKeys = tc.dedupKeys
				commitUsers(t, arrow, stream, &destination.Options{ThreadID: table.Namespace + "_backfill", Backfill: true}, userChange(1, "r"), userChange(2, "r"))
				index := &destinationtest.MemoryIndex{}
				options := &destination.Options{ThreadID: table.Namespace + "_cdc"}
				if tc.updateType != "eq" {
					options.TableIndex = index
				}
				i := newIceberg(t, arrow)
				schema, _, err := i.Setup(t.Context(), stream, nil, options)
				require.NoError(t, err)
				index.Failing = tc.failing
				evolution, records, batchSchema, err := i.FlattenAndCleanData(t.Context(), testCopyRecords(tc.changes))
				require.NoError(t, err)
				if evolution {
					_, err = i.EvolveSchema(t.Context(), schema, batchSchema)
					require.NoError(t, err)
				}

				require.NoError(t, i.Write(t.Context(), records))
				err = i.Close(t.Context(), nil)
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					return
				}
				require.NoError(t, err)
				files := table.Files(t)
				require.ElementsMatch(t, tc.want, files.Live)
				if tc.partitionRegex != "" {
					require.ElementsMatch(t, tc.wantPartitions, slices.Collect(maps.Values(files.Partitions)))
				}
				if tc.updateType != "eq" {
					require.Equal(t, files.Locations, index.Rows)
				}
				for path, data := range files.Data {
					require.True(t, bytes.Contains(data, []byte(createdBy[arrow])), path)
				}
			})
		}
	}
}

func TestIcebergRecoverUnavailableValues(t *testing.T) {
	// unsent is a change to row 1 whose name the source left out.
	unsent := func(op string) types.RawRecord {
		record := userChange(1, op)
		record.Data["name"], record.UnavailableColumns = constants.UnavailableValue, []string{"name"}
		return record
	}
	testCases := []struct {
		name          string
		normalization bool
		// committed are the rows a backfill committed, and written what the thread wrote since without a commit.
		committed []types.RawRecord
		written   []types.RawRecord
		// unindexed leaves the thread without a stream index, as in equality mode.
		unindexed bool
		records   []types.RawRecord
		// want are the names the records carry afterwards.
		want []any
	}{
		{
			name:          "reads a name the source left out from the committed row",
			normalization: true,
			committed:     []types.RawRecord{userChange(1, "r"), userChange(2, "r")},
			records:       []types.RawRecord{unsent("u"), userChange(2, "u")},
			want:          []any{"user 1", "user 2"},
		},
		{
			name:      "reads it from the JSON text of a stream that is not normalized",
			committed: []types.RawRecord{userChange(1, "r"), userChange(2, "r")},
			records:   []types.RawRecord{unsent("u"), userChange(2, "u")},
			want:      []any{json.RawMessage(`"user 1"`), "user 2"},
		},
		{
			name:          "reads it from the row the thread wrote and has not committed",
			normalization: true,
			written:       []types.RawRecord{userChange(2, "c"), userChange(1, "c")},
			records:       []types.RawRecord{unsent("u")},
			want:          []any{"user 1"},
		},
		{
			name:          "a deleted row's name stays unavailable",
			normalization: true,
			committed:     []types.RawRecord{userChange(1, "r")},
			written:       []types.RawRecord{userChange(1, "d")},
			records:       []types.RawRecord{unsent("u")},
			want:          []any{constants.UnavailableValue},
		},
		{
			name:          "the name of a row the table lacks stays unavailable",
			normalization: true,
			committed:     []types.RawRecord{userChange(2, "r")},
			records:       []types.RawRecord{unsent("u")},
			want:          []any{constants.UnavailableValue},
		},
		{
			name:          "a writer without a stream index keeps every record as it is",
			normalization: true,
			committed:     []types.RawRecord{userChange(1, "r")},
			unindexed:     true,
			records:       []types.RawRecord{unsent("u")},
			want:          []any{constants.UnavailableValue},
		},
	}
	for _, tc := range testCases {
		for writer, arrow := range writers {
			t.Run(tc.name+" with the "+writer+" writer", func(t *testing.T) {
				t.Parallel()
				table := destinationtest.NewIcebergTable(t, nil)
				stream := usersStream(table.Namespace, tc.normalization, usersColumns)
				updateType := "pos"
				stream.StreamMetadata.UpdateType = &updateType
				commitUsers(t, arrow, stream, &destination.Options{ThreadID: table.Namespace + "_backfill", Backfill: true}, tc.committed...)
				options := &destination.Options{ThreadID: table.Namespace + "_cdc"}
				if !tc.unindexed {
					options.TableIndex = &destinationtest.MemoryIndex{}
				}
				i := newIceberg(t, arrow)
				_, _, err := i.Setup(t.Context(), stream, nil, options)
				require.NoError(t, err)
				t.Cleanup(func() { _ = i.Close(context.Background(), nil) })
				_, written, _, err := i.FlattenAndCleanData(t.Context(), testCopyRecords(tc.written))
				require.NoError(t, err)
				require.NoError(t, i.Write(t.Context(), written))

				records := testCopyRecords(tc.records)
				count, err := i.RecoverUnavailableValues(t.Context(), records)
				require.NoError(t, err)
				require.Equal(t, len(records), count)
				var names []any
				for _, record := range records {
					names = append(names, record.Data["name"])
				}
				require.Equal(t, tc.want, names)
			})
		}
	}
}

func TestIcebergType(t *testing.T) {
	testCases := []struct {
		name string
		want string
	}{
		{
			name: "is the iceberg destination",
			want: "ICEBERG",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Iceberg{}).Type())
		})
	}
}

func TestIcebergSpec(t *testing.T) {
	testCases := []struct {
		name string
		want any
	}{
		{
			name: "is the writer's config",
			want: Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Iceberg{}).Spec())
		})
	}
}
