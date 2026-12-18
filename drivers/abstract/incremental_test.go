package abstract

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/typeutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestAbstractDriverFormatCursorValue(t *testing.T) {
	decimalCursor := func(dataType types.DataType, text string) typeutils.Decimal {
		value, err := typeutils.ReformatDecimal(dataType, text)
		require.NoError(t, err)
		return value
	}

	objectID, err := primitive.ObjectIDFromHex("65a1b2c3d4e5f60718293a4b")
	require.NoError(t, err)
	ist := time.FixedZone("IST", 5*60*60+30*60)

	testCases := []struct {
		name       string
		driverType string
		// stateVersion is the state version the sync loaded
		stateVersion int
		cursor       any
		want         any
	}{
		{
			name:   "a decimal cursor keeps every digit a float64 would round",
			cursor: decimalCursor(types.DecimalOf(20, 4), "12345678901234.5679"),
			want:   "12345678901234.5679",
		},
		{
			name:   "a decimal cursor keeps its full scale",
			cursor: decimalCursor(types.DecimalOf(18, 4), "123.45"),
			want:   "123.4500",
		},
		{
			name:   "a date cursor is its day",
			cursor: typeutils.NewDate(time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC)),
			want:   "2024-03-10",
		},
		{
			name:   "a wall-clock cursor keeps its micros and no zone",
			cursor: typeutils.NewDateTime(time.Date(2024, 3, 10, 2, 30, 0, 123456000, time.UTC)),
			want:   "2024-03-10T02:30:00.123456",
		},
		{
			name:   "a wall-clock cursor drops trailing zeros of its fraction",
			cursor: typeutils.NewDateTime(time.Date(2024, 3, 10, 2, 30, 0, 500000000, time.UTC)),
			want:   "2024-03-10T02:30:00.5",
		},
		{
			name:   "a float cursor stays a number",
			cursor: float64(123.45),
			want:   float64(123.45),
		},
		{
			name:       "a time cursor is saved as UTC with nanoseconds",
			driverType: "postgres",
			cursor:     time.Date(2024, 1, 2, 8, 34, 5, 6, ist),
			want:       "2024-01-02T03:04:05.000000006Z",
		},
		{
			name:       "a db2 time cursor keeps its wall clock, as db2 timestamps carry no zone",
			driverType: string(constants.DB2),
			cursor:     time.Date(2024, 1, 2, 8, 34, 5, 123456000, ist),
			want:       "2024-01-02 08:34:05.123456",
		},
		{
			name:       "an object id cursor is saved as its hex",
			driverType: string(constants.MongoDB),
			cursor:     objectID,
			want:       "65a1b2c3d4e5f60718293a4b",
		},
		{
			name:         "a binary cursor is saved as hex once state supports binary",
			driverType:   "postgres",
			stateVersion: constants.LatestStateVersion,
			cursor:       []byte{0x0a, 0xff},
			want:         "0aff",
		},
		{
			name:         "a binary cursor stays bytes in state written before binary support",
			driverType:   "postgres",
			stateVersion: 7,
			cursor:       []byte{0x0a, 0xff},
			want:         []byte{0x0a, 0xff},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			loaded := constants.LoadedStateVersion
			constants.LoadedStateVersion = tc.stateVersion
			t.Cleanup(func() { constants.LoadedStateVersion = loaded })

			driver := NewAbstractDriver(context.Background(), stubDriver{typ: tc.driverType})
			require.Equal(t, tc.want, driver.FormatCursorValue(tc.cursor))
		})
	}
}

// TestDateCursorRoundTrip checks a date, wall-clock or timestamp cursor written to state reads back through
// ReformatCursorValue as the same value.
func TestDateCursorRoundTrip(t *testing.T) {
	driver := NewAbstractDriver(context.Background(), stubDriver{typ: "mysql"})
	testCases := []struct {
		name     string
		dataType types.DataType
		value    any
	}{
		{
			name:     "the first date mysql holds",
			dataType: types.Date,
			value:    typeutils.NewDate(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC)),
		},
		{
			name:     "the last date mysql holds",
			dataType: types.Date,
			value:    typeutils.NewDate(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)),
		},
		{
			name:     "a wall clock before 1970 keeps its micros",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC)),
		},
		{
			name:     "a wall clock in New York's spring-forward gap is kept",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(2024, 3, 10, 2, 30, 0, 0, time.UTC)),
		},
		{
			// state drops trailing zeros: these write .123, .5 and .12345, fewer digits than six
			name:     "a wall clock with millis, as DATETIME(3) holds",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(2024, 3, 10, 2, 30, 0, 123000000, time.UTC)),
		},
		{
			name:     "a wall clock with half a second",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(2024, 3, 10, 2, 30, 0, 500000000, time.UTC)),
		},
		{
			name:     "a wall clock with five fraction digits, as DATETIME(5) holds",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(2024, 3, 10, 2, 30, 0, 123450000, time.UTC)),
		},
		{
			name:     "a timestamp is its UTC instant",
			dataType: types.Timestamp,
			value:    time.Date(2024, 3, 10, 2, 30, 0, 0, time.UTC),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := types.NewStream("t", "db", nil)
			stream.UpsertField("c", tc.dataType, true, false)
			stored := driver.FormatCursorValue(tc.value)
			got, err := ReformatCursorValue("c", stored, stream.Wrap(0))
			require.NoError(t, err)
			require.Equal(t, tc.value, got, "stored as %v", stored)
		})
	}
}

func TestAbstractDriverIncremental(t *testing.T) {
	// a previous run finished the backfill and saved cursor 10
	const backfilledState = `{"type":"STREAM","streams":[{"stream":"s","namespace":"db","sync_mode":"incremental","state":{"chunks":[],"cursor":10}}]}`
	// a previous run saved cursor 10, then stopped before its only chunk committed
	const pendingChunkState = `{"type":"STREAM","streams":[{"stream":"s","namespace":"db","sync_mode":"incremental","state":{"chunks":[{"min":null,"max":null}],"cursor":10}}]}`
	fetchErr := errors.New("max cursor query timed out")

	testCases := []struct {
		name      string
		stateJSON string
		// cursorField is the stream's cursor_field; "" reads on cursor alone
		cursorField string
		// committed is the olake_2pc metadata the destination table already holds
		committed  *types.MetadataState
		emptyTable bool
		noChanges  bool
		fetchErr   error
		failWrite  string
		failCommit string
		wantErr    string
		// wantErrCode is the classified code of a precondition failure
		wantErrCode string
		wantRows    []string
		// wantCursor and wantSecondaryCursor are the cursors the state file holds after the run, as JSON
		wantCursor          string
		wantSecondaryCursor string
		// wantCursorAtCommit is the cursor state held when each commit landed
		wantCursorAtCommit []any
		wantCommitted      *types.MetadataState
	}{
		{
			name:               "a first run backfills, then moves the cursor only after the changes commit",
			wantRows:           []string{"1/r", "2/r", "3/u", "4/u"},
			wantCursor:         "15",
			wantCursorAtCommit: []any{"12", "12"},
			wantCommitted: &types.MetadataState{
				ID:    "db.s_12_<nil>",
				State: `{"cursor":15}`,
			},
		},
		{
			name:               "a failed commit leaves the cursor where it was",
			failCommit:         "db.s_12_",
			wantErr:            "commit failed",
			wantRows:           []string{"1/r", "2/r"},
			wantCursor:         "12",
			wantCursorAtCommit: []any{"12"},
			wantCommitted:      &types.MetadataState{},
		},
		{
			name:               "a failed write leaves the cursor where it was",
			failWrite:          "db.s_12_",
			wantErr:            "write failed",
			wantRows:           []string{"1/r", "2/r"},
			wantCursor:         "12",
			wantCursorAtCommit: []any{"12"},
			wantCommitted:      &types.MetadataState{},
		},
		{
			name:               "a finished backfill resumes from the saved cursor",
			stateJSON:          backfilledState,
			wantRows:           []string{"3/u", "4/u"},
			wantCursor:         "15",
			wantCursorAtCommit: []any{"10"},
			wantCommitted: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: `{"cursor":15}`,
			},
		},
		{
			name:               "pending chunks keep the cursor saved before them",
			stateJSON:          pendingChunkState,
			wantRows:           []string{"1/r", "2/r", "3/u", "4/u"},
			wantCursor:         "15",
			wantCursorAtCommit: []any{"10", "10"},
			wantCommitted: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: `{"cursor":15}`,
			},
		},
		{
			name:      "a commit whose cursor save was lost takes the cursor from the destination",
			stateJSON: backfilledState,
			committed: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: `{"cursor":15}`,
			},
			wantCursor:         "15",
			wantCursorAtCommit: []any{"10"},
			wantCommitted: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: `{"cursor":15}`,
			},
		},
		{
			name:      "a metadata state that is not a string is invalid state",
			stateJSON: backfilledState,
			committed: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: 15,
			},
			wantErr:     "failed to unmarshal previous metadata state of type[int]",
			wantErrCode: "postgres.metadata_state_invalid",
			wantCursor:  "10",
			wantCommitted: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: 15,
			},
		},
		{
			name:      "a metadata state without the cursor means the cursor field changed",
			stateJSON: backfilledState,
			committed: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: `{"updated_at":15}`,
			},
			wantErr:     "cursor field got changed",
			wantErrCode: "postgres.cursor_field_changed",
			wantCursor:  "10",
			wantCommitted: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: `{"updated_at":15}`,
			},
		},
		{
			name:               "a run that reads no change commits no cursor",
			stateJSON:          backfilledState,
			noChanges:          true,
			wantCursor:         "10",
			wantCursorAtCommit: []any{"10"},
			wantCommitted:      &types.MetadataState{},
		},
		{
			name:               "an empty table saves a null cursor and the first changes set it",
			emptyTable:         true,
			wantRows:           []string{"3/u", "4/u"},
			wantCursor:         "15",
			wantCursorAtCommit: []any{"<nil>"},
			wantCommitted: &types.MetadataState{
				ID:    "db.s_<nil>_<nil>",
				State: `{"cursor":15}`,
			},
		},
		{
			name:                "a secondary cursor moves with the primary one",
			cursorField:         "cursor:id",
			wantRows:            []string{"1/r", "2/r", "3/u", "4/u"},
			wantCursor:          "15",
			wantSecondaryCursor: "4",
			wantCursorAtCommit:  []any{"12", "12"},
			wantCommitted: &types.MetadataState{
				ID:    "db.s_12_2",
				State: `{"cursor":15,"id":4}`,
			},
		},
		{
			name:      "a metadata state that is not JSON fails",
			stateJSON: backfilledState,
			committed: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: `{"cursor":`,
			},
			wantErr:    "failed to unmarshal previous metadata state",
			wantCursor: "10",
			wantCommitted: &types.MetadataState{
				ID:    "db.s_10_<nil>",
				State: `{"cursor":`,
			},
		},
		{
			name:     "a cursor fetch failure stops before any read",
			fetchErr: fetchErr,
			wantErr:  "failed to fetch max cursor values: " + fetchErr.Error(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := syncTestStream("s", types.INCREMENTAL)
			if tc.cursorField != "" {
				stream.Stream.CursorField = tc.cursorField
			}
			state := newSyncTestState(t, tc.stateJSON)
			tables := newSyncTestTables()
			tables.failWrite = tc.failWrite
			tables.failCommit = tc.failCommit
			if tc.committed != nil {
				tables.metadata[stream.ID()] = tc.committed
			}
			tables.sourcePosition = func() any { return fmt.Sprint(state.GetCursor(stream.Self(), "cursor")) }
			pool := newSyncTestPool(t, tables, stream)

			driver := NewAbstractDriver(t.Context(), stubDriver{
				typ: "postgres",
				chunks: func() (*types.Set[types.Chunk], error) {
					if tc.emptyTable {
						return types.NewSet[types.Chunk](), nil
					}
					return types.NewSet(types.Chunk{}), nil
				},
				chunkRows: func(types.Chunk) ([]map[string]any, error) {
					return []map[string]any{{"id": int64(1), "cursor": int64(5)}, {"id": int64(2), "cursor": int64(12)}}, nil
				},
				maxCursor: func() (any, any, error) {
					if tc.emptyTable {
						return nil, nil, nil
					}
					return int64(12), int64(2), tc.fetchErr
				},
				incrementalRows: func() ([]map[string]any, error) {
					if tc.noChanges {
						return nil, nil
					}
					return []map[string]any{{"id": int64(3), "cursor": int64(15)}, {"id": int64(4), "cursor": int64(13)}}, nil
				},
			})
			driver.SetupState(state)

			err := driver.Incremental(t.Context(), pool, stream)
			if err == nil {
				err = driver.GlobalConnGroup.Block()
			}

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantErrCode != "" {
					assert.Equal(t, tc.wantErrCode, errs.From(err).Code)
				}
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantRows, tables.rowsOf(stream.ID()))
			assert.Equal(t, tc.wantCursorAtCommit, tables.positions)
			saved := savedStreamState(t)
			assert.Equal(t, tc.wantCursor, string(saved["cursor"]))
			assert.Equal(t, tc.wantSecondaryCursor, string(saved["id"]))

			committed := tables.metadataOf(stream.ID())
			if tc.wantCommitted == nil {
				assert.Nil(t, committed)
				return
			}
			require.NotNil(t, committed)
			assert.Equal(t, tc.wantCommitted.ID, committed.ID)
			assert.Equal(t, tc.wantCommitted.State, committed.State)
		})
	}
}

func TestReformatCursorValue(t *testing.T) {
	stream := types.NewStream("s", "db", nil)
	stream.UpsertField("id", types.Int64, false, false)
	stream.UpsertField("updated_at", types.TimestampNano, false, false)
	stream.UpsertField("token", types.Binary, false, false)

	testCases := []struct {
		name        string
		cursorField string
		stateValue  any
		want        any
		wantErr     string
	}{
		{
			name:        "no cursor field keeps the value",
			cursorField: "",
			stateValue:  "anything",
			want:        "anything",
		},
		{
			name:        "a number read from the state file becomes the integer cursor",
			cursorField: "id",
			stateValue:  float64(42),
			want:        int64(42),
		},
		{
			name:        "a saved timestamp becomes the time it was saved from",
			cursorField: "updated_at",
			stateValue:  "2024-01-02T03:04:05.000000006Z",
			want:        time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC),
		},
		{
			name:        "a binary cursor decodes from its hex form",
			cursorField: "token",
			stateValue:  "0aff",
			want:        []byte{0x0a, 0xff},
		},
		{
			name:        "a binary cursor that is not hex fails",
			cursorField: "token",
			stateValue:  "not-hex",
			wantErr:     "failed to decode the state value of binary cursor[token]",
		},
		{
			name:        "a cursor column missing from the schema fails",
			cursorField: "dropped",
			stateValue:  float64(1),
			wantErr:     "failed to get cursor column type",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ReformatCursorValue(tc.cursorField, tc.stateValue, stream.Wrap(0))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestDecodeCursorValue(t *testing.T) {
	testCases := []struct {
		name       string
		cursorType types.DataType
		stateValue any
		want       any
		wantErr    string
	}{
		{
			name:       "a binary cursor's hex decodes to its bytes",
			cursorType: types.Binary,
			stateValue: "00ff10",
			want:       []byte{0x00, 0xff, 0x10},
		},
		{
			name:       "a binary cursor that is not hex fails",
			cursorType: types.Binary,
			stateValue: "0g",
			wantErr:    "failed to decode the state value of binary cursor[token]",
		},
		{
			name:       "a string cursor that looks like hex stays a string",
			cursorType: types.String,
			stateValue: "00ff10",
			want:       "00ff10",
		},
		{
			name:       "a binary cursor that is not a string is kept as is",
			cursorType: types.Binary,
			stateValue: []byte{0x01},
			want:       []byte{0x01},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeCursorValue("token", tc.cursorType, tc.stateValue)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
