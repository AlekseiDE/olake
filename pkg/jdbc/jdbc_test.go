package jdbc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
)

func newCursorStreamForJDBCTest(syncMode types.SyncMode, cursorField string) *types.ConfiguredStream {
	schema := types.NewTypeSchema()
	schema.AddTypes("updated_at", false, types.Timestamp)
	schema.AddTypes("id", false, types.Int64)
	schema.AddTypes("code", false, types.String)
	schema.AddTypes("token", false, types.Binary)
	return &types.ConfiguredStream{
		Stream: &types.Stream{
			Name:        "users",
			Namespace:   "public",
			Schema:      schema,
			SyncMode:    syncMode,
			CursorField: cursorField,
		},
	}
}

func newCursorStateForJDBCTest(cursors map[string]any) *types.State {
	streamState := &types.StreamState{
		Stream:    "users",
		Namespace: "public",
	}
	for key, value := range cursors {
		streamState.State.Store(key, value)
	}
	return &types.State{
		RWMutex: &sync.RWMutex{},
		Type:    types.StreamType,
		Streams: []*types.StreamState{streamState},
	}
}

func newSQLXMockForCursorTest(t *testing.T) (*sqlx.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return sqlx.NewDb(db, "sqlmock"), mock
}

// Times match by instant: a parsed cursor carries its own location pointer.
func assertCursorArgsForJDBCTest(t *testing.T, want, got []any) {
	t.Helper()
	require.Len(t, got, len(want))
	for i := range want {
		wantTime, isTime := want[i].(time.Time)
		if !isTime {
			assert.Equal(t, want[i], got[i], "argument %d", i)
			continue
		}
		gotTime, ok := got[i].(time.Time)
		require.True(t, ok, "argument %d is %T, want time.Time", i, got[i])
		assert.True(t, wantTime.Equal(gotTime), "argument %d is %s, want %s", i, gotTime, wantTime)
	}
}

// TestSQLFilter reads each case's schema from catalog JSON under its state version, as a sync
// reads its catalog: a binary filter value is hex from state version 8 and text before it.
func TestSQLFilter(t *testing.T) {
	testCases := []struct {
		name         string
		driver       string
		stateVersion int
		filter       string
		conditions   []types.FilterCondition
		logicalOp    string
		threshold    string
		want         string
		wantErr      string
	}{
		{
			name:         "hex",
			driver:       "mysql",
			stateVersion: 8,
			conditions: []types.FilterCondition{
				{Column: "data", Operator: "=", Value: "616263"},
			},
			want: "`data` = X'616263'",
		},
		{
			name:         "text before state version 8",
			driver:       "mysql",
			stateVersion: 7,
			conditions: []types.FilterCondition{
				{Column: "data", Operator: "=", Value: "616263"},
			},
			want: "`data` = '616263'",
		},
		{
			name:         "non-hex text before state version 8",
			driver:       "mysql",
			stateVersion: 7,
			conditions: []types.FilterCondition{
				{Column: "data", Operator: "=", Value: "update12"},
			},
			want: "`data` = 'update12'",
		},
		{
			name:         "non-hex binary value from state version 8",
			driver:       "mysql",
			stateVersion: 8,
			conditions: []types.FilterCondition{
				{Column: "data", Operator: "=", Value: "update12"},
			},
			wantErr: "binary filter value[update12] is not hex",
		},
		{
			name:      "no filter leaves only the threshold",
			driver:    "postgres",
			threshold: `"id" <= $1`,
			want:      `"id" <= $1`,
		},
		{
			name:   "no filter and no threshold",
			driver: "postgres",
			want:   "",
		},
		{
			name:      "threshold and filter must both hold",
			driver:    "postgres",
			filter:    "age > 18",
			threshold: `("updated_at" IS NULL OR "updated_at" <= $1)`,
			want:      `(("updated_at" IS NULL OR "updated_at" <= $1)) AND ("age" > 18)`,
		},
		{
			name:   "legacy quoted string escapes its quote",
			driver: "mysql",
			filter: `name = "O'Brien"`,
			want:   "`name` = 'O''Brien'",
		},
		{
			name:   "legacy bare word is a string",
			driver: "postgres",
			filter: "status = active",
			want:   `"status" = 'active'`,
		},
		{
			name:   "legacy boolean",
			driver: "postgres",
			filter: "is_active = TRUE",
			want:   `"is_active" = TRUE`,
		},
		{
			name:   "legacy boolean on mssql is a bit",
			driver: "mssql",
			filter: "is_active = false",
			want:   "[is_active] = 0",
		},
		{
			name:   "legacy null",
			driver: "oracle",
			filter: "deleted_at = null",
			want:   `"deleted_at" IS NULL`,
		},
		{
			name:   "legacy not null",
			driver: "db2",
			filter: "deleted_at != NULL",
			want:   `"deleted_at" IS NOT NULL`,
		},
		{
			name:    "legacy null compared by size",
			driver:  "postgres",
			filter:  "deleted_at > null",
			wantErr: "operator > not supported with NULL",
		},
		{
			name:   "legacy conditions keep their logical operator",
			driver: "postgres",
			filter: `age >= 18 OR status = "active"`,
			want:   `"age" >= 18 OR "status" = 'active'`,
		},
		{
			name:    "legacy filter that does not parse",
			driver:  "postgres",
			filter:  "age >>> 18",
			wantErr: "failed to parse stream filter",
		},
		{
			name:   "unknown driver quotes like postgres",
			driver: "sqlite",
			filter: "age > 18",
			want:   `"age" > 18`,
		},
		{
			name:   "json string escapes its quote",
			driver: "postgres",
			conditions: []types.FilterCondition{
				{Column: "name", Operator: "=", Value: "O'Brien"},
			},
			want: `"name" = 'O''Brien'`,
		},
		{
			name:   "json numbers",
			driver: "mysql",
			conditions: []types.FilterCondition{
				{Column: "a", Operator: ">", Value: 5},
				{Column: "b", Operator: "<", Value: int64(9)},
				{Column: "c", Operator: ">=", Value: 1.5},
			},
			logicalOp: "AND",
			want:      "`a` > 5 and `b` < 9 and `c` >= 1.5",
		},
		{
			name:   "json boolean",
			driver: "postgres",
			conditions: []types.FilterCondition{
				{Column: "is_active", Operator: "=", Value: false},
			},
			want: `"is_active" = FALSE`,
		},
		{
			name:   "json boolean on mssql is a bit",
			driver: "mssql",
			conditions: []types.FilterCondition{
				{Column: "is_active", Operator: "=", Value: true},
			},
			want: "[is_active] = 1",
		},
		{
			name:   "json null",
			driver: "postgres",
			conditions: []types.FilterCondition{
				{Column: "deleted_at", Operator: "=", Value: nil},
				{Column: "archived_at", Operator: "!=", Value: nil},
			},
			logicalOp: "or",
			want:      `"deleted_at" IS NULL or "archived_at" IS NOT NULL`,
		},
		{
			name:   "json null compared by size",
			driver: "postgres",
			conditions: []types.FilterCondition{
				{Column: "id", Operator: ">", Value: 1},
				{Column: "deleted_at", Operator: "<", Value: nil},
			},
			logicalOp: "and",
			wantErr:   "operator < not supported with NULL",
		},
		{
			name:   "json timestamp on oracle",
			driver: "oracle",
			conditions: []types.FilterCondition{
				{Column: "created_at", Operator: ">=", Value: "2024-01-02T03:04:05Z"},
			},
			want: `"created_at" >= TO_TIMESTAMP('2024-01-02 03:04:05.000', 'YYYY-MM-DD HH24:MI:SS.FF')`,
		},
		{
			name:   "json timestamp with an offset on db2 is compared in utc",
			driver: "db2",
			conditions: []types.FilterCondition{
				{Column: "created_at", Operator: "<", Value: "2024-01-02T08:34:05+05:30"},
			},
			want: `"created_at" < TIMESTAMP('2024-01-02 03:04:05.000000')`,
		},
		{
			name:   "json timestamp on postgres stays text",
			driver: "postgres",
			conditions: []types.FilterCondition{
				{Column: "created_at", Operator: ">=", Value: "2024-01-02T03:04:05Z"},
			},
			want: `"created_at" >= '2024-01-02T03:04:05Z'`,
		},
		{
			name:   "json value of another type is quoted text",
			driver: "postgres",
			conditions: []types.FilterCondition{
				{Column: "tags", Operator: "=", Value: []any{"it's"}},
			},
			want: `"tags" = '[it''s]'`,
		},
	}

	old := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = old })

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = constants.LatestStateVersion
			if tc.stateVersion != 0 {
				constants.LoadedStateVersion = tc.stateVersion
			}
			schema := types.NewTypeSchema()
			require.NoError(t, json.Unmarshal([]byte(`{"properties": {"data": {"type": ["binary"]}}}`), schema))
			stream := &types.ConfiguredStream{
				Stream: &types.Stream{Name: "users", Namespace: "db", Schema: schema},
				StreamMetadata: types.StreamMetadata{
					Normalization: new(true),
					Filter:        tc.filter,
				},
			}
			if tc.conditions != nil {
				stream.StreamMetadata.FilterConfig = &types.FilterConfig{
					LogicalOperator: tc.logicalOp,
					Conditions:      tc.conditions,
				}
			}

			filter, err := SQLFilter(stream, tc.driver, tc.threshold)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, filter)
		})
	}
}

func TestIncrementalValueFormatter(t *testing.T) {
	updatedAt := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	errLookup := errors.New("ORA-00942: table or view does not exist")

	testCases := []struct {
		name        string
		driver      constants.DriverType
		cursorField string
		isBackfill  bool
		value       any
		dbType      string
		lookupErr   error
		wantFilter  string
		wantArg     any
		wantErr     string
	}{
		{
			name:        "incremental reads rows after the cursor",
			driver:      constants.MSSQL,
			cursorField: "updated_at",
			value:       "2024-01-02T03:04:05Z",
			wantFilter:  "[updated_at] > @p1",
			wantArg:     updatedAt,
		},
		{
			name:        "backfill reads rows up to the cursor",
			driver:      constants.MSSQL,
			cursorField: "updated_at",
			isBackfill:  true,
			value:       "2024-01-02T03:04:05Z",
			wantFilter:  "[updated_at] <= @p1",
			wantArg:     updatedAt,
		},
		{
			name:        "integer cursor read back from state",
			driver:      constants.MSSQL,
			cursorField: "id",
			value:       float64(42),
			wantFilter:  "[id] > @p1",
			wantArg:     int64(42),
		},
		{
			name:        "no cursor value yet",
			driver:      constants.MSSQL,
			cursorField: "id",
			value:       nil,
			wantFilter:  "[id] > @p1",
			wantArg:     nil,
		},
		{
			name:        "cursor missing from the schema",
			driver:      constants.MSSQL,
			cursorField: "created_at",
			value:       "2024-01-02T03:04:05Z",
			wantErr:     "cursor field created_at not found in schema",
		},
		{
			name:        "value that does not fit the cursor type",
			driver:      constants.MSSQL,
			cursorField: "id",
			value:       "forty-two",
			wantErr:     "failed to reformat value forty-two of type string",
		},
		{
			name:        "oracle timestamp without a time zone is cast",
			driver:      constants.Oracle,
			cursorField: "updated_at",
			value:       "2024-01-02T03:04:05Z",
			dbType:      "TIMESTAMP(6)",
			wantFilter:  `"updated_at" > CAST(:1 AS TIMESTAMP)`,
			wantArg:     updatedAt,
		},
		{
			name:        "oracle timestamp with a time zone is compared as is",
			driver:      constants.Oracle,
			cursorField: "updated_at",
			isBackfill:  true,
			value:       "2024-01-02T03:04:05Z",
			dbType:      "TIMESTAMP(6) WITH TIME ZONE",
			wantFilter:  `"updated_at" <= :1`,
			wantArg:     updatedAt,
		},
		{
			name:        "oracle number cursor",
			driver:      constants.Oracle,
			cursorField: "id",
			value:       float64(42),
			dbType:      "NUMBER",
			wantFilter:  `"id" > :1`,
			wantArg:     int64(42),
		},
		{
			name:        "oracle column type lookup failure",
			driver:      constants.Oracle,
			cursorField: "updated_at",
			value:       "2024-01-02T03:04:05Z",
			lookupErr:   errLookup,
			wantErr:     "failed to get column datatype",
		},
		{
			name:        "db2 timestamp is sent as formatted text",
			driver:      constants.DB2,
			cursorField: "updated_at",
			value:       "2024-01-02T03:04:05Z",
			dbType:      "TIMESTAMP",
			wantFilter:  `"updated_at" > TIMESTAMP_FORMAT(?, 'YYYY-MM-DD HH24:MI:SS.FF6')`,
			wantArg:     "2024-01-02 03:04:05.000000",
		},
		{
			name:        "db2 date column is compared as is",
			driver:      constants.DB2,
			cursorField: "updated_at",
			isBackfill:  true,
			value:       "2024-01-02T03:04:05Z",
			dbType:      "DATE",
			wantFilter:  `"updated_at" <= ?`,
			wantArg:     updatedAt,
		},
		{
			name:        "db2 column type lookup failure",
			driver:      constants.DB2,
			cursorField: "updated_at",
			value:       "2024-01-02T03:04:05Z",
			lookupErr:   errLookup,
			wantErr:     "failed to get db2 column datatype",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, mock := newSQLXMockForCursorTest(t)
			var lookup *sqlmock.ExpectedQuery
			switch tc.driver {
			case constants.Oracle:
				lookup = mock.ExpectQuery(OracleColumnDataTypeQuery("public", "users", tc.cursorField))
			case constants.DB2:
				lookup = mock.ExpectQuery("SELECT TYPENAME FROM SYSCAT.COLUMNS WHERE TABSCHEMA = ? AND TABNAME = ? AND COLNAME = ?").
					WithArgs("public", "users", tc.cursorField)
			}
			if lookup != nil && tc.lookupErr != nil {
				lookup.WillReturnError(tc.lookupErr)
			} else if lookup != nil {
				lookup.WillReturnRows(sqlmock.NewRows([]string{"data_type"}).AddRow(tc.dbType))
			}
			opts := DriverOptions{
				Driver: tc.driver,
				Stream: newCursorStreamForJDBCTest(types.INCREMENTAL, tc.cursorField),
				Client: client,
			}

			filter, arg, err := IncrementalValueFormatter(context.Background(), tc.cursorField, GetPlaceholder(tc.driver)(1), tc.isBackfill, tc.value, opts)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantFilter, filter)
			assertCursorArgsForJDBCTest(t, []any{tc.wantArg}, []any{arg})
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBuildIncrementalQuery(t *testing.T) {
	updatedAt := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

	testCases := []struct {
		name      string
		driver    constants.DriverType
		cursor    string
		state     map[string]any
		wantQuery string
		wantArgs  []any
		wantErr   string
	}{
		{
			name:      "rows after the saved cursor",
			driver:    constants.Postgres,
			cursor:    "updated_at",
			state:     map[string]any{"updated_at": "2024-01-02T03:04:05Z"},
			wantQuery: `SELECT * FROM "public"."users" WHERE ("updated_at" > $1)`,
			wantArgs:  []any{"2024-01-02T03:04:05Z"},
		},
		{
			name:   "secondary cursor covers rows whose primary cursor is null",
			driver: constants.MySQL,
			cursor: "updated_at:id",
			state: map[string]any{
				"updated_at": "2024-01-02T03:04:05Z",
				"id":         float64(42),
			},
			wantQuery: "SELECT * FROM `public`.`users` WHERE (`updated_at` > ? OR (`updated_at` IS NULL AND `id` > ?))",
			wantArgs:  []any{"2024-01-02T03:04:05Z", float64(42)},
		},
		{
			name:      "secondary cursor without a saved value is left out",
			driver:    constants.MySQL,
			cursor:    "updated_at:id",
			state:     map[string]any{"updated_at": "2024-01-02T03:04:05Z"},
			wantQuery: "SELECT * FROM `public`.`users` WHERE (`updated_at` > ?)",
			wantArgs:  []any{"2024-01-02T03:04:05Z"},
		},
		{
			name:      "binary cursor saved as hex is sent as bytes",
			driver:    constants.MySQL,
			cursor:    "token",
			state:     map[string]any{"token": "616263"},
			wantQuery: "SELECT * FROM `public`.`users` WHERE (`token` > ?)",
			wantArgs:  []any{[]byte("abc")},
		},
		{
			name:      "driver that formats its cursor values",
			driver:    constants.MSSQL,
			cursor:    "updated_at",
			state:     map[string]any{"updated_at": "2024-01-02T03:04:05Z"},
			wantQuery: "SELECT * FROM [public].[users] WHERE ([updated_at] > @p1)",
			wantArgs:  []any{updatedAt},
		},
		{
			name:    "binary cursor saved as text that is not hex",
			driver:  constants.MySQL,
			cursor:  "token",
			state:   map[string]any{"token": "not-hex"},
			wantErr: "failed to format primary cursor value: failed to decode the state value of binary cursor[token]",
		},
		{
			name:    "cursor missing from the schema",
			driver:  constants.Postgres,
			cursor:  "created_at",
			state:   map[string]any{"created_at": "2024-01-02T03:04:05Z"},
			wantErr: "failed to format primary cursor value: cursor field created_at not found in schema",
		},
		{
			name:   "secondary cursor missing from the schema",
			driver: constants.Postgres,
			cursor: "updated_at:seq",
			state: map[string]any{
				"updated_at": "2024-01-02T03:04:05Z",
				"seq":        float64(7),
			},
			wantErr: "failed to format secondary cursor value: cursor field seq not found in schema",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := DriverOptions{
				Driver: tc.driver,
				Stream: newCursorStreamForJDBCTest(types.INCREMENTAL, tc.cursor),
				State:  newCursorStateForJDBCTest(tc.state),
			}

			query, args, err := BuildIncrementalQuery(context.Background(), opts)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantQuery, query)
			assertCursorArgsForJDBCTest(t, tc.wantArgs, args)
		})
	}
}

func TestThresholdFilter(t *testing.T) {
	updatedAt := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)

	testCases := []struct {
		name       string
		driver     constants.DriverType
		syncMode   types.SyncMode
		cursor     string
		state      map[string]any
		wantFilter string
		wantArgs   []any
		wantErr    string
	}{
		{
			name:     "only incremental streams get a threshold",
			driver:   constants.Postgres,
			syncMode: types.CDC,
			cursor:   "updated_at",
			state:    map[string]any{"updated_at": "2024-01-02T03:04:05Z"},
		},
		{
			name:       "backfill stops at the cursor and keeps rows without one",
			driver:     constants.Postgres,
			syncMode:   types.INCREMENTAL,
			cursor:     "updated_at",
			state:      map[string]any{"updated_at": "2024-01-02T03:04:05Z"},
			wantFilter: `("updated_at" IS NULL OR "updated_at" <= $1)`,
			wantArgs:   []any{"2024-01-02T03:04:05Z"},
		},
		{
			name:     "secondary cursor bounds the backfill too",
			driver:   constants.MySQL,
			syncMode: types.INCREMENTAL,
			cursor:   "updated_at:id",
			state: map[string]any{
				"updated_at": "2024-01-02T03:04:05Z",
				"id":         float64(42),
			},
			wantFilter: "(`updated_at` IS NULL OR `updated_at` <= ?) AND (`id` IS NULL OR `id` <= ?)",
			wantArgs:   []any{"2024-01-02T03:04:05Z", float64(42)},
		},
		{
			name:       "binary cursor saved as hex is sent as bytes",
			driver:     constants.MySQL,
			syncMode:   types.INCREMENTAL,
			cursor:     "token",
			state:      map[string]any{"token": "616263"},
			wantFilter: "(`token` IS NULL OR `token` <= ?)",
			wantArgs:   []any{[]byte("abc")},
		},
		{
			name:       "driver that formats its cursor values",
			driver:     constants.MSSQL,
			syncMode:   types.INCREMENTAL,
			cursor:     "updated_at",
			state:      map[string]any{"updated_at": "2024-01-02T03:04:05Z"},
			wantFilter: "([updated_at] IS NULL OR [updated_at] <= @p1)",
			wantArgs:   []any{updatedAt},
		},
		{
			name:     "binary cursor saved as text that is not hex",
			driver:   constants.MySQL,
			syncMode: types.INCREMENTAL,
			cursor:   "token",
			state:    map[string]any{"token": "not-hex"},
			wantErr:  "failed to format primary cursor value: failed to decode the state value of binary cursor[token]",
		},
		{
			name:     "cursor missing from the schema",
			driver:   constants.Postgres,
			syncMode: types.INCREMENTAL,
			cursor:   "created_at",
			state:    map[string]any{"created_at": "2024-01-02T03:04:05Z"},
			wantErr:  "failed to format primary cursor value: cursor field created_at not found in schema",
		},
		{
			name:     "secondary cursor missing from the schema",
			driver:   constants.Postgres,
			syncMode: types.INCREMENTAL,
			cursor:   "updated_at:seq",
			state: map[string]any{
				"updated_at": "2024-01-02T03:04:05Z",
				"seq":        float64(7),
			},
			wantErr: "failed to format secondary cursor value: cursor field seq not found in schema",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := DriverOptions{
				Driver: tc.driver,
				Stream: newCursorStreamForJDBCTest(tc.syncMode, tc.cursor),
				State:  newCursorStateForJDBCTest(tc.state),
			}

			filter, args, err := ThresholdFilter(context.Background(), opts)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantFilter, filter)
			assertCursorArgsForJDBCTest(t, tc.wantArgs, args)
		})
	}
}

func TestGetMaxCursorValues(t *testing.T) {
	maxUpdatedAt := time.Date(2024, 3, 1, 10, 0, 0, 0, time.UTC)
	errQuery := errors.New("permission denied for table users")

	testCases := []struct {
		name          string
		driver        constants.DriverType
		cursor        string
		wantQuery     string
		row           []driver.Value
		queryErr      error
		wantPrimary   any
		wantSecondary any
		wantErr       string
	}{
		{
			name:        "largest primary cursor",
			driver:      constants.Postgres,
			cursor:      "updated_at",
			wantQuery:   `SELECT MAX("updated_at") FROM "public"."users"`,
			row:         []driver.Value{maxUpdatedAt},
			wantPrimary: maxUpdatedAt,
		},
		{
			name:          "largest primary and secondary cursors",
			driver:        constants.MySQL,
			cursor:        "updated_at:id",
			wantQuery:     "SELECT MAX(`updated_at`), MAX(`id`) FROM `public`.`users`",
			row:           []driver.Value{maxUpdatedAt, int64(42)},
			wantPrimary:   maxUpdatedAt,
			wantSecondary: int64(42),
		},
		{
			name:          "text the driver returns as bytes is a string",
			driver:        constants.MySQL,
			cursor:        "code:updated_at",
			wantQuery:     "SELECT MAX(`code`), MAX(`updated_at`) FROM `public`.`users`",
			row:           []driver.Value{[]byte("A-17"), []byte("2024-03-01 10:00:00")},
			wantPrimary:   "A-17",
			wantSecondary: "2024-03-01 10:00:00",
		},
		{
			name:        "mysql binary cursor stays bytes",
			driver:      constants.MySQL,
			cursor:      "token",
			wantQuery:   "SELECT MAX(`token`) FROM `public`.`users`",
			row:         []driver.Value{[]byte{0x00, 0xff}},
			wantPrimary: []byte{0x00, 0xff},
		},
		{
			name:          "empty table",
			driver:        constants.Postgres,
			cursor:        "updated_at:id",
			wantQuery:     `SELECT MAX("updated_at"), MAX("id") FROM "public"."users"`,
			row:           []driver.Value{nil, nil},
			wantPrimary:   nil,
			wantSecondary: nil,
		},
		{
			name:    "cursor missing from the schema",
			driver:  constants.Postgres,
			cursor:  "created_at",
			wantErr: "cursor field created_at not found in schema",
		},
		{
			name:    "secondary cursor missing from the schema",
			driver:  constants.Postgres,
			cursor:  "updated_at:seq",
			wantErr: "cursor field seq not found in schema",
		},
		{
			name:      "primary cursor query failure",
			driver:    constants.Postgres,
			cursor:    "updated_at",
			wantQuery: `SELECT MAX("updated_at") FROM "public"."users"`,
			queryErr:  errQuery,
			wantErr:   "failed to scan primary cursor value: permission denied for table users",
		},
		{
			name:      "cursor pair query failure",
			driver:    constants.Postgres,
			cursor:    "updated_at:id",
			wantQuery: `SELECT MAX("updated_at"), MAX("id") FROM "public"."users"`,
			queryErr:  errQuery,
			wantErr:   "failed to scan the cursor values: permission denied for table users",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, mock := newSQLXMockForCursorTest(t)
			if tc.wantQuery != "" {
				query := mock.ExpectQuery(tc.wantQuery)
				if tc.queryErr != nil {
					query.WillReturnError(tc.queryErr)
				} else {
					columns := []string{"max_primary", "max_secondary"}[:len(tc.row)]
					query.WillReturnRows(sqlmock.NewRows(columns).AddRow(tc.row...))
				}
			}

			primary, secondary, err := GetMaxCursorValues(context.Background(), client, tc.driver, newCursorStreamForJDBCTest(types.INCREMENTAL, tc.cursor))

			assert.NoError(t, mock.ExpectationsWereMet())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantPrimary, primary)
			assert.Equal(t, tc.wantSecondary, secondary)
		})
	}
}

// ordersStream returns a stream with a binary hash and a text region. Its schema is read from catalog JSON under the
// given state version, as a sync reads its catalog.
func ordersStream(t *testing.T, stateVersion int) types.StreamInterface {
	t.Helper()
	old := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = old })
	constants.LoadedStateVersion = stateVersion

	schema := types.NewTypeSchema()
	require.NoError(t, json.Unmarshal([]byte(`{"properties": {"hash": {"type": ["fixed_binary(4)"]}, "region": {"type": ["string"]}}}`), schema))
	return types.NewStream("orders", "shop", nil).WithSchema(schema).Wrap(0)
}

func TestDecodeChunkValue(t *testing.T) {
	testCases := []struct {
		name         string
		stateVersion int
		column       string
		value        string
		want         any
	}{
		{
			name:         "hex in a binary column is its bytes",
			stateVersion: 8,
			column:       "hash",
			value:        "0x2C5C27FF",
			want:         []byte{0x2C, 0x5C, 0x27, 0xFF},
		},
		{
			name:         "an empty binary value has no bytes",
			stateVersion: 8,
			column:       "hash",
			value:        "0x",
			want:         []byte{},
		},
		{
			name:         "text an older release saved for a binary column stays text, even if it reads as hex",
			stateVersion: 8,
			column:       "hash",
			value:        "cafe",
			want:         "cafe",
		},
		{
			name:         "text that only starts like hex stays text",
			stateVersion: 8,
			column:       "hash",
			value:        "0xyz",
			want:         "0xyz",
		},
		{
			name:         "a text column keeps a value that looks like hex",
			stateVersion: 8,
			column:       "region",
			value:        "0x2C",
			want:         "0x2C",
		},
		{
			name:         "a binary column is text before state version 8",
			stateVersion: 7,
			column:       "hash",
			value:        "0x2C5C27FF",
			want:         "0x2C5C27FF",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, DecodeChunkValue(ordersStream(t, tc.stateVersion), tc.column, tc.value))
		})
	}
}

func TestNextChunkEndQuery(t *testing.T) {
	testCases := []struct {
		name         string
		stateVersion int
		columns      []string
		want         string
	}{
		{
			name:         "a binary key comes back as hex",
			stateVersion: 8,
			columns:      []string{"hash"},
			want: "SELECT CONCAT_WS(',', CONCAT('0x', HEX(`hash`))) AS key_str FROM (SELECT `hash` FROM `shop`.`orders` " +
				"WHERE (`hash` > ?) ORDER BY `hash` LIMIT 1 OFFSET 20) AS subquery",
		},
		{
			name:         "only the binary column of a composite key comes back as hex",
			stateVersion: 8,
			columns:      []string{"hash", "region"},
			want: "SELECT CONCAT_WS(',', CONCAT('0x', HEX(`hash`)), `region`) AS key_str FROM (SELECT `hash`, `region` FROM `shop`.`orders` " +
				"WHERE (`hash` > ?) OR (`hash` = ? AND `region` > ?) ORDER BY `hash`, `region` LIMIT 1 OFFSET 20) AS subquery",
		},
		{
			name:         "a binary key comes back as text before state version 8",
			stateVersion: 7,
			columns:      []string{"hash"},
			want: "SELECT CONCAT_WS(',', `hash`) AS key_str FROM (SELECT `hash` FROM `shop`.`orders` " +
				"WHERE (`hash` > ?) ORDER BY `hash` LIMIT 1 OFFSET 20) AS subquery",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, NextChunkEndQuery(ordersStream(t, tc.stateVersion), tc.columns, 20))
		})
	}
}

func TestMinMaxQueryMySQL(t *testing.T) {
	testCases := []struct {
		name         string
		stateVersion int
		columns      []string
		want         string
	}{
		{
			name:         "only the binary column of a composite key comes back as hex",
			stateVersion: 8,
			columns:      []string{"hash", "region"},
			want: "SELECT (SELECT CONCAT_WS(',', CONCAT('0x', HEX(`hash`)), `region`) FROM `shop`.`orders` ORDER BY `hash`, `region` LIMIT 1) AS min_value, " +
				"(SELECT CONCAT_WS(',', CONCAT('0x', HEX(`hash`)), `region`) FROM `shop`.`orders` ORDER BY `hash` DESC, `region` DESC LIMIT 1) AS max_value",
		},
		{
			name:         "a binary key comes back as text before state version 8",
			stateVersion: 7,
			columns:      []string{"hash"},
			want: "SELECT (SELECT CONCAT_WS(',', `hash`) FROM `shop`.`orders` ORDER BY `hash` LIMIT 1) AS min_value, " +
				"(SELECT CONCAT_WS(',', `hash`) FROM `shop`.`orders` ORDER BY `hash` DESC LIMIT 1) AS max_value",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			query := MinMaxQueryMySQL(ordersStream(t, tc.stateVersion), tc.columns)
			assert.Equal(t, tc.want, strings.Join(strings.Fields(query), " "))
		})
	}
}

func TestMysqlChunkScanQuery(t *testing.T) {
	orders := ordersStream(t, constants.LatestStateVersion)
	testCases := []struct {
		name          string
		filterColumns []string
		chunk         types.Chunk
		extraFilter   string
		want          string
	}{
		{
			name:          "a single column reads [min, max)",
			filterColumns: []string{"id"},
			chunk:         types.Chunk{Min: 10, Max: 20},
			want:          "SELECT * FROM `shop`.`orders` WHERE (((`id` >= '10'))) AND (((`id` < '20')))",
		},
		{
			name:          "the first chunk has no lower bound",
			filterColumns: []string{"id"},
			chunk:         types.Chunk{Max: 20},
			want:          "SELECT * FROM `shop`.`orders` WHERE ((`id` < '20'))",
		},
		{
			name:          "the last chunk has no upper bound",
			filterColumns: []string{"id"},
			chunk:         types.Chunk{Min: 10},
			want:          "SELECT * FROM `shop`.`orders` WHERE ((`id` >= '10'))",
		},
		{
			name:          "a composite key compares column by column",
			filterColumns: []string{"tenant", "id"},
			chunk:         types.Chunk{Min: "1,2", Max: "3,4"},
			want: "SELECT * FROM `shop`.`orders` WHERE (((`tenant` > '1') OR (`tenant` = '1' AND `id` >= '2'))) AND " +
				"(((`tenant` < '3') OR (`tenant` = '3' AND `id` < '4')))",
		},
		{
			name:          "a filter narrows the chunk",
			filterColumns: []string{"id"},
			chunk:         types.Chunk{Min: 10, Max: 20},
			extraFilter:   "status = 'paid'",
			want:          "SELECT * FROM `shop`.`orders` WHERE ((((`id` >= '10'))) AND (((`id` < '20')))) AND (status = 'paid')",
		},
		{
			name:          "a quote in a boundary value is escaped",
			filterColumns: []string{"name"},
			chunk:         types.Chunk{Min: "O'Brien"},
			want:          "SELECT * FROM `shop`.`orders` WHERE ((`name` >= 'O''Brien'))",
		},
		{
			name:          "a binary column compares with its bytes",
			filterColumns: []string{"hash"},
			chunk:         types.Chunk{Min: "0x", Max: "0x2C5C27FF"},
			want:          "SELECT * FROM `shop`.`orders` WHERE (((`hash` >= X''))) AND (((`hash` < X'2c5c27ff')))",
		},
		{
			name:          "only the binary column of a composite key compares with bytes",
			filterColumns: []string{"hash", "region"},
			chunk:         types.Chunk{Min: "0x2C5C27FF,0x2C"},
			want:          "SELECT * FROM `shop`.`orders` WHERE ((`hash` > X'2c5c27ff') OR (`hash` = X'2c5c27ff' AND `region` >= '0x2C'))",
		},
		{
			name:          "a binary bound an older release saved as text compares as text",
			filterColumns: []string{"hash"},
			chunk:         types.Chunk{Min: "cafe", Max: "it's"},
			want:          "SELECT * FROM `shop`.`orders` WHERE (((`hash` >= 'cafe'))) AND (((`hash` < 'it''s')))",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, MysqlChunkScanQuery(orders, tc.filterColumns, tc.chunk, tc.extraFilter))
		})
	}
}

func TestPostgresPartitionPages(t *testing.T) {
	testCases := []struct {
		name         string
		stream       types.StreamInterface
		wantContains []string
	}{
		{
			name:   "sizes the leaf partitions under the stream's table",
			stream: types.NewStream("events", "analytics", nil).Wrap(0),
			wantContains: []string{
				"WITH RECURSIVE partition_tree",
				"WHERE n.nspname = 'analytics'",
				"AND c.relname = 'events'",
				"JOIN partition_tree pt ON pt.oid = i.inhparent",
				"pg_relation_size(oid) AS heap_bytes",
				"pg_table_size(oid) AS table_bytes",
				"WHERE NOT EXISTS (",
				"SELECT 1 FROM pg_inherits WHERE inhparent = partition_tree.oid",
				"ORDER BY heap_bytes DESC",
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			query := PostgresPartitionPages(tc.stream)
			for _, want := range tc.wantContains {
				assert.Contains(t, query, want)
			}
		})
	}
}

func TestMySQLVersion(t *testing.T) {
	errDown := errors.New("connection reset")
	testCases := []struct {
		name       string
		version    string
		queryErr   error
		wantFlavor string
		wantMajor  int
		wantMinor  int
		wantErr    string
	}{
		{
			name:       "MySQL",
			version:    "8.0.36",
			wantFlavor: "MySQL",
			wantMajor:  8,
			wantMinor:  0,
		},
		{
			name:       "MariaDB names itself in the version",
			version:    "10.11.6-MariaDB-log",
			wantFlavor: "MariaDB",
			wantMajor:  10,
			wantMinor:  11,
		},
		{
			name:    "a version without a minor part",
			version: "8",
			wantErr: "invalid version format",
		},
		{
			name:    "a major part that is not a number",
			version: "v8.0",
			wantErr: "invalid major version",
		},
		{
			name:    "a minor part that is not a number",
			version: "8.x.1",
			wantErr: "invalid minor version",
		},
		{
			name:     "the query fails",
			queryErr: errDown,
			wantErr:  "failed to get MySQL version: " + errDown.Error(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newSQLXMockForCursorTest(t)
			expect := mock.ExpectQuery("SELECT @@version")
			if tc.queryErr != nil {
				expect.WillReturnError(tc.queryErr)
			} else {
				expect.WillReturnRows(sqlmock.NewRows([]string{"@@version"}).AddRow(tc.version))
			}

			flavor, major, minor, err := MySQLVersion(context.Background(), db)

			require.NoError(t, mock.ExpectationsWereMet())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantFlavor, flavor)
			assert.Equal(t, tc.wantMajor, major)
			assert.Equal(t, tc.wantMinor, minor)
		})
	}
}

func TestWithIsolation(t *testing.T) {
	errBegin := errors.New("too many connections")
	errWork := errors.New("snapshot read failed")
	errCommit := errors.New("commit failed")
	testCases := []struct {
		name      string
		beginErr  error
		workErr   error
		commitErr error
		wantRan   bool
		wantErr   string
	}{
		{
			name:    "commits when the work succeeds",
			wantRan: true,
		},
		{
			name:    "rolls back and returns the work's error",
			workErr: errWork,
			wantRan: true,
			wantErr: errWork.Error(),
		},
		{
			name:      "returns a failed commit",
			commitErr: errCommit,
			wantRan:   true,
			wantErr:   errCommit.Error(),
		},
		{
			name:     "a transaction that cannot begin runs no work",
			beginErr: errBegin,
			wantErr:  "failed to begin transaction: " + errBegin.Error(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newSQLXMockForCursorTest(t)
			switch {
			case tc.beginErr != nil:
				mock.ExpectBegin().WillReturnError(tc.beginErr)
			case tc.workErr != nil:
				mock.ExpectBegin()
				mock.ExpectRollback()
			case tc.commitErr != nil:
				mock.ExpectBegin()
				mock.ExpectCommit().WillReturnError(tc.commitErr)
			default:
				mock.ExpectBegin()
				mock.ExpectCommit()
			}

			ran := false
			err := WithIsolation(context.Background(), db, true, func(tx *sql.Tx) error {
				ran = tx != nil
				return tc.workErr
			})

			assert.Equal(t, tc.wantRan, ran)
			require.NoError(t, mock.ExpectationsWereMet())
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}
