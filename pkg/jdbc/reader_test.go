package jdbc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/utils/typeutils"
)

const usersQueryForReaderTest = "SELECT id, name FROM public.users"

type iterableRowsForReaderTest struct {
	rows    []string
	current int
	err     error
}

func (r *iterableRowsForReaderTest) Next() bool {
	r.current++
	return r.current < len(r.rows)
}

func (r *iterableRowsForReaderTest) Err() error {
	return r.err
}

// Column definitions give each column a database type name for the converter and sizer to read.
func usersRowsForReaderTest(values ...[]driver.Value) *sqlmock.Rows {
	rows := sqlmock.NewRowsWithColumnDefinition(
		sqlmock.NewColumn("id").OfType("BIGINT", int64(0)),
		sqlmock.NewColumn("name").OfType("VARCHAR", ""),
	)
	for _, row := range values {
		rows.AddRow(row...)
	}
	return rows
}

func newSQLMockForReaderTest(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db, mock
}

// The type name in each value shows which column type the scan converted it as.
func typedValueForReaderTest(value any, columnType string) (any, error) {
	if value == nil {
		return nil, typeutils.ErrNullValue
	}
	return fmt.Sprintf("%s:%v", columnType, value), nil
}

// BIGINT sizes as 8 and text as its length, so a row's byte count shows which sizer ran.
func sizeByTypeForReaderTest(colType *sql.ColumnType) func(v any) int64 {
	if colType.DatabaseTypeName() == "BIGINT" {
		return func(any) int64 { return 8 }
	}
	return func(v any) int64 { return int64(len(fmt.Sprint(v))) }
}

func typeNameForReaderTest(colType *sql.ColumnType) string {
	return colType.DatabaseTypeName()
}

func TestNewReader(t *testing.T) {
	type ctxKey struct{}

	testCases := []struct {
		name      string
		ctx       context.Context
		query     string
		args      []any
		wantQuery string
		wantArgs  []any
		wantValue any
	}{
		{
			name:      "base query and arguments reach exec",
			ctx:       context.Background(),
			query:     "SELECT * FROM users WHERE id > ? AND name = ?",
			args:      []any{10, "olake"},
			wantQuery: "SELECT * FROM users WHERE id > ? AND name = ?",
			wantArgs:  []any{10, "olake"},
		},
		{
			name:      "query without arguments",
			ctx:       context.Background(),
			query:     "SELECT * FROM users",
			wantQuery: "SELECT * FROM users",
			wantArgs:  nil,
		},
		{
			name:      "reader context reaches exec",
			ctx:       context.WithValue(context.Background(), ctxKey{}, "sync-1"),
			query:     "SELECT * FROM users",
			wantQuery: "SELECT * FROM users",
			wantValue: "sync-1",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var gotQuery string
			var gotArgs []any
			var gotValue any
			exec := func(ctx context.Context, query string, args ...any) (*iterableRowsForReaderTest, error) {
				gotQuery, gotArgs, gotValue = query, args, ctx.Value(ctxKey{})
				return &iterableRowsForReaderTest{current: -1}, nil
			}

			reader := NewReader(tc.ctx, tc.query, exec, tc.args...)

			require.NoError(t, reader.Capture(func(*iterableRowsForReaderTest) error { return nil }))
			assert.Equal(t, tc.wantQuery, gotQuery)
			assert.Equal(t, tc.wantArgs, gotArgs)
			assert.Equal(t, tc.wantValue, gotValue)
		})
	}
}

func TestReaderCapture(t *testing.T) {
	errQuery := errors.New("relation does not exist")
	errRows := errors.New("connection reset")
	errCallback := errors.New("writer closed")

	testCases := []struct {
		name         string
		query        string
		rows         []string
		execErr      error
		rowsErr      error
		failOn       string
		wantVisited  []string
		wantExecuted bool
		wantErr      error
		wantErrText  string
	}{
		{
			name:         "every row is handed over in order",
			query:        "SELECT * FROM users",
			rows:         []string{"a", "b", "c"},
			wantVisited:  []string{"a", "b", "c"},
			wantExecuted: true,
		},
		{
			name:         "empty result",
			query:        "SELECT * FROM users",
			wantExecuted: true,
		},
		{
			name:         "query ending in a semicolon is refused before it runs",
			query:        "SELECT * FROM users;",
			rows:         []string{"a"},
			wantExecuted: false,
			wantErrText:  "base query ends with ';': SELECT * FROM users;",
		},
		{
			name:         "query error",
			query:        "SELECT * FROM users",
			execErr:      errQuery,
			wantExecuted: true,
			wantErr:      errQuery,
		},
		{
			name:         "callback error stops at its row",
			query:        "SELECT * FROM users",
			rows:         []string{"a", "b", "c"},
			failOn:       "b",
			wantVisited:  []string{"a", "b"},
			wantExecuted: true,
			wantErr:      errCallback,
		},
		{
			name:         "error that ends the rows",
			query:        "SELECT * FROM users",
			rows:         []string{"a"},
			rowsErr:      errRows,
			wantVisited:  []string{"a"},
			wantExecuted: true,
			wantErr:      errRows,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			executed := false
			exec := func(context.Context, string, ...any) (*iterableRowsForReaderTest, error) {
				executed = true
				if tc.execErr != nil {
					return nil, tc.execErr
				}
				return &iterableRowsForReaderTest{rows: tc.rows, current: -1, err: tc.rowsErr}, nil
			}
			var visited []string

			err := NewReader(context.Background(), tc.query, exec).Capture(func(rows *iterableRowsForReaderTest) error {
				row := rows.rows[rows.current]
				visited = append(visited, row)
				if row == tc.failOn {
					return errCallback
				}
				return nil
			})

			assert.Equal(t, tc.wantExecuted, executed)
			assert.Equal(t, tc.wantVisited, visited)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.wantErrText != "":
				require.EqualError(t, err, tc.wantErrText)
			default:
				require.NoError(t, err)
			}
		})
	}
}

func TestMapScan(t *testing.T) {
	errConvert := errors.New("value out of range")

	testCases := []struct {
		name      string
		row       []driver.Value
		converter func(value any, columnType string) (any, error)
		closeRows bool
		want      map[string]any
		wantBytes int64
		wantErr   error
	}{
		{
			name:      "values convert as their column type and count their raw size",
			row:       []driver.Value{int64(7), "abc"},
			converter: typedValueForReaderTest,
			want: map[string]any{
				"id":   "BIGINT:7",
				"name": "VARCHAR:abc",
			},
			wantBytes: 11,
		},
		{
			name:      "null counts no bytes and stays null",
			row:       []driver.Value{int64(7), nil},
			converter: typedValueForReaderTest,
			want: map[string]any{
				"id":   "BIGINT:7",
				"name": nil,
			},
			wantBytes: 8,
		},
		{
			name: "values are kept raw without a converter",
			row:  []driver.Value{int64(7), "abc"},
			want: map[string]any{
				"id":   int64(7),
				"name": "abc",
			},
			wantBytes: 11,
		},
		{
			name: "conversion error",
			row:  []driver.Value{int64(7), "abc"},
			converter: func(value any, columnType string) (any, error) {
				if columnType == "VARCHAR" {
					return nil, errConvert
				}
				return value, nil
			},
			wantErr: errConvert,
		},
		{
			name:      "closed rows",
			row:       []driver.Value{int64(7), "abc"},
			converter: typedValueForReaderTest,
			closeRows: true,
			wantErr:   errors.New("sql: Rows are closed"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newSQLMockForReaderTest(t)
			mock.ExpectQuery(usersQueryForReaderTest).WillReturnRows(usersRowsForReaderTest(tc.row))
			rows, err := db.Query(usersQueryForReaderTest)
			require.NoError(t, err)
			defer rows.Close()
			require.True(t, rows.Next())
			if tc.closeRows {
				require.NoError(t, rows.Close())
			}
			dest := map[string]any{}

			rowBytes, err := MapScan(rows, dest, tc.converter, sizeByTypeForReaderTest, typeNameForReaderTest)

			assert.Equal(t, tc.wantBytes, rowBytes)
			switch {
			case tc.closeRows:
				require.EqualError(t, err, tc.wantErr.Error())
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			default:
				require.NoError(t, err)
				require.NoError(t, rows.Err())
				assert.Equal(t, tc.want, dest)
			}
		})
	}
}

func TestMapScanConcurrent(t *testing.T) {
	errQuery := errors.New("relation does not exist")
	errRow := errors.New("connection reset")
	errConvert := errors.New("value out of range")
	errWriter := errors.New("writer closed")

	testCases := []struct {
		name            string
		query           string
		rows            *sqlmock.Rows
		queryErr        error
		converter       func(value any, columnType string) (any, error)
		failMessage     int
		wantRecords     []map[string]any
		wantBytes       []int64
		wantSizerBuilds int
		wantErr         error
		wantErrText     string
	}{
		{
			name:      "every row is emitted converted with its size",
			query:     usersQueryForReaderTest,
			rows:      usersRowsForReaderTest([]driver.Value{int64(1), "a"}, []driver.Value{int64(2), "bb"}, []driver.Value{int64(3), "ccc"}),
			converter: typedValueForReaderTest,
			wantRecords: []map[string]any{
				{"id": "BIGINT:1", "name": "VARCHAR:a"},
				{"id": "BIGINT:2", "name": "VARCHAR:bb"},
				{"id": "BIGINT:3", "name": "VARCHAR:ccc"},
			},
			wantBytes:       []int64{9, 10, 11},
			wantSizerBuilds: 2,
		},
		{
			name:      "null counts no bytes",
			query:     usersQueryForReaderTest,
			rows:      usersRowsForReaderTest([]driver.Value{int64(1), nil}),
			converter: typedValueForReaderTest,
			wantRecords: []map[string]any{
				{"id": "BIGINT:1", "name": nil},
			},
			wantBytes:       []int64{8},
			wantSizerBuilds: 2,
		},
		{
			name:  "values are kept raw without a converter",
			query: usersQueryForReaderTest,
			rows:  usersRowsForReaderTest([]driver.Value{int64(1), "a"}),
			wantRecords: []map[string]any{
				{"id": int64(1), "name": "a"},
			},
			wantBytes:       []int64{9},
			wantSizerBuilds: 2,
		},
		{
			name:            "empty result",
			query:           usersQueryForReaderTest,
			rows:            usersRowsForReaderTest(),
			converter:       typedValueForReaderTest,
			wantSizerBuilds: 0,
		},
		{
			name:  "conversion failure names the column",
			query: usersQueryForReaderTest,
			rows:  usersRowsForReaderTest([]driver.Value{int64(1), "a"}),
			converter: func(value any, columnType string) (any, error) {
				if columnType == "VARCHAR" {
					return nil, errConvert
				}
				return value, nil
			},
			wantSizerBuilds: 2,
			wantErr:         errConvert,
			wantErrText:     "failed to convert value for column name: value out of range",
		},
		{
			name:        "message handler error stops the scan",
			query:       usersQueryForReaderTest,
			rows:        usersRowsForReaderTest([]driver.Value{int64(1), "a"}, []driver.Value{int64(2), "bb"}),
			converter:   typedValueForReaderTest,
			failMessage: 1,
			wantRecords: []map[string]any{
				{"id": "BIGINT:1", "name": "VARCHAR:a"},
			},
			wantBytes:       []int64{9},
			wantSizerBuilds: 2,
			wantErr:         errWriter,
		},
		{
			name:     "query error",
			query:    usersQueryForReaderTest,
			queryErr: errQuery,
			wantErr:  errQuery,
		},
		{
			name:      "error that ends the rows",
			query:     usersQueryForReaderTest,
			rows:      usersRowsForReaderTest([]driver.Value{int64(1), "a"}, []driver.Value{int64(2), "bb"}).RowError(1, errRow),
			converter: typedValueForReaderTest,
			wantRecords: []map[string]any{
				{"id": "BIGINT:1", "name": "VARCHAR:a"},
			},
			wantBytes:       []int64{9},
			wantSizerBuilds: 2,
			wantErr:         errRow,
		},
		{
			name:        "query ending in a semicolon",
			query:       usersQueryForReaderTest + ";",
			wantErrText: "base query ends with ';': SELECT id, name FROM public.users;",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock := newSQLMockForReaderTest(t)
			switch {
			case tc.queryErr != nil:
				mock.ExpectQuery(tc.query).WillReturnError(tc.queryErr)
			case tc.rows != nil:
				mock.ExpectQuery(tc.query).WillReturnRows(tc.rows)
			}
			sizerBuilds := 0
			sizer := func(colType *sql.ColumnType) func(v any) int64 {
				sizerBuilds++
				return sizeByTypeForReaderTest(colType)
			}
			var records []map[string]any
			var sizes []int64
			onMessage := func(_ context.Context, record map[string]any, sourceBytes int64) error {
				records = append(records, record)
				sizes = append(sizes, sourceBytes)
				if len(records) == tc.failMessage {
					return errWriter
				}
				return nil
			}

			err := MapScanConcurrent(NewReader(context.Background(), tc.query, db.QueryContext), tc.converter, onMessage, sizer, typeNameForReaderTest)

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
			if tc.wantErrText != "" {
				require.EqualError(t, err, tc.wantErrText)
			}
			if tc.wantErr == nil && tc.wantErrText == "" {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantRecords, records)
			assert.Equal(t, tc.wantBytes, sizes)
			assert.Equal(t, tc.wantSizerBuilds, sizerBuilds)
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
