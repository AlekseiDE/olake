package driver

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOracleStreamIncrementalChanges(t *testing.T) {
	orders := []string{
		`CREATE TABLE ORDERS (ID NUMBER(9) PRIMARY KEY, UPDATED NUMBER(10), CREATED TIMESTAMP)`,
		`INSERT INTO ORDERS VALUES (1, 10, TIMESTAMP '2024-01-02 03:04:05.000006'), (2, 20, TIMESTAMP '2024-01-02 03:04:05.000007'), (3, NULL, TIMESTAMP '2024-01-02 03:04:06')`,
	}
	first := map[string]any{"ID": int32(1), "UPDATED": int64(10), "CREATED": time.Date(2024, 1, 2, 3, 4, 5, 6000, time.UTC)}
	second := map[string]any{"ID": int32(2), "UPDATED": int64(20), "CREATED": time.Date(2024, 1, 2, 3, 4, 5, 7000, time.UTC)}
	third := map[string]any{"ID": int32(3), "UPDATED": nil, "CREATED": time.Date(2024, 1, 2, 3, 4, 6, 0, time.UTC)}

	testCases := []struct {
		name        string
		statements  []string
		cursorField string
		// saved are the cursors the last sync saved
		saved map[string]any
		// failWrite has the destination refuse each record
		failWrite   bool
		wantRecords []map[string]any
		// wantRead is how many records arrive before a failure
		wantRead int
		wantErr  string
	}{
		{
			name:        "reads the rows past the saved cursor",
			statements:  orders,
			cursorField: "UPDATED",
			saved:       map[string]any{"UPDATED": int64(5)},
			wantRecords: []map[string]any{first, second},
		},
		{
			name:        "a row at the saved cursor is not read again, to the microsecond",
			statements:  orders,
			cursorField: "CREATED",
			saved:       map[string]any{"CREATED": "2024-01-02T03:04:05.000006Z"},
			wantRecords: []map[string]any{second, third},
		},
		{
			name:        "a row without the first cursor is read when it is past the second",
			statements:  orders,
			cursorField: "UPDATED:CREATED",
			saved:       map[string]any{"UPDATED": int64(10), "CREATED": "2024-01-02T03:04:05Z"},
			wantRecords: []map[string]any{second, third},
		},
		{
			name:        "a failed write stops the read at that record",
			statements:  orders,
			cursorField: "UPDATED",
			saved:       map[string]any{"UPDATED": int64(5)},
			failWrite:   true,
			wantRead:    1,
			wantErr:     "process error",
		},
		{
			name:        "a cursor column the table does not have fails the read",
			statements:  orders,
			cursorField: "GONE",
			saved:       map[string]any{"GONE": int64(5)},
			wantErr:     "failed to build incremental condition",
		},
		{
			name: "a cursor the server cannot compute fails the query",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER(9) PRIMARY KEY, SHARE_OF NUMBER GENERATED ALWAYS AS (1/(ID-1)) VIRTUAL)`,
				`INSERT INTO ORDERS (ID) VALUES (1)`,
			},
			cursorField: "SHARE_OF",
			saved:       map[string]any{"SHARE_OF": float64(0)},
			wantErr:     "failed to execute incremental query",
		},
		{
			name: "a row the server cannot compute fails the read after the rows before it",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER(9) PRIMARY KEY, SHARE_OF NUMBER GENERATED ALWAYS AS (1/(ID-30)) VIRTUAL)`,
				`INSERT INTO ORDERS (ID) SELECT LEVEL FROM dual CONNECT BY LEVEL <= 30`,
			},
			cursorField: "ID",
			saved:       map[string]any{"ID": int32(0)},
			// go-ora fetches 25 rows at a time
			wantRead: 25,
			wantErr:  "ORA-01476",
		},
		{
			name: "a whole number past 64 bits fails the read",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER(9) PRIMARY KEY, TOTAL INTEGER)`,
				`INSERT INTO ORDERS VALUES (1, 100000000000000000000)`,
			},
			cursorField: "ID",
			saved:       map[string]any{"ID": int32(0)},
			wantErr:     "failed to scan record",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			driver, stream := testOracleTable(t, tc.statements, "ORDERS")
			syncIncrementally(driver, stream, tc.cursorField, tc.saved)

			var records []map[string]any
			err := driver.StreamIncrementalChanges(t.Context(), stream, func(_ context.Context, record map[string]any, _ int64) error {
				records = append(records, record)
				if tc.failWrite {
					return errors.New("writer closed")
				}
				return nil
			})

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Len(t, records, tc.wantRead)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.wantRecords, records)
		})
	}
}

func TestOracleFetchMaxCursorValues(t *testing.T) {
	orders := []string{
		`CREATE TABLE ORDERS (ID NUMBER(9), UPDATED TIMESTAMP, CREATED DATE, SEEN TIMESTAMP WITH TIME ZONE, SEEN_LOCAL TIMESTAMP WITH LOCAL TIME ZONE)`,
		`INSERT INTO ORDERS VALUES (1, TIMESTAMP '2024-01-01 00:00:00', DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00 +00:00', TIMESTAMP '2024-01-01 00:00:00 +00:00')`,
		`INSERT INTO ORDERS VALUES (2, TIMESTAMP '2024-01-02 03:04:05.000006', TO_DATE('2024-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS'),
			TIMESTAMP '2024-01-02 03:04:05.000006 +02:00', TIMESTAMP '2024-01-02 03:04:05.000006 +02:00')`,
	}

	testCases := []struct {
		name        string
		statements  []string
		cursorField string
		// source is the table to read, ORDERS by default
		source        string
		wantPrimary   any
		wantSecondary any
		wantErr       string
	}{
		{
			name:        "a TIMESTAMP keeps its wall clock, as UTC",
			statements:  orders,
			cursorField: "UPDATED",
			wantPrimary: time.Date(2024, 1, 2, 3, 4, 5, 6000, time.UTC),
		},
		{
			name:        "a TIMESTAMP WITH TIME ZONE becomes the same instant in UTC",
			statements:  orders,
			cursorField: "SEEN",
			wantPrimary: time.Date(2024, 1, 2, 1, 4, 5, 6000, time.UTC),
		},
		{
			name:        "a TIMESTAMP WITH LOCAL TIME ZONE becomes the same instant in UTC",
			statements:  orders,
			cursorField: "SEEN_LOCAL",
			wantPrimary: time.Date(2024, 1, 2, 1, 4, 5, 6000, time.UTC),
		},
		{
			name:          "both cursors of a pair keep their wall clock",
			statements:    orders,
			cursorField:   "CREATED:UPDATED",
			wantPrimary:   time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC),
			wantSecondary: time.Date(2024, 1, 2, 3, 4, 5, 6000, time.UTC),
		},
		{
			name:        "a NUMBER stays the text go-ora reads",
			statements:  orders,
			cursorField: "ID",
			wantPrimary: "2",
		},
		{
			name:        "an empty table has no cursor value",
			statements:  orders[:1],
			cursorField: "UPDATED",
		},
		{
			name:        "a synonym has no column types to look up, so its maximum stays as read",
			statements:  append(orders, `CREATE SYNONYM ORDERS_SYNONYM FOR ORDERS`),
			source:      "ORDERS_SYNONYM",
			cursorField: "UPDATED",
			wantPrimary: time.Date(2024, 1, 2, 3, 4, 5, 6000, serverLocation),
		},
		{
			name:        "a table that is gone fails",
			statements:  orders,
			source:      "GONE",
			cursorField: "UPDATED",
			wantErr:     "ORA-00942",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			driver, stream := testOracleTable(t, tc.statements, "ORDERS")
			syncIncrementally(driver, stream, tc.cursorField, nil)
			if tc.source != "" {
				stream.Stream.Name = tc.source
			}

			primary, secondary, err := driver.FetchMaxCursorValues(t.Context(), stream)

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
