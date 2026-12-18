package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/drivers/oracle/internal/oracletest"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/typeutils"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// oracleTestTask stands in for the DBMS_PARALLEL_EXECUTE task name, which carries the clock.
const oracleTestTask = "chunk_SALES_ORDERS_TASK"

var oracleTaskName = regexp.MustCompile(`chunk_SALES_ORDERS_\d{14}\.\d{6}`)

// newStrictMockOracle fails the test on a query sent out of turn: plain sqlmock only returns that
// error to the driver, and a chunking fallback would hide it.
func newStrictMockOracle(t *testing.T) (*Oracle, sqlmock.Sqlmock) {
	t.Helper()
	strict := sqlmock.QueryMatcherFunc(func(expectedSQL, actualSQL string) error {
		err := sqlmock.QueryMatcherEqual.Match(expectedSQL, oracleTaskName.ReplaceAllString(actualSQL, oracleTestTask))
		assert.NoError(t, err, "query sent out of turn")
		return err
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(strict))
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
	})
	return &Oracle{client: sqlx.NewDb(db, "sqlmock"), config: &Config{}}, mock
}

// oracleChunkTestDestination is the fake destination TestOracleGetOrSplitChunks builds its pool on.
const oracleChunkTestDestination types.DestinationType = "oracle_chunk_test"

// oracleChunkTestWriter only passes the pool's destination check; chunking writes nothing.
type oracleChunkTestWriter struct {
	destination.Writer
}

func (oracleChunkTestWriter) Check(context.Context) error { return nil }

func TestOracleGetOrSplitChunks(t *testing.T) {
	// two of the server's blocks fill a chunk, so the seeded rows of 1KB span several
	defer func(size int64) { constants.EffectiveParquetSize = size }(constants.EffectiveParquetSize)
	constants.EffectiveParquetSize = 2 * 8192
	orders := func(rows int) []string {
		return []string{
			`CREATE TABLE ORDERS (ID NUMBER PRIMARY KEY, PAD CHAR(1000))`,
			fmt.Sprintf(`INSERT INTO ORDERS SELECT LEVEL, 'x' FROM dual CONNECT BY LEVEL <= %d`, rows),
		}
	}
	gatherStats := `BEGIN DBMS_STATS.GATHER_TABLE_STATS('"' || USER || '"', 'ORDERS'); END;`
	// a name of the user's own hides the public package from them, as a revoked grant does
	hidePackage := `CREATE SYNONYM DBMS_PARALLEL_EXECUTE FOR REVOKED`

	stream := types.NewStream("ORDERS", "SALES", nil).Wrap(0)
	connectionLost := errors.New("ORA-03113: end-of-file on communication channel")
	// rowsPerChunk is a chunk's rows when the statistics give no row size, which then counts as 300 bytes
	rowsPerChunk := int64(math.Ceil(float64(constants.EffectiveParquetSize) / 300))
	tableHasRows := func(mock sqlmock.Sqlmock, approxRows int64) {
		mock.ExpectQuery(jdbc.OracleTableRowStatsQuery()).WithArgs("SALES", "ORDERS").WillReturnRows(sqlmock.NewRows([]string{"num_rows", "avg_row_len"}).AddRow(approxRows, 300))
		mock.ExpectQuery(jdbc.OracleEmptyCheckQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
		mock.ExpectQuery(jdbc.OracleBlockSizeQuery()).WillReturnRows(sqlmock.NewRows([]string{"block_size"}).AddRow(8192))
	}
	chunksCreated := func(mock sqlmock.Sqlmock) {
		mock.ExpectExec(jdbc.OracleTaskCreationQuery(oracleTestTask)).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec(jdbc.OracleChunkCreationQuery(stream, 2, oracleTestTask)).WillReturnResult(sqlmock.NewResult(0, 0))
	}
	walkTable := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery(jdbc.OracleMinMaxRowIDQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow("AAA", "AAZ"))
		mock.ExpectQuery(jdbc.NextRowIDQuery(stream, "AAA", rowsPerChunk)).WillReturnRows(sqlmock.NewRows([]string{"rowid", "row_count"}).AddRow("AAM", rowsPerChunk))
		mock.ExpectQuery(jdbc.NextRowIDQuery(stream, "AAM", rowsPerChunk)).WillReturnRows(sqlmock.NewRows([]string{"rowid", "row_count"}).AddRow("AAZ", 7))
	}
	walkedChunks := []types.Chunk{{Min: nil, Max: "AAA"}, {Min: "AAA", Max: "AAM"}, {Min: "AAM", Max: nil}}

	testCases := []struct {
		name string
		// statements create the table on the server, in the test user's own schema
		statements []string
		// source is what to split there, ORDERS by default
		source string
		// otherUser has a user who owns nothing split the table
		otherUser bool
		// sampled splits until Oracle's sample holds rows: that of a small table is all of its rows or none
		sampled bool
		// expect scripts a mock server instead, for a connection lost at one query
		expect func(mock sqlmock.Sqlmock)
		// wantToSync is the row count the table's statistics hold
		wantToSync int64
		// wantRows is how many rows reading every chunk returns, each ID once
		wantRows int
		// wantCount is how many chunks a fallback makes, or 0 when DBMS_PARALLEL_EXECUTE cuts the table between blocks
		wantCount int
		// wantChunks are the chunks of a mock server
		wantChunks []types.Chunk
		wantErr    string
	}{
		{
			// the test user's name is lower case, the case DBMS_PARALLEL_EXECUTE was suspected to find no chunks for
			name:       "DBMS_PARALLEL_EXECUTE chunks of a table in a lower-case schema cover every row once",
			statements: append(orders(2000), gatherStats),
			wantToSync: 2000,
			wantRows:   2000,
		},
		{
			name:       "a table without statistics is still chunked and read whole",
			statements: orders(2000),
			wantRows:   2000,
		},
		{
			name:       "a user who owns no table, and so no block size to look up, splits another user's table",
			statements: orders(2000),
			otherUser:  true,
			wantRows:   2000,
		},
		{
			name: "an empty table has no chunks",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER PRIMARY KEY)`,
			},
		},
		{
			name:       "without rights to DBMS_PARALLEL_EXECUTE, sampled rowids set the boundaries",
			statements: append(orders(2000), gatherStats, hidePackage),
			sampled:    true,
			wantToSync: 2000,
			wantRows:   2000,
			// 2000 rows of 1005 bytes are 118 chunks, and one more is open towards the table's start
			wantCount: 118 + 1,
		},
		{
			name: "a sample too small for the chunk count falls back to walking the table",
			statements: append(orders(20), hidePackage,
				`BEGIN DBMS_STATS.SET_TABLE_STATS('"' || USER || '"', 'ORDERS', numrows => 100000, numblks => 20000, avgrlen => 1005); END;`),
			wantToSync: 100000,
			wantRows:   20,
			// 17 rows reach from the first to the 17th, where the last chunk starts
			wantCount: 3,
		},
		{
			name:       "without rights and statistics the table is walked, 55 rows at a time",
			statements: append(orders(2000), hidePackage),
			wantRows:   2000,
			// each chunk ends at its 55th row, where the next one starts
			wantCount: 1 + 2000/54 + 1,
		},
		{
			name:       "a walk whose full chunk ends at the last row stops there, open-ended",
			statements: append(orders(1+2*54), hidePackage),
			wantRows:   1 + 2*54,
			wantCount:  1 + 2,
		},
		{
			name:       "a synonym, which DBMS_PARALLEL_EXECUTE refuses, is walked and leaves no task behind",
			statements: append(orders(200), `CREATE SYNONYM ORDERS_SYNONYM FOR ORDERS`),
			source:     "ORDERS_SYNONYM",
			wantRows:   200,
			wantCount:  1 + 200/54 + 1,
		},
		{
			name:       "a table that is gone fails the split",
			statements: orders(1),
			source:     "GONE",
			wantErr:    "failed to check for rows",
		},
		{
			// KNOWN BUG: its rows have logical rowids, which Oracle does not compare as strings
			name: "an index-organized table fails the split",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER PRIMARY KEY) ORGANIZATION INDEX`,
				`INSERT INTO ORDERS VALUES (1)`,
			},
			wantErr: "failed to get next row id",
		},
		{
			name: "a connection lost at the rowid range fails the split",
			expect: func(mock sqlmock.Sqlmock) {
				tableHasRows(mock, 0)
				mock.ExpectExec(jdbc.OracleTaskCreationQuery(oracleTestTask)).WillReturnError(connectionLost)
				mock.ExpectQuery(jdbc.OracleMinMaxRowIDQuery(stream)).WillReturnError(connectionLost)
			},
			wantErr: "failed to get min-max row id",
		},
		{
			name: "a connection lost at the sample falls back to walking the table",
			expect: func(mock sqlmock.Sqlmock) {
				tableHasRows(mock, 2*rowsPerChunk)
				mock.ExpectExec(jdbc.OracleTaskCreationQuery(oracleTestTask)).WillReturnError(connectionLost)
				mock.ExpectQuery(jdbc.SampleBlockBoundaryQuery(stream, utils.ComputeSamplePercent(2*rowsPerChunk, 2))).WillReturnError(connectionLost)
				walkTable(mock)
			},
			wantToSync: 2 * rowsPerChunk,
			wantChunks: walkedChunks,
		},
		{
			name: "a read error mid-sample falls back to walking the table",
			expect: func(mock sqlmock.Sqlmock) {
				tableHasRows(mock, 2*rowsPerChunk)
				mock.ExpectExec(jdbc.OracleTaskCreationQuery(oracleTestTask)).WillReturnError(connectionLost)
				mock.ExpectQuery(jdbc.SampleBlockBoundaryQuery(stream, utils.ComputeSamplePercent(2*rowsPerChunk, 2))).WillReturnRows(sqlmock.NewRows([]string{"rowid"}).
					AddRow("AAA").AddRow("AAC").AddRow("AAE").RowError(2, connectionLost))
				walkTable(mock)
			},
			wantToSync: 2 * rowsPerChunk,
			wantChunks: walkedChunks,
		},
		{
			name: "a failed chunk retrieval drops the task and falls back",
			expect: func(mock sqlmock.Sqlmock) {
				tableHasRows(mock, 0)
				chunksCreated(mock)
				mock.ExpectQuery(jdbc.OracleChunkRetrievalQuery(oracleTestTask)).WillReturnError(connectionLost)
				mock.ExpectExec(jdbc.OracleChunkTaskCleanerQuery(oracleTestTask)).WillReturnResult(sqlmock.NewResult(0, 0))
				walkTable(mock)
			},
			wantChunks: walkedChunks,
		},
		{
			name: "a failed task drop still returns the rowid chunks",
			expect: func(mock sqlmock.Sqlmock) {
				tableHasRows(mock, 0)
				chunksCreated(mock)
				mock.ExpectQuery(jdbc.OracleChunkRetrievalQuery(oracleTestTask)).WillReturnRows(sqlmock.NewRows([]string{"chunk_id", "start_rowid", "end_rowid"}).
					AddRow(1, "AAA", "AAB").
					AddRow(2, "AAC", "AAD"))
				mock.ExpectExec(jdbc.OracleChunkTaskCleanerQuery(oracleTestTask)).WillReturnError(connectionLost)
			},
			wantChunks: []types.Chunk{{Min: nil, Max: "AAA"}, {Min: "AAA", Max: "AAC"}, {Min: "AAC", Max: nil}},
		},
	}

	destination.RegisteredWriters[oracleChunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return oracleChunkTestWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, oracleChunkTestDestination) })

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var driver *Oracle
			split := stream
			if tc.expect != nil {
				var mock sqlmock.Sqlmock
				driver, mock = newStrictMockOracle(t)
				tc.expect(mock)
			} else {
				driver, split = testOracleTable(t, tc.statements, "ORDERS")
				if tc.source != "" {
					split.Stream.Name = tc.source
				}
				if tc.otherUser {
					driver, _ = testOracleTable(t, nil, "ORDERS")
					require.NoError(t, oracletest.Exec(t.Context(), fmt.Sprintf(`GRANT SELECT ON %q.ORDERS TO %q`, split.Namespace(), driver.config.Username)))
				}
			}

			var pool *destination.WriterPool
			var chunks *types.Set[types.Chunk]
			var err error
			for range utils.Ternary(tc.sampled, 40, 1).(int) {
				pool, err = destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: oracleChunkTestDestination}, nil, 1)
				require.NoError(t, err)
				chunks, err = driver.GetOrSplitChunks(t.Context(), pool, split)
				if err != nil || chunks.Len() == tc.wantCount {
					break
				}
			}

			assert.Equal(t, tc.wantToSync, pool.GetStats().TotalRecordsToSync.Load(), "records to sync come from the table statistics")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.expect != nil {
				assert.ElementsMatch(t, tc.wantChunks, chunks.Array())
				return
			}
			betweenBlocks := tc.wantCount == 0 && tc.wantRows > 0
			if !betweenBlocks {
				assert.Equal(t, tc.wantCount, chunks.Len())
			}
			reads := map[string]int{}
			for _, chunk := range chunks.Array() {
				if betweenBlocks && chunk.Min != nil {
					assert.Regexp(t, "AAA$", chunk.Min, "a chunk starts at the first row of a block")
				}
				require.NoError(t, driver.ChunkIterator(t.Context(), split, chunk, func(_ context.Context, record map[string]any, _ int64) error {
					reads[fmt.Sprint(record["ID"])]++
					return nil
				}))
			}
			assert.Len(t, reads, tc.wantRows)
			for id, count := range reads {
				assert.Equal(t, 1, count, "row %s is read once", id)
			}
			var tasks int
			require.NoError(t, driver.client.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM user_parallel_execute_tasks").Scan(&tasks))
			assert.Zero(t, tasks, "the chunking task is dropped")
		})
	}
}

func TestOracleChunkIterator(t *testing.T) {
	orders := []string{
		`CREATE TABLE ORDERS (ID NUMBER(9) PRIMARY KEY, UPDATED NUMBER(10), NOTE VARCHAR2(10))`,
		`INSERT INTO ORDERS VALUES (1, 10, 'first'), (2, 20, 'second'), (3, NULL, 'third'), (4, 40, 'fourth')`,
	}
	first := map[string]any{"ID": int32(1), "UPDATED": int64(10), "NOTE": "first"}
	second := map[string]any{"ID": int32(2), "UPDATED": int64(20), "NOTE": "second"}
	third := map[string]any{"ID": int32(3), "UPDATED": nil, "NOTE": "third"}
	fourth := map[string]any{"ID": int32(4), "UPDATED": int64(40), "NOTE": "fourth"}
	price, err := typeutils.ReformatDecimal(types.DecimalOf(10, 2), "12.50")
	require.NoError(t, err)
	// NUMBER(5,-2) rounds to hundreds, so its values are whole numbers of 7 digits
	rounded, err := typeutils.ReformatDecimal(types.DecimalOf(7, 0), "1200")
	require.NoError(t, err)

	testCases := []struct {
		name       string
		statements []string
		// from and to are the IDs of the rows whose rowids bound the chunk; 0 leaves that end open
		from int
		to   int
		// cursorField makes the sync incremental, with 20 saved as its cursor when the backfill started
		cursorField string
		filter      string
		canceled    bool
		// killed ends the driver's session on the server as each record arrives
		killed      bool
		wantRecords []map[string]any
		// wantRowBytes is each record's size on Oracle's disk, as the sync stats count it
		wantRowBytes []int64
		// wantRead is how many records arrive before a failure
		wantRead int
		wantErr  string
	}{
		{
			name:         "a chunk reads from its first rowid up to its last",
			statements:   orders,
			from:         2,
			to:           4,
			wantRecords:  []map[string]any{second, third},
			wantRowBytes: []int64{1 + 2 + 6, 1 + 5},
		},
		{
			name:         "a chunk without a first rowid reads from the table's start",
			statements:   orders,
			to:           2,
			wantRecords:  []map[string]any{first},
			wantRowBytes: []int64{1 + 2 + 5},
		},
		{
			name:         "a chunk without a last rowid reads to the table's end",
			statements:   orders,
			from:         4,
			wantRecords:  []map[string]any{fourth},
			wantRowBytes: []int64{1 + 2 + 6},
		},
		{
			name:         "an incremental chunk reads the rows up to the cursor saved before the backfill, and those without one",
			statements:   orders,
			from:         1,
			cursorField:  "UPDATED",
			wantRecords:  []map[string]any{first, second, third},
			wantRowBytes: []int64{1 + 2 + 5, 1 + 2 + 6, 1 + 5},
		},
		{
			name:         "a filter keeps the rows it matches",
			statements:   orders,
			from:         1,
			filter:       "ID > 3",
			wantRecords:  []map[string]any{fourth},
			wantRowBytes: []int64{1 + 2 + 6},
		},
		{
			name: "each column converts to its OLake value and counts at its Oracle width",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER(9), TOTAL NUMBER(18), PRICE NUMBER(10,2), ROUNDED NUMBER(5,-2), RATIO NUMBER, SCORE BINARY_DOUBLE,
					CREATED DATE, SHIPPED TIMESTAMP, SEEN TIMESTAMP WITH TIME ZONE, TERM INTERVAL YEAR TO MONTH, WAIT INTERVAL DAY TO SECOND,
					CODE CHAR(4), BODY CLOB, TAG RAW(4))`,
				`INSERT INTO ORDERS VALUES (1, 7, 12.5, 1234, 0.5, 0.25,
					TO_DATE('2024-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS'), TIMESTAMP '2024-01-02 03:04:05.000006', TIMESTAMP '2024-01-02 03:04:05.000006 +05:30',
					INTERVAL '1-2' YEAR TO MONTH, INTERVAL '1 02:03:04' DAY TO SECOND, 'ab', 'body', UTL_RAW.CAST_TO_RAW('raw'))`,
			},
			from: 1,
			wantRecords: []map[string]any{
				{
					"ID":      int32(1),
					"TOTAL":   int64(7),
					"PRICE":   price,
					"ROUNDED": rounded,
					"RATIO":   0.5,
					"SCORE":   0.25,
					// DATE and TIMESTAMP hold no zone, so they keep their wall clock whatever zone the server is in
					"CREATED": time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC),
					"SHIPPED": time.Date(2024, 1, 2, 3, 4, 5, 6000, time.UTC),
					"SEEN":    time.Date(2024, 1, 2, 3, 4, 5, 6000, time.FixedZone("+05:30", 5*60*60+30*60)),
					"TERM":    "+01-02",
					"WAIT":    "+01 02:03:04.000000",
					"CODE":    "ab  ",
					"BODY":    "body",
					"TAG":     "raw",
				},
			},
			// NUMBER, text and RAW count the value read; BINARY_DOUBLE, times and INTERVAL their fixed width
			wantRowBytes: []int64{1 + 1 + 4 + 4 + 3 + 8 + 7 + 11 + 11 + 5 + 11 + 4 + 4 + 3},
		},
		{
			name:         "records read before the session dies are kept",
			statements:   orders,
			from:         4,
			killed:       true,
			wantRecords:  []map[string]any{fourth},
			wantRowBytes: []int64{1 + 2 + 6},
		},
		{
			name: "a row the server cannot compute fails the chunk after the rows before it",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER(9) PRIMARY KEY, SHARE_OF NUMBER GENERATED ALWAYS AS (1/(ID-30)) VIRTUAL)`,
				`INSERT INTO ORDERS (ID) SELECT LEVEL FROM dual CONNECT BY LEVEL <= 30`,
			},
			from: 1,
			// go-ora fetches 25 rows at a time
			wantRead: 25,
			wantErr:  "ORA-01476",
		},
		{
			name:       "a chunk without rowids is refused",
			statements: orders,
			wantErr:    "failed to build chunk scan query",
		},
		{
			name:       "a canceled chunk fails",
			statements: orders,
			from:       1,
			canceled:   true,
			wantErr:    "failed to begin transaction",
		},
		{
			name:        "a cursor column the table does not have fails the chunk",
			statements:  orders,
			from:        1,
			cursorField: "GONE",
			wantErr:     "failed to set threshold filter",
		},
		{
			name:       "a filter that does not parse fails the chunk",
			statements: orders,
			from:       1,
			filter:     "ID ~ 1",
			wantErr:    "failed to parse filter during chunk iteration",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			driver, stream := testOracleTable(t, tc.statements, "ORDERS")
			stream.StreamMetadata.Filter = tc.filter
			if tc.cursorField != "" {
				syncIncrementally(driver, stream, tc.cursorField, map[string]any{tc.cursorField: int64(20)})
			}
			rowID := func(id int) any {
				if id == 0 {
					return nil
				}
				var rowID string
				require.NoError(t, driver.client.QueryRowContext(t.Context(), "SELECT ROWID FROM ORDERS WHERE ID = :1", id).Scan(&rowID))
				return rowID
			}
			chunk := types.Chunk{Min: rowID(tc.from), Max: rowID(tc.to)}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var records []map[string]any
			var rowBytes []int64
			err := driver.ChunkIterator(ctx, stream, chunk, func(_ context.Context, record map[string]any, size int64) error {
				records = append(records, record)
				rowBytes = append(rowBytes, size)
				if tc.killed {
					return oracletest.KillSessions(t.Context(), stream.Namespace())
				}
				return nil
			})

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Len(t, records, tc.wantRead)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantRecords, records)
			assert.Equal(t, tc.wantRowBytes, rowBytes)
		})
	}
}
