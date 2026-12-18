package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newStrictMockDB2 fails the test on a query sent out of turn: plain sqlmock only returns that
// error to the driver, which can read it as the end of the table.
func newStrictMockDB2(t *testing.T) (*DB2, sqlmock.Sqlmock) {
	t.Helper()
	strict := sqlmock.QueryMatcherFunc(func(expectedSQL, actualSQL string) error {
		err := sqlmock.QueryMatcherEqual.Match(expectedSQL, actualSQL)
		assert.NoError(t, err, "query sent out of turn")
		return err
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(strict))
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
	})
	return &DB2{client: sqlx.NewDb(db, "sqlmock"), config: &Config{Database: "TESTDB"}}, mock
}

// db2ChunkTestDestination is the fake destination TestDB2GetOrSplitChunks builds its pool on.
const db2ChunkTestDestination types.DestinationType = "db2_chunk_test"

// db2ChunkTestWriter only passes the pool's destination check; chunking writes nothing.
type db2ChunkTestWriter struct {
	destination.Writer
}

func (db2ChunkTestWriter) Check(context.Context) error { return nil }

func TestDB2GetOrSplitChunks(t *testing.T) {
	ordersStream := func(primaryKeys ...string) *types.ConfiguredStream {
		stream := types.NewStream("ORDERS", "SALES", nil)
		for _, key := range primaryKeys {
			stream.WithPrimaryKey(key)
		}
		return stream.Wrap(0)
	}
	byID := ordersStream("ID")
	withoutKey := ordersStream()
	connectionLost := errors.New("SQL30081N: a communication error has been detected")
	rowCount := func(mock sqlmock.Sqlmock, stream types.StreamInterface, rows int64) {
		mock.ExpectQuery(jdbc.DB2ApproxRowCountQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"card"}).AddRow(rows))
	}
	// 100 orders numbered from 1
	orders := []string{
		`CREATE TABLE "%[1]s".ORDERS (ID INTEGER NOT NULL PRIMARY KEY, NOTE VARCHAR(40))`,
		`INSERT INTO "%[1]s".ORDERS (ID, NOTE) WITH SEQ (N) AS (SELECT 1 FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT N + 1 FROM SEQ WHERE N < 100) SELECT N, 'order note' FROM SEQ`,
	}
	ordersStats := `CALL SYSPROC.ADMIN_CMD('RUNSTATS ON TABLE "%[1]s"."ORDERS" AND INDEXES ALL')`

	testCases := []struct {
		name string
		// statements seed a table on the DB2 server, which the case splits and then reads chunk by chunk
		statements  []string
		table       string
		chunkColumn string
		key         []string
		// chunkBytes replaces the parquet file size a chunk is cut to
		chunkBytes int64
		// expect scripts a mock server instead, which splits stream, for a connection lost at one query
		stream *types.ConfiguredStream
		expect func(mock sqlmock.Sqlmock)
		// wantCount is how many chunks the table splits into, and wantRows how many rows they read, each exactly once
		wantCount  int
		wantRows   int
		wantToSync int64
		wantErr    string
	}{
		{
			name:       "a keyed table splits into key ranges that read every row once",
			statements: append(orders, ordersStats),
			table:      "ORDERS",
			key:        []string{"ID"},
			chunkBytes: 400,
			wantCount:  8,
			wantRows:   100,
			wantToSync: 100,
		},
		{
			name: "a composite key splits on every key part",
			statements: []string{
				`CREATE TABLE "%[1]s".ORDERS (ID INTEGER NOT NULL, REGION VARCHAR(8) NOT NULL, PRIMARY KEY (ID, REGION))`,
				`INSERT INTO "%[1]s".ORDERS (ID, REGION) WITH SEQ (N) AS (SELECT 0 FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT N + 1 FROM SEQ WHERE N < 99) SELECT N / 2, CASE MOD(N, 2) WHEN 0 THEN 'EU' ELSE 'US' END FROM SEQ`,
				ordersStats,
			},
			table:      "ORDERS",
			key:        []string{"ID", "REGION"},
			chunkBytes: 400,
			wantCount:  6,
			wantRows:   100,
			wantToSync: 100,
		},
		{
			name: "a chunk column splits the table in place of its key",
			statements: []string{
				`CREATE TABLE "%[1]s".ORDERS (ID INTEGER NOT NULL PRIMARY KEY, SEQ INTEGER NOT NULL)`,
				`INSERT INTO "%[1]s".ORDERS (ID, SEQ) WITH SEQ (N) AS (SELECT 1 FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT N + 1 FROM SEQ WHERE N < 100) SELECT N, 1000 - N FROM SEQ`,
				ordersStats,
			},
			table:       "ORDERS",
			chunkColumn: "SEQ",
			key:         []string{"ID"},
			chunkBytes:  400,
			wantCount:   6,
			wantRows:    100,
			wantToSync:  100,
		},
		{
			name: "a table without a key splits into row id ranges that read every row once",
			statements: []string{
				`CREATE TABLE "%[1]s".EVENTS (ID INTEGER NOT NULL, PAYLOAD CHAR(200))`,
				`INSERT INTO "%[1]s".EVENTS (ID, PAYLOAD) WITH SEQ (N) AS (SELECT 1 FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT N + 1 FROM SEQ WHERE N < 100) SELECT N, 'event payload' FROM SEQ`,
				`CALL SYSPROC.ADMIN_CMD('RUNSTATS ON TABLE "%[1]s"."EVENTS"')`,
			},
			table:      "EVENTS",
			key:        []string{"ID"},
			chunkBytes: 4096,
			wantCount:  7,
			wantRows:   100,
			wantToSync: 100,
		},
		{
			name:       "a keyed table emptied since its statistics has no chunks",
			statements: append(orders, ordersStats, `DELETE FROM "%[1]s".ORDERS`),
			table:      "ORDERS",
			wantToSync: 100,
		},
		{
			name:       "an empty table has no chunks",
			statements: orders[:1],
			table:      "ORDERS",
		},
		{
			name:       "a table with rows but no statistics asks for RUNSTATS",
			statements: orders,
			table:      "ORDERS",
			wantErr:    "Please run CLP command:\tRUNSTATS ON TABLE",
		},
		{
			name:       "a table that is gone fails the split",
			statements: orders,
			table:      "GONE",
			wantErr:    "failed to get approx row count",
		},
		{
			name:        "a chunk column the table does not have fails the split",
			statements:  append(orders, ordersStats),
			table:       "ORDERS",
			chunkColumn: "GONE",
			wantToSync:  100,
			wantErr:     "failed to get table extremes",
		},
		{
			name:   "a connection lost at the check for rows fails the split",
			stream: byID,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, byID, -1)
				mock.ExpectQuery(jdbc.DB2TableStatsExistQuery(byID)).WillReturnError(connectionLost)
			},
			wantErr: "failed to check if table has rows",
		},
		{
			name:   "a connection lost at the average row size fails the split",
			stream: byID,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, byID, 1000)
				mock.ExpectQuery(jdbc.DB2AvgRowSizeQuery(byID)).WillReturnError(connectionLost)
			},
			wantToSync: 1000,
			wantErr:    "failed to get avg row size",
		},
		{
			name:   "a connection lost at the row id range fails the split",
			stream: withoutKey,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, withoutKey, 1000)
				mock.ExpectQuery(jdbc.DB2MinMaxRidQuery(withoutKey)).WillReturnError(connectionLost)
			},
			wantToSync: 1000,
			wantErr:    "failed to get the min and max rid",
		},
		{
			name:   "a connection lost at the page statistics fails the split",
			stream: withoutKey,
			expect: func(mock sqlmock.Sqlmock) {
				rowCount(mock, withoutKey, 1000)
				mock.ExpectQuery(jdbc.DB2MinMaxRidQuery(withoutKey)).WillReturnRows(sqlmock.NewRows([]string{"min_rid", "max_rid"}).AddRow(int64(0), int64(100)))
				mock.ExpectQuery(jdbc.DB2PageStatsQuery(withoutKey)).WillReturnError(connectionLost)
			},
			wantToSync: 1000,
			wantErr:    "failed to get the page size and number of pages",
		},
	}

	destination.RegisteredWriters[db2ChunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return db2ChunkTestWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, db2ChunkTestDestination) })

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.chunkBytes != 0 {
				defaultBytes := constants.EffectiveParquetSize
				constants.EffectiveParquetSize = tc.chunkBytes
				t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })
			}
			var driver *DB2
			stream := tc.stream
			if tc.expect != nil {
				var mock sqlmock.Sqlmock
				driver, mock = newStrictMockDB2(t)
				tc.expect(mock)
			} else {
				var schema string
				driver, schema = testDB2(t)
				execInSchema(t, driver, schema, tc.statements...)
				discovered, err := driver.ProduceSchema(t.Context(), types.StreamID{Namespace: schema, Name: tc.table})
				require.NoError(t, err)
				stream = discovered.Wrap(0)
				stream.StreamMetadata.ChunkColumn = tc.chunkColumn
			}
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: db2ChunkTestDestination}, nil, 1)
			require.NoError(t, err)

			chunks, err := driver.GetOrSplitChunks(t.Context(), pool, stream)

			assert.Equal(t, tc.wantToSync, pool.GetStats().TotalRecordsToSync.Load(), "records to sync come from the table statistics")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantCount, chunks.Len())
			reads := map[string]int{}
			for _, chunk := range chunks.Array() {
				err := driver.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, record map[string]any, _ int64) error {
					values := make([]string, len(tc.key))
					for i, column := range tc.key {
						values[i] = fmt.Sprint(record[column])
					}
					reads[strings.Join(values, ",")]++
					return nil
				})
				require.NoError(t, err, "chunk %v", chunk)
			}
			for key, count := range reads {
				assert.Equal(t, 1, count, "row %s read by more than one chunk", key)
			}
			assert.Len(t, reads, tc.wantRows, "distinct rows read")
		})
	}
}

// db2ReadRow is one record a read hands over, with the source bytes it reports for it.
type db2ReadRow struct {
	Record map[string]any
	Bytes  int64
}

func TestDB2ChunkIterator(t *testing.T) {
	decimal := func(precision, scale int64, text string) typeutils.Decimal {
		value, err := typeutils.ReformatDecimal(types.NumericOf(precision, scale), text)
		require.NoError(t, err)
		return value
	}
	orders := []string{
		`CREATE TABLE "%[1]s".ORDERS (ID INTEGER NOT NULL PRIMARY KEY, NOTE VARCHAR(20), SEQ INTEGER, UPDATED INTEGER)`,
		`INSERT INTO "%[1]s".ORDERS VALUES (1, 'a', 50, 10), (2, 'b', 40, 20), (3, 'c', 30, 30), (4, 'd', 20, NULL), (5, 'e', 10, 40)`,
	}
	order := func(id int32, note string, seq int32, updated any) db2ReadRow {
		// INTEGER counts 4 bytes, VARCHAR its length, NULL nothing
		bytes := int64(4 + len(note) + 4)
		if updated != nil {
			bytes += 4
		}
		return db2ReadRow{
			Record: map[string]any{"ID": id, "NOTE": note, "SEQ": seq, "UPDATED": updated},
			Bytes:  bytes,
		}
	}
	documents := []string{
		`CREATE TABLE "%[1]s".DOCUMENTS (ID INTEGER NOT NULL PRIMARY KEY, BODY CLOB(1K), WIDE DBCLOB(1K), TREE XML)`,
		`INSERT INTO "%[1]s".DOCUMENTS VALUES (1, 'clob text', DBCLOB('dbclob text'), XMLPARSE(DOCUMENT '<doc>x</doc>')), (2, NULL, NULL, NULL)`,
	}
	ratios := []string{
		`CREATE TABLE "%[1]s".RATIOS (ID INTEGER NOT NULL PRIMARY KEY, DIVISOR INTEGER)`,
		`INSERT INTO "%[1]s".RATIOS VALUES (1, 1), (2, 0)`,
		`CREATE VIEW "%[1]s".QUOTIENTS AS SELECT ID, 10 / DIVISOR AS QUOTIENT FROM "%[1]s".RATIOS`,
		`CREATE VIEW "%[1]s".QUOTIENT_DOCUMENTS AS SELECT ID, 10 / DIVISOR AS QUOTIENT, CLOB('note') AS BODY FROM "%[1]s".RATIOS`,
	}
	errStop := errors.New("destination refused the record")

	testCases := []struct {
		name       string
		statements []string
		// afterDiscover runs once the stream is discovered, so the stream predates it
		afterDiscover []string
		table         string
		// stream edits the discovered stream into the one the case reads
		stream func(stream *types.ConfiguredStream)
		// cursor is the saved state of an incremental stream
		cursor map[string]any
		chunk  types.Chunk
		// interrupt, when set, is what handling the first record does instead of keeping it
		interrupt func(cancel context.CancelFunc) error
		canceled  bool
		wantRows  []db2ReadRow
		wantErr   string
		wantErrIs error
	}{
		{
			name: "every DB2 type reads back as its OLake value and counts its DB2 storage bytes",
			statements: []string{
				`CREATE TABLE "%[1]s".ALL_TYPES (ID INTEGER NOT NULL PRIMARY KEY,
					C_SMALLINT SMALLINT, C_INTEGER INTEGER, C_BIGINT BIGINT, C_REAL REAL, C_DOUBLE DOUBLE, C_FLOAT FLOAT,
					C_DECIMAL DECIMAL(10, 2), C_NUMERIC NUMERIC(5, 0), C_DECFLOAT DECFLOAT(16), C_BOOLEAN BOOLEAN,
					C_CHAR CHAR(5), C_VARCHAR VARCHAR(20), C_LONG_VARCHAR LONG VARCHAR,
					C_GRAPHIC GRAPHIC(3), C_VARGRAPHIC VARGRAPHIC(10), C_LONG_VARGRAPHIC LONG VARGRAPHIC,
					C_BINARY BINARY(2), C_VARBINARY VARBINARY(8), C_BLOB BLOB(64),
					C_DATE DATE, C_TIME TIME, C_TIMESTAMP TIMESTAMP)`,
				`INSERT INTO "%[1]s".ALL_TYPES VALUES (1,
					-32768, 2147483647, 9223372036854775807, 1.5, 2.25, -0.5,
					12345678.91, 12345, 123.45, TRUE,
					'ab', 'hello', 'long text',
					GRAPHIC('xyz'), VARGRAPHIC('vg'), VARGRAPHIC('lvg'),
					BX'4142', BX'4344', BLOB(BX'4546'),
					'2023-01-31', '13:45:30', '2023-01-31-13.45.30.123456')`,
				`INSERT INTO "%[1]s".ALL_TYPES (ID) VALUES (2)`,
			},
			table: "ALL_TYPES",
			chunk: types.Chunk{Min: "1", Max: nil},
			wantRows: []db2ReadRow{
				{
					Record: map[string]any{
						"ID":                int32(1),
						"C_SMALLINT":        int32(-32768),
						"C_INTEGER":         int32(2147483647),
						"C_BIGINT":          int64(9223372036854775807),
						"C_REAL":            float32(1.5),
						"C_DOUBLE":          float64(2.25),
						"C_FLOAT":           float64(-0.5),
						"C_DECIMAL":         decimal(10, 2, "12345678.91"),
						"C_NUMERIC":         decimal(5, 0, "12345"),
						"C_DECFLOAT":        "123.45",
						"C_BOOLEAN":         true,
						"C_CHAR":            "ab",
						"C_VARCHAR":         "hello",
						"C_LONG_VARCHAR":    "long text",
						"C_GRAPHIC":         "xyz",
						"C_VARGRAPHIC":      "vg",
						"C_LONG_VARGRAPHIC": "lvg",
						"C_BINARY":          "AB",
						"C_VARBINARY":       "CD",
						"C_BLOB":            "EF",
						"C_DATE":            time.Date(2023, 1, 31, 0, 0, 0, 0, time.UTC),
						"C_TIME":            "13:45:30",
						"C_TIMESTAMP":       time.Date(2023, 1, 31, 13, 45, 30, 123456000, time.UTC),
					},
					// fixed widths: 4+2+4+8, 4+8+8, 1, 4+3+10; the rest their text: 11+5+6, 5+5+9, 3+2+3, 2+2+2
					Bytes: 111,
				},
				{
					Record: map[string]any{
						"ID":                int32(2),
						"C_SMALLINT":        nil,
						"C_INTEGER":         nil,
						"C_BIGINT":          nil,
						"C_REAL":            nil,
						"C_DOUBLE":          nil,
						"C_FLOAT":           nil,
						"C_DECIMAL":         nil,
						"C_NUMERIC":         nil,
						"C_DECFLOAT":        nil,
						"C_BOOLEAN":         nil,
						"C_CHAR":            nil,
						"C_VARCHAR":         nil,
						"C_LONG_VARCHAR":    nil,
						"C_GRAPHIC":         nil,
						"C_VARGRAPHIC":      nil,
						"C_LONG_VARGRAPHIC": nil,
						"C_BINARY":          nil,
						"C_VARBINARY":       nil,
						"C_BLOB":            nil,
						"C_DATE":            nil,
						"C_TIME":            nil,
						"C_TIMESTAMP":       nil,
					},
					Bytes: 4,
				},
			},
		},
		{
			name:       "lob and xml columns read row by row",
			statements: documents,
			table:      "DOCUMENTS",
			chunk:      types.Chunk{Min: "1", Max: nil},
			wantRows: []db2ReadRow{
				{
					Record: map[string]any{
						"ID":   int32(1),
						"BODY": "clob text",
						"WIDE": "dbclob text",
						"TREE": `<?xml version="1.0" encoding="UTF-8" ?><doc>x</doc>`,
					},
					Bytes: 4 + 9 + 11 + int64(len(`<?xml version="1.0" encoding="UTF-8" ?><doc>x</doc>`)),
				},
				{
					Record: map[string]any{"ID": int32(2), "BODY": nil, "WIDE": nil, "TREE": nil},
					Bytes:  4,
				},
			},
		},
		{
			name:       "a key range chunk reads from its min up to, not including, its max",
			statements: orders,
			table:      "ORDERS",
			chunk:      types.Chunk{Min: "2", Max: "4"},
			wantRows: []db2ReadRow{
				order(2, "b", 40, int32(20)),
				order(3, "c", 30, int32(30)),
			},
		},
		{
			name:       "a chunk column bounds the chunk in place of the key",
			statements: orders,
			table:      "ORDERS",
			stream: func(stream *types.ConfiguredStream) {
				stream.StreamMetadata.ChunkColumn = "SEQ"
			},
			chunk: types.Chunk{Min: nil, Max: "30"},
			wantRows: []db2ReadRow{
				order(4, "d", 20, nil),
				order(5, "e", 10, int32(40)),
			},
		},
		{
			name: "a table without a key reads by row id range",
			statements: []string{
				`CREATE TABLE "%[1]s".EVENTS (ID INTEGER NOT NULL, NOTE VARCHAR(20))`,
				`INSERT INTO "%[1]s".EVENTS VALUES (1, 'x'), (2, 'y')`,
			},
			table: "EVENTS",
			chunk: types.Chunk{Min: int64(0), Max: int64(math.MaxInt64)},
			wantRows: []db2ReadRow{
				{
					Record: map[string]any{"ID": int32(1), "NOTE": "x"},
					Bytes:  5,
				},
				{
					Record: map[string]any{"ID": int32(2), "NOTE": "y"},
					Bytes:  5,
				},
			},
		},
		{
			name:       "an incremental stream's backfill leaves rows past the saved cursor to the incremental sync",
			statements: orders,
			table:      "ORDERS",
			stream: func(stream *types.ConfiguredStream) {
				stream.Stream.SyncMode = types.INCREMENTAL
				stream.Stream.CursorField = "UPDATED"
			},
			cursor: map[string]any{"UPDATED": 20},
			chunk:  types.Chunk{Min: "1", Max: nil},
			wantRows: []db2ReadRow{
				order(1, "a", 50, int32(10)),
				order(2, "b", 40, int32(20)),
				order(4, "d", 20, nil),
			},
		},
		{
			name:       "a filter keeps only the rows it matches",
			statements: orders,
			table:      "ORDERS",
			stream: func(stream *types.ConfiguredStream) {
				stream.StreamMetadata.Filter = `NOTE = "b"`
			},
			chunk: types.Chunk{Min: "1", Max: nil},
			wantRows: []db2ReadRow{
				order(2, "b", 40, int32(20)),
			},
		},
		{
			name: "rows past one fetch block are each read once",
			statements: []string{
				`CREATE TABLE "%[1]s".BULK (ID INTEGER NOT NULL PRIMARY KEY, NOTE VARCHAR(8))`,
				`INSERT INTO "%[1]s".BULK (ID, NOTE) WITH SEQ (N) AS (SELECT 1 FROM SYSIBM.SYSDUMMY1 UNION ALL SELECT N + 1 FROM SEQ WHERE N < 450) SELECT N, 'bulk' FROM SEQ`,
			},
			table: "BULK",
			chunk: types.Chunk{Min: "1", Max: nil},
			wantRows: func() []db2ReadRow {
				rows := make([]db2ReadRow, 0, 450)
				for id := range int32(450) {
					rows = append(rows, db2ReadRow{Record: map[string]any{"ID": id + 1, "NOTE": "bulk"}, Bytes: 8})
				}
				return rows
			}(),
		},
		{
			name:       "a record the handler refuses stops the read with its error",
			statements: orders,
			table:      "ORDERS",
			chunk:      types.Chunk{Min: "1", Max: nil},
			interrupt: func(context.CancelFunc) error {
				return errStop
			},
			wantErrIs: errStop,
		},
		{
			name:       "a record the handler refuses stops a row by row read with its error",
			statements: documents,
			table:      "DOCUMENTS",
			chunk:      types.Chunk{Min: "1", Max: nil},
			interrupt: func(context.CancelFunc) error {
				return errStop
			},
			wantErrIs: errStop,
		},
		{
			name:       "a row by row read canceled midway stops with the cancellation",
			statements: documents,
			table:      "DOCUMENTS",
			chunk:      types.Chunk{Min: "1", Max: nil},
			interrupt: func(cancel context.CancelFunc) error {
				cancel()
				return nil
			},
			wantErrIs: context.Canceled,
		},
		{
			name:       "a read canceled before it starts queries nothing",
			statements: orders,
			table:      "ORDERS",
			chunk:      types.Chunk{Min: "1", Max: nil},
			canceled:   true,
			wantErr:    "acquire conn",
			wantErrIs:  context.Canceled,
		},
		{
			name:       "a row that fails to compute fails the read",
			statements: ratios,
			table:      "QUOTIENTS",
			stream: func(stream *types.ConfiguredStream) {
				stream.StreamMetadata.ChunkColumn = "ID"
			},
			chunk:   types.Chunk{Min: "1", Max: nil},
			wantErr: "22012",
		},
		{
			name:       "a row that fails to compute fails a row by row read",
			statements: ratios,
			table:      "QUOTIENT_DOCUMENTS",
			stream: func(stream *types.ConfiguredStream) {
				stream.StreamMetadata.ChunkColumn = "ID"
			},
			chunk:   types.Chunk{Min: "1", Max: nil},
			wantErr: "22012",
		},
		{
			name:          "a table dropped since discover fails the read",
			statements:    orders,
			afterDiscover: []string{`DROP TABLE "%[1]s".ORDERS`},
			table:         "ORDERS",
			chunk:         types.Chunk{Min: "1", Max: nil},
			wantErr:       "readBatchConcurrent: query",
		},
		{
			name:       "a filter that does not parse fails before reading",
			statements: orders,
			table:      "ORDERS",
			stream: func(stream *types.ConfiguredStream) {
				stream.StreamMetadata.Filter = "NOTE LIKE b"
			},
			chunk:   types.Chunk{Min: "1", Max: nil},
			wantErr: "failed to parse filter during chunk iteration",
		},
		{
			name:       "a cursor the schema lacks fails the threshold filter",
			statements: orders,
			table:      "ORDERS",
			stream: func(stream *types.ConfiguredStream) {
				stream.Stream.SyncMode = types.INCREMENTAL
				stream.Stream.CursorField = "MISSING"
			},
			cursor:  map[string]any{"MISSING": 20},
			chunk:   types.Chunk{Min: "1", Max: nil},
			wantErr: "failed to set threshold filter",
		},
		{
			// without statements the case reads through sqlmock, whose connections are not the forked driver's
			name:    "a connection go_ibm_db did not open fails the read",
			table:   "ORDERS",
			chunk:   types.Chunk{Min: nil, Max: nil},
			wantErr: "not a *go_ibm_db.Conn",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			driver, stream, schema := db2ChunkIteratorStream(t, tc.statements, tc.afterDiscover, tc.table)
			if tc.stream != nil {
				tc.stream(stream)
			}
			driver.SetupState(db2CursorState(schema, tc.table, tc.cursor))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var rows []db2ReadRow
			err := driver.ChunkIterator(ctx, stream, tc.chunk, func(_ context.Context, record map[string]any, bytes int64) error {
				if tc.interrupt != nil {
					return tc.interrupt(cancel)
				}
				rows = append(rows, db2ReadRow{Record: record, Bytes: bytes})
				return nil
			})

			if tc.wantErr != "" || tc.wantErrIs != nil {
				require.Error(t, err)
				assert.ErrorContains(t, err, tc.wantErr)
				if tc.wantErrIs != nil {
					assert.ErrorIs(t, err, tc.wantErrIs)
				}
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.wantRows, rows)
		})
	}
}

// db2ChunkIteratorStream discovers the table the statements create in the test's own schema,
// or, with no statements, builds the stream by hand on a sqlmock driver.
func db2ChunkIteratorStream(t *testing.T, statements, afterDiscover []string, table string) (*DB2, *types.ConfiguredStream, string) {
	t.Helper()
	if statements == nil {
		driver, _ := newStrictMockDB2(t)
		return driver, types.NewStream(table, "SALES", nil).Wrap(0), "SALES"
	}
	driver, schema := testDB2(t)
	execInSchema(t, driver, schema, statements...)
	discovered, err := driver.ProduceSchema(t.Context(), types.StreamID{Namespace: schema, Name: table})
	require.NoError(t, err)
	execInSchema(t, driver, schema, afterDiscover...)
	return driver, discovered.Wrap(0), schema
}

// db2CursorState is a state holding the given saved cursors for one table.
func db2CursorState(schema, table string, cursors map[string]any) *types.State {
	state := &types.State{Type: types.StreamType, RWMutex: &sync.RWMutex{}}
	if len(cursors) > 0 {
		streamState := &types.StreamState{Stream: table, Namespace: schema}
		for field, value := range cursors {
			streamState.State.Store(field, value)
		}
		state.Streams = []*types.StreamState{streamState}
	}
	return state
}
