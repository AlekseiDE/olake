package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// chunkTestDestination is the fake destination TestMSSQLGetOrSplitChunks builds its WriterPool on.
const chunkTestDestination types.DestinationType = "mssql_chunk_test"

// chunkTestWriter only passes the pool's destination check; GetOrSplitChunks writes nothing.
type chunkTestWriter struct {
	destination.Writer
}

func (chunkTestWriter) Check(context.Context) error { return nil }

// newStrictMockMSSQL fails the test on a query sent out of turn. Plain sqlmock only returns that
// error to the driver, and a chunking fallback would hide it.
func newStrictMockMSSQL(t *testing.T) (*MSSQL, sqlmock.Sqlmock) {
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
	return &MSSQL{client: sqlx.NewDb(db, "sqlmock"), config: &Config{}}, mock
}

func TestMSSQLGetOrSplitChunks(t *testing.T) {
	// 200 rows of a kilobyte each fill enough pages for a sample of half of them to always find some
	rows := `(SELECT TOP 200 ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_columns) AS seq`
	orders := []string{
		`CREATE TABLE dbo.orders (id int PRIMARY KEY, created_at datetime2 NOT NULL, note char(900) NOT NULL)`,
		`INSERT INTO dbo.orders SELECT n, DATEADD(minute, -n, '2024-01-01'), 'order note' FROM ` + rows,
	}
	events := []string{
		`CREATE TABLE dbo.events (id int NOT NULL, payload char(900) NOT NULL)`,
		`INSERT INTO dbo.events SELECT n, 'event payload' FROM ` + rows,
	}
	// walked is a small table whose statistics count 40 rows, so that a sample always holds too few keys for its chunks
	walked := func(columns string, rows ...string) []string {
		return []string{
			`CREATE TABLE dbo.orders (` + columns + `)`,
			`INSERT INTO dbo.orders VALUES (` + strings.Join(rows, "), (") + `)`,
			`UPDATE STATISTICS dbo.orders WITH ROWCOUNT = 40`,
		}
	}
	denied := func(table string) []string {
		return []string{
			`GRANT VIEW DEFINITION TO public`,
			`DENY SELECT ON dbo.` + table + ` TO public`,
		}
	}
	// splitAt lists the chunks between consecutive boundaries, the first and last of them open-ended
	splitAt := func(bounds ...string) []types.Chunk {
		var chunks []types.Chunk
		var lower any
		for _, bound := range bounds {
			chunks = append(chunks, types.Chunk{Min: lower, Max: bound})
			lower = bound
		}
		return append(chunks, types.Chunk{Min: lower, Max: nil})
	}

	// the streams the mock server describes: 1000 rows of 1024 bytes, which fit one chunk
	heap := types.NewStream("events", "dbo", nil).Wrap(0)
	keyed := types.NewStream("orders", "dbo", nil).WithPrimaryKey("id").Wrap(0)
	connectionLost := errors.New("read tcp: connection reset by peer")
	expectServer := func(mock sqlmock.Sqlmock, majorVersion, engineEdition int) {
		mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).
			WillReturnRows(sqlmock.NewRows([]string{"major_version", "engine_edition"}).AddRow(majorVersion, engineEdition))
	}
	expectIAMWalkAllowed := func(mock sqlmock.Sqlmock) {
		expectServer(mock, 16, 3)
		mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnRows(sqlmock.NewRows([]string{"probe"}))
	}
	expectPhysLocSplit := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(heap)).
			WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow([]byte{0x50, 0, 0, 0, 1, 0, 0, 0}, []byte{0x60, 0, 0, 0, 1, 0, 0, 0}))
		mock.ExpectQuery(jdbc.MSSQLPhysLocNextChunkEndQuery(heap, constants.EffectiveParquetSize/1024)).WillReturnRows(sqlmock.NewRows([]string{"physloc"}))
	}
	physLocSplit := splitAt("0x5000000001000000")

	testCases := []struct {
		name string
		// statements seed a table on the server, which the case splits and then reads chunk by chunk
		statements  []string
		table       string
		chunkColumn string
		// reader splits the table as a login that may only read, so it cannot look at the allocated pages
		reader bool
		// chunkBytes replaces the parquet file size a chunk is cut to
		chunkBytes int64
		// expect scripts a mock server instead, which splits stream, for a lost connection or a server no container runs
		stream *types.ConfiguredStream
		expect func(mock sqlmock.Sqlmock)
		// want lists the chunks when the rows fix their boundaries; otherwise wantCount is how many there are
		want      []types.Chunk
		wantCount int
		// wantRows is how many rows the chunks read, each exactly once
		wantRows   int
		wantToSync int64
		wantErr    string
	}{
		{
			name:       "a primary key splits on sampled keys",
			statements: orders,
			table:      "orders",
			chunkBytes: 60000,
			wantCount:  6,
			wantRows:   200,
			wantToSync: 200,
		},
		{
			name:        "a chunk column splits the table in place of its primary key",
			statements:  orders,
			table:       "orders",
			chunkColumn: "created_at",
			chunkBytes:  60000,
			wantCount:   6,
			wantRows:    200,
			wantToSync:  200,
		},
		{
			name:       "too few sampled keys fall back to walking the primary key",
			statements: walked("id int PRIMARY KEY", "1", "2", "3", "4", "5", "6"),
			table:      "orders",
			chunkBytes: 3000,
			want:       splitAt("1", "3", "5"),
			wantRows:   6,
			wantToSync: 40,
		},
		{
			// key columns order by name, so (order_id, line) walks as (line, order_id)
			name:       "a composite primary key walks its key tuples column by column",
			statements: walked("order_id int, line int, PRIMARY KEY (order_id, line)", "7, 1", "8, 1", "5, 2", "6, 2"),
			table:      "orders",
			chunkBytes: 3000,
			want:       splitAt("1,7", "2,5"),
			wantRows:   4,
			wantToSync: 40,
		},
		{
			name:       "a date key bounds its chunks at the day",
			statements: walked("id date PRIMARY KEY", "'2024-01-02'", "'2024-01-03'", "'2024-01-04'"),
			table:      "orders",
			chunkBytes: 1,
			want:       splitAt("2024-01-02", "2024-01-03", "2024-01-04"),
			wantRows:   3,
			wantToSync: 40,
		},
		{
			name:       "a time key keeps every digit of its fraction",
			statements: walked("id time PRIMARY KEY, seq int", "'08:30:00', 1", "'08:30:00.5', 2", "'08:30:00.5000001', 3"),
			table:      "orders",
			chunkBytes: 1,
			want:       splitAt("08:30:00", "08:30:00.5", "08:30:00.5000001"),
			wantRows:   3,
			wantToSync: 40,
		},
		{
			name:       "a datetime key bounds its chunks at the millisecond",
			statements: walked("id datetime PRIMARY KEY", "'2024-01-02 08:30:00'", "'2024-01-02 08:30:00.003'", "'2024-01-02 08:30:00.007'"),
			table:      "orders",
			chunkBytes: 1,
			want:       splitAt("2024-01-02 08:30:00", "2024-01-02 08:30:00.003", "2024-01-02 08:30:00.007"),
			wantRows:   3,
			wantToSync: 40,
		},
		{
			name:       "a decimal key bounds its chunks in the order of its numbers",
			statements: walked("id decimal(10, 2) PRIMARY KEY", "-3", "12.5", "100"),
			table:      "orders",
			chunkBytes: 1,
			want:       splitAt("-3.00", "12.50", "100.00"),
			wantRows:   3,
			wantToSync: 40,
		},
		{
			// SQL Server orders uniqueidentifiers by their last group first
			name: "a uniqueidentifier key bounds its chunks in the server's order",
			statements: walked("id uniqueidentifier PRIMARY KEY",
				"'FF112233-4455-6677-8899-AABBCCDDEE01'", "'88112233-4455-6677-8899-AABBCCDDEE02'", "'00112233-4455-6677-8899-AABBCCDDEE03'"),
			table:      "orders",
			chunkBytes: 1,
			want: splitAt("ff112233-4455-6677-8899-aabbccddee01", "88112233-4455-6677-8899-aabbccddee02",
				"00112233-4455-6677-8899-aabbccddee03"),
			wantRows:   3,
			wantToSync: 40,
		},
		{
			name: "a binary key splits into chunks that read every row once",
			statements: []string{
				`CREATE TABLE dbo.orders (id varbinary(4) PRIMARY KEY, note char(900) NOT NULL)`,
				`INSERT INTO dbo.orders SELECT CAST(CAST(n AS int) AS varbinary(4)), 'order note' FROM ` + rows,
			},
			table:      "orders",
			chunkBytes: 60000,
			wantCount:  6,
			wantRows:   200,
			wantToSync: 200,
		},
		{
			name:       "a table without a key splits on its allocated pages",
			statements: events,
			table:      "events",
			chunkBytes: 3 * usableBytesPerPage,
			wantCount:  9,
			wantRows:   200,
			wantToSync: 200,
		},
		{
			name:       "a login that cannot look at the allocated pages splits by physloc",
			statements: events,
			table:      "events",
			reader:     true,
			chunkBytes: 60000,
			wantCount:  6,
			wantRows:   200,
			wantToSync: 200,
		},
		{
			name:       "an empty table has no chunks",
			statements: orders[:1],
			table:      "orders",
		},
		{
			name:       "a keyed table emptied since its statistics has no chunks",
			statements: append(orders[:1:1], `UPDATE STATISTICS dbo.orders WITH ROWCOUNT = 1000`),
			table:      "orders",
			wantToSync: 1000,
		},
		{
			name:       "a table without a key emptied since its statistics has no chunks",
			statements: append(events[:1:1], `UPDATE STATISTICS dbo.events WITH ROWCOUNT = 1000`),
			table:      "events",
			wantToSync: 1000,
		},
		{
			name:       "rows the statistics do not count yet fail the split",
			statements: append(orders[:2:2], `UPDATE STATISTICS dbo.orders WITH ROWCOUNT = 0`),
			table:      "orders",
			wantErr:    "Please run UPDATE STATISTICS",
		},
		{
			name:       "an empty table the login may not read fails the split",
			statements: append(orders[:1:1], denied("orders")...),
			table:      "orders",
			reader:     true,
			wantErr:    "failed to check if table has rows",
		},
		{
			name:       "a table without a key that the login may not read fails the split",
			statements: append(events[:2:2], denied("events")...),
			table:      "events",
			reader:     true,
			wantToSync: 200,
			wantErr:    "failed to get %physloc% extremes",
		},
		{
			name:        "a chunk column that cannot be computed fails the split",
			statements:  append(orders[:2:2], `ALTER TABLE dbo.orders ADD ratio AS 1 / (id - id)`),
			table:       "orders",
			chunkColumn: "ratio",
			wantToSync:  200,
			wantErr:     "failed to get table extremes",
		},
		{
			name:       "a table that is gone fails the split",
			statements: orders[:1],
			table:      "gone",
			wantErr:    "failed to get approx row count and avg row size",
		},
		{
			name:   "a server older than SQL Server 2012 splits by physloc",
			stream: heap,
			expect: func(mock sqlmock.Sqlmock) {
				expectServer(mock, 10, 3)
				expectPhysLocSplit(mock)
			},
			want:       physLocSplit,
			wantToSync: 1000,
		},
		{
			name:   "Azure SQL Database, which blocks the IAM walk, splits by physloc",
			stream: heap,
			expect: func(mock sqlmock.Sqlmock) {
				expectServer(mock, 12, 5)
				expectPhysLocSplit(mock)
			},
			want:       physLocSplit,
			wantToSync: 1000,
		},
		{
			name:   "a connection lost at the server's properties splits by physloc",
			stream: heap,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnError(connectionLost)
				expectPhysLocSplit(mock)
			},
			want:       physLocSplit,
			wantToSync: 1000,
		},
		{
			// an error the server sends after the result header surfaces only once the rows are read
			name:   "a permission result that fails while read splits by physloc",
			stream: heap,
			expect: func(mock sqlmock.Sqlmock) {
				expectServer(mock, 16, 3)
				mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).
					WillReturnRows(sqlmock.NewRows([]string{"probe"}).AddRow(0).RowError(0, errors.New("the user does not have permission to perform this action")))
				expectPhysLocSplit(mock)
			},
			want:       physLocSplit,
			wantToSync: 1000,
		},
		{
			name:   "a table dropped before the IAM walk falls back to physloc",
			stream: heap,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkAllowed(mock)
				mock.ExpectQuery(jdbc.MSSQLObjectIDQuery()).WillReturnRows(sqlmock.NewRows([]string{"object_id"}).AddRow(nil))
				expectPhysLocSplit(mock)
			},
			want:       physLocSplit,
			wantToSync: 1000,
		},
		{
			name:   "a connection lost at the IAM walk falls back to physloc",
			stream: heap,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkAllowed(mock)
				mock.ExpectQuery(jdbc.MSSQLObjectIDQuery()).WillReturnRows(sqlmock.NewRows([]string{"object_id"}).AddRow(int64(901578250)))
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).WillReturnError(connectionLost)
				expectPhysLocSplit(mock)
			},
			want:       physLocSplit,
			wantToSync: 1000,
		},
		{
			name:   "a connection lost while the IAM walk is read falls back to physloc",
			stream: heap,
			expect: func(mock sqlmock.Sqlmock) {
				expectIAMWalkAllowed(mock)
				mock.ExpectQuery(jdbc.MSSQLObjectIDQuery()).WillReturnRows(sqlmock.NewRows([]string{"object_id"}).AddRow(int64(901578250)))
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).
					WillReturnRows(sqlmock.NewRows([]string{"file_id", "page_id"}).AddRow(1, 80).RowError(0, connectionLost))
				expectPhysLocSplit(mock)
			},
			want:       physLocSplit,
			wantToSync: 1000,
		},
		{
			name:   "a connection lost at the key's column type fails the split",
			stream: keyed,
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLPKSampleBoundaryQuery(keyed, []string{"id"}, utils.ComputeSamplePercent(1000, 1))).WillReturnRows(sqlmock.NewRows([]string{"id"}))
				mock.ExpectQuery(jdbc.MinMaxQueryMSSQL(keyed, []string{"id"})).WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow(int64(1), int64(3)))
				mock.ExpectQuery(jdbc.MSSQLColumnTypeQuery()).WithArgs("dbo", "orders", "id").WillReturnError(connectionLost)
			},
			wantToSync: 1000,
			wantErr:    "failed to get table column type",
		},
	}

	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return chunkTestWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.chunkBytes != 0 {
				defaultBytes := constants.EffectiveParquetSize
				constants.EffectiveParquetSize = tc.chunkBytes
				t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })
			}
			var m *MSSQL
			stream := tc.stream
			if tc.expect != nil {
				var mock sqlmock.Sqlmock
				m, mock = newStrictMockMSSQL(t)
				mock.ExpectQuery(jdbc.MSSQLTableRowStatsQuery()).WillReturnRows(sqlmock.NewRows([]string{"row_count", "avg_row_bytes"}).AddRow(1000, []byte("1024")))
				tc.expect(mock)
			} else {
				config := testConfig(testhandler.New(t))
				if tc.reader {
					useReader(t, config)
				}
				m = connectStandard(t, config, tc.statements...)
				discovered, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: "dbo", Name: tc.table})
				require.NoError(t, err)
				stream = discovered.Wrap(0)
				stream.StreamMetadata.ChunkColumn = tc.chunkColumn
			}
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
			require.NoError(t, err)

			chunks, err := m.GetOrSplitChunks(t.Context(), pool, stream)

			assert.Equal(t, tc.wantToSync, pool.GetStats().TotalRecordsToSync.Load(), "records to sync come from the table statistics")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.want != nil {
				assert.ElementsMatch(t, tc.want, chunks.Array())
			} else {
				assert.Equal(t, tc.wantCount, chunks.Len())
			}
			if tc.expect != nil {
				return // a mock server holds no rows to read
			}
			reads := map[string]int{}
			for _, chunk := range chunks.Array() {
				err := m.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, record map[string]any, _ int64) error {
					reads[fmt.Sprint(record)]++
					return nil
				})
				require.NoError(t, err, "chunk %v", chunk)
			}
			for row, count := range reads {
				assert.Equal(t, 1, count, "row %s read by more than one chunk", row)
			}
			assert.Len(t, reads, tc.wantRows, "distinct rows read")
		})
	}
}

func TestMSSQLChunkIterator(t *testing.T) {
	items := []string{
		`CREATE TABLE dbo.items (id int PRIMARY KEY, seq int)`,
		`INSERT INTO dbo.items VALUES (1, 50), (2, 40), (3, 30), (4, 20), (5, 10)`,
	}
	blobs := `CREATE TABLE dbo.blobs (id int PRIMARY KEY, code varchar(10), name nvarchar(10), blob varbinary(10))`
	testCases := []struct {
		name        string
		statements  []string
		table       string
		chunkColumn string
		chunk       types.Chunk
		filter      string
		// cursorField syncs the stream incrementally on it.
		cursorField string
		canceled    bool
		// want maps the id of each row read to the bytes it was sized at.
		want map[string]int64
		// wantValues holds the text of some converted values of the row with id 1.
		wantValues map[string]string
		wantErr    string
	}{
		{
			name: "sizes fixed-width values by their storage width",
			statements: []string{
				`CREATE TABLE dbo.widths (id int PRIMARY KEY, tiny tinyint, flag bit, small smallint, big bigint, born date,
					alarm time, stamp datetime2, zoned datetimeoffset, guid uniqueidentifier, cash money, petty smallmoney,
					ratio real, score float, created datetime)`,
				`INSERT INTO dbo.widths VALUES (1, 7, 1, 300, 5000000000, '2024-01-02', '03:04:05', '2024-01-02 03:04:05',
					'2024-01-02 03:04:05 +05:30', '6F9619FF-8B86-D011-B42D-00C04FC964FF', 12.3456, 1.5, 1.5, 2.5, '2024-01-02 03:04:05')`,
			},
			table: "widths",
			// 4 int, 1 each tinyint and bit, 2 smallint, 8 bigint, 3 date, 5 time, 8 datetime2, 10 datetimeoffset,
			// 16 uniqueidentifier, 8 money, 4 smallmoney, 4 real, 8 float, 8 datetime.
			want: map[string]int64{"1": 90},
		},
		{
			name: "reads money and decimals as decimals of their scale",
			statements: []string{
				`CREATE TABLE dbo.prices (id int PRIMARY KEY, cash money, petty smallmoney, amount decimal(10, 2))`,
				`INSERT INTO dbo.prices VALUES (1, 12.3456, 1.5, 123.45)`,
			},
			table: "prices",
			// a decimal is sized by its text, 123.45
			want: map[string]int64{"1": 22},
			wantValues: map[string]string{
				"cash":   "12.3456",
				"petty":  "1.5000",
				"amount": "123.45",
			},
		},
		{
			name: "reads a uniqueidentifier, a time and a hierarchyid as text",
			statements: []string{
				`CREATE TABLE dbo.nodes (id int PRIMARY KEY, guid uniqueidentifier, alarm time, tree hierarchyid)`,
				`INSERT INTO dbo.nodes VALUES (1, '6F9619FF-8B86-D011-B42D-00C04FC964FF', '03:04:05', hierarchyid::Parse('/1/'))`,
			},
			table: "nodes",
			// a hierarchyid is sized by its 1 stored byte, 0x58
			want: map[string]int64{"1": 26},
			wantValues: map[string]string{
				"guid":  "6f9619ff-8b86-d011-b42d-00c04fc964ff",
				"alarm": "03:04:05",
				"tree":  "58",
			},
		},
		{
			name: "sizes variable-width values by their length",
			statements: []string{
				blobs,
				`INSERT INTO dbo.blobs VALUES (1, 'abc', N'héllo', 0x010203)`,
			},
			table: "blobs",
			// 4 int, 3 varchar, 2 for each of the 5 nvarchar characters, 3 varbinary
			want: map[string]int64{"1": 20},
		},
		{
			name: "a null value adds no bytes",
			statements: []string{
				blobs,
				`INSERT INTO dbo.blobs VALUES (1, NULL, NULL, NULL)`,
			},
			table: "blobs",
			want:  map[string]int64{"1": 4},
		},
		{
			name:       "reads from its lower bound up to before its upper bound",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "2", Max: "4"},
			want:       map[string]int64{"2": 8, "3": 8},
		},
		{
			name:       "reads every row past the lower bound of the last chunk",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "4", Max: nil},
			want:       map[string]int64{"4": 8, "5": 8},
		},
		{
			name:        "bounds the chunk on the chunk column that replaces the key",
			statements:  items,
			table:       "items",
			chunkColumn: "seq",
			chunk:       types.Chunk{Min: "20", Max: "40"},
			want:        map[string]int64{"3": 8, "4": 8},
		},
		{
			name: "reads a table without a key by its physical location",
			statements: []string{
				`CREATE TABLE dbo.logs (id int)`,
				`INSERT INTO dbo.logs VALUES (1), (2)`,
			},
			table: "logs",
			want:  map[string]int64{"1": 4, "2": 4},
		},
		{
			name:       "fails on a filter it cannot parse",
			statements: items,
			table:      "items",
			filter:     "id >",
			wantErr:    "failed to parse filter during MSSQL chunk iteration",
		},
		{
			name:        "fails on an incremental cursor missing from the schema",
			statements:  items,
			table:       "items",
			cursorField: "missing",
			wantErr:     "failed to set threshold filter",
		},
		{
			name:       "fails when the transaction cannot begin",
			statements: items,
			table:      "items",
			canceled:   true,
			wantErr:    "failed to begin transaction",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := standardSource(t, tc.statements...)
			stream, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: "dbo", Name: tc.table})
			require.NoError(t, err)
			configured := stream.Wrap(0)
			configured.StreamMetadata.ChunkColumn = tc.chunkColumn
			configured.StreamMetadata.Filter = tc.filter
			if tc.cursorField != "" {
				configured.StreamMetadata.SyncMode = types.INCREMENTAL
				configured.StreamMetadata.CursorField = tc.cursorField
			}
			m.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			got := map[string]int64{}
			gotValues := map[string]string{}
			err = m.ChunkIterator(ctx, configured, tc.chunk, func(_ context.Context, record map[string]any, sourceBytes int64) error {
				id := fmt.Sprint(record["id"])
				got[id] = sourceBytes
				for column := range tc.wantValues {
					if id == "1" {
						gotValues[column] = fmt.Sprint(record[column])
					}
				}
				return nil
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			if tc.wantValues != nil {
				require.Equal(t, tc.wantValues, gotValues)
			}
		})
	}
}
