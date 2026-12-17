package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSplitEvenlyForInt(t *testing.T) {
	tests := []struct {
		name        string
		input       *NumericChunkBounds
		expected    []types.Chunk
		expectError bool
	}{
		// evenly divides a positive integer range into fixed-width chunks
		{
			name: "even positive range",
			input: &NumericChunkBounds{
				MinBoundary: 0,
				MaxBoundary: 100,
				ChunkStep:   25,
			},
			expected: []types.Chunk{
				{Min: nil, Max: "0"},
				{Min: "0", Max: "25"},
				{Min: "25", Max: "50"},
				{Min: "50", Max: "75"},
				{Min: "75", Max: "100"},
				{Min: "100", Max: nil},
			},
		},
		// supports ranges that cross from negative values to positive values
		{
			name: "negative range",
			input: &NumericChunkBounds{
				MinBoundary: -10,
				MaxBoundary: 10,
				ChunkStep:   10,
			},
			expected: []types.Chunk{
				{Min: nil, Max: "-10"},
				{Min: "-10", Max: "0"},
				{Min: "0", Max: "10"},
				{Min: "10", Max: nil},
			},
		},
		// creates only open-ended edge chunks when step size is larger than the range
		{
			name: "step larger than range",
			input: &NumericChunkBounds{
				MinBoundary: 10,
				MaxBoundary: 20,
				ChunkStep:   50,
			},
			expected: []types.Chunk{
				{Min: nil, Max: "10"},
				{Min: "10", Max: nil},
			},
		},
		// rejects a zero step to avoid a non-progressing chunk loop
		{
			name: "zero step",
			input: &NumericChunkBounds{
				MinBoundary: 1,
				MaxBoundary: 2,
				ChunkStep:   0,
			},
			expectError: true,
		},
		// detects int64 overflow while calculating the next chunk boundary
		{
			name: "overflow",
			input: &NumericChunkBounds{
				MinBoundary: math.MaxInt64 - 1,
				MaxBoundary: math.MaxInt64,
				ChunkStep:   2,
			},
			expectError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks, err := splitEvenlyForInt(tc.input)
			if tc.expectError {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("split evenly for int: %s", err)
			}
			assertChunksEqual(t, chunks, tc.expected)
		})
	}
}

func TestIsNumericAndEvenDistributed(t *testing.T) {
	tests := []struct {
		name           string
		minVal         any
		maxVal         any
		approxRowCount int64
		chunkSize      int64
		dataType       string
		expected       bool
	}{
		// accepts numeric primary keys when the estimated distribution is even enough
		{name: "supported bigint", minVal: 1, maxVal: 100, approxRowCount: 100, chunkSize: 10, dataType: "BIGINT", expected: true},
		// skips numeric chunking for non-numeric column types
		{name: "unsupported type", minVal: 1, maxVal: 100, approxRowCount: 100, chunkSize: 10, dataType: "varchar"},
		// skips numeric chunking when the minimum value cannot be parsed as int64
		{name: "invalid minimum", minVal: "not-a-number", maxVal: 100, approxRowCount: 100, chunkSize: 10, dataType: "bigint"},
		// skips numeric chunking when the maximum value cannot be parsed as int64
		{name: "invalid maximum", minVal: 1, maxVal: "not-a-number", approxRowCount: 100, chunkSize: 10, dataType: "bigint"},
		// skips numeric chunking for sparse key ranges that would create uneven chunks
		{name: "sparse distribution", minVal: 1, maxVal: 10002, approxRowCount: 10, chunkSize: 10, dataType: "bigint"},
		// skips numeric chunking when row-count statistics are unavailable
		{name: "zero row estimate", minVal: 1, maxVal: 100, approxRowCount: 0, chunkSize: 10, dataType: "bigint"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bounds := isNumericAndEvenDistributed(tc.minVal, tc.maxVal, tc.approxRowCount, tc.chunkSize, tc.dataType, mysqlTypeToDataTypes())
			if (bounds != nil) != tc.expected {
				t.Fatalf("expected bounds=%t, got %v", tc.expected, bounds)
			}
		})
	}
}

func TestIsStringSupportedPK(t *testing.T) {
	tests := []struct {
		name          string
		minVal        any
		maxVal        any
		dataMaxLength sql.NullInt64
		dataType      string
		expected      bool
	}{
		// accepts varchar primary keys whose min and max values are encodable
		{name: "supported varchar", minVal: "aa", maxVal: "az", dataMaxLength: validNullInt64(3), dataType: "varchar", expected: true},
		// accepts fixed-length char primary keys when the encoded range is increasing
		{name: "supported char", minVal: "a", maxVal: "z", dataMaxLength: validNullInt64(1), dataType: "char", expected: true},
		// skips string chunking for unsupported string-like column types
		{name: "unsupported type", minVal: "aa", maxVal: "az", dataMaxLength: validNullInt64(2), dataType: "text"},
		// skips string chunking when MySQL does not provide a valid max length
		{name: "missing max length", minVal: "aa", maxVal: "az", dataType: "varchar"},
		// skips string chunking when boundaries contain characters outside the supported charset
		{name: "unsupported character", minVal: "aa", maxVal: "az\n", dataMaxLength: validNullInt64(3), dataType: "varchar"},
		// skips string chunking when the encoded min value is not lower than the max value
		{name: "non increasing range", minVal: "az", maxVal: "aa", dataMaxLength: validNullInt64(2), dataType: "varchar"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bounds := isStringSupportedPK(tc.minVal, tc.maxVal, tc.dataMaxLength, tc.dataType)
			if (bounds != nil) != tc.expected {
				t.Fatalf("expected bounds=%t, got %v", tc.expected, bounds)
			}
		})
	}
}

func TestCharsetEncodingRoundTrip(t *testing.T) {
	// supported charset values should encode to big.Int and decode back without loss
	values := []string{"", "0", "Az9", "a z", "~!@"}
	for _, value := range values {
		t.Run(value, func(t *testing.T) {
			encoded, err := encodeCharsetStringToBigInt(value)
			if err != nil {
				t.Fatalf("encode %q: %s", value, err)
			}
			if actual := decodeBigIntToCharsetString(encoded); actual != value {
				t.Fatalf("expected %q after round trip, got %q", value, actual)
			}
		})
	}

	// unsupported characters should return an encoding error
	if _, err := encodeCharsetStringToBigInt("\n"); err == nil {
		t.Fatal("expected unsupported character error")
	}
}

func TestPadRightWithZeroes(t *testing.T) {
	tests := []struct {
		value     string
		maxLength int
		expected  string
	}{
		// pads shorter values with zeroes until the requested max length
		{value: "ab", maxLength: 4, expected: "ab00"},
		// leaves values unchanged when they already match the requested max length
		{value: "abcd", maxLength: 4, expected: "abcd"},
		// leaves values unchanged when they are longer than the requested max length
		{value: "abcdef", maxLength: 4, expected: "abcdef"},
		// pads a single-character value to the requested max length
		{value: "a", maxLength: 2, expected: "a0"},
	}

	for _, tc := range tests {
		if actual := padRightWithZeroes(tc.value, tc.maxLength); actual != tc.expected {
			t.Fatalf("pad %q to %d: expected %q, got %q", tc.value, tc.maxLength, tc.expected, actual)
		}
	}
}

func TestCondenseStrings(t *testing.T) {
	tests := []struct {
		name       string
		candidates []string
		chunkCount int64
		expected   []string
	}{
		// returns all candidate boundaries when fewer boundaries are available than requested
		{name: "already small enough", candidates: []string{"a", "b"}, chunkCount: 3, expected: []string{"a", "b"}},
		// keeps the first boundary when only one output boundary is requested
		{name: "single boundary", candidates: []string{"a", "b", "c"}, chunkCount: 1, expected: []string{"a"}},
		// picks an evenly-spaced subset from a larger candidate boundary list
		{
			name:       "balanced subset",
			candidates: []string{"0", "1", "2", "3", "4", "5", "6"},
			chunkCount: 4,
			expected:   []string{"0", "2", "4", "6"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if actual := condenseStrings(tc.candidates, tc.chunkCount); !reflect.DeepEqual(actual, tc.expected) {
				t.Fatalf("expected %v, got %v", tc.expected, actual)
			}
		})
	}
}

// chunkTestDestination is registered only by TestMySQLGetOrSplitChunks, for a pool to count rows on.
const chunkTestDestination types.DestinationType = "mysql-chunk-test"

// checkOnlyWriter passes the pool's destination check; chunking never writes.
type checkOnlyWriter struct{ destination.Writer }

func (checkOnlyWriter) Check(context.Context) error { return nil }

func TestMySQLGetOrSplitChunks(t *testing.T) {
	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return checkOnlyWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })

	// 60 rows share one 16 KB page, so chunks of 5462 bytes hold 20 of them and the table makes three
	defaultBytes := constants.EffectiveParquetSize
	constants.EffectiveParquetSize = 5462
	t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })
	orders := func(columns, values string) []string {
		return []string{
			`CREATE TABLE orders (` + columns + `)`,
			`INSERT INTO orders WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 60) SELECT ` + values + ` FROM seq`,
			`ANALYZE TABLE orders`,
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

	// the stream the mock server describes: codes "aa" to "az" in three chunks' worth of data
	codes := types.NewStream("orders", "shop", nil).WithPrimaryKey("code").Wrap(0)
	connectionLost := errors.New("read tcp: connection reset by peer")
	// the boundaries and the chunk size are computed inside, so those queries match by their heads
	alignQuery := regexp.QuoteMeta("SELECT DISTINCT actual_pk COLLATE utf8mb4_bin AS val")
	chunkEndQuery := regexp.QuoteMeta("SELECT CONCAT_WS(',', `code`) AS key_str")
	expectKey := func(mock sqlmock.Sqlmock) *sqlmock.ExpectedQuery {
		mock.ExpectQuery(regexp.QuoteMeta(jdbc.MySQLTableStatsQuery())).WithArgs("orders").
			WillReturnRows(sqlmock.NewRows([]string{"TABLE_ROWS", "avg_row_bytes", "DATA_LENGTH"}).AddRow(1000, []byte("100"), 3*constants.EffectiveParquetSize))
		mock.ExpectQuery(regexp.QuoteMeta(jdbc.MinMaxQueryMySQL(codes, []string{"code"}))).
			WillReturnRows(sqlmock.NewRows([]string{"min_value", "max_value"}).AddRow("aa", "az"))
		return mock.ExpectQuery(regexp.QuoteMeta(jdbc.MySQLColumnStatsQuery())).WithArgs("orders", "code")
	}
	// expectAligned answers the even split's boundaries with aligned, the rows mysql holds at or after them
	expectAligned := func(mock sqlmock.Sqlmock, aligned *sqlmock.Rows) {
		expectKey(mock).WillReturnRows(sqlmock.NewRows([]string{"DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "COLLATION_NAME"}).AddRow("varchar", 2, "utf8mb4_bin"))
		mock.ExpectQuery(alignQuery).WillReturnRows(aligned).RowsWillBeClosed()
	}
	expectKeyWalk := func(mock sqlmock.Sqlmock) {
		mock.ExpectBegin()
		mock.ExpectQuery(chunkEndQuery).WithArgs("aa").WillReturnRows(sqlmock.NewRows([]string{"key_str"}).AddRow("am"))
		mock.ExpectQuery(chunkEndQuery).WithArgs("am").WillReturnRows(sqlmock.NewRows([]string{"key_str"}))
		mock.ExpectCommit()
	}

	testCases := []struct {
		name string
		// statements seed a table on the server, which the case splits and then reads chunk by chunk
		statements  []string
		chunkColumn string
		// grant is the only right of the user who splits the table, in place of root
		grant string
		// dropped drops the table once it has been discovered
		dropped  bool
		canceled bool
		// expect scripts a mock server instead, for a connection lost partway
		expect func(mock sqlmock.Sqlmock)
		// stateVersion is the version an older job is pinned at; zero means the latest
		stateVersion int
		want         []types.Chunk
		wantToSync   int64
		wantErr      string
	}{
		{
			name:       "an evenly spread integer key splits into ranges of one chunk's rows",
			statements: orders("id int PRIMARY KEY", "n"),
			want:       splitAt("1", "21", "41"),
			wantToSync: 60,
		},
		{
			name:       "an integer key spread too thin walks the key one chunk's rows at a time",
			statements: orders("id bigint PRIMARY KEY", "n * n * n * 1000"),
			want:       splitAt("1000", "10648000", "79507000"),
			wantToSync: 60,
		},
		{
			name:       "ranges past the largest bigint fall back to walking the key",
			statements: orders("id bigint PRIMARY KEY", "9223372036854775807 - (60 - n) * 17"),
			want:       splitAt("9223372036854774804", "9223372036854775161", "9223372036854775518"),
			wantToSync: 60,
		},
		{
			name:       "a string key splits on the boundaries mysql aligns",
			statements: orders("id varchar(3) PRIMARY KEY", "CONCAT('c', LPAD(n, 2, '0'))"),
			want:       splitAt("c01", "c31", "c60"),
			wantToSync: 60,
		},
		{
			name:       "a string key with a quote splits on boundaries that keep it",
			statements: orders("id varchar(7) COLLATE utf8mb4_bin PRIMARY KEY", "CONCAT('it''s ', LPAD(n, 2, '0'))"),
			want:       splitAt("it's 01", "it's 31", "it's 60"),
			wantToSync: 60,
		},
		{
			name:       "a string key outside the split's character set walks the key",
			statements: orders("id varchar(12) CHARACTER SET latin1 PRIMARY KEY", "CONCAT('é', LPAD(n, 2, '0'))"),
			want:       splitAt("é01", "é22", "é43"),
			wantToSync: 60,
		},
		{
			// key columns order by name, so (order_id, line) walks as (line, order_id)
			name:       "a composite primary key walks its key tuples column by column",
			statements: orders("order_id int, line int, PRIMARY KEY (order_id, line)", "n, n % 2"),
			want:       splitAt("0,2", "0,44", "1,25"),
			wantToSync: 60,
		},
		{
			name:        "a chunk column splits the table in place of its primary key",
			statements:  orders("id int PRIMARY KEY, seq int NOT NULL", "n * 100000, 61 - n"),
			chunkColumn: "seq",
			want:        splitAt("1", "21", "41"),
			wantToSync:  60,
		},
		{
			name:       "a decimal key bounds its chunks in the order of its numbers",
			statements: orders("id decimal(10, 2) PRIMARY KEY", "n * 1.25 - 20"),
			want:       splitAt("-18.75", "7.50", "33.75"),
			wantToSync: 60,
		},
		{
			name:       "a double key bounds its chunks with every digit of its numbers",
			statements: orders("id double PRIMARY KEY", "SQRT(n)"),
			want:       splitAt("1", "4.69041575982343", "6.557438524302"),
			wantToSync: 60,
		},
		{
			name:       "a datetime key bounds its chunks at the microsecond",
			statements: orders("id datetime(6) PRIMARY KEY", "'2024-01-01 08:30:00' + INTERVAL n * 333333 MICROSECOND"),
			want:       splitAt("2024-01-01 08:30:00.333333", "2024-01-01 08:30:07.333326", "2024-01-01 08:30:14.333319"),
			wantToSync: 60,
		},
		{
			// every key starts with a byte that is not UTF-8, a comma and a backslash
			name:       "a binary key bounds its chunks with the hex of its bytes",
			statements: orders("id binary(4) PRIMARY KEY", "UNHEX(CONCAT('FF2C5C', LPAD(HEX(n), 2, '0')))"),
			want:       splitAt("FF2C5C01", "FF2C5C16", "FF2C5C2B"),
			wantToSync: 60,
		},
		{
			// an id spans up to 30 rows, so the walk has to continue inside one
			name:       "a composite key bounds its chunks with hex for its binary column only",
			statements: orders("id binary(4), line int, PRIMARY KEY (id, line)", "UNHEX(CONCAT('FF2C5C', LPAD(HEX(n DIV 30), 2, '0'))), n"),
			want:       splitAt("FF2C5C00,1", "FF2C5C00,22", "FF2C5C01,43"),
			wantToSync: 60,
		},
		{
			name:         "a binary key bounds its chunks with text before state version 8",
			statements:   orders("id binary(4) PRIMARY KEY", "CONCAT('a', LPAD(n, 3, '0'))"),
			stateVersion: 7,
			want:         splitAt("a001", "a022", "a043"),
			wantToSync:   60,
		},
		{
			name:       "a table without a key splits into row offsets",
			statements: orders("id int", "n"),
			want:       splitAt("20", "40", "60"),
			wantToSync: 60,
		},
		{
			name: "an empty table has no chunks",
			statements: []string{
				`CREATE TABLE orders (id int PRIMARY KEY)`,
				`ANALYZE TABLE orders`,
			},
			want: []types.Chunk{},
		},
		{
			// mysql caches table statistics for a day, so rows inserted after the first look stay uncounted
			name: "rows the cached statistics do not count fail the split",
			statements: []string{
				`CREATE TABLE orders (id int PRIMARY KEY)`,
				`ANALYZE TABLE orders`,
				`INSERT INTO orders VALUES (1)`,
			},
			wantErr: "Please run ANALYZE TABLE",
		},
		{
			name: "a user who may not read the table fails its check for rows",
			statements: []string{
				`CREATE TABLE orders (id int PRIMARY KEY)`,
				`ANALYZE TABLE orders`,
			},
			grant:   "INSERT ON *.*",
			wantErr: "failed to check if table has rows",
		},
		{
			name:        "a chunk column the table does not have fails",
			statements:  orders("id int PRIMARY KEY", "n"),
			chunkColumn: "missing",
			wantToSync:  60,
			wantErr:     "Failed to get table extremes",
		},
		{
			name:       "a table dropped after discovery fails",
			statements: orders("id int PRIMARY KEY", "n"),
			dropped:    true,
			wantErr:    "failed to fetch TableStats query for table=orders: sql: no rows in result set",
		},
		{
			name:       "a canceled sync fails at the table statistics",
			statements: orders("id int PRIMARY KEY", "n"),
			canceled:   true,
			wantErr:    "failed to fetch TableStats query for table=orders: context canceled",
		},
		{
			name: "a boundary that fails to scan falls back to the primary key walk",
			expect: func(mock sqlmock.Sqlmock) {
				expectAligned(mock, sqlmock.NewRows([]string{"val"}).AddRow("aa").AddRow(nil))
				expectKeyWalk(mock)
			},
			want:       splitAt("aa", "am"),
			wantToSync: 1000,
		},
		{
			name: "a boundary read error falls back to the primary key walk",
			expect: func(mock sqlmock.Sqlmock) {
				expectAligned(mock, sqlmock.NewRows([]string{"val"}).AddRow("aa").AddRow("am").RowError(1, errors.New("connection reset")))
				expectKeyWalk(mock)
			},
			want:       splitAt("aa", "am"),
			wantToSync: 1000,
		},
		{
			// keys that mostly share a prefix get here, but the queries before it would take gigabytes on a real server
			name: "too few boundaries when the statement reaches its limit fall back to the primary key walk",
			expect: func(mock sqlmock.Sqlmock) {
				expectAligned(mock, sqlmock.NewRows([]string{"val"}).AddRow("aa").AddRow("az"))
				mock.ExpectQuery(alignQuery).WillReturnError(errors.New("Error 1390 (HY000): Prepared statement contains too many placeholders"))
				expectKeyWalk(mock)
			},
			want:       splitAt("aa", "am"),
			wantToSync: 1000,
		},
		{
			name: "a connection lost at the key's column type fails the split",
			expect: func(mock sqlmock.Sqlmock) {
				expectKey(mock).WillReturnError(connectionLost)
			},
			wantToSync: 1000,
			wantErr:    "failed to fetch column datatype and max length for column code",
		},
		{
			// KNOWN BUG: the walk takes the failed query for the end of the table, so only the commit reports it
			name: "a connection lost during the key walk fails the split",
			expect: func(mock sqlmock.Sqlmock) {
				expectKey(mock).WillReturnRows(sqlmock.NewRows([]string{"DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "COLLATION_NAME"}).AddRow("text", 65535, "utf8mb4_bin"))
				mock.ExpectBegin()
				mock.ExpectQuery(chunkEndQuery).WithArgs("aa").WillReturnError(connectionLost)
				mock.ExpectCommit().WillReturnError(connectionLost)
			},
			wantToSync: 1000,
			wantErr:    connectionLost.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// a walk that never ends fails its own case instead of hanging the package
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			if tc.stateVersion != 0 {
				constants.LoadedStateVersion = tc.stateVersion
				t.Cleanup(func() { constants.LoadedStateVersion = constants.LatestStateVersion })
			}
			var m *MySQL
			stream := codes
			if tc.expect != nil {
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				t.Cleanup(func() {
					assert.NoError(t, mock.ExpectationsWereMet())
					_ = db.Close()
				})
				m = &MySQL{client: sqlx.NewDb(db, "sqlmock"), typeMapping: mysqlTypeToDataTypes()}
				tc.expect(mock)
			} else {
				m = standardSource(t, tc.statements...)
				discovered, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: "orders"})
				require.NoError(t, err)
				stream = discovered.Wrap(0)
				stream.StreamMetadata.ChunkColumn = tc.chunkColumn
				if tc.grant != "" {
					m = connectAs(t, m.config, tc.grant)
				}
				if tc.dropped {
					_, err := m.client.ExecContext(t.Context(), "DROP TABLE orders")
					require.NoError(t, err)
				}
				if tc.canceled {
					cancel()
				}
			}
			pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
			require.NoError(t, err)

			chunks, err := m.GetOrSplitChunks(ctx, pool, stream)

			assert.Equal(t, tc.wantToSync, pool.GetStats().TotalRecordsToSync.Load(), "records to sync come from the table statistics")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.want, chunks.Array())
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
			assert.EqualValues(t, tc.wantToSync, len(reads), "distinct rows read")
		})
	}
}

func assertChunksEqual(t *testing.T, chunks *types.Set[types.Chunk], expected []types.Chunk) {
	t.Helper()
	if chunks.Len() != len(expected) {
		t.Fatalf("expected %d chunks %v, got %d chunks %v", len(expected), expected, chunks.Len(), chunks.Array())
	}
	for _, chunk := range expected {
		if !chunks.Exists(chunk) {
			t.Fatalf("expected chunk %v in %v", chunk, chunks.Array())
		}
	}
}

func validNullInt64(value int64) sql.NullInt64 {
	return sql.NullInt64{Int64: value, Valid: true}
}

func TestMySQLChunkIterator(t *testing.T) {
	testutils.UseStateFile(t)
	items := []string{
		`CREATE TABLE items (id int PRIMARY KEY, seq int)`,
		`INSERT INTO items VALUES (1, 50), (2, 40), (3, 30), (4, 20), (5, 10)`,
	}
	blobs := `CREATE TABLE blobs (id int PRIMARY KEY, code varchar(10), name varchar(10), data varbinary(10), amount decimal(5,2))`
	testCases := []struct {
		name        string
		statements  []string
		table       string
		chunkColumn string
		chunk       types.Chunk
		filter      string
		// cursorField syncs the stream incrementally on it, from the cursor values a previous sync saved.
		cursorField string
		cursor      map[string]any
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
				`CREATE TABLE widths (id int PRIMARY KEY, tiny tinyint, small smallint, medium mediumint, big bigint unsigned,
					ratio float, score double, born date, alarm time, stamp timestamp NULL, created datetime, made year)`,
				`INSERT INTO widths VALUES (1, 7, 300, 70000, 5000000000, 1.5, 2.5, '2024-01-02', '03:04:05',
					'2024-01-02 03:04:05', '2024-01-02 03:04:05', 2024)`,
			},
			table: "widths",
			chunk: types.Chunk{Min: "1", Max: nil},
			// 4 int, 1 tinyint, 2 smallint, 3 mediumint, 8 bigint, 4 float, 8 double, 3 date, 6 time,
			// 7 timestamp, 8 datetime, 1 year.
			want: map[string]int64{"1": 55},
		},
		{
			name: "sizes variable-width values by their length",
			statements: []string{
				blobs,
				`INSERT INTO blobs VALUES (1, 'abc', 'héllo', 0x010203, 123.45)`,
			},
			table: "blobs",
			chunk: types.Chunk{Min: "1", Max: nil},
			// 4 int, 3 varchar, 6 for the utf8mb4 bytes of héllo, 3 varbinary, 6 for the decimal's text 123.45
			want: map[string]int64{"1": 22},
		},
		{
			name: "a null value adds no bytes",
			statements: []string{
				blobs,
				`INSERT INTO blobs VALUES (1, NULL, NULL, NULL, NULL)`,
			},
			table: "blobs",
			chunk: types.Chunk{Min: "1", Max: nil},
			want:  map[string]int64{"1": 4},
		},
		{
			name: "reads an unsigned decimal with every digit of its declared precision",
			statements: []string{
				`CREATE TABLE prices (id int PRIMARY KEY, amount decimal(10,2) unsigned, net decimal(10,2))`,
				`INSERT INTO prices VALUES (1, 12345678.90, -12345678.90)`,
			},
			table: "prices",
			chunk: types.Chunk{Min: "1", Max: nil},
			// 4 int, then each decimal's text
			want: map[string]int64{"1": 27},
			wantValues: map[string]string{
				"amount": "12345678.90",
				"net":    "-12345678.90",
			},
		},
		{
			name:       "reads from its lower bound up to before its upper bound",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "2", Max: "4"},
			want:       map[string]int64{"2": 8, "3": 8},
		},
		{
			name:       "reads every row from the lower bound of the last chunk",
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
			name: "reads a table without a key from its row offset",
			statements: []string{
				`CREATE TABLE logs (id int)`,
				`INSERT INTO logs VALUES (1), (2), (3)`,
			},
			table: "logs",
			chunk: types.Chunk{Min: "1", Max: nil},
			want:  map[string]int64{"2": 4, "3": 4},
		},
		{
			name:        "an incremental stream reads only the rows up to its saved cursor",
			statements:  items,
			table:       "items",
			chunk:       types.Chunk{Min: "1", Max: nil},
			cursorField: "seq",
			cursor: map[string]any{
				"seq": int64(30),
			},
			want: map[string]int64{"3": 8, "4": 8, "5": 8},
		},
		{
			name:       "fails on a filter it cannot parse",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "1", Max: nil},
			filter:     "id >",
			wantErr:    "failed to parse filter during chunk iteration",
		},
		{
			name:        "fails on an incremental cursor missing from the schema",
			statements:  items,
			table:       "items",
			chunk:       types.Chunk{Min: "1", Max: nil},
			cursorField: "missing",
			wantErr:     "failed to set threshold filter",
		},
		{
			name:       "fails when the server cannot be asked",
			statements: items,
			table:      "items",
			chunk:      types.Chunk{Min: "1", Max: nil},
			canceled:   true,
			wantErr:    "failed to load column types of",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := standardSource(t, tc.statements...)
			stream, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: m.config.Database, Name: tc.table})
			require.NoError(t, err)
			configured := stream.Wrap(0)
			configured.StreamMetadata.ChunkColumn = tc.chunkColumn
			configured.StreamMetadata.Filter = tc.filter
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			if tc.cursorField != "" {
				configured.StreamMetadata.SyncMode = types.INCREMENTAL
				configured.StreamMetadata.CursorField = tc.cursorField
			}
			for cursor, value := range tc.cursor {
				state.SetCursor(configured, cursor, value)
			}
			m.SetupState(state)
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
