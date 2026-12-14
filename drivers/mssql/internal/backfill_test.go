package driver

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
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
	// a heap table: with no primary key, the IAM walk probe picks the split strategy
	stream := types.NewStream("events", "dbo", nil).Wrap(0)
	// 1024-byte rows divide EffectiveParquetSize evenly, which fixes the physloc chunk size
	const avgRowBytes = 1024
	firstPage := []byte{0x50, 0, 0, 0, 1, 0, 0, 0}
	lastPage := []byte{0x60, 0, 0, 0, 1, 0, 0, 0}

	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return chunkTestWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })
	pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
	require.NoError(t, err)

	testCases := []struct {
		name string
		// expect queues the permission probe and the queries of the split it leads to
		expect func(mock sqlmock.Sqlmock)
		want   []types.Chunk
	}{
		{
			name: "permission probe passes and the IAM walk plans the chunks",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnRows(sqlmock.NewRows([]string{"probe"}))
				mock.ExpectQuery(jdbc.MSSQLObjectIDQuery()).WillReturnRows(sqlmock.NewRows([]string{"object_id"}).AddRow(int64(901578250)))
				mock.ExpectQuery(jdbc.MSSQLIAMWalkQuery()).WillReturnRows(sqlmock.NewRows([]string{"file_id", "page_id"}).AddRow(1, 80))
			},
			// a single allocated page fits in one open-ended chunk
			want: []types.Chunk{
				{
					Min: nil,
					Max: nil,
				},
			},
		},
		{
			name: "permission query fails and physloc splits the table",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnError(errors.New("VIEW DATABASE STATE permission denied in database 'app'"))
				mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow(firstPage, lastPage))
				mock.ExpectQuery(jdbc.MSSQLPhysLocNextChunkEndQuery(stream, constants.EffectiveParquetSize/avgRowBytes)).WillReturnRows(sqlmock.NewRows([]string{"physloc"}))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "0x5000000001000000",
				},
				{
					Min: "0x5000000001000000",
					Max: nil,
				},
			},
		},
		{
			// an error the server sends after the result header surfaces only once the rows are read
			name: "permission result fails while read and physloc splits the table",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.MSSQLIAMWalkPermissionQuery()).WillReturnRows(sqlmock.NewRows([]string{"probe"}).AddRow(0).RowError(0, errors.New("the user does not have permission to perform this action")))
				mock.ExpectQuery(jdbc.MSSQLPhysLocExtremesQuery(stream)).WillReturnRows(sqlmock.NewRows([]string{"min", "max"}).AddRow(firstPage, lastPage))
				mock.ExpectQuery(jdbc.MSSQLPhysLocNextChunkEndQuery(stream, constants.EffectiveParquetSize/avgRowBytes)).WillReturnRows(sqlmock.NewRows([]string{"physloc"}))
			},
			want: []types.Chunk{
				{
					Min: nil,
					Max: "0x5000000001000000",
				},
				{
					Min: "0x5000000001000000",
					Max: nil,
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m, mock := newStrictMockMSSQL(t)
			mock.ExpectQuery(jdbc.MSSQLTableRowStatsQuery()).WillReturnRows(sqlmock.NewRows([]string{"row_count", "avg_row_bytes"}).AddRow(int64(1000), []byte(strconv.Itoa(avgRowBytes))))
			// SQL Server 2022 Enterprise passes the version and edition checks, leaving the permission probe
			mock.ExpectQuery(jdbc.MSSQLIAMWalkServerPropertiesQuery()).WillReturnRows(sqlmock.NewRows([]string{"major_version", "engine_edition"}).AddRow(16, 3))
			tc.expect(mock)

			chunks, err := m.GetOrSplitChunks(t.Context(), pool, stream)
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.want, chunks.Array())
		})
	}
}
