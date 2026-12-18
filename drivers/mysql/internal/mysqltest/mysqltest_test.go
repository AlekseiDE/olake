package mysqltest

import (
	"context"
	"database/sql"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestMysqlSourceCreate(t *testing.T) {
	testCases := []struct {
		name string
		// existing creates the database the test owns a second time.
		existing bool
		canceled bool
		wantErr  string
	}{
		{
			name: "makes the database",
		},
		{
			name:     "fails on a database that exists",
			existing: true,
			wantErr:  "database exists",
		},
		{
			name:     "fails when the server cannot be reached",
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			database := testhandler.New(t).Database(Source)
			if !tc.existing {
				database += "_created"
				t.Cleanup(func() { _ = Source.Drop(context.Background(), database) })
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := Source.Create(ctx, database)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.True(t, databaseExists(t, database))
		})
	}
}

// databaseExists asks the server, as root, whether it holds the database.
func databaseExists(t *testing.T, database string) bool {
	t.Helper()
	config := mysql.NewConfig()
	config.User, config.Passwd, config.Net, config.Addr = "root", RootPassword, "tcp", Source.Service().Addr()
	db, err := sql.Open("mysql", config.FormatDSN())
	require.NoError(t, err)
	defer db.Close()
	var count int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?", database).Scan(&count))
	return count == 1
}
