package oracletest

import (
	"context"
	"database/sql"
	"testing"

	go_ora "github.com/sijms/go-ora/v2"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestOracleSourceCreate(t *testing.T) {
	testCases := []struct {
		name string
		// existing creates the user the test owns a second time.
		existing bool
		wantErr  string
	}{
		{
			name: "makes the user",
		},
		{
			name:     "fails on a user that exists",
			existing: true,
			wantErr:  "ORA-01920",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			user := testhandler.New(t).Database(Source)
			if !tc.existing {
				user += "_created"
				t.Cleanup(func() { _ = Source.Drop(context.Background(), user) })
			}

			err := Source.Create(t.Context(), user)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.True(t, userExists(t, user))
		})
	}
}

// userExists asks the server, as SYSTEM, whether it holds the user.
func userExists(t *testing.T, user string) bool {
	t.Helper()
	db, err := sql.Open("oracle", go_ora.BuildUrl(testhandler.Host, Source.Service().Port, ServiceName, "SYSTEM", Password, nil))
	require.NoError(t, err)
	defer db.Close()
	var count int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dba_users WHERE username = :1", user).Scan(&count))
	return count == 1
}
