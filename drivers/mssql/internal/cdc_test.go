package driver

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/drivers/mssql/internal/mssqltest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestMSSQLStreamChanges(t *testing.T) {
	testutils.UseStateFile(t)
	// aheadLSN is past every LSN the server hands out, as a destination that committed further than the saved state.
	const aheadLSN = "ffffffffffffffffffff"
	testCases := []struct {
		name       string
		statements []string
		// metadataStates holds the position the destination committed for each stream.
		metadataStates map[string]any
		want           []abstract.CDCChange
		// savedLSN, when set, replaces the position PreCDC saved.
		savedLSN    string
		canceled    bool
		callbackErr error
		// wantPosition, when set, is the position the stream returns and PostCDC saves.
		wantPosition any
		wantErr      string
	}{
		{
			name:       "streams an insert",
			statements: []string{"INSERT INTO dbo.users VALUES (1, 'alice')"},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
		},
		{
			name: "streams an update with the new row",
			statements: []string{
				"INSERT INTO dbo.users VALUES (1, 'alice')",
				"UPDATE dbo.users SET name = 'bob' WHERE id = 1",
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "update", Data: map[string]any{"id": int32(1), "name": "bob"}},
			},
		},
		{
			name: "streams a delete with the old row",
			statements: []string{
				"INSERT INTO dbo.users VALUES (1, 'alice')",
				"DELETE FROM dbo.users WHERE id = 1",
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "delete", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
		},
		{
			name:           "takes the destination's position when it is ahead of the saved one",
			metadataStates: map[string]any{"dbo.users": aheadLSN},
			wantPosition:   aheadLSN,
		},
		{
			name:           "fails on a destination position that is not text",
			metadataStates: map[string]any{"dbo.users": 42},
			wantErr:        "failed to typecast mtstate to string",
		},
		{
			name: "nothing captured since the saved position reads nothing",
		},
		{
			name:     "a saved position older than every capture instance is lost",
			savedLSN: "00000000000000000000",
			wantErr:  "is earlier than the start LSN of available capture instances",
		},
		{
			name:     "fails when the server cannot be asked for its newest position",
			canceled: true,
			wantErr:  "failed to get MSSQL max LSN",
		},
		{
			name:       "a change the destination cannot write stops the stream",
			statements: []string{"INSERT INTO dbo.users VALUES (1, 'alice')"},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
			callbackErr: errors.New("destination rejected the change"),
			wantErr:     "failed to process MSSQL CDC change",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Every case writes the same row to the same table, so a change leaking between databases shows in got.
			t.Parallel()
			config := testConfig(testhandler.New(t))
			require.NoError(t, mssqltest.Exec(t.Context(), config.Database, "CREATE TABLE dbo.users (id int PRIMARY KEY, name nvarchar(50))"))
			// Setup requires CDC on the database and a capture job, which the first captured table brings.
			require.NoError(t, mssqltest.EnableCDC(t.Context(), config.Database, "users"))
			config.UpdateMethod = map[string]any{"type": "CDC"}
			m := &MSSQL{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close() })
			m.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType})
			stream := types.NewStream("users", "dbo", nil).Wrap(0)
			require.NoError(t, m.PreCDC(t.Context(), []types.StreamInterface{stream}))
			if tc.savedLSN != "" {
				m.state.SetCursor(stream, cdcCursorKey, tc.savedLSN)
			}
			for _, statement := range tc.statements {
				_, err := m.client.ExecContext(t.Context(), statement)
				require.NoError(t, err)
			}
			// SQL Server Agent copies the changes into the change table on its own schedule; operation 3 is an update's old row.
			require.Eventually(t, func() bool {
				var captured int
				err := m.client.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM cdc.dbo_users_CT WHERE __$operation <> 3").Scan(&captured)
				return err == nil && captured == len(tc.want)
			}, time.Minute, 500*time.Millisecond)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var got []abstract.CDCChange
			position, err := m.StreamChanges(ctx, 0, tc.metadataStates, func(_ context.Context, change abstract.CDCChange) error {
				got = append(got, abstract.CDCChange{Kind: change.Kind, Data: change.Data})
				return tc.callbackErr
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, m.PostCDC(t.Context(), 0))
			require.Equal(t, tc.want, got)
			if tc.wantPosition != nil {
				require.Equal(t, tc.wantPosition, position)
				require.Equal(t, tc.wantPosition, m.state.GetCursor(stream, cdcCursorKey))
			}
		})
	}
}

func TestMSSQLChangeStreamConfig(t *testing.T) {
	testCases := []struct {
		name           string
		wantSequential bool
		wantParallel   bool
		wantConcurrent bool
	}{
		{
			name:           "streams each table concurrently, once its full load ends",
			wantConcurrent: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sequential, parallel, concurrent := (&MSSQL{}).ChangeStreamConfig()
			require.Equal(t, tc.wantSequential, sequential)
			require.Equal(t, tc.wantParallel, parallel)
			require.Equal(t, tc.wantConcurrent, concurrent)
		})
	}
}

func TestMSSQLPostCDC(t *testing.T) {
	testutils.UseStateFile(t)
	// savedLSN is the position a previous sync saved, which PreCDC keeps.
	const savedLSN = "0000002a000001000003"
	testCases := []struct {
		name     string
		canceled bool
		wantErr  error
	}{
		{
			name: "keeps the saved position of a stream that streamed none",
		},
		{
			name:     "a canceled context saves nothing",
			canceled: true,
			wantErr:  context.Canceled,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			require.NoError(t, mssqltest.Exec(t.Context(), config.Database, "CREATE TABLE dbo.users (id int PRIMARY KEY, name nvarchar(50))"))
			require.NoError(t, mssqltest.EnableCDC(t.Context(), config.Database, "users"))
			config.UpdateMethod = map[string]any{"type": "CDC"}
			m := &MSSQL{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close() })
			stream := types.NewStream("users", "dbo", nil).Wrap(0)
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			state.SetCursor(stream, cdcCursorKey, savedLSN)
			m.SetupState(state)
			require.NoError(t, m.PreCDC(t.Context(), []types.StreamInterface{stream}))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			require.ErrorIs(t, m.PostCDC(ctx, 0), tc.wantErr)
			require.Equal(t, savedLSN, m.state.GetCursor(stream, cdcCursorKey))
		})
	}
}

func TestMSSQLPreCDC(t *testing.T) {
	testutils.UseStateFile(t)
	const secondInstance = "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'users', @role_name = NULL, @capture_instance = N'dbo_users_next'"
	testCases := []struct {
		name   string
		manage bool
		// statements run once the table's first capture instance, dbo_users, exists
		statements []string
		// cursor is the LSN a previous sync saved, picked from the capture instances' start LSNs
		cursor func(startLSN map[string]string) string
		// standalone sets the source up for standard replication instead of CDC.
		standalone bool
		// table is the table synced, users when empty.
		table string
		// readReplica stands in for a connection to a read-only secondary, which the shared server cannot be.
		readReplica bool
		// primary connects to the same server as the primary that manages capture instances.
		primary  bool
		canceled bool
		// wantInstances names the capture instances left, without the timestamp a new one ends in
		wantInstances []string
		wantErr       string
	}{
		{
			name:       "leaves capture instances alone when it does not manage them",
			manage:     false,
			statements: []string{"ALTER TABLE dbo.users ADD email nvarchar(50)"},
			cursor: func(startLSN map[string]string) string {
				return startLSN["dbo_users"]
			},
			wantInstances: []string{"dbo_users"},
		},
		{
			name:       "keeps an older capture instance while the cursor still reads from it",
			manage:     true,
			statements: []string{secondInstance},
			cursor: func(startLSN map[string]string) string {
				return startLSN["dbo_users"]
			},
			wantInstances: []string{"dbo_users", "dbo_users_next"},
		},
		{
			name:       "drops an older capture instance once the cursor reaches the newer one",
			manage:     true,
			statements: []string{secondInstance},
			cursor: func(startLSN map[string]string) string {
				return startLSN["dbo_users_next"]
			},
			wantInstances: []string{"dbo_users_next"},
		},
		{
			name:       "adds a capture instance after a schema change",
			manage:     true,
			statements: []string{"ALTER TABLE dbo.users ADD email nvarchar(50)"},
			cursor: func(startLSN map[string]string) string {
				return startLSN["dbo_users"]
			},
			wantInstances: []string{"dbo_users", "olake_dbo.users_"},
		},
		{
			name:   "a cursor older than every capture instance fails",
			manage: true,
			cursor: func(map[string]string) string {
				return "00000000000000000000"
			},
			wantInstances: []string{"dbo_users"},
			wantErr:       "please perform a full refresh",
		},
		{
			name:          "a source set up for standard replication has no change stream",
			standalone:    true,
			wantInstances: []string{"dbo_users"},
			wantErr:       "not running in CDC mode",
		},
		{
			name:          "a table without a capture instance fails",
			statements:    []string{"CREATE TABLE dbo.orders (id int PRIMARY KEY)"},
			table:         "orders",
			wantInstances: []string{"dbo_users"},
			wantErr:       "CDC is not enabled for stream dbo.orders",
		},
		{
			name:          "fails when the capture instances cannot be read",
			canceled:      true,
			wantInstances: []string{"dbo_users"},
			wantErr:       "failed to discover capture instances",
		},
		{
			name:          "a read replica without a primary leaves capture instances alone",
			manage:        true,
			statements:    []string{"ALTER TABLE dbo.users ADD email nvarchar(50)"},
			readReplica:   true,
			wantInstances: []string{"dbo_users"},
		},
		{
			name:       "manages capture instances through the primary",
			manage:     true,
			statements: []string{"ALTER TABLE dbo.users ADD email nvarchar(50)"},
			cursor: func(startLSN map[string]string) string {
				return startLSN["dbo_users"]
			},
			primary:       true,
			wantInstances: []string{"dbo_users", "olake_dbo.users_"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Each case waits for SQL Server Agent's capture job, so the cases wait together.
			t.Parallel()
			config := testConfig(testhandler.New(t))
			require.NoError(t, mssqltest.Exec(t.Context(), config.Database, "CREATE TABLE dbo.users (id int PRIMARY KEY, name nvarchar(50))"))
			require.NoError(t, mssqltest.EnableCDC(t.Context(), config.Database, "users"))
			for _, statement := range tc.statements {
				require.NoError(t, mssqltest.Exec(t.Context(), config.Database, statement))
			}
			config.UpdateMethod = map[string]any{"type": "CDC"}
			if tc.standalone {
				config.UpdateMethod = map[string]any{"type": "Standalone"}
			}
			config.ManageCaptureInstances = tc.manage
			if tc.primary {
				config.PrimaryConfig = &PrimaryConfig{Host: config.Host, Port: config.Port, Username: config.Username, Password: config.Password}
			}
			m := &MSSQL{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close() })
			m.isReadReplica = tc.readReplica
			// The capture job sets start LSNs and records schema changes as it reads the log, so a row
			// written after the statements shows it has read past them.
			_, err := m.client.ExecContext(t.Context(), "INSERT INTO dbo.users (id, name) VALUES (1, 'marker')")
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				var pending int
				err := m.client.QueryRowContext(t.Context(), "SELECT (SELECT COUNT(*) FROM cdc.change_tables WHERE start_lsn IS NULL) + "+
					"(SELECT CASE WHEN EXISTS (SELECT 1 FROM cdc.dbo_users_CT WHERE id = 1) THEN 0 ELSE 1 END)").Scan(&pending)
				return err == nil && pending == 0
			}, time.Minute, 500*time.Millisecond)

			var instances []struct {
				Name     string `db:"capture_instance"`
				StartLSN []byte `db:"start_lsn"`
			}
			require.NoError(t, m.client.SelectContext(t.Context(), &instances, "SELECT capture_instance, start_lsn FROM cdc.change_tables"))
			startLSN := map[string]string{}
			for _, instance := range instances {
				startLSN[instance.Name] = hex.EncodeToString(instance.StartLSN)
			}

			table := "users"
			if tc.table != "" {
				table = tc.table
			}
			stream := types.NewStream(table, "dbo", nil).Wrap(0)
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType}
			// a case without a cursor is the first sync, which starts from the newest position
			if tc.cursor != nil {
				state.SetCursor(stream, cdcCursorKey, tc.cursor(startLSN))
			}
			m.SetupState(state)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			err = m.PreCDC(ctx, []types.StreamInterface{stream})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}

			var gotInstances []string
			require.NoError(t, m.client.SelectContext(t.Context(), &gotInstances, "SELECT capture_instance FROM cdc.change_tables"))
			for i, instance := range gotInstances {
				gotInstances[i] = strings.TrimRightFunc(instance, unicode.IsDigit)
			}
			require.ElementsMatch(t, tc.wantInstances, gotInstances)
		})
	}
}
