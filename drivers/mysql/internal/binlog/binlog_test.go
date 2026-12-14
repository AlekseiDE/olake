package binlog

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"
)

func TestNewConnection(t *testing.T) {
	t.Run("cancellation interrupts replication handshake", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		state := Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 4}}
		conn, err := NewConnection(ctx, &Config{
			ServerID: 1001, Host: listener.Addr().String(), HeartbeatPeriod: time.Minute,
		}, state, nil, nil)
		require.NoError(t, err)
		t.Cleanup(conn.Cleanup)

		result := make(chan error, 1)
		go func() {
			_, err := conn.syncer.StartSync(state.Position)
			result <- err
		}()
		require.NoError(t, listener.(*net.TCPListener).SetDeadline(time.Now().Add(5*time.Second)))
		server, err := listener.Accept()
		require.NoError(t, err)
		t.Cleanup(func() { _ = server.Close() })

		// The peer accepts TCP but never sends a MySQL greeting.
		cancel()
		select {
		case err := <-result:
			require.Error(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("replication handshake did not stop after cancellation")
		}
	})
}

func TestBinlog_ValidateServerUUID(t *testing.T) {
	tests := []struct {
		name       string
		savedUUID  string
		sourceUUID string
		wantError  bool
	}{
		{"same server", "server-a", "server-a", false},
		{"different server", "server-a", "server-b", true},
		{"missing source identity", "server-a", "", true},
		{"legacy checkpoint", "", "server-a", false},
		{"legacy MariaDB checkpoint", "", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 157}, ServerUUID: tt.savedUUID}
			err := state.ValidateServerUUID(tt.sourceUUID)
			if !tt.wantError {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, constants.ErrNonRetryable)
			require.Equal(t, errs.CDCPositionLost, errs.From(err).Category)
			require.Equal(t, "mysql.server_uuid_mismatch", errs.From(err).Code)
			require.ErrorContains(t, err, "mysql-bin.000001")
		})
	}
}

func TestConnection_StreamMessages(t *testing.T) {
	t.Run("GTIDs disabled after initialization", func(t *testing.T) {
		gtid := testSID + ":1-2"
		state := Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 200}, GTIDSet: &gtid}
		conn, err := NewConnection(context.Background(), &Config{ServerID: 1001}, state, nil, nil)
		require.NoError(t, err)
		t.Cleanup(conn.Cleanup)

		err = conn.StreamMessages(context.Background(), nil, Binlog{Position: state.Position}, nil)
		require.ErrorIs(t, err, constants.ErrNonRetryable)
		require.Equal(t, errs.CDCPositionLost, errs.From(err).Category)
		require.Equal(t, "mysql.gtid_disabled", errs.From(err).Code)
	})

	tests := []struct {
		name       string
		recovery   bool
		savedUUID  string
		targetUUID string
	}{
		{"legacy checkpoint adopts SQL owner", false, "", "server-a"},
		{"legacy checkpoint adopts recovery owner", true, "", "server-a"},
		{"legacy recovery target preserves saved owner", true, "server-a", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, mock.ExpectationsWereMet())
				_ = db.Close()
			})
			state := Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 200}, ServerUUID: tt.savedUUID}
			target := Binlog{Position: mysql.Position{Name: state.Position.Name, Pos: 300}, ServerUUID: tt.targetUUID}
			if !tt.recovery {
				mock.ExpectQuery("SELECT @@version").WillReturnRows(sqlmock.NewRows([]string{"version"}).AddRow("8.4.2"))
				mock.ExpectQuery(jdbc.MySQLGTIDModeQuery()).WillReturnRows(sqlmock.NewRows([]string{"uuid", "mode"}).AddRow(target.ServerUUID, "OFF"))
				mock.ExpectQuery(jdbc.MySQLMasterStatusQueryNew()).WillReturnRows(sqlmock.NewRows([]string{"file", "position", "do", "ignore", "gtids"}).
					AddRow(target.Position.Name, target.Position.Pos, "", "", ""))
				target = Binlog{}
			}
			// SQL or destination metadata identifies A; the replication endpoint now reaches B.
			address := testReplicationServer(t, jdbc.MySQLServerUUIDQuery(), "server-b")
			conn, err := NewConnection(context.Background(), &Config{ServerID: 1001, Host: address}, state, nil, nil)
			require.NoError(t, err)
			t.Cleanup(conn.Cleanup)
			err = conn.StreamMessages(context.Background(), sqlx.NewDb(db, "sqlmock"), target, nil)
			require.ErrorIs(t, err, constants.ErrNonRetryable)
			require.Equal(t, "mysql.server_uuid_mismatch", errs.From(err).Code)
			require.Equal(t, "server-a", conn.ServerUUID)
		})
	}

	t.Run("recovery target conflicts with saved owner", func(t *testing.T) {
		state := Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 200}, ServerUUID: "server-a"}
		conn, err := NewConnection(context.Background(), &Config{ServerID: 1001}, state, nil, nil)
		require.NoError(t, err)
		t.Cleanup(conn.Cleanup)
		target := Binlog{Position: mysql.Position{Name: state.Position.Name, Pos: 300}, ServerUUID: "server-b"}
		err = conn.StreamMessages(context.Background(), nil, target, nil)
		require.ErrorIs(t, err, constants.ErrNonRetryable)
		require.Equal(t, "mysql.server_uuid_mismatch", errs.From(err).Code)
		require.Equal(t, state.ServerUUID, conn.ServerUUID)
	})
}

func TestConnection_ValidateReplicationServer(t *testing.T) {
	saved, err := parseGTIDSet(testSID + ":1-2")
	require.NoError(t, err)
	target, err := parseGTIDSet(testSID + ":1-3")
	require.NoError(t, err)
	tests := []struct {
		name      string
		saved     mysql.GTIDSet
		target    mysql.GTIDSet
		query     string
		values    []string
		wantUUID  string
		wantError string
	}{
		{"file uses owner", nil, nil, jdbc.MySQLServerUUIDQuery(), []string{"server-a"}, "", ""},
		{"migration uses owner", nil, target, jdbc.MySQLServerUUIDQuery(), []string{"server-a"}, "", ""},
		{"GTIDs accept promoted server", saved, target, jdbc.MySQLGTIDStateQuery(), []string{"server-b", "ON", target.String(), ""}, "server-b", ""},
		{"GTIDs reject missing history", saved, target, jdbc.MySQLGTIDStateQuery(), []string{"server-b", "ON", saved.String(), ""}, "", "mysql.gtid_history_missing"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			address := testReplicationServer(t, tt.query, tt.values...)
			peer, err := client.Connect(address, "", "", "")
			require.NoError(t, err)
			t.Cleanup(func() { _ = peer.Close() })
			conn := Connection{ServerUUID: "server-a", gtidSet: tt.saved, targetGTIDSet: tt.target}
			err = conn.validateReplicationServer(peer)
			if tt.wantError != "" {
				require.ErrorIs(t, err, constants.ErrNonRetryable)
				require.Equal(t, tt.wantError, errs.From(err).Code)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantUUID, conn.replicationUUID)
		})
	}
}

func TestConnection_HandleStreamError(t *testing.T) {
	resume := mysql.Position{Name: "bin.000001", Pos: 400}
	fileError := mysql.NewError(mysql.ER_MASTER_FATAL_ERROR_READING_BINLOG, "Cannot replicate anonymous transaction when @@GLOBAL.GTID_MODE = ON")
	gtidError := mysql.NewError(mysql.ER_MASTER_FATAL_ERROR_READING_BINLOG, "Cannot replicate anonymous transaction when AUTO_POSITION = 1")
	for _, tt := range []struct {
		name       string
		mode       syncMode
		recovering bool
		position   uint32
		cause      error
		want       string
	}{
		{"other 1236", migrationMode, false, 100, mysql.NewError(1236, "Could not find first log file"), ""},
		{"other MySQL error", migrationMode, false, 100, mysql.NewError(1105, fileError.Message), ""},
		{"network error", migrationMode, false, 100, context.DeadlineExceeded, ""},
		{"file fallback cannot read pending anonymous transaction", fileMode, false, 400, fileError, "ON_PERMISSIVE"},
		{"migration already delivered pending events", migrationMode, false, 500, fileError, "ON_PERMISSIVE"},
		{"partial migration recovery keeps GTID boundary", migrationMode, true, 100, fileError, "committed GTID checkpoint"},
		{"GTID resume cannot use file coordinates", gtidMode, false, 100, gtidError, "committed GTID checkpoint"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			run := syncRun{mode: tt.mode, recovering: tt.recovering, resumePos: resume}
			conn := Connection{CurrentPos: mysql.Position{Name: resume.Name, Pos: tt.position}}
			readErr := fmt.Errorf("failed to get binlog event: %w", tt.cause)
			err := conn.handleStreamError(context.Background(), &run, readErr)
			if tt.want == "" {
				require.Same(t, readErr, err)
				return
			}
			require.ErrorContains(t, err, tt.want)
			require.ErrorIs(t, err, constants.ErrNonRetryable)
			require.ErrorIs(t, err, tt.cause)
		})
	}
}

func TestGetCurrentBinlogPosition(t *testing.T) {
	testCases := []struct {
		name    string
		version string
		// query is the status statement the version calls for.
		query    string
		status   *sqlmock.Rows
		queryErr error
		want     mysql.Position
		wantErr  string
		// wantCode is the precondition code on the error, "" when it is unclassified.
		wantCode string
	}{
		{
			name:    "mysql 8.0 reads SHOW MASTER STATUS",
			version: "8.0.36",
			query:   jdbc.MySQLMasterStatusQuery(),
			status:  sqlmock.NewRows(binlogStatusColumns).AddRow("binlog.000003", 157, "", "", testSID+":1-5"),
			want:    mysql.Position{Name: "binlog.000003", Pos: 157},
		},
		{
			name:    "mysql 8.4 reads SHOW BINARY LOG STATUS",
			version: "8.4.2",
			query:   jdbc.MySQLMasterStatusQueryNew(),
			status:  sqlmock.NewRows(binlogStatusColumns).AddRow("binlog.000004", 4, "", "", ""),
			want:    mysql.Position{Name: "binlog.000004", Pos: 4},
		},
		{
			name:    "mysql 9 keeps the 8.4 status query",
			version: "9.1.0",
			query:   jdbc.MySQLMasterStatusQueryNew(),
			status:  sqlmock.NewRows(binlogStatusColumns).AddRow("binlog.000005", 900, "", "", ""),
			want:    mysql.Position{Name: "binlog.000005", Pos: 900},
		},
		{
			name:    "mariadb 11 keeps SHOW MASTER STATUS and its four columns",
			version: "11.4.2-MariaDB",
			query:   jdbc.MySQLMasterStatusQuery(),
			status:  sqlmock.NewRows(binlogStatusColumns[:4]).AddRow("mariadb-bin.000002", 342, "", ""),
			want:    mysql.Position{Name: "mariadb-bin.000002", Pos: 342},
		},
		{
			name:     "an empty status means binary logging is off",
			version:  "8.0.36",
			query:    jdbc.MySQLMasterStatusQuery(),
			status:   sqlmock.NewRows(binlogStatusColumns),
			wantErr:  ErrNoBinlogPosition.Error(),
			wantCode: "mysql.binlog_disabled",
		},
		{
			name:    "a failed row read is not binary logging off",
			version: "8.0.36",
			query:   jdbc.MySQLMasterStatusQuery(),
			status:  sqlmock.NewRows(binlogStatusColumns).AddRow("binlog.000003", 157, "", "", "").RowError(0, errors.New("connection reset")),
			wantErr: "failed to read master status: connection reset",
		},
		{
			name:    "a mysql status without the GTID column fails to scan",
			version: "8.0.36",
			query:   jdbc.MySQLMasterStatusQuery(),
			status:  sqlmock.NewRows(binlogStatusColumns[:4]).AddRow("binlog.000003", 157, "", ""),
			wantErr: "failed to scan MySQL binlog position",
		},
		{
			name:     "a failed status query is returned",
			version:  "8.4.2",
			query:    jdbc.MySQLMasterStatusQueryNew(),
			queryErr: errors.New("access denied"),
			wantErr:  "failed to get master status: access denied",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, mock := newMockDB(t)
			mock.ExpectQuery("SELECT @@version").WillReturnRows(sqlmock.NewRows([]string{"@@version"}).AddRow(tc.version))
			status := mock.ExpectQuery(tc.query)
			if tc.queryErr != nil {
				status.WillReturnError(tc.queryErr)
			} else {
				status.WillReturnRows(tc.status)
			}

			got, err := GetCurrentBinlogPosition(context.Background(), client)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantCode, errs.From(err).Code)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestGetCurrentBinlogState(t *testing.T) {
	gtid := testSID + ":1-5"
	testCases := []struct {
		name    string
		version string
		// gtidMode answers MySQL's identity read; MariaDB is never asked it.
		gtidMode string
		query    string
		status   *sqlmock.Rows
		queryErr error
		want     Binlog
		wantErr  string
		wantCode string
	}{
		{
			name:     "mysql 8.4 with GTIDs on keeps the executed set",
			version:  "8.4.2",
			gtidMode: "ON",
			query:    jdbc.MySQLMasterStatusQueryNew(),
			status:   sqlmock.NewRows(binlogStatusColumns).AddRow("binlog.000003", 157, "", "", gtid),
			want:     Binlog{Position: mysql.Position{Name: "binlog.000003", Pos: 157}, ServerUUID: "server-a", GTIDSet: &gtid},
		},
		{
			name:     "mysql 8.0 with GTIDs off drops the executed set",
			version:  "8.0.36",
			gtidMode: "OFF",
			query:    jdbc.MySQLMasterStatusQuery(),
			status:   sqlmock.NewRows(binlogStatusColumns).AddRow("binlog.000003", 157, "", "", ""),
			want:     Binlog{Position: mysql.Position{Name: "binlog.000003", Pos: 157}, ServerUUID: "server-a"},
		},
		{
			name:    "mariadb reports no server identity",
			version: "10.11.9-MariaDB",
			query:   jdbc.MySQLMasterStatusQuery(),
			status:  sqlmock.NewRows(binlogStatusColumns[:4]).AddRow("mariadb-bin.000002", 342, "", ""),
			want:    Binlog{Position: mysql.Position{Name: "mariadb-bin.000002", Pos: 342}},
		},
		{
			name:     "an empty status means binary logging is off",
			version:  "8.4.2",
			gtidMode: "ON",
			query:    jdbc.MySQLMasterStatusQueryNew(),
			status:   sqlmock.NewRows(binlogStatusColumns),
			wantErr:  ErrNoBinlogPosition.Error(),
			wantCode: "mysql.binlog_disabled",
		},
		{
			name:     "a failed status query is returned",
			version:  "8.0.36",
			gtidMode: "ON",
			query:    jdbc.MySQLMasterStatusQuery(),
			queryErr: errors.New("access denied"),
			wantErr:  "failed to get master status: access denied",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, mock := newMockDB(t)
			mock.ExpectQuery("SELECT @@version").WillReturnRows(sqlmock.NewRows([]string{"@@version"}).AddRow(tc.version))
			if tc.gtidMode != "" {
				mock.ExpectQuery(jdbc.MySQLGTIDModeQuery()).WillReturnRows(sqlmock.NewRows([]string{"@@server_uuid", "@@gtid_mode"}).AddRow("server-a", tc.gtidMode))
			}
			status := mock.ExpectQuery(tc.query)
			if tc.queryErr != nil {
				status.WillReturnError(tc.queryErr)
			} else {
				status.WillReturnRows(tc.status)
			}

			got, err := GetCurrentBinlogState(context.Background(), client)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantCode, errs.From(err).Code)
			require.Equal(t, tc.want, got)
		})
	}
}

type replicationQueryHandler struct {
	server.EmptyHandler
	query  string
	result *mysql.Result
}

func (h replicationQueryHandler) HandleQuery(query string) (*mysql.Result, error) {
	if query != h.query {
		return nil, fmt.Errorf("unexpected replication query: %s", query)
	}
	return h.result, nil
}

func testReplicationServer(t *testing.T, query string, values ...string) string {
	t.Helper()
	names, row := make([]string, len(values)), make([]interface{}, len(values))
	for i, value := range values {
		names[i], row[i] = fmt.Sprintf("column%d", i), value
	}
	result, err := mysql.BuildSimpleResultset(names, [][]interface{}{row}, false)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		peer, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		defer peer.Close()
		_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
		conn, err := server.NewConn(peer, "", "", replicationQueryHandler{query: query, result: &mysql.Result{Resultset: result}})
		if err == nil {
			err = conn.HandleCommand()
		}
		done <- err
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		require.NoError(t, <-done)
	})
	return listener.Addr().String()
}

// binlogStatusColumns are the columns of SHOW MASTER STATUS on MySQL; MariaDB has the first four.
var binlogStatusColumns = []string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}

// newMockDB returns a client whose queries must match the jdbc strings exactly and all be made by the test's end.
func newMockDB(t *testing.T) (*sqlx.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, mock.ExpectationsWereMet())
		_ = db.Close()
	})
	return sqlx.NewDb(db, "sqlmock"), mock
}
