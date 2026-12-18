package driver

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/drivers/mysql/internal/binlog"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/stretchr/testify/require"
)

func TestMySQL_StreamChanges(t *testing.T) {
	testutils.UseStateFile(t)
	const columnTypes = `CREATE TABLE column_types (id int PRIMARY KEY, tiny tinyint, utiny tinyint unsigned, usmall smallint unsigned,
		umedium mediumint unsigned, uint int unsigned, ubig bigint unsigned, flag bit(1), flags bit(8),
		price decimal(10,2) unsigned, exact decimal(38,10), ratio float, score double, code char(5), name varchar(10),
		latin varchar(10) CHARACTER SET latin1, wide varchar(10) CHARACTER SET utf16, little varchar(10) CHARACTER SET utf16le, note text,
		padded binary(4), bytes varbinary(4), data blob, level enum('low','high'), tags set('a','b','c'),
		accent enum('é','x') CHARACTER SET latin1, born date, alarm time(3), made year, stamp timestamp(6) NULL, created datetime(6), spot point)`
	resumable := MySQLGlobalState{
		ServerID: 1001,
		State:    binlog.Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 200}},
	}
	testCases := []struct {
		name string
		// metadataPos is the offset an unrelated server's checkpoint claims in our binlog file, which can be
		// ahead of or behind ours; StreamChanges must reject it before opening a connection.
		metadataPos uint32
		statements  []string
		// secured connects through an ssh bastion, as a user the server turns away without TLS.
		secured bool
		// committed are the tables whose destination had every change of statements when the sync before this one
		// died without saving its source state; later are the changes made since.
		committed []string
		later     []string
		// saved edits the source state the sync before this one left.
		saved func(state *MySQLGlobalState)
		// write takes each change in place of the destination, and can end the sync.
		write func(cancel context.CancelFunc) error
		want  []abstract.CDCChange
		// backfilled is a table whose rows the sync must deliver just as the backfill reads them, in place of want.
		backfilled string
		// wantNext is what the sync after this one reads: no change twice, and none left out.
		wantNext []abstract.CDCChange
		// global is the saved source state of a case that fails before reading the binlog, with its metadata and config.
		global   *types.GlobalState
		metadata map[string]any
		config   *Config
		wantErr  string
		// wantSyncErr is the error of a sync that did reach the server, or of saving its state.
		wantSyncErr string
	}{
		{
			name:    "a missing source state fails",
			wantErr: "invalid global state; state is missing",
		},
		{
			name: "a source state that does not decode fails",
			global: &types.GlobalState{
				State: "not a state",
			},
			wantErr: "failed to unmarshal global state",
		},
		{
			name: "a source state without a server id fails",
			global: &types.GlobalState{
				State: MySQLGlobalState{},
			},
			wantErr: "invalid global state; server_id is missing",
		},
		{
			name: "metadata that is not text fails",
			global: &types.GlobalState{
				State: resumable,
			},
			metadata: map[string]any{
				"orders": 42,
			},
			wantErr: "failed to typecast raw metadata state of type[int] to string",
		},
		{
			name: "metadata that does not decode fails",
			global: &types.GlobalState{
				State: resumable,
			},
			metadata: map[string]any{
				"orders": "{",
			},
			wantErr: "failed to unmarshal metadata state",
		},
		{
			name: "a port outside the TCP range fails before the binlog is read",
			global: &types.GlobalState{
				State: resumable,
			},
			config: &Config{
				Port: 70000,
			},
			wantErr: "invalid mysql port: 70000",
		},
		{
			// The port is checked after the metadata, so failing on it shows the stream without metadata was passed over.
			name: "a stream without saved metadata goes on to read the binlog",
			global: &types.GlobalState{
				State: resumable,
			},
			metadata: map[string]any{
				"orders": nil,
			},
			config: &Config{
				Port: 70000,
			},
			wantErr: "invalid mysql port: 70000",
		},
		{
			name: "a TLS config that cannot be built fails before the binlog is read",
			global: &types.GlobalState{
				State: resumable,
			},
			config: &Config{
				Port:             3306,
				SSLConfiguration: &utils.SSLConfig{Mode: utils.SSLModeVerifyCA},
			},
			wantErr: "failed to build TLS config for binlog",
		},
		{
			name:        "metadata behind",
			metadataPos: 100,
		},
		{
			name:        "same position",
			metadataPos: 200,
		},
		{
			name:        "metadata ahead",
			metadataPos: 300,
		},
		{
			name:       "streams an insert",
			statements: []string{"INSERT INTO users VALUES (1, 'alice')"},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
		},
		{
			name: "streams an update with the new row",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
				"UPDATE users SET name = 'bob' WHERE id = 1",
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "update", Data: map[string]any{"id": int32(1), "name": "bob"}},
			},
		},
		{
			name: "streams a delete with the old row",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
				"DELETE FROM users WHERE id = 1",
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "delete", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
		},
		{
			name: "streams over TLS through an ssh bastion",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
			},
			secured: true,
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
		},
		{
			name: "streams each row of one statement",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice'), (2, NULL)",
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "insert", Data: map[string]any{"id": int32(2), "name": nil}},
			},
		},
		{
			name: "every column type reads the same as in the backfill",
			statements: []string{
				`INSERT INTO column_types VALUES (1, -7, 200, 65000, 16777215, 4294967295, 18446744073709551615, b'1', b'10101010',
					12345.60, 1234567890.0123456789, 1.5, 0.1, 'ab ', 'héllo', 'héllo', 'héllo', 'héllo', '',
					0x0102, 0x0102, 0xff00, 'high', 'a,c', 'é', '2024-01-02', '-12:34:56.789', 2024,
					'2024-01-02 03:04:05.123456', '2024-01-02 03:04:05.123456', ST_GeomFromText('POINT(1 2)'))`,
				`INSERT INTO column_types (id) VALUES (2)`,
			},
			backfilled: "column_types",
		},
		{
			name: "a column added between two rows arrives with the second",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
				"ALTER TABLE users ADD COLUMN age int",
				"INSERT INTO users VALUES (2, 'bob', 30)",
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "insert", Data: map[string]any{"id": int32(2), "name": "bob", "age": int32(30)}},
			},
		},
		{
			name: "recovery reads only the table left behind, up to where the other one committed",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
				"INSERT INTO orders VALUES (10, 1)",
			},
			committed: []string{"users"},
			later: []string{
				"INSERT INTO users VALUES (2, 'bob')",
				"INSERT INTO orders VALUES (20, 2)",
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(10), "user_id": int32(1)}},
			},
			wantNext: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(2), "name": "bob"}},
				{Kind: "insert", Data: map[string]any{"id": int32(20), "user_id": int32(2)}},
			},
		},
		{
			name: "recovery reads nothing once every table committed",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
				"INSERT INTO orders VALUES (10, 1)",
			},
			committed: []string{"users", "orders"},
			later: []string{
				"INSERT INTO users VALUES (2, 'bob')",
			},
			wantNext: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(2), "name": "bob"}},
			},
		},
		{
			name: "a change the destination refuses fails the sync, and the next one starts over",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
				"INSERT INTO users VALUES (2, 'bob')",
			},
			write: func(context.CancelFunc) error { return errors.New("destination refused the row") },
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
			wantNext: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "insert", Data: map[string]any{"id": int32(2), "name": "bob"}},
			},
			wantSyncErr: "destination refused the row",
		},
		{
			name: "a sync canceled partway keeps its saved position, and the next one starts over",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
				"INSERT INTO users VALUES (2, 'bob')",
			},
			write: func(cancel context.CancelFunc) error {
				cancel()
				return nil
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
			wantNext: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "insert", Data: map[string]any{"id": int32(2), "name": "bob"}},
			},
			wantSyncErr: "context canceled",
		},
		{
			name: "a position saved on another server fails before the binlog is read",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
			},
			saved:       func(state *MySQLGlobalState) { state.State.ServerUUID = "another-server" },
			wantSyncErr: `MySQL server UUID changed from "another-server"`,
		},
		{
			name: "a position in a binlog file the server purged fails",
			statements: []string{
				"INSERT INTO users VALUES (1, 'alice')",
			},
			saved:       func(state *MySQLGlobalState) { state.State.Position.Name = "mysql-bin.000000" },
			wantSyncErr: "Could not find first log file name in binary log index file",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.wantErr != "" {
				m := &MySQL{config: tc.config, state: &types.State{RWMutex: &sync.RWMutex{}, Global: tc.global}}
				_, err := m.StreamChanges(context.Background(), 0, tc.metadata, nil)
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			if tc.metadataPos != 0 {
				state := MySQLGlobalState{
					ServerID: 1001,
					State:    binlog.Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 200}, ServerUUID: "server-a"},
				}
				m := &MySQL{state: &types.State{RWMutex: &sync.RWMutex{}, Global: &types.GlobalState{State: state}}}
				metadata, err := json.Marshal(binlog.Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: tc.metadataPos}, ServerUUID: "server-b"})
				if err != nil {
					t.Fatal(err)
				}
				_, err = m.StreamChanges(context.Background(), 0, map[string]any{"orders": string(metadata)}, nil)
				if !errors.Is(err, constants.ErrNonRetryable) || !strings.Contains(err.Error(), "invalid metadata for stream[orders]") {
					t.Fatalf("expected rejection before opening a connection, got %v", err)
				}
				if got := m.state.GetGlobal().State; !reflect.DeepEqual(got, state) {
					t.Fatalf("source state changed: got %+v, want %+v", got, state)
				}
				return
			}
			// Every case writes the same row to the same table, so a change leaking between databases shows in got.
			t.Parallel()
			config := testConfig(testhandler.New(t))
			config.UpdateMethod = map[string]any{"initial_wait_time": 120}
			if tc.secured {
				useUser(t, config, "ALL ON `"+config.Database+"`.*", "REPLICATION CLIENT, REPLICATION SLAVE ON *.*")
				standardSource(t, "ALTER USER `"+config.Username+"` REQUIRE SSL")
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeRequire}
				config.SSHConfig = sshtest.Bastion(t)
				config.Host = sshtest.PrivateHost
			}
			m := &MySQL{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close() })
			run := func(statements ...string) {
				for _, statement := range statements {
					_, err := m.client.ExecContext(t.Context(), statement)
					require.NoError(t, err)
				}
			}
			run("CREATE TABLE users (id int PRIMARY KEY, name text)", "CREATE TABLE orders (id int PRIMARY KEY, user_id int)", columnTypes)
			m.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType})
			require.NoError(t, m.PreCDC(t.Context(), []types.StreamInterface{
				types.NewStream("users", config.Database, nil).Wrap(0),
				types.NewStream("orders", config.Database, nil).Wrap(0),
				types.NewStream("column_types", config.Database, nil).Wrap(0),
			}))
			saved := m.state.GetGlobal().State.(MySQLGlobalState)
			if tc.saved != nil {
				tc.saved(&saved)
				m.state.SetGlobal(saved)
			}
			run(tc.statements...)
			reached, err := binlog.GetCurrentBinlogState(t.Context(), m.client)
			require.NoError(t, err)
			committed, err := json.Marshal(reached)
			require.NoError(t, err)
			metadata := map[string]any{}
			for _, table := range tc.committed {
				metadata[config.Database+"."+table] = string(committed)
			}
			run(tc.later...)
			want := tc.want
			if tc.backfilled != "" {
				stream, err := m.ProduceSchema(t.Context(), types.StreamID{Namespace: config.Database, Name: tc.backfilled})
				require.NoError(t, err)
				require.NoError(t, m.ChunkIterator(t.Context(), stream.Wrap(0), types.Chunk{Min: "0", Max: nil}, func(_ context.Context, record map[string]any, _ int64) error {
					want = append(want, abstract.CDCChange{Kind: "insert", Data: record})
					return nil
				}))
				require.NotEmpty(t, want)
			}
			// readChanges syncs the way the abstract driver does, canceling a failed sync before PostCDC so it saves nothing.
			readChanges := func(metadata map[string]any, write func(context.CancelFunc) error) ([]abstract.CDCChange, error) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var got []abstract.CDCChange
				_, err := m.StreamChanges(ctx, 0, metadata, func(_ context.Context, change abstract.CDCChange) error {
					got = append(got, abstract.CDCChange{Kind: change.Kind, Data: change.Data})
					if write != nil {
						return write(cancel)
					}
					return nil
				})
				if err != nil {
					cancel()
				}
				return got, errors.Join(err, m.PostCDC(ctx, 0))
			}

			got, err := readChanges(metadata, tc.write)
			require.Equal(t, want, got)
			if tc.wantSyncErr != "" {
				require.ErrorContains(t, err, tc.wantSyncErr)
				require.Equal(t, saved, m.state.GetGlobal().State, "a failed sync moves no position")
			} else {
				require.NoError(t, err)
			}
			if tc.saved != nil {
				return // the next sync fails on the same position
			}
			got, err = readChanges(nil, nil)
			require.NoError(t, err)
			require.Equal(t, tc.wantNext, got, "the next sync")
		})
	}
}

func TestMySQL_PostCDC(t *testing.T) {
	testutils.UseStateFile(t)
	tests := []struct {
		name       string
		serverUUID string
		canceled   bool
	}{
		{"known server", "server-a", false},
		{"legacy identity stays unknown", "", false},
		{"failed sync preserves checkpoint", "server-a", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := MySQLGlobalState{
				ServerID: 1001,
				State:    binlog.Binlog{Position: mysql.Position{Name: "mysql-bin.000001", Pos: 200}, ServerUUID: tt.serverUUID},
			}
			conn, err := binlog.NewConnection(context.Background(), &binlog.Config{ServerID: state.ServerID}, state.State, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			conn.CurrentPos.Pos = 300
			m := &MySQL{state: &types.State{RWMutex: &sync.RWMutex{}, Global: &types.GlobalState{State: state}}, BinlogConn: conn}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.canceled {
				cancel()
			}
			err = m.PostCDC(ctx, 0)
			if tt.canceled {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected cancellation, got %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				state.State.Position.Pos = 300
			}
			if got := m.state.GetGlobal().State; !reflect.DeepEqual(got, state) {
				t.Fatalf("got checkpoint %+v, want %+v", got, state)
			}
		})
	}
}

func TestMySQL_GTIDRecovery(t *testing.T) {
	testutils.UseStateFile(t)
	const sid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	start, end := sid+":1-2", sid+":1-3"
	orders := &types.ConfiguredStream{Stream: types.NewStream("orders", "demo", nil)}
	other := &types.ConfiguredStream{Stream: types.NewStream("other", "demo", nil)}
	tests := []struct {
		name      string
		otherGTID string
		wantError string
	}{
		{"all streams committed before state save", end, ""},
		{"conflicting committed boundaries", sid + ":1-4", "disagree"},
		{"incomparable histories", sid + ":1:3", "different transaction histories"},
		// Both destinations are ahead of source state, but neither contains the other.
		{"incomparable committed boundaries", sid + ":1-2:4", "invalid metadata for stream["},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			initial := MySQLGlobalState{ServerID: 1001, State: binlog.Binlog{
				Position: mysql.Position{Name: "bin.000009", Pos: 500}, ServerUUID: "a", GTIDSet: &start,
			}}
			checkpoint := binlog.Binlog{Position: mysql.Position{Name: "bin.000001", Pos: 100}, ServerUUID: "b", GTIDSet: &end}
			metadata := map[string]any{}
			for streamID, gtid := range map[string]string{orders.ID(): end, other.ID(): tt.otherGTID} {
				value := checkpoint
				value.GTIDSet = &gtid
				data, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				metadata[streamID] = string(data)
			}
			m, _ := newMockMySQL(t)
			m.config = &Config{Port: 3306}
			m.state = &types.State{RWMutex: &sync.RWMutex{}, Global: &types.GlobalState{State: initial}}
			m.streams = []types.StreamInterface{orders, other}
			// No SQL queries: completed destination commits must recover without a live source.
			got, err := m.StreamChanges(context.Background(), 0, metadata, nil)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("got %v, want %s", err, tt.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, checkpoint) {
				t.Fatalf("got %+v, want %+v", got, checkpoint)
			}
			if err := m.PostCDC(context.Background(), 0); err != nil {
				t.Fatal(err)
			}
			want := MySQLGlobalState{ServerID: initial.ServerID, State: checkpoint}
			if !reflect.DeepEqual(m.state.GetGlobal().State, want) {
				t.Fatalf("recovered source state differs: %+v", m.state.GetGlobal())
			}
		})
	}
}

func TestMySQL_FileRecovery(t *testing.T) {
	testutils.UseStateFile(t)
	orders := &types.ConfiguredStream{Stream: types.NewStream("orders", "demo", nil)}
	other := &types.ConfiguredStream{Stream: types.NewStream("other", "demo", nil)}
	tests := []struct {
		name                string
		ordersPos, otherPos uint32
		wantError           string
	}{
		{"all streams committed before state save", 900, 900, ""},
		{"partial recovery still reads source", 900, 400, "source unavailable"},
		{"no recovery point still reads source", 400, 400, "source unavailable"},
		{"conflicting committed boundaries", 900, 1000, "disagree"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			initial := MySQLGlobalState{ServerID: 1001, State: binlog.Binlog{
				Position: mysql.Position{Name: "bin.000001", Pos: 400}, ServerUUID: "a",
			}}
			checkpoint := binlog.Binlog{Position: mysql.Position{Name: "bin.000001", Pos: 900}, ServerUUID: "a"}
			require.NoError(t, json.Unmarshal([]byte(`{"schemas":{"demo.orders":{"columns":[{"name":"id"}],"anchored_at":{"Name":"bin.000001","Pos":300}}}}`), &checkpoint))
			metadata := map[string]any{}
			for streamID, pos := range map[string]uint32{orders.ID(): tt.ordersPos, other.ID(): tt.otherPos} {
				value := checkpoint
				value.Position.Pos = pos
				data, err := json.Marshal(value)
				require.NoError(t, err)
				metadata[streamID] = string(data)
			}
			m, mock := newMockMySQL(t)
			m.config = &Config{Port: 3306}
			m.state = &types.State{RWMutex: &sync.RWMutex{}, Global: &types.GlobalState{State: initial}}
			m.streams = []types.StreamInterface{orders, other}
			if tt.wantError == "source unavailable" {
				mock.ExpectQuery("SELECT @@version").WillReturnError(errors.New(tt.wantError))
			}

			// Completed commits recover their checkpoint and schemas without any SQL queries.
			got, err := m.StreamChanges(context.Background(), 0, metadata, nil)
			require.Equal(t, initial, m.state.GetGlobal().State)
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, checkpoint, got)
			require.NoError(t, m.PostCDC(context.Background(), 0))
			want := MySQLGlobalState{ServerID: initial.ServerID, State: checkpoint}
			require.Equal(t, want, m.state.GetGlobal().State)

			// Adopting committed progress does not make file positions portable to another server.
			mock.ExpectQuery("SELECT @@version").WillReturnRows(sqlmock.NewRows([]string{"version"}).AddRow("8.0.36"))
			mock.ExpectQuery("SELECT @@lower_case_table_names").WillReturnRows(sqlmock.NewRows([]string{"lower_case_table_names"}).AddRow(0))
			mock.ExpectQuery("SELECT @@version").WillReturnRows(sqlmock.NewRows([]string{"version"}).AddRow("8.0.36"))
			mock.ExpectQuery("SELECT @@server_uuid, @@gtid_mode").WillReturnRows(sqlmock.NewRows([]string{"uuid", "mode"}).AddRow("b", "OFF"))
			mock.ExpectQuery("SHOW MASTER STATUS").WillReturnRows(sqlmock.NewRows([]string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}).AddRow("bin.000001", 1000, "", "", ""))
			_, err = m.StreamChanges(context.Background(), 0, metadata, nil)
			require.NotNil(t, m.BinlogConn)
			t.Cleanup(m.BinlogConn.Cleanup)
			require.ErrorIs(t, err, constants.ErrNonRetryable)
			require.ErrorContains(t, err, "server UUID changed")
			require.Equal(t, want, m.state.GetGlobal().State)
		})
	}
}

func TestMySQL_MigrationRecovery(t *testing.T) {
	testutils.UseStateFile(t)
	gtid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-3"
	checkpoint := binlog.Binlog{Position: mysql.Position{Name: "bin.000001", Pos: 900}, ServerUUID: "a", GTIDSet: &gtid}
	orders := &types.ConfiguredStream{Stream: types.NewStream("orders", "demo", nil)}
	other := &types.ConfiguredStream{Stream: types.NewStream("other", "demo", nil)}
	for _, owner := range []string{"a", ""} {
		t.Run("legacy source owner "+owner, func(t *testing.T) {
			initial := MySQLGlobalState{ServerID: 1001, State: binlog.Binlog{Position: mysql.Position{Name: "bin.000001", Pos: 400}, ServerUUID: owner}}
			m := &MySQL{config: &Config{Port: 3306},
				state:   &types.State{RWMutex: &sync.RWMutex{}, Global: &types.GlobalState{State: initial}},
				streams: []types.StreamInterface{orders, other}}
			data, err := json.Marshal(checkpoint)
			if err != nil {
				t.Fatal(err)
			}
			// Migration committed before source-state save; recovery needs no SQL connection.
			fileData, err := json.Marshal(binlog.Binlog{Position: checkpoint.Position, ServerUUID: owner})
			if err != nil {
				t.Fatal(err)
			}
			got, err := m.StreamChanges(context.Background(), 0, map[string]any{orders.ID(): string(data), other.ID(): string(fileData)}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, checkpoint) {
				t.Fatalf("got %+v, want %+v", got, checkpoint)
			}
			if err := m.PostCDC(context.Background(), 0); err != nil {
				t.Fatal(err)
			}
			want := MySQLGlobalState{ServerID: initial.ServerID, State: checkpoint}
			if !reflect.DeepEqual(m.state.GetGlobal().State, want) {
				t.Fatalf("got state %+v, want %+v", m.state.GetGlobal(), want)
			}
		})
	}
}

func TestMySQL_LegacyMetadataAfterMigration(t *testing.T) {
	gtid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-3"
	for _, owner := range []string{"a", ""} {
		t.Run("legacy metadata owner "+owner, func(t *testing.T) {
			m, mock := newMockMySQL(t)
			initial := MySQLGlobalState{ServerID: 1001, State: binlog.Binlog{
				Position: mysql.Position{Name: "bin.000001", Pos: 100}, ServerUUID: "b", GTIDSet: &gtid,
			}}
			m.config = &Config{Port: 3306}
			m.state = &types.State{RWMutex: &sync.RWMutex{}, Global: &types.GlobalState{State: initial}}
			metadata, err := json.Marshal(binlog.Binlog{
				Position: mysql.Position{Name: "bin.000010", Pos: 900}, ServerUUID: owner,
			})
			require.NoError(t, err)
			sourceErr := errors.New("source unavailable")
			mock.ExpectQuery("SELECT @@version").WillReturnError(sourceErr)

			// Idle-table metadata from before migration must not order the promoted server's position.
			_, err = m.StreamChanges(context.Background(), 0, map[string]any{"idle": string(metadata)}, nil)
			require.NotNil(t, m.BinlogConn)
			t.Cleanup(m.BinlogConn.Cleanup)
			require.ErrorIs(t, err, sourceErr)
			require.Equal(t, initial, m.state.GetGlobal().State)
		})
	}
}

func TestBinlogFlavor(t *testing.T) {
	tests := []struct {
		name         string
		serverFlavor string
		expected     string
	}{
		{name: "MariaDB server uses the mariadb replication flavor", serverFlavor: "MariaDB", expected: mysql.MariaDBFlavor},
		{name: "MySQL server keeps the mysql replication flavor", serverFlavor: "MySQL", expected: mysql.MySQLFlavor},
		{name: "unrecognized flavor falls back to mysql", serverFlavor: "", expected: mysql.MySQLFlavor},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := binlogFlavor(tt.serverFlavor); got != tt.expected {
				t.Errorf("binlogFlavor(%q) = %q, want %q", tt.serverFlavor, got, tt.expected)
			}
		})
	}
}

func TestMySQL_PreCDC(t *testing.T) {
	testutils.UseStateFile(t)
	gtid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-3"
	tests := []struct {
		name, version, mode, query string
		wantGTID                   bool
	}{
		{"MySQL 8.0 GTIDs", "8.0.36", "ON", "SHOW MASTER STATUS", true},
		{"MySQL 8.4 GTIDs", "8.4.2", "ON", "SHOW BINARY LOG STATUS", true},
		{"MySQL 5.7 file position", "5.7.44", "OFF", "SHOW MASTER STATUS", false},
		{"MariaDB file position", "10.11.9-MariaDB", "", "SHOW MASTER STATUS", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, mock := newMockMySQL(t)
			m.state = &types.State{RWMutex: &sync.RWMutex{}}
			mock.ExpectQuery("SELECT @@version").WillReturnRows(sqlmock.NewRows([]string{"version"}).AddRow(tt.version))
			want := binlog.Binlog{Position: mysql.Position{Name: "bin.000001", Pos: 200}}
			columns := []string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB"}
			rows := sqlmock.NewRows(columns).AddRow("bin.000001", 200, "", "")
			if tt.mode != "" {
				mock.ExpectQuery("SELECT @@server_uuid, @@gtid_mode").WillReturnRows(sqlmock.NewRows([]string{"uuid", "mode"}).AddRow("server-a", tt.mode))
				rows = sqlmock.NewRows(append(columns, "Executed_Gtid_Set")).AddRow("bin.000001", 200, "", "", gtid)
				want.ServerUUID = "server-a"
			}
			if tt.wantGTID {
				want.GTIDSet = &gtid
			}
			mock.ExpectQuery(tt.query).WillReturnRows(rows)
			require.NoError(t, m.PreCDC(context.Background(), nil))
			state := m.state.GetGlobal().State.(MySQLGlobalState)
			require.Equal(t, want, state.State)
			require.NotZero(t, state.ServerID)
		})
	}
}
