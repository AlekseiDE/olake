package waljs

import (
	"cmp"
	"context"
	"crypto/tls"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/drivers/postgres/internal/postgrestest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// replicatedTables are published to every replicator under test, which is handed only users.
var replicatedTables = []string{
	`CREATE TABLE users (id int PRIMARY KEY, name text)`,
	`CREATE TABLE orders (id int PRIMARY KEY)`,
	`CREATE PUBLICATION olake_publication FOR ALL TABLES`,
}

// slotDatabase runs statements in this test's own database, then creates a pgoutput slot named after the database,
// so the slot sees only later changes and cleanup drops it with the database.
func slotDatabase(t *testing.T, statements ...string) (*sqlx.DB, *url.URL, string) {
	t.Helper()
	database := testhandler.New(t).Database(postgrestest.Source)
	connection := postgrestest.URL(database)
	db, err := sqlx.Open("pgx", connection.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	for _, statement := range append(slices.Clone(statements), `SELECT pg_create_logical_replication_slot('`+database+`', 'pgoutput')`) {
		_, err := db.ExecContext(t.Context(), statement)
		require.NoError(t, err)
	}
	return db, connection, database
}

// streamUsers opens a replicator on the slot for the users table and streams the changes made after the slot.
func streamUsers(t *testing.T, db *sqlx.DB, connection *url.URL, slotName string) Replicator {
	t.Helper()
	slot, err := GetSlotPosition(t.Context(), db, slotName)
	require.NoError(t, err)
	replicator, err := NewReplicator(t.Context(), &Config{
		Tables:              types.NewSet[types.StreamInterface](types.NewStream("users", "public", nil).Wrap(0)),
		Connection:          *connection,
		ReplicationSlotName: slotName,
		InitialWaitTime:     30 * time.Second,
		Publication:         "olake_publication",
	}, slot, nil, convertLikeDriver)
	require.NoError(t, err)
	t.Cleanup(func() { Cleanup(context.Background(), replicator.Socket()) })
	require.NoError(t, replicator.StreamChanges(t.Context(), db, func(context.Context, abstract.CDCChange) error { return nil }))
	return replicator
}

// pastTheWAL is a target the server's wal never reaches, so the stream keeps waiting.
func pastTheWAL(slot ReplicationSlot) pglogrepl.LSN {
	return slot.LSN + 1<<32
}

func TestReplicatorStreamChanges(t *testing.T) {
	// toastedUser keeps bio out of line, so an update that leaves bio alone sends it as unchanged TOAST.
	toastedUser := []string{
		`ALTER TABLE users ADD COLUMN bio text`,
		`ALTER TABLE users ALTER COLUMN bio SET STORAGE EXTERNAL`,
		`INSERT INTO users VALUES (1, 'alice', repeat('x', 4000))`,
	}
	testCases := []struct {
		name string
		// seed runs before the slot exists, so the replicator never sees it.
		seed       []string
		statements []string
		// plugin replaces the plugin of the slot the replicator is handed.
		plugin string
		// slot replaces the name of the slot the replicator streams from.
		slot                string
		preserveToastValues bool
		// recoveryLSN bounds the stream at a position derived from the slot's.
		recoveryLSN     func(slot ReplicationSlot) pglogrepl.LSN
		initialWaitTime time.Duration
		callbackErr     error
		// onChange is a statement to run as a change arrives, and canceled ends the sync there.
		onChange string
		canceled bool
		// cancelAfter ends the sync once that long has passed.
		cancelAfter time.Duration
		want        []abstract.CDCChange
		wantErr     string
	}{
		{
			name:       "streams an insert",
			statements: []string{`INSERT INTO users VALUES (1, 'alice')`},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": "1", "name": "alice"}, Bytes: 9},
			},
		},
		{
			name: "streams an update with the new row",
			statements: []string{
				`INSERT INTO users VALUES (1, 'alice')`,
				`UPDATE users SET name = 'bob' WHERE id = 1`,
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": "1", "name": "alice"}, Bytes: 9},
				{Kind: "update", Data: map[string]any{"id": "1", "name": "bob"}, Bytes: 7},
			},
		},
		{
			name: "streams a delete with only the key of the old row",
			statements: []string{
				`INSERT INTO users VALUES (1, 'alice')`,
				`DELETE FROM users WHERE id = 1`,
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": "1", "name": "alice"}, Bytes: 9},
				{Kind: "delete", Data: map[string]any{"id": "1", "name": nil}, Bytes: 4},
			},
		},
		{
			name:       "skips a published table the replicator was not given",
			statements: []string{`INSERT INTO orders VALUES (1)`},
		},
		{
			name: "skips updates and deletes of a published table the replicator was not given",
			seed: []string{`INSERT INTO orders VALUES (1)`},
			statements: []string{
				`UPDATE orders SET id = 2 WHERE id = 1`,
				`DELETE FROM orders WHERE id = 2`,
			},
		},
		{
			name: "sizes each value by its storage width",
			seed: []string{
				`ALTER TABLE users ADD COLUMN small int2, ADD COLUMN big int8, ADD COLUMN ratio float4, ADD COLUMN score float8,
					ADD COLUMN active bool, ADD COLUMN born date, ADD COLUMN wakes time, ADD COLUMN seen timestamp,
					ADD COLUMN seen_tz timestamptz, ADD COLUMN token uuid, ADD COLUMN amount numeric(12, 4)`,
			},
			statements: []string{
				`INSERT INTO users VALUES (1, 'alice', 2, 3, 1.5, 2.5, true, '2024-01-02', '03:04:05', '2024-01-02 03:04:05',
					'2024-01-02 03:04:05+00', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 12345.6789)`,
			},
			want: []abstract.CDCChange{
				{
					Kind: "insert",
					Data: map[string]any{
						"id": "1", "name": "alice", "small": "2", "big": "3", "ratio": "1.5", "score": "2.5", "active": "t",
						"born": "2024-01-02", "wakes": "03:04:05", "seen": "2024-01-02 03:04:05", "seen_tz": "2024-01-02 03:04:05+00",
						"token": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "amount": "12345.6789",
					},
					// 4 int4, 5 text, 2 int2, 8 int8, 4 float4, 8 float8, 1 bool, 4 date, 8 each time and timestamp, 16 uuid, 9 numeric.
					Bytes: 85,
				},
			},
		},
		{
			name: "streams a column of a user-defined type as its text",
			seed: []string{
				`CREATE TYPE mood AS ENUM ('happy', 'sad')`,
				`ALTER TABLE users ADD COLUMN mood mood`,
			},
			statements: []string{`INSERT INTO users VALUES (1, 'alice', 'happy')`},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": "1", "name": "alice", "mood": "happy"}, Bytes: 14},
			},
		},
		{
			name:       "marks an unchanged toast value as unavailable",
			seed:       toastedUser,
			statements: []string{`UPDATE users SET name = 'bob' WHERE id = 1`},
			want: []abstract.CDCChange{
				{Kind: "update", Data: map[string]any{"id": "1", "name": "bob", "bio": constants.UnavailableValue}, Bytes: 7},
			},
		},
		{
			name:                "lists an unchanged toast column when toast values are preserved",
			seed:                toastedUser,
			statements:          []string{`UPDATE users SET name = 'bob' WHERE id = 1`},
			preserveToastValues: true,
			want: []abstract.CDCChange{
				{
					Kind:               "update",
					Data:               map[string]any{"id": "1", "name": "bob", "bio": constants.UnavailableValue},
					Bytes:              7,
					UnavailableColumns: []string{"bio"},
				},
			},
		},
		{
			name:       "recovers an unchanged toast value from the full old row",
			seed:       append(slices.Clone(toastedUser), `ALTER TABLE users REPLICA IDENTITY FULL`),
			statements: []string{`UPDATE users SET name = 'bob' WHERE id = 1`},
			want: []abstract.CDCChange{
				{Kind: "update", Data: map[string]any{"id": "1", "name": "bob", "bio": strings.Repeat("x", 4000)}, Bytes: 7},
			},
		},
		{
			name:        "streams nothing past a recovery position the slot already holds",
			statements:  []string{`INSERT INTO users VALUES (1, 'alice')`},
			recoveryLSN: func(slot ReplicationSlot) pglogrepl.LSN { return slot.LSN },
		},
		{
			name: "reads a transaction its target falls into up to the commit, and nothing after it",
			statements: []string{
				`INSERT INTO users VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')`,
				`INSERT INTO users VALUES (4, 'dave')`,
			},
			recoveryLSN: func(slot ReplicationSlot) pglogrepl.LSN { return slot.LSN + 1 },
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": "1", "name": "alice"}, Bytes: 9},
				{Kind: "insert", Data: map[string]any{"id": "2", "name": "bob"}, Bytes: 7},
				{Kind: "insert", Data: map[string]any{"id": "3", "name": "carol"}, Bytes: 9},
			},
		},
		{
			name:            "fails non-retryable when the wal never reaches the target within the initial wait time",
			recoveryLSN:     pastTheWAL,
			initialWaitTime: time.Second,
			wantErr:         constants.ErrNonRetryable.Error(),
		},
		{
			name: "keeps the connection open while it waits by answering the server",
			seed: []string{
				`DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET wal_sender_timeout = 1000', current_database()); END $$`,
			},
			recoveryLSN:     pastTheWAL,
			initialWaitTime: 3 * time.Second,
			wantErr:         constants.ErrNonRetryable.Error(),
		},
		{
			name:        "fails when the server ends the connection",
			statements:  []string{`INSERT INTO users VALUES (1, 'alice')`},
			recoveryLSN: pastTheWAL,
			onChange:    `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = current_database()`,
			wantErr:     "terminating connection due to administrator command",
		},
		{
			name:        "stops without an error when the sync is canceled at a change",
			statements:  []string{`INSERT INTO users VALUES (1, 'alice')`},
			recoveryLSN: pastTheWAL,
			canceled:    true,
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": "1", "name": "alice"}, Bytes: 9},
			},
		},
		{
			name:        "stops without an error when the sync is canceled while it waits for a change",
			recoveryLSN: pastTheWAL,
			cancelAfter: 500 * time.Millisecond,
		},
		{
			name:    "fails to start on a slot that does not exist",
			slot:    "olake_missing_slot",
			wantErr: "failed to start replication",
		},
		{
			name:    "decodes a slot of another plugin as wal2json, which a pgoutput slot refuses",
			plugin:  "wal2json",
			wantErr: "starting replication slot failed",
		},
		{
			name:       "fails on an inserted value the converter rejects",
			statements: []string{`INSERT INTO users VALUES (1, 'unconvertible')`},
			wantErr:    errUnconvertible.Error(),
		},
		{
			name:       "fails on an updated value the converter rejects",
			seed:       []string{`INSERT INTO users VALUES (1, 'alice')`},
			statements: []string{`UPDATE users SET name = 'unconvertible' WHERE id = 1`},
			wantErr:    errUnconvertible.Error(),
		},
		{
			name: "fails on a deleted row the converter rejects",
			seed: []string{
				`ALTER TABLE users REPLICA IDENTITY FULL`,
				`INSERT INTO users VALUES (1, 'unconvertible')`,
			},
			statements: []string{`DELETE FROM users WHERE id = 1`},
			wantErr:    errUnconvertible.Error(),
		},
		{
			name:        "fails when a change cannot be written",
			statements:  []string{`INSERT INTO users VALUES (1, 'alice')`},
			callbackErr: errUnwritable,
			wantErr:     errUnwritable.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, connection, slotName := slotDatabase(t, slices.Concat(replicatedTables, tc.seed)...)
			for _, statement := range tc.statements {
				_, err := db.ExecContext(t.Context(), statement)
				require.NoError(t, err)
			}
			slot, err := GetSlotPosition(t.Context(), db, slotName)
			require.NoError(t, err)
			slot.Plugin = cmp.Or(tc.plugin, slot.Plugin)
			var recoveryLSN *pglogrepl.LSN
			if tc.recoveryLSN != nil {
				target := tc.recoveryLSN(slot)
				recoveryLSN = &target
			}

			replicator, err := NewReplicator(t.Context(), &Config{
				Tables:              types.NewSet[types.StreamInterface](types.NewStream("users", "public", nil).Wrap(0)),
				Connection:          *connection,
				ReplicationSlotName: cmp.Or(tc.slot, slotName),
				InitialWaitTime:     cmp.Or(tc.initialWaitTime, 30*time.Second),
				Publication:         "olake_publication",
				PreserveToastValues: tc.preserveToastValues,
			}, slot, recoveryLSN, convertLikeDriver)
			require.NoError(t, err)
			t.Cleanup(func() { Cleanup(context.Background(), replicator.Socket()) })

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelAfter > 0 {
				time.AfterFunc(tc.cancelAfter, cancel)
			}
			var got []abstract.CDCChange
			err = replicator.StreamChanges(ctx, db, func(_ context.Context, change abstract.CDCChange) error {
				got = append(got, abstract.CDCChange{
					Kind:               change.Kind,
					Data:               change.Data,
					Bytes:              change.Bytes,
					UnavailableColumns: change.UnavailableColumns,
				})
				if tc.onChange != "" {
					_, err := db.ExecContext(t.Context(), tc.onChange)
					require.NoError(t, err)
				}
				if tc.canceled {
					cancel()
				}
				return tc.callbackErr
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestNewReplicator(t *testing.T) {
	recoveryLSN := pglogrepl.LSN(0x200)
	testCases := []struct {
		name string
		// connection replaces the url of this test's own database.
		connection  *url.URL
		tlsConfig   *tls.Config
		slot        ReplicationSlot
		recoveryLSN *pglogrepl.LSN
		want        Socket
		wantErr     string
	}{
		{
			name:        "starts at the slot position and stops at the recovery position",
			slot:        ReplicationSlot{Plugin: "pgoutput", LSN: 0x100},
			recoveryLSN: &recoveryLSN,
			want: Socket{
				ClientXLogPos:      0x100,
				ConfirmedFlushLSN:  0x100,
				CurrentWalPosition: 0x200,
				ReplicationSlot:    "olake_slot",
			},
		},
		{
			name:       "fails on a connection url it cannot parse",
			connection: &url.URL{Scheme: "postgres", Host: "127.0.0.1:not-a-port", Path: "/postgres"},
			wantErr:    "failed to parse connection url",
		},
		{
			name:      "fails when the server refuses tls",
			tlsConfig: &tls.Config{ServerName: testhandler.Host, MinVersion: tls.VersionTLS12},
			wantErr:   "failed to create postgres connection",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			connection := tc.connection
			if connection == nil {
				connection = postgrestest.URL(testhandler.New(t).Database(postgrestest.Source))
			}
			replicator, err := NewReplicator(t.Context(), &Config{
				Connection:          *connection,
				ReplicationSlotName: "olake_slot",
				TLSConfig:           tc.tlsConfig,
				Tables:              types.NewSet[types.StreamInterface](),
			}, tc.slot, tc.recoveryLSN, convertLikeDriver)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			socket := replicator.Socket()
			t.Cleanup(func() { Cleanup(context.Background(), socket) })
			assert.Equal(t, tc.want, Socket{
				ClientXLogPos:      socket.ClientXLogPos,
				ConfirmedFlushLSN:  socket.ConfirmedFlushLSN,
				CurrentWalPosition: socket.CurrentWalPosition,
				ReplicationSlot:    socket.ReplicationSlot,
			})
		})
	}
}

func TestAdvanceLSN(t *testing.T) {
	testCases := []struct {
		name string
		// slot replaces the name of this test's slot.
		slot string
		// target is the position asked for, derived from the server's current wal position.
		target  func(current pglogrepl.LSN) string
		timeout time.Duration
		wantErr string
	}{
		{
			name:   "moves the slot to the current wal position",
			target: func(current pglogrepl.LSN) string { return current.String() },
		},
		{
			name:    "fails on a target it cannot parse",
			target:  func(pglogrepl.LSN) string { return "not-an-lsn" },
			wantErr: "failed to parse advance target lsn",
		},
		{
			name:    "fails on a slot that does not exist",
			slot:    "olake_missing_slot",
			target:  func(current pglogrepl.LSN) string { return current.String() },
			wantErr: "failed to advance replication slot",
		},
		{
			name:    "gives up on a target past the flushed wal when the context ends",
			target:  func(current pglogrepl.LSN) string { return (current + 1<<30).String() },
			timeout: time.Second,
			wantErr: context.DeadlineExceeded.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, _, slotName := slotDatabase(t)
			_, err := db.ExecContext(t.Context(), `CREATE TABLE moved AS SELECT generate_series(1, 100) AS id`)
			require.NoError(t, err)
			var current pglogrepl.LSN
			require.NoError(t, db.GetContext(t.Context(), &current, `SELECT pg_current_wal_lsn()`))
			ctx := t.Context()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}

			got, err := AdvanceLSN(ctx, db, cmp.Or(tc.slot, slotName), tc.target(current))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.GreaterOrEqual(t, got, current)
			slot, err := GetSlotPosition(t.Context(), db, slotName)
			require.NoError(t, err)
			assert.Equal(t, got, slot.LSN, "the returned position is the one the slot confirmed")
		})
	}
}

func TestAcknowledgeLSN(t *testing.T) {
	testCases := []struct {
		name    string
		fakeAck bool
		// closeConnection closes the replication connection before the ack, closeDatabase the connection that reads the slot.
		closeConnection bool
		closeDatabase   bool
		timeout         time.Duration
		wantErr         string
	}{
		{
			name: "confirms the streamed position on the slot",
		},
		{
			name:    "a fake ack resends the confirmed position without waiting for the slot",
			fakeAck: true,
		},
		{
			name:            "fails when the replication connection is gone",
			closeConnection: true,
			wantErr:         "failed to send standby status message",
		},
		{
			name:          "fails when the slot position cannot be read",
			closeDatabase: true,
			wantErr:       "failed to get slot position",
		},
		{
			name:    "fails non-retryable when the context ends before the slot confirms",
			timeout: time.Second,
			wantErr: constants.ErrNonRetryable.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, connection, slotName := slotDatabase(t, replicatedTables...)
			_, err := db.ExecContext(t.Context(), `INSERT INTO users VALUES (1, 'alice')`)
			require.NoError(t, err)
			socket := streamUsers(t, db, connection, slotName).Socket()
			require.Greater(t, socket.ClientXLogPos, socket.ConfirmedFlushLSN, "the stream moved past the slot")
			if tc.closeConnection {
				Cleanup(t.Context(), socket)
			}
			slotReader := db
			if tc.closeDatabase {
				slotReader, err = sqlx.Open("pgx", connection.String())
				require.NoError(t, err)
				require.NoError(t, slotReader.Close())
			}
			ctx := t.Context()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}

			err = AcknowledgeLSN(ctx, slotReader, socket, tc.fakeAck)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			acknowledged := socket.ClientXLogPos
			if tc.fakeAck {
				acknowledged = socket.ConfirmedFlushLSN
			}
			slot, err := GetSlotPosition(t.Context(), db, slotName)
			require.NoError(t, err)
			assert.Equal(t, acknowledged, slot.LSN)
		})
	}
}
