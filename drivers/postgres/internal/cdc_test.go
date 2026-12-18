package driver

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/drivers/postgres/internal/postgrestest"
	"github.com/datazip-inc/olake/drivers/postgres/internal/waljs"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// SupportedUpdateTypes runs before Setup, so it reads the raw update_method, never cdcConfig.
func TestSupportedUpdateTypes(t *testing.T) {
	indexed := []types.UpdateType{types.UpdateTypePosition, types.UpdateTypeDeletionVector}

	tests := []struct {
		name         string
		updateMethod any
		cdcConfig    CDC
		want         []types.UpdateType
	}{
		{name: "no update method has no restriction"},
		{name: "standard replication has no restriction", updateMethod: map[string]any{"type": "Standard"}},
		{name: "cdc without preserve_toast_values has no restriction", updateMethod: map[string]any{"type": "CDC", "replication_slot": "olake_slot"}},
		{
			name:         "preserve_toast_values off has no restriction",
			updateMethod: map[string]any{"type": "CDC", "replication_slot": "olake_slot", "preserve_toast_values": false},
		},
		{
			name:         "preserve_toast_values offers only the indexed formats",
			updateMethod: map[string]any{"type": "CDC", "replication_slot": "olake_slot", "preserve_toast_values": true},
			want:         indexed,
		},
		{
			name:         "preserve_toast_values alone decides, without a replication slot",
			updateMethod: map[string]any{"preserve_toast_values": true},
			want:         indexed,
		},
		{
			name:         "preserve_toast_values of the wrong type is left to Setup",
			updateMethod: map[string]any{"type": "CDC", "replication_slot": "olake_slot", "preserve_toast_values": "true"},
		},
		{name: "update method that is not an object is left to Setup", updateMethod: "CDC"},
		{
			name:      "parsed cdc config is not read before Setup",
			cdcConfig: CDC{ReplicationSlot: "olake_slot", PreserveToastValues: true},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := &Postgres{config: &Config{UpdateMethod: tc.updateMethod}, cdcConfig: tc.cdcConfig}
			assert.Equal(t, tc.want, p.SupportedUpdateTypes())
		})
	}
}

// SupportedWriteModes runs after Setup, so it reads the cdcConfig Setup parsed, never the raw update_method.
func TestSupportedWriteModes(t *testing.T) {
	tests := []struct {
		name         string
		updateMethod any
		cdcConfig    CDC
		want         []types.WriteMode
	}{
		{name: "standard replication has no restriction"},
		{name: "cdc without preserve_toast_values has no restriction", cdcConfig: CDC{ReplicationSlot: "olake_slot"}},
		{
			name:      "preserve_toast_values offers only upsert",
			cdcConfig: CDC{ReplicationSlot: "olake_slot", PreserveToastValues: true},
			want:      []types.WriteMode{types.WriteModeUpsert},
		},
		{
			name:         "raw update method is not read",
			updateMethod: map[string]any{"type": "CDC", "replication_slot": "olake_slot", "preserve_toast_values": true},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := &Postgres{config: &Config{UpdateMethod: tc.updateMethod}, cdcConfig: tc.cdcConfig}
			assert.Equal(t, tc.want, p.SupportedWriteModes())
		})
	}
}

func TestPostgresStreamChanges(t *testing.T) {
	testutils.UseStateFile(t)
	// The shared server keeps 10 replication slots and the integration tests hold 5, so 3 cases hold one at a time.
	slotHolders := make(chan struct{}, 3)
	// committedUpTo is the position the destination committed for a stream, as the metadata it keeps.
	committedUpTo := func(lsn string) string {
		return fmt.Sprintf(`{"lsn":%q}`, lsn)
	}
	testCases := []struct {
		name       string
		statements []string
		// tunneled reads the changes through an ssh bastion.
		tunneled bool
		// savedState, when set, replaces the global state PreCDC saved.
		savedState any
		// metadataStates builds the positions the destination committed, by stream, from the WAL position
		// reached after the statements.
		metadataStates func(walPosition string) map[string]any
		want           []abstract.CDCChange
		// wantRecovered reports that the stream ends at the position the destination committed.
		wantRecovered bool
		wantErr       string
	}{
		{
			name:       "streams an insert",
			statements: []string{`INSERT INTO users VALUES (1, 'alice')`},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
		},
		{
			name:       "streams through an ssh bastion",
			statements: []string{`INSERT INTO users VALUES (1, 'alice')`},
			tunneled:   true,
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
		},
		{
			name: "streams an update with the new row",
			statements: []string{
				`INSERT INTO users VALUES (1, 'alice')`,
				`UPDATE users SET name = 'bob' WHERE id = 1`,
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "update", Data: map[string]any{"id": int32(1), "name": "bob"}},
			},
		},
		{
			name: "streams a delete with only the key of the old row",
			statements: []string{
				`INSERT INTO users VALUES (1, 'alice')`,
				`DELETE FROM users WHERE id = 1`,
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
				{Kind: "delete", Data: map[string]any{"id": int32(1), "name": nil}},
			},
		},
		{
			name:       "a stream the destination has no position for streams as usual",
			statements: []string{`INSERT INTO users VALUES (1, 'alice')`},
			metadataStates: func(string) map[string]any {
				return map[string]any{"public.users": nil}
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1), "name": "alice"}},
			},
		},
		{
			name:       "replays only the streams the destination has not committed, up to the position it committed",
			statements: []string{`INSERT INTO users VALUES (1, 'alice')`, `INSERT INTO orders VALUES (1)`},
			metadataStates: func(walPosition string) map[string]any {
				return map[string]any{"public.users": committedUpTo(walPosition)}
			},
			want: []abstract.CDCChange{
				{Kind: "insert", Data: map[string]any{"id": int32(1)}},
			},
			wantRecovered: true,
		},
		{
			name:       "replays nothing when the destination committed every stream",
			statements: []string{`INSERT INTO users VALUES (1, 'alice')`, `INSERT INTO orders VALUES (1)`},
			metadataStates: func(walPosition string) map[string]any {
				return map[string]any{"public.users": committedUpTo(walPosition), "public.orders": committedUpTo(walPosition)}
			},
			wantRecovered: true,
		},
		{
			name: "fails on a destination position that is not text",
			metadataStates: func(string) map[string]any {
				return map[string]any{"public.users": 42}
			},
			wantErr: "failed to typecast metadata state",
		},
		{
			name: "fails on a destination position that is not JSON",
			metadataStates: func(string) map[string]any {
				return map[string]any{"public.users": "not json"}
			},
			wantErr: "failed to unmarshal metadata state",
		},
		{
			name: "fails on a destination LSN it cannot parse",
			metadataStates: func(string) map[string]any {
				return map[string]any{"public.users": committedUpTo("not an lsn")}
			},
			wantErr: "failed to parse metadata LSN",
		},
		{
			name:       "fails on a saved LSN it cannot compare with the destination's",
			savedState: waljs.WALState{LSN: "not an lsn"},
			metadataStates: func(walPosition string) map[string]any {
				return map[string]any{"public.users": committedUpTo(walPosition)}
			},
			wantErr: "failed to parse global state LSN",
		},
		{
			name:       "fails on a saved state it cannot read",
			savedState: "not a state",
			wantErr:    "failed to unmarshal global state",
		},
		{
			name:       "fails on a saved state without a position",
			savedState: waljs.WALState{},
			wantErr:    "lsn is empty",
		},
		{
			name:       "fails on a saved position it cannot parse",
			savedState: waljs.WALState{LSN: "not an lsn"},
			wantErr:    "failed to parse stored lsn",
		},
		{
			name:       "fails when the saved position is not where the slot stands",
			savedState: waljs.WALState{LSN: "0/1"},
			wantErr:    "lsn mismatch",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Every case writes the same row to the same table, so a change leaking between databases shows in got.
			t.Parallel()
			slotHolders <- struct{}{}
			t.Cleanup(func() { <-slotHolders })
			config := testConfig(testhandler.New(t))
			// The slot is named after the test's database, so cleanup drops it with the database.
			require.NoError(t, postgrestest.Exec(t.Context(), config.Database,
				`CREATE TABLE users (id int PRIMARY KEY, name text)`,
				`CREATE TABLE orders (id int PRIMARY KEY)`,
				`CREATE PUBLICATION olake_publication FOR TABLE users, orders`,
				`SELECT pg_create_logical_replication_slot('`+config.Database+`', 'pgoutput')`))
			config.UpdateMethod = map[string]any{"replication_slot": config.Database, "publication": "olake_publication", "initial_wait_time": 120}
			if tc.tunneled {
				config.SSHConfig = sshtest.Bastion(t)
				config.Host = sshtest.PrivateIP
			}
			p := &Postgres{config: config}
			require.NoError(t, p.Setup(t.Context()))
			t.Cleanup(p.CloseConnection)
			p.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType})
			streams := []types.StreamInterface{types.NewStream("users", "public", nil).Wrap(0), types.NewStream("orders", "public", nil).Wrap(0)}
			require.NoError(t, p.PreCDC(t.Context(), streams))
			if tc.savedState != nil {
				p.state.SetGlobal(tc.savedState)
			}
			require.NoError(t, postgrestest.Exec(t.Context(), config.Database, tc.statements...))
			var walPosition string
			require.NoError(t, p.client.QueryRowContext(t.Context(), "SELECT pg_current_wal_lsn()::text").Scan(&walPosition))
			var metadataStates map[string]any
			if tc.metadataStates != nil {
				metadataStates = tc.metadataStates(walPosition)
			}

			var got []abstract.CDCChange
			position, err := p.StreamChanges(t.Context(), 0, metadataStates, func(_ context.Context, change abstract.CDCChange) error {
				got = append(got, abstract.CDCChange{Kind: change.Kind, Data: change.Data})
				return nil
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, p.PostCDC(t.Context(), 0))
			require.Equal(t, tc.want, got)
			if tc.wantRecovered {
				require.Equal(t, waljs.WALState{LSN: walPosition}, position)
			}
		})
	}
}

func TestPostgresChangeStreamConfig(t *testing.T) {
	testCases := []struct {
		name           string
		wantSequential bool
		wantParallel   bool
		wantConcurrent bool
	}{
		{
			name:           "streams every table through one sequential change stream",
			wantSequential: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sequential, parallel, concurrent := (&Postgres{}).ChangeStreamConfig()
			require.Equal(t, tc.wantSequential, sequential)
			require.Equal(t, tc.wantParallel, parallel)
			require.Equal(t, tc.wantConcurrent, concurrent)
		})
	}
}

func TestPostgresPreCDC(t *testing.T) {
	testutils.UseStateFile(t)
	testCases := []struct {
		name        string
		publication string
		// slot creates this test's replication slot.
		slot bool
		// savedLSN is the position a previous sync saved; the first sync has none.
		savedLSN string
		wantErr  string
	}{
		{
			name:        "starts the first sync at the position the slot confirms",
			publication: "olake_publication",
			slot:        true,
		},
		{
			name:        "keeps the position a previous sync saved",
			publication: "olake_publication",
			slot:        true,
			savedLSN:    "0/100",
		},
		{
			name: "needs no publication when none is configured",
			slot: true,
		},
		{
			name:        "fails when the publication does not exist",
			publication: "olake_missing_publication",
			slot:        true,
			wantErr:     `publication "olake_missing_publication" does not exist`,
		},
		{
			name:        "fails when a selected table is not in the publication",
			publication: "orders_publication",
			slot:        true,
			wantErr:     "are NOT tracked by publication",
		},
		{
			name:        "fails when the replication slot does not exist",
			publication: "olake_publication",
			wantErr:     "failed to get slot position",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			statements := []string{
				`CREATE TABLE users (id int PRIMARY KEY, name text)`,
				`CREATE TABLE orders (id int PRIMARY KEY)`,
				`CREATE PUBLICATION olake_publication FOR TABLE users`,
				`CREATE PUBLICATION orders_publication FOR TABLE orders`,
			}
			if tc.slot {
				// Named after the test's database, so cleanup drops the slot with it.
				statements = append(statements, `SELECT pg_create_logical_replication_slot('`+config.Database+`', 'pgoutput')`)
			}
			require.NoError(t, postgrestest.Exec(t.Context(), config.Database, statements...))
			p := &Postgres{config: config}
			require.NoError(t, p.Setup(t.Context()))
			t.Cleanup(p.CloseConnection)
			p.cdcConfig = CDC{ReplicationSlot: config.Database, Publication: tc.publication}
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType}
			if tc.savedLSN != "" {
				state.SetGlobal(waljs.WALState{LSN: tc.savedLSN})
			}
			p.SetupState(state)

			err := p.PreCDC(t.Context(), []types.StreamInterface{types.NewStream("users", "public", nil).Wrap(0)})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, state.GetGlobal(), "a failed start saves no position")
				return
			}
			require.NoError(t, err)
			wantLSN := tc.savedLSN
			if wantLSN == "" {
				slot, err := waljs.GetSlotPosition(t.Context(), p.client, config.Database)
				require.NoError(t, err)
				wantLSN = slot.LSN.String()
			}
			var saved waljs.WALState
			require.NoError(t, utils.Unmarshal(state.GetGlobal().State, &saved))
			assert.Equal(t, wantLSN, saved.LSN)
		})
	}
}

// endedReplicator is a change stream that already ended at its socket's position.
type endedReplicator struct {
	socket *waljs.Socket
}

func (r endedReplicator) Socket() *waljs.Socket {
	return r.socket
}

func (r endedReplicator) StreamChanges(context.Context, *sqlx.DB, abstract.CDCMsgFn) error {
	return nil
}

// disconnectedReplicator connects p to this test's database and returns a change stream whose replication connection is closed.
func disconnectedReplicator(t *testing.T, p *Postgres) waljs.Replicator {
	t.Helper()
	p.config = testConfig(testhandler.New(t))
	require.NoError(t, p.Setup(t.Context()))
	t.Cleanup(p.CloseConnection)
	replicator, err := waljs.NewReplicator(t.Context(), &waljs.Config{
		Connection: *p.config.Connection,
		Tables:     types.NewSet[types.StreamInterface](),
	}, waljs.ReplicationSlot{Plugin: "pgoutput"}, nil, p.dataTypeConverter)
	require.NoError(t, err)
	waljs.Cleanup(t.Context(), replicator.Socket())
	return replicator
}

func TestPostgresPostCDC(t *testing.T) {
	testutils.UseStateFile(t)
	testCases := []struct {
		name string
		// replicator is the change stream PostCDC finishes; nil when none ran.
		replicator func(t *testing.T, p *Postgres) waljs.Replicator
		canceled   bool
		wantErr    string
	}{
		{
			name: "does nothing when no change stream ran",
		},
		{
			name: "keeps the saved position when the context is canceled",
			replicator: func(*testing.T, *Postgres) waljs.Replicator {
				return endedReplicator{socket: &waljs.Socket{ClientXLogPos: 0x300}}
			},
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
		{
			name:       "keeps the saved position when the slot cannot be acknowledged",
			replicator: disconnectedReplicator,
			wantErr:    "failed to send standby status message",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p := &Postgres{}
			if tc.replicator != nil {
				p.replicator = tc.replicator(t, p)
			}
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType}
			state.SetGlobal(waljs.WALState{LSN: "0/100"})
			p.SetupState(state)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := p.PostCDC(ctx, 0)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			var saved waljs.WALState
			require.NoError(t, utils.Unmarshal(state.GetGlobal().State, &saved))
			assert.Equal(t, "0/100", saved.LSN, "the position is saved only after the slot confirms it")
		})
	}
}
