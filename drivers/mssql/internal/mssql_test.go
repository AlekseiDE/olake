package driver

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/mssql/internal/mssqltest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestMSSQLProduceSchema(t *testing.T) {
	testCases := []struct {
		name       string
		statements []string
		table      string
		// cdc captures the table's changes and selects CDC in the config
		cdc      bool
		canceled bool
		// wantColumns holds each column's types, Null among them when the column is nullable.
		wantColumns      map[string][]types.DataType
		wantPrimaryKey   []string
		wantCursorFields []string
		wantSyncModes    []types.SyncMode
		wantErr          string
	}{
		{
			name: "maps each column type and keeps nullable columns nullable",
			statements: []string{
				`CREATE TABLE dbo.accounts (
					id int PRIMARY KEY,
					visits bigint NOT NULL,
					tiny tinyint,
					name nvarchar(50),
					active bit,
					score float,
					ratio real,
					balance decimal(10,2),
					price money,
					fee smallmoney,
					created datetime,
					updated datetime2,
					zoned datetimeoffset,
					born date,
					alarm time,
					guid uniqueidentifier,
					blob varbinary(10),
					doc xml
				)`,
			},
			table: "accounts",
			wantColumns: map[string][]types.DataType{
				"id":      {types.Int32},
				"visits":  {types.Int64},
				"tiny":    {types.Int32, types.Null},
				"name":    {types.String, types.Null},
				"active":  {types.Bool, types.Null},
				"score":   {types.Float64, types.Null},
				"ratio":   {types.Float32, types.Null},
				"balance": {types.Decimal.Of(10, 2), types.Null},
				// money and smallmoney are fixed DECIMAL(19,4) and DECIMAL(10,4)
				"price":   {types.Decimal.Of(19, 4), types.Null},
				"fee":     {types.Decimal.Of(10, 4), types.Null},
				"created": {types.Timestamp, types.Null},
				"updated": {types.TimestampMicro, types.Null},
				"zoned":   {types.TimestampMicro, types.Null},
				"born":    {types.Timestamp, types.Null},
				"alarm":   {types.String, types.Null},
				"guid":    {types.String, types.Null},
				"blob":    {types.String, types.Null},
				"doc":     {types.String, types.Null},
			},
			wantPrimaryKey: []string{"id"},
			wantCursorFields: []string{
				"id",
				"visits",
				"tiny",
				"name",
				"active",
				"score",
				"ratio",
				"balance",
				"price",
				"fee",
				"created",
				"updated",
				"zoned",
				"born",
				"alarm",
				"guid",
				"blob",
				"doc",
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "lists every column of a composite primary key",
			statements: []string{
				`CREATE TABLE dbo.lines (order_id int, line int, note nvarchar(20), CONSTRAINT pk_lines PRIMARY KEY (order_id, line))`,
			},
			table: "lines",
			wantColumns: map[string][]types.DataType{
				"order_id": {types.Int32},
				"line":     {types.Int32},
				"note":     {types.String, types.Null},
			},
			wantPrimaryKey:   []string{"order_id", "line"},
			wantCursorFields: []string{"order_id", "line", "note"},
			wantSyncModes:    []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "a cdc source adds the lsn columns and the cdc sync modes",
			statements: []string{
				`CREATE TABLE dbo.events (id bigint PRIMARY KEY)`,
			},
			table: "events",
			cdc:   true,
			wantColumns: map[string][]types.DataType{
				"id":        {types.Int64},
				CDCStartLSN: {types.String, types.Null},
				CDCSeqVal:   {types.String, types.Null},
			},
			wantPrimaryKey:   []string{"id"},
			wantCursorFields: []string{"id"},
			wantSyncModes:    []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL, types.CDC, types.STRICTCDC},
		},
		{
			name: "a canceled discover fails",
			statements: []string{
				`CREATE TABLE dbo.events (id bigint PRIMARY KEY)`,
			},
			table:    "events",
			canceled: true,
			wantErr:  "failed to produce schema",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			for _, statement := range tc.statements {
				require.NoError(t, mssqltest.Exec(t.Context(), config.Database, statement))
			}
			if tc.cdc {
				require.NoError(t, mssqltest.EnableCDC(t.Context(), config.Database, tc.table))
				config.UpdateMethod = map[string]any{"type": "CDC"}
			}
			m := &MSSQL{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close() })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := m.ProduceSchema(ctx, types.StreamID{Namespace: "dbo", Name: tc.table})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, slices.Collect(maps.Keys(tc.wantColumns)), stream.Schema.ColumnNames())
			for column, want := range tc.wantColumns {
				_, property := stream.Schema.GetProperty(column)
				require.ElementsMatch(t, want, property.Type.Array(), "column %s", column)
			}
			require.ElementsMatch(t, tc.wantPrimaryKey, stream.SourceDefinedPrimaryKey.Array())
			require.ElementsMatch(t, tc.wantCursorFields, stream.AvailableCursorFields.Array())
			require.ElementsMatch(t, tc.wantSyncModes, stream.SupportedSyncModes.Array())
		})
	}
}

func TestMSSQLGetStreamNames(t *testing.T) {
	testCases := []struct {
		name       string
		statements []string
		canceled   bool
		want       []types.StreamID
		wantErr    string
	}{
		{
			name: "lists the tables of every user schema and no view",
			statements: []string{
				`CREATE TABLE dbo.users (id int PRIMARY KEY)`,
				`CREATE SCHEMA sales`,
				`CREATE TABLE sales.orders (id int PRIMARY KEY)`,
				`CREATE VIEW dbo.active_users AS SELECT id FROM dbo.users`,
			},
			want: []types.StreamID{
				{Namespace: "dbo", Name: "users"},
				{Namespace: "sales", Name: "orders"},
			},
		},
		{
			name:     "fails when the server cannot be asked",
			canceled: true,
			wantErr:  "failed to query tables",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := standardSource(t, tc.statements...)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			got, err := m.GetStreamNames(ctx)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestMSSQLSetup(t *testing.T) {
	// unreachablePort has no server behind it, so a connection to it is refused at once.
	const unreachablePort = 1
	// KNOWN BUG: the server's own certificate can have a negative serial number, which Go refuses by default.
	t.Setenv("GODEBUG", "x509negativeserial=1")
	testCases := []struct {
		name string
		// configure changes the config that reaches this test's own database.
		configure        func(config *Config)
		wantCDCSupported bool
		wantPrimary      bool
		// wantEncrypted is whether the server sees an encrypted connection.
		wantEncrypted bool
		wantErr       string
	}{
		{
			name: "connects for standard replication without cdc",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"type": "Standalone"}
			},
		},
		{
			name: "connects to the primary that manages capture instances",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"type": "Standalone"}
				config.ManageCaptureInstances = true
				config.PrimaryConfig = &PrimaryConfig{Host: config.Host, Port: config.Port, Username: config.Username, Password: config.Password}
			},
			wantPrimary: true,
		},
		{
			name: "an ssh bastion tunnels the connections to the server and its primary",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"type": "Standalone"}
				config.SSHConfig = sshtest.Bastion(t)
				config.Host = sshtest.PrivateHost
				config.ManageCaptureInstances = true
				config.PrimaryConfig = &PrimaryConfig{Host: config.Host, Port: config.Port, Username: config.Username, Password: config.Password}
			},
			wantPrimary: true,
		},
		{
			name: "ssl encrypts the connection",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"type": "Standalone"}
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeRequire}
			},
			wantEncrypted: true,
		},
		{
			name: "fails when the ssh bastion refuses the connection",
			configure: func(config *Config) {
				config.SSHConfig = &utils.SSHConfig{Host: testhandler.Host, Port: unreachablePort, Username: "olake", Password: "olake"}
			},
			wantErr: "failed to setup SSH connection",
		},
		{
			name: "selecting cdc on a database without it fails",
			configure: func(config *Config) {
				config.UpdateMethod = map[string]any{"type": "CDC"}
			},
			wantErr: "required CDC prerequisites not met",
		},
		{
			name: "fails on a config without a database",
			configure: func(config *Config) {
				config.Database = ""
			},
			wantErr: "failed to validate config",
		},
		{
			name: "fails when the server cannot be reached",
			configure: func(config *Config) {
				config.Port = unreachablePort
			},
			wantErr: "failed to connect to MSSQL",
		},
		{
			name: "fails when the primary cannot be reached",
			configure: func(config *Config) {
				config.ManageCaptureInstances = true
				config.PrimaryConfig = &PrimaryConfig{Host: config.Host, Port: unreachablePort, Username: config.Username, Password: config.Password}
			},
			wantErr: "failed to connect to primary for capture instance management",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			tc.configure(config)
			m := &MSSQL{config: config}
			t.Cleanup(func() { _ = m.Close() })

			err := m.Setup(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantCDCSupported, m.CDCSupported())
			var encrypted bool
			require.NoError(t, m.client.QueryRowContext(t.Context(), "SELECT encrypt_option FROM sys.dm_exec_connections WHERE session_id = @@SPID").Scan(&encrypted))
			require.Equal(t, tc.wantEncrypted, encrypted)
			if tc.wantPrimary {
				require.NoError(t, m.primaryClient.PingContext(t.Context()))
			} else {
				require.Nil(t, m.primaryClient)
			}
		})
	}
}

func TestMSSQLGetConfigRef(t *testing.T) {
	testCases := []struct {
		name string
		want *Config
	}{
		{
			name: "hands out the empty config the driver reads its settings from",
			want: &Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := &MSSQL{config: &Config{Host: "stale"}}
			got := m.GetConfigRef()
			require.Equal(t, tc.want, got)
			require.Same(t, m.config, got)
		})
	}
}

func TestMSSQLSpec(t *testing.T) {
	testCases := []struct {
		name string
		want any
	}{
		{
			name: "describes the fields of the config",
			want: Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&MSSQL{}).Spec())
		})
	}
}

func TestMSSQLMaxConnections(t *testing.T) {
	testCases := []struct {
		name   string
		config *Config
		want   int
	}{
		{
			name: "opens as many connections as max_threads allows",
			config: &Config{
				MaxThreads: 4,
			},
			want: 4,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&MSSQL{config: tc.config}).MaxConnections())
		})
	}
}

func TestMSSQLMaxRetries(t *testing.T) {
	testCases := []struct {
		name   string
		config *Config
		want   int
	}{
		{
			name: "retries as often as retry_count allows",
			config: &Config{
				RetryCount: 2,
			},
			want: 2,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&MSSQL{config: tc.config}).MaxRetries())
		})
	}
}
