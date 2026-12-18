package driver

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/drivers/oracle/internal/oracletest"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOracleProduceSchema(t *testing.T) {
	streamID := types.StreamID{Namespace: "SALES", Name: "ORDERS"}
	columnsQuery := jdbc.OracleTableDetailsQuery(streamID.Namespace, streamID.Name)
	primaryKeyQuery := jdbc.OraclePrimaryKeyColummsQuery(streamID.Namespace, streamID.Name)
	columnFields := []string{"column_name", "data_type", "nullable", "data_precision", "data_scale"}
	connectionLost := errors.New("ORA-03113: end-of-file on communication channel")

	testCases := []struct {
		name string
		// statements create the table on the server
		statements []string
		canceled   bool
		// expect scripts a mock server instead, for a connection lost between two answers
		expect func(mock sqlmock.Sqlmock)
		// wantSchema is the stream's type schema as the catalog writes it
		wantSchema      string
		wantPrimaryKeys []string
		wantErr         string
		wantCause       error
	}{
		{
			name: "columns and primary keys build the stream",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER(10), REGION VARCHAR2(10), NOTE VARCHAR2(10), PRIMARY KEY (ID, REGION))`,
			},
			wantSchema: `{"properties": {
				"ID": {"type": ["integer"], "destination_column_name": "id"},
				"REGION": {"type": ["string"], "destination_column_name": "region"},
				"NOTE": {"type": ["null", "string"], "destination_column_name": "note"}
			}}`,
			wantPrimaryKeys: []string{"ID", "REGION"},
		},
		{
			name: "each Oracle column type maps to its OLake type, and an unknown one to string",
			statements: []string{
				`CREATE TABLE ORDERS (CREATED TIMESTAMP WITH TIME ZONE NOT NULL, SHIPPED DATE, WAIT INTERVAL DAY TO SECOND, QTY NUMBER(9) NOT NULL, PRICE NUMBER(10,2) NOT NULL,
					ROUNDED NUMBER(5,-2), TENS NUMBER(5,-1), RATIO NUMBER, SCORE BINARY_DOUBLE, RATE BINARY_FLOAT, BODY CLOB, LOCATION UROWID)`,
			},
			wantSchema: `{"properties": {
				"CREATED": {"type": ["timestamp_micro"], "destination_column_name": "created"},
				"SHIPPED": {"type": ["null", "timestamp_micro"], "destination_column_name": "shipped"},
				"WAIT": {"type": ["null", "string"], "destination_column_name": "wait"},
				"QTY": {"type": ["integer_small"], "destination_column_name": "qty"},
				"PRICE": {"type": ["decimal(10,2)"], "destination_column_name": "price"},
				"ROUNDED": {"type": ["decimal(7,0)", "null"], "destination_column_name": "rounded"},
				"TENS": {"type": ["null", "number"], "destination_column_name": "tens"},
				"RATIO": {"type": ["null", "number"], "destination_column_name": "ratio"},
				"SCORE": {"type": ["null", "number"], "destination_column_name": "score"},
				"RATE": {"type": ["null", "number_small"], "destination_column_name": "rate"},
				"BODY": {"type": ["null", "string"], "destination_column_name": "body"},
				"LOCATION": {"type": ["null", "string"], "destination_column_name": "location"}
			}}`,
		},
		{
			name: "a canceled column query fails the schema",
			statements: []string{
				`CREATE TABLE ORDERS (ID NUMBER(10))`,
			},
			canceled:  true,
			wantErr:   "failed to query column information",
			wantCause: context.Canceled,
		},
		{
			// a connection lost mid-read must fail the schema, not return the columns read so far
			name: "a row error while reading columns fails the schema",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).
					AddRow("ID", "NUMBER", "N", 10, 0).
					AddRow("NOTE", "VARCHAR2", "Y", nil, nil).
					RowError(1, connectionLost))
			},
			wantErr:   "failed to iterate column information",
			wantCause: connectionLost,
		},
		{
			name: "a failed primary key query fails the schema",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).AddRow("ID", "NUMBER", "N", 10, 0))
				mock.ExpectQuery(primaryKeyQuery).WillReturnError(connectionLost)
			},
			wantErr:   "failed to query primary key information",
			wantCause: connectionLost,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var driver *Oracle
			id := streamID
			if tc.expect != nil {
				var mock sqlmock.Sqlmock
				driver, mock = newStrictMockOracle(t)
				tc.expect(mock)
			} else {
				var stream *types.ConfiguredStream
				driver, stream = testOracleTable(t, tc.statements, "ORDERS")
				id.Namespace = stream.Namespace()
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := driver.ProduceSchema(ctx, id)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorIs(t, err, tc.wantCause)
				assert.Nil(t, stream)
				return
			}
			require.NoError(t, err)
			schema, err := json.Marshal(stream.Schema)
			require.NoError(t, err)
			assert.JSONEq(t, tc.wantSchema, string(schema))
			assert.ElementsMatch(t, tc.wantPrimaryKeys, stream.SourceDefinedPrimaryKey.Array())
		})
	}
}

func TestOracleGetStreamNames(t *testing.T) {
	testCases := []struct {
		name string
		// statements create the user's tables on the server
		statements []string
		canceled   bool
		// expect scripts a mock server instead, for a connection lost mid-listing
		expect func(mock sqlmock.Sqlmock)
		// wantTables are the streams in the user's own namespace
		wantTables []string
		wantErr    string
	}{
		{
			name: "each table becomes a stream in its owner's namespace, its name as Oracle keeps it",
			statements: []string{
				`CREATE TABLE orders (ID NUMBER)`,
				`CREATE TABLE "Employees" (ID NUMBER)`,
			},
			wantTables: []string{"ORDERS", "Employees"},
		},
		{
			name: "a user without tables has no streams",
		},
		{
			name:     "a canceled listing fails discover",
			canceled: true,
			wantErr:  "failed to query tables",
		},
		{
			name: "a read error mid-listing fails discover",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.OracleTableDiscoveryQuery()).WillReturnRows(sqlmock.NewRows([]string{"owner", "table_name"}).
					AddRow("SALES", "ORDERS").
					AddRow("HR", "EMPLOYEES").
					RowError(1, errors.New("ORA-03113: end-of-file on communication channel")))
			},
			wantErr: "error iterating tables",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var driver *Oracle
			if tc.expect != nil {
				var mock sqlmock.Sqlmock
				driver, mock = newStrictMockOracle(t)
				tc.expect(mock)
			} else {
				driver, _ = testOracleTable(t, tc.statements, "ORDERS")
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			streams, err := driver.GetStreamNames(ctx)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			var tables []string
			for _, stream := range streams {
				assert.NotEqual(t, "SYS", stream.Namespace, "Oracle's own tables are no streams")
				if stream.Namespace == driver.config.Username {
					tables = append(tables, stream.Name)
				}
			}
			assert.ElementsMatch(t, tc.wantTables, tables)
		})
	}
}

func TestOracleSetup(t *testing.T) {
	bastion := sshtest.Bastion(t)

	testCases := []struct {
		name string
		// config builds the case's config; testConfig reaches the shared server as the test's own user
		config func(h *testhandler.Handler) *Config
		// wantSession holds USERENV attributes the connected session reports
		wantSession map[string]string
		wantErr     string
	}{
		{
			name: "an invalid config fails before any connection",
			config: func(*testhandler.Handler) *Config {
				return &Config{
					Username:    "olake",
					ServiceName: "ORCLPDB1",
					Port:        1521,
				}
			},
			wantErr: "failed to validate config",
		},
		{
			name:   "a service name connects the user to that database",
			config: testConfig,
			wantSession: map[string]string{
				"CON_NAME": oracletest.ServiceName,
			},
		},
		{
			name: "a sid connects to the instance it names",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.Username, config.ServiceName, config.SID = "SYSTEM", "", "FREE"
				return config
			},
			wantSession: map[string]string{
				"CON_NAME": "CDB$ROOT",
			},
		},
		{
			name: "jdbc url params reach the driver",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.JDBCURLParams = map[string]string{"PROGRAM": "olake_param"}
				return config
			},
			wantSession: map[string]string{
				"CON_NAME":            oracletest.ServiceName,
				"CLIENT_PROGRAM_NAME": "olake_param",
			},
		},
		{
			name: "an ssh bastion tunnels the connection",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.SSHConfig = bastion
				config.Host = sshtest.PrivateHost
				return config
			},
			wantSession: map[string]string{
				"CON_NAME": oracletest.ServiceName,
			},
		},
		{
			name: "a tunnel to a port the server does not listen on fails the ping",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.SSHConfig = bastion
				config.Port = 1
				return config
			},
			wantErr: "failed to ping database",
		},
		{
			name: "a wrong password fails the ping",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.Password = "not-" + config.Password
				return config
			},
			wantErr: "failed to ping database",
		},
		{
			name: "ssl against a listener without it fails the ping",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeRequire}
				return config
			},
			wantErr: "failed to ping database",
		},
		{
			name: "an unreachable ssh bastion fails before connecting",
			config: func(h *testhandler.Handler) *Config {
				config := testConfig(h)
				config.SSHConfig = &utils.SSHConfig{Host: testhandler.Host, Port: 1, Username: "olake", Password: "olake"}
				return config
			},
			wantErr: "failed to setup SSH connection",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := tc.config(testhandler.New(t))
			driver := &Oracle{config: config}
			t.Cleanup(func() { _ = driver.Close() })

			err := driver.Setup(t.Context())

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, driver.client)
				return
			}
			require.NoError(t, err)
			var user string
			require.NoError(t, driver.client.QueryRowContext(t.Context(), "SELECT SYS_CONTEXT('USERENV', 'SESSION_USER') FROM dual").Scan(&user))
			assert.Equal(t, config.Username, user)
			for attribute, want := range tc.wantSession {
				var got string
				require.NoError(t, driver.client.QueryRowContext(t.Context(), "SELECT SYS_CONTEXT('USERENV', :1) FROM dual", attribute).Scan(&got))
				assert.Equal(t, want, got, attribute)
			}
		})
	}
}
