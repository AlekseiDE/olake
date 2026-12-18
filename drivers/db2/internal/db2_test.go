package driver

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB2Setup(t *testing.T) {
	bastion := sshtest.Bastion(t)

	testCases := []struct {
		name string
		// configure turns the config of the shared database into the case's
		configure func(config *Config)
		// wantSchema is the connection's default schema, which a successful setup reads back
		wantSchema string
		wantErr    string
	}{
		{
			name:       "valid credentials connect, with the user's schema as the default",
			configure:  func(*Config) {},
			wantSchema: "DB2INST1",
		},
		{
			name: "jdbc url params reach the connection",
			configure: func(config *Config) {
				config.JDBCURLParams = map[string]string{"CurrentSchema": "OLAKE_PARAM"}
			},
			wantSchema: "OLAKE_PARAM",
		},
		{
			name: "an ssh bastion tunnels the connection",
			configure: func(config *Config) {
				config.SSHConfig = bastion
				config.Host = sshtest.PrivateHost
			},
			wantSchema: "DB2INST1",
		},
		{
			name: "a tunnel to a port the server does not listen on fails the ping",
			configure: func(config *Config) {
				config.SSHConfig = bastion
				config.Port = 1
			},
			wantErr: "failed to ping db2",
		},
		{
			name: "a wrong password fails the ping",
			configure: func(config *Config) {
				config.Password = "not-" + config.Password
			},
			wantErr: "failed to ping db2",
		},
		{
			name: "an unreachable ssh bastion fails before connecting",
			configure: func(config *Config) {
				config.SSHConfig = &utils.SSHConfig{Host: testhandler.Host, Port: 1, Username: "olake", Password: "olake"}
			},
			wantErr: "failed to setup SSH connection",
		},
		{
			name: "an invalid config fails before connecting",
			configure: func(config *Config) {
				config.Port = 0
			},
			wantErr: "invalid port number",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t))
			tc.configure(config)
			driver := &DB2{config: config}
			t.Cleanup(driver.CloseConnection)

			err := driver.Setup(t.Context())

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, driver.client)
				return
			}
			require.NoError(t, err)
			var schema string
			require.NoError(t, driver.client.QueryRowContext(t.Context(), "SELECT CURRENT SCHEMA FROM SYSIBM.SYSDUMMY1").Scan(&schema))
			assert.Equal(t, tc.wantSchema, strings.TrimSpace(schema))
		})
	}
}

func TestDB2GetStreamNames(t *testing.T) {
	testCases := []struct {
		name string
		// statements create tables on the server, in the test's own schema
		statements []string
		canceled   bool
		// expect scripts a mock server instead, for a connection lost mid-listing
		expect func(mock sqlmock.Sqlmock)
		// wantTables are the streams in that schema's namespace
		wantTables []string
		wantErr    string
	}{
		{
			name: "every table becomes a stream in its schema's namespace",
			statements: []string{
				`CREATE TABLE "%[1]s".ORDERS (ID INTEGER)`,
				`CREATE TABLE "%[1]s"."Lower case" (ID INTEGER)`,
				`CREATE VIEW "%[1]s".LATEST AS SELECT MAX(ID) AS ID FROM "%[1]s".ORDERS`,
			},
			wantTables: []string{"ORDERS", "Lower case"},
		},
		{
			name: "a schema without tables has no streams",
		},
		{
			name:     "a canceled listing fails discover",
			canceled: true,
			wantErr:  "failed to list tables",
		},
		{
			name: "a read error mid-listing fails discover",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2DiscoveryQuery()).WillReturnRows(sqlmock.NewRows([]string{"table_schema", "table_name"}).
					AddRow("SALES", "ORDERS").
					AddRow("HR", "EMPLOYEES").
					RowError(1, errors.New("SQL30081N: a communication error has been detected")))
			},
			wantErr: "error iterating over table rows",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var driver *DB2
			var schema string
			if tc.expect != nil {
				var mock sqlmock.Sqlmock
				driver, mock = newStrictMockDB2(t)
				tc.expect(mock)
			} else {
				driver, schema = testDB2(t)
				execInSchema(t, driver, schema, tc.statements...)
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
				if stream.Namespace == schema {
					tables = append(tables, stream.Name)
				}
			}
			assert.ElementsMatch(t, tc.wantTables, tables)
		})
	}
}

func TestDB2ProduceSchema(t *testing.T) {
	streamID := types.StreamID{Namespace: "SALES", Name: "ORDERS"}
	columnFields := []string{"colname", "typename", "length", "scale", "nulls", "pk_column"}
	columnsErr := errors.New("SQL30081N: a communication error has been detected")
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	testCases := []struct {
		name   string
		ctx    context.Context
		expect func(mock sqlmock.Sqlmock)
		// statements create the table on the DB2 server instead, in the test's own schema
		statements []string
		// wantFields adds the columns the stream should have, each with its OLake type
		wantFields      func(want *types.Stream)
		wantPrimaryKeys []string
		wantErr         string
		wantCause       error
	}{
		{
			// a connection lost mid-read must fail the schema, not return the columns read so far
			name: "a row error while reading columns fails the schema",
			ctx:  t.Context(),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2TableSchemaAndPrimaryKeysQuery()).WithArgs("SALES", "ORDERS").WillReturnRows(sqlmock.NewRows(columnFields).
					AddRow("ID", "INTEGER", 4, 0, "N", "ID").
					AddRow("NOTE", "VARCHAR", 100, 0, "Y", nil).
					RowError(1, columnsErr))
			},
			wantErr:   "failed to process table[SALES.ORDERS]",
			wantCause: columnsErr,
		},
		{
			name: "a failed column query fails the schema",
			ctx:  t.Context(),
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(jdbc.DB2TableSchemaAndPrimaryKeysQuery()).WithArgs("SALES", "ORDERS").WillReturnError(columnsErr)
			},
			wantErr:   "failed to query column metadata",
			wantCause: columnsErr,
		},
		{
			name:      "a canceled discover reports the cancellation",
			ctx:       canceled,
			expect:    func(sqlmock.Sqlmock) {},
			wantErr:   "failed to produce schema",
			wantCause: context.Canceled,
		},
		{
			name: "every DB2 column type the catalog reports maps to its OLake type, and a type of the user's own to a string",
			ctx:  t.Context(),
			statements: []string{
				`CREATE TYPE "%[1]s".MONEY AS DECIMAL(10, 2)`,
				`CREATE TABLE "%[1]s".ORDERS (ID INTEGER NOT NULL PRIMARY KEY,
					C_SMALLINT SMALLINT, C_BIGINT BIGINT, C_REAL REAL, C_DOUBLE DOUBLE, C_FLOAT FLOAT,
					C_DECIMAL DECIMAL(10, 2), C_NUMERIC NUMERIC(5, 0), C_DECFLOAT DECFLOAT(16), C_BOOLEAN BOOLEAN NOT NULL,
					C_CHAR CHAR(5), C_VARCHAR VARCHAR(20), C_LONG_VARCHAR LONG VARCHAR, C_CLOB CLOB(1K),
					C_GRAPHIC GRAPHIC(3), C_VARGRAPHIC VARGRAPHIC(10), C_LONG_VARGRAPHIC LONG VARGRAPHIC, C_DBCLOB DBCLOB(1K),
					C_BINARY BINARY(2), C_VARBINARY VARBINARY(8), C_BLOB BLOB(64), C_XML XML,
					C_DATE DATE, C_TIME TIME, C_TIMESTAMP TIMESTAMP, C_MONEY "%[1]s".MONEY)`,
			},
			wantFields: func(want *types.Stream) {
				want.UpsertField("ID", types.Int32, false, false)
				want.UpsertField("C_SMALLINT", types.Int32, true, false)
				want.UpsertField("C_BIGINT", types.Int64, true, false)
				want.UpsertField("C_REAL", types.Float32, true, false)
				want.UpsertField("C_DOUBLE", types.Float64, true, false)
				want.UpsertField("C_FLOAT", types.Float64, true, false)
				want.UpsertField("C_DECIMAL", types.NumericOf(10, 2), true, false)
				want.UpsertField("C_NUMERIC", types.NumericOf(5, 0), true, false)
				want.UpsertField("C_DECFLOAT", types.String, true, false)
				want.UpsertField("C_BOOLEAN", types.Bool, false, false)
				want.UpsertField("C_CHAR", types.String, true, false)
				want.UpsertField("C_VARCHAR", types.String, true, false)
				want.UpsertField("C_LONG_VARCHAR", types.String, true, false)
				want.UpsertField("C_CLOB", types.String, true, false)
				want.UpsertField("C_GRAPHIC", types.String, true, false)
				want.UpsertField("C_VARGRAPHIC", types.String, true, false)
				want.UpsertField("C_LONG_VARGRAPHIC", types.String, true, false)
				want.UpsertField("C_DBCLOB", types.String, true, false)
				want.UpsertField("C_BINARY", types.String, true, false)
				want.UpsertField("C_VARBINARY", types.String, true, false)
				want.UpsertField("C_BLOB", types.String, true, false)
				want.UpsertField("C_XML", types.String, true, false)
				want.UpsertField("C_DATE", types.Timestamp, true, false)
				want.UpsertField("C_TIME", types.String, true, false)
				want.UpsertField("C_TIMESTAMP", types.Timestamp, true, false)
				want.UpsertField("C_MONEY", types.String, true, false)
			},
			wantPrimaryKeys: []string{"ID"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var driver *DB2
			id := streamID
			if tc.statements != nil {
				var schema string
				driver, schema = testDB2(t)
				execInSchema(t, driver, schema, tc.statements...)
				id = types.StreamID{Namespace: schema, Name: streamID.Name}
			} else {
				var mock sqlmock.Sqlmock
				driver, mock = newStrictMockDB2(t)
				tc.expect(mock)
			}

			stream, err := driver.ProduceSchema(tc.ctx, id)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantCause != nil {
					require.ErrorIs(t, err, tc.wantCause)
				}
				assert.Nil(t, stream)
				return
			}
			require.NoError(t, err)
			want := types.NewStream(id.Name, id.Namespace, &driver.config.Database)
			tc.wantFields(want)
			wantSchema, err := json.Marshal(want.Schema)
			require.NoError(t, err)
			schema, err := json.Marshal(stream.Schema)
			require.NoError(t, err)
			assert.JSONEq(t, string(wantSchema), string(schema))
			assert.ElementsMatch(t, tc.wantPrimaryKeys, stream.SourceDefinedPrimaryKey.Array())
			assert.ElementsMatch(t, []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL}, stream.SupportedSyncModes.Array(), "db2 has no CDC")
			assert.Equal(t, want.DestinationDatabase, stream.DestinationDatabase, "the configured database names the destination")
		})
	}
}
