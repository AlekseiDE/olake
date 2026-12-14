package driver

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/jmoiron/sqlx"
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
		name   string
		expect func(mock sqlmock.Sqlmock)
		// wantSchema is the stream's type schema as the catalog writes it
		wantSchema      string
		wantPrimaryKeys []string
		wantErr         string
		wantCause       error
	}{
		{
			name: "columns and primary keys build the stream",
			expect: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery(columnsQuery).WillReturnRows(sqlmock.NewRows(columnFields).
					AddRow("ID", "NUMBER", "N", 10, 0).
					AddRow("NOTE", "VARCHAR2", "Y", nil, nil))
				mock.ExpectQuery(primaryKeyQuery).WillReturnRows(sqlmock.NewRows([]string{"column_name"}).AddRow("ID"))
			},
			wantSchema: `{"properties": {
				"ID": {"type": ["integer"], "destination_column_name": "id"},
				"NOTE": {"type": ["null", "string"], "destination_column_name": "note"}
			}}`,
			wantPrimaryKeys: []string{"ID"},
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
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			tc.expect(mock)

			stream, err := (&Oracle{client: sqlx.NewDb(db, "sqlmock")}).ProduceSchema(t.Context(), streamID)
			require.NoError(t, mock.ExpectationsWereMet())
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
