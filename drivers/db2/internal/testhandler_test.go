package driver

import (
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/drivers/db2/internal/db2test"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/stretchr/testify/require"
)

// testConfig reaches the shared database, in which this test owns the schema h.Database(db2test.Source) names.
func testConfig(h *testhandler.Handler) *Config {
	h.Database(db2test.Source)
	return &Config{
		Host:     testhandler.Host,
		Port:     db2test.Source.Service().Port,
		Database: db2test.Database,
		Username: db2test.Username,
		Password: db2test.Password,
	}
}

// testDB2 is a driver set up on the shared database, and the schema this test owns there; cleanup drops the schema.
func testDB2(t *testing.T) (*DB2, string) {
	t.Helper()
	h := testhandler.New(t)
	driver := &DB2{config: testConfig(h)}
	require.NoError(t, driver.Setup(t.Context()))
	t.Cleanup(driver.CloseConnection)
	return driver, h.Database(db2test.Source)
}

// execInSchema runs statements in which %[1]s stands for the test's schema.
func execInSchema(t *testing.T, driver *DB2, schema string, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		_, err := driver.client.ExecContext(t.Context(), fmt.Sprintf(statement, schema))
		require.NoError(t, err, statement)
	}
}
