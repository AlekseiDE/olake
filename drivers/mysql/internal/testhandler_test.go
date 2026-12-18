package driver

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/mysql/internal/mysqltest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// testConfig reaches this test's own database, which cleanup drops.
func testConfig(h *testhandler.Handler) *Config {
	return &Config{
		Host:     testhandler.Host,
		Port:     mysqltest.Source.Service().Port,
		Database: h.Database(mysqltest.Source),
		Username: "root",
		Password: mysqltest.RootPassword,
	}
}

// standardSource connects a source without CDC to this test's own database, once statements have run in it.
func standardSource(t *testing.T, statements ...string) *MySQL {
	t.Helper()
	m := &MySQL{config: testConfig(testhandler.New(t))}
	require.NoError(t, m.Setup(t.Context()))
	t.Cleanup(func() { _ = m.Close() })
	for _, statement := range statements {
		_, err := m.client.ExecContext(t.Context(), statement)
		require.NoError(t, err)
	}
	return m
}

// useUser makes config connect as a user with only these rights, whom cleanup drops with the test's database.
func useUser(t *testing.T, config *Config, grants ...string) {
	t.Helper()
	require.NoError(t, mysqltest.AddUser(t.Context(), config.Database, grants...))
	config.Username = config.Database
}

// connectAs connects a second source to config's database, as a user with only these rights.
func connectAs(t *testing.T, config *Config, grants ...string) *MySQL {
	t.Helper()
	limited := *config
	useUser(t, &limited, grants...)
	m := &MySQL{config: &limited}
	require.NoError(t, m.Setup(t.Context()))
	t.Cleanup(func() { _ = m.Close() })
	return m
}
