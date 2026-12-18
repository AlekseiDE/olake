package driver

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/mssql/internal/mssqltest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// testConfig reaches this test's own database, which cleanup drops.
func testConfig(h *testhandler.Handler) *Config {
	return &Config{
		Host:     testhandler.Host,
		Port:     mssqltest.Source.Service().Port,
		Database: h.Database(mssqltest.Source),
		Username: "sa",
		Password: mssqltest.Password,
	}
}

// useReader switches config to a login that may only read this test's database.
func useReader(t *testing.T, config *Config) {
	t.Helper()
	require.NoError(t, mssqltest.AddReader(t.Context(), config.Database))
	config.Username = config.Database
}

// standardSource runs statements in this test's own database and connects to it for standard replication.
func standardSource(t *testing.T, statements ...string) *MSSQL {
	t.Helper()
	return connectStandard(t, testConfig(testhandler.New(t)), statements...)
}

// connectStandard is standardSource for a config of the caller's, whose login the statements do not run as.
func connectStandard(t *testing.T, config *Config, statements ...string) *MSSQL {
	t.Helper()
	for _, statement := range statements {
		require.NoError(t, mssqltest.Exec(t.Context(), config.Database, statement))
	}
	config.UpdateMethod = map[string]any{"type": "Standalone"}
	m := &MSSQL{config: config}
	require.NoError(t, m.Setup(t.Context()))
	t.Cleanup(func() { _ = m.Close() })
	return m
}
