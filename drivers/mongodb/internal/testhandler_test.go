package driver

import (
	"github.com/datazip-inc/olake/drivers/mongodb/internal/mongodbtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// testConfig reaches this test's own database on source, which cleanup drops. It connects to the member
// (or mongos) directly: the replica set advertises host.docker.internal, which a client on the host may not resolve.
func testConfig(h *testhandler.Handler, source testhandler.Source) *Config {
	return &Config{
		Hosts:            []string{source.Service().Addr()},
		AuthDB:           "admin",
		Database:         h.Database(source),
		Username:         mongodbtest.User,
		Password:         mongodbtest.Password,
		AdditionalParams: map[string]string{"directConnection": "true"},
	}
}
