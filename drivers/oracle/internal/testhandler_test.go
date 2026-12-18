package driver

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datazip-inc/olake/drivers/oracle/internal/oracletest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/stretchr/testify/require"
)

// testConfig connects as this test's own user, whose schema cleanup drops with the user.
func testConfig(h *testhandler.Handler) *Config {
	return &Config{
		Host:        testhandler.Host,
		Port:        oracletest.Source.Service().Port,
		Username:    h.Database(oracletest.Source),
		Password:    oracletest.Password,
		ServiceName: oracletest.ServiceName,
	}
}

// serverLocation is the zone go-ora takes the server to be in: India's, so that a time that keeps its wall clock differs
// from one that keeps its instant.
var serverLocation = func() *time.Location {
	location, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		panic(err)
	}
	return location
}()

// testOracleTable is a driver set up as this test's own user, and the stream it discovers for the table
// the statements create; they run as that user, so unqualified names land in its schema.
func testOracleTable(t *testing.T, statements []string, table string) (*Oracle, *types.ConfiguredStream) {
	t.Helper()
	h := testhandler.New(t)
	driver := &Oracle{config: testConfig(h)}
	driver.config.JDBCURLParams = map[string]string{"SERVER LOCATION": serverLocation.String()}
	require.NoError(t, driver.Setup(t.Context()))
	t.Cleanup(func() { _ = driver.Close() })
	for _, statement := range statements {
		_, err := driver.client.ExecContext(t.Context(), statement)
		require.NoError(t, err, statement)
	}
	stream, err := driver.ProduceSchema(t.Context(), types.StreamID{Namespace: h.Database(oracletest.Source), Name: table})
	require.NoError(t, err)
	return driver, stream.Wrap(0)
}

// syncIncrementally makes the stream incremental on cursorField, a column or two joined by a colon, with these cursors
// saved in the driver's state.
func syncIncrementally(driver *Oracle, stream *types.ConfiguredStream, cursorField string, saved map[string]any) {
	for _, column := range strings.Split(cursorField, ":") {
		if found, _ := stream.Stream.Schema.GetProperty(column); !found {
			stream.Stream.UpsertField(column, types.Int64, true, false)
		}
	}
	stream.Stream.SyncMode, stream.Stream.CursorField = types.INCREMENTAL, cursorField
	cursors := &types.StreamState{Stream: stream.Name(), Namespace: stream.Namespace()}
	for column, value := range saved {
		cursors.State.Store(column, value)
	}
	driver.state = &types.State{Type: types.StreamType, RWMutex: &sync.RWMutex{}, Streams: []*types.StreamState{cursors}}
}
