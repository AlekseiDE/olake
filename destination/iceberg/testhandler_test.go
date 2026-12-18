package iceberg

import (
	"testing"

	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
)

// sharedJVM connects a test to the writer JVM every unit test shares. Get the JVM ready first with testhandler's
// Destination(destinationtest.IcebergJVM), which also gives the test a namespace.
func sharedJVM(t *testing.T) *serverInstance {
	conn := destinationtest.IcebergJVMConn(t)
	return &serverInstance{
		client:           proto.NewRecordIngestServiceClient(conn),
		arrowClient:      proto.NewArrowIngestServiceClient(conn),
		tableIndexClient: proto.NewTableIndexServiceClient(conn),
		conn:             conn,
		defaultServerID:  "shared",
	}
}
