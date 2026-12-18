package destinationtest

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// icebergJVMService is the Iceberg writer JVM that destination/iceberg/local-test/catalog/docker-compose.yml runs
// on the JDBC catalog and its warehouse, the ones IcebergJDBC uses.
var icebergJVMService = &testhandler.Service{
	Container: "olake-catalog-iceberg-writer",
	Port:      15051,
	Target:    "testutils.iceberg-writer.start",
	// Probed inside the container: Docker's port proxy accepts host connections before the JVM listens.
	Ready: func(ctx context.Context, s *testhandler.Service) error {
		_, err := s.Exec(ctx, nil, "bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/50051")
		return err
	},
}

// IcebergJVM writes into IcebergJDBC's catalog and warehouse through the writer JVM every test shares,
// so a test calls the writer's gRPC services at IcebergJVMAddr instead of starting a JVM of its own.
var IcebergJVM testhandler.DestinationKind = jdbcKind("iceberg-jvm", icebergJVMService)

// IcebergJVMAddr is the host address of the shared writer's gRPC services.
func IcebergJVMAddr() string {
	return icebergJVMService.Addr()
}

// IcebergJVMConn connects a test to the shared writer's gRPC services, with the client options the product's server
// start uses. Get the JVM ready first with testhandler's Destination(IcebergJVM), which also gives the test a namespace.
func IcebergJVMConn(t testing.TB) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(IcebergJVMAddr(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)),
		// WaitForReady alone waits forever for a JVM that died, so every call gets a minute.
		grpc.WithDefaultServiceConfig(`{"methodConfig": [{"name": [{}], "timeout": "60s"}]}`))
	if err != nil {
		t.Fatalf("destinationtest: %s", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
