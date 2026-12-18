package driver

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/description"
	mongodriver "go.mongodb.org/mongo-driver/x/mongo/driver"
	"go.mongodb.org/mongo-driver/x/mongo/driver/topology"

	"github.com/datazip-inc/olake/drivers/mongodb/internal/mongodbtest"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		// command fails on the admin database, or editConfig makes Setup fail, with the error classified;
		// without either, cause is.
		command    func(database string) bson.D
		editConfig func(config *Config)
		cause      error
		want       errs.Failure
	}{
		{
			name: "a server code in the table takes its category",
			command: func(database string) bson.D {
				return bson.D{{Key: "renameCollection", Value: database + ".missing"}, {Key: "to", Value: database + ".other"}}
			},
			want: errs.Failure{
				Category:     errs.ObjectNotFound,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "26",
				Component:    "mongodb",
			},
		},
		{
			name: "a server code outside the table stays unclassified with its code",
			command: func(string) bson.D {
				return bson.D{{Key: "notACommand", Value: 1}}
			},
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "59",
				Component:    "mongodb",
			},
		},
		{
			name: "a wrong password fails authentication",
			editConfig: func(config *Config) {
				config.Password = "wrong"
			},
			want: errs.Failure{
				Category:     errs.AuthFailed,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "18",
				Component:    "mongodb",
			},
		},
		{
			name: "a member nothing listens on takes the reason recorded against it",
			editConfig: func(config *Config) {
				config.Hosts = []string{"127.0.0.1:1"}
				config.AdditionalParams["serverSelectionTimeoutMS"] = "200"
			},
			want: errs.Failure{
				Category:     errs.NetworkUnreachable,
				ClassifiedBy: errs.ClassifiedByStdlib,
				Code:         "connection_refused",
				Component:    "mongodb",
			},
		},
		{
			name: "a server code recorded against a member takes its category",
			cause: topology.ServerSelectionError{
				Desc: description.Topology{
					Servers: []description.Server{
						{
							LastError: mongodriver.Error{
								Code:    189,
								Message: "PrimarySteppedDown",
							},
						},
					},
				},
			},
			want: errs.Failure{
				Category:     errs.NetworkUnreachable,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "189",
				Component:    "mongodb",
			},
		},
		{
			name: "a server selection without a known reason is unreachable",
			cause: topology.ServerSelectionError{
				Desc: description.Topology{
					Servers: []description.Server{
						{},
						{
							LastError: errors.New("handshake rejected"),
						},
					},
				},
			},
			want: errs.Failure{
				Category:     errs.NetworkUnreachable,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "server_selection_failed",
				Component:    "mongodb",
			},
		},
		{
			name: "a server selection cut short by its deadline is left to the shared rules",
			cause: topology.ServerSelectionError{
				Wrapped: context.DeadlineExceeded,
			},
			want: errs.Failure{
				Category:     errs.Timeout,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
		{
			name:  "an error that is not MongoDB's is left to the shared rules",
			cause: context.Canceled,
			want: errs.Failure{
				Category:     errs.Canceled,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cause := tc.cause
			switch {
			case tc.editConfig != nil:
				m := &Mongo{config: testConfig(testhandler.New(t), mongodbtest.Source)}
				tc.editConfig(m.config)
				cause = m.Setup(t.Context())
				require.Error(t, cause)
			case tc.command != nil:
				m := setupTestMongo(t, "orders", nil)
				cause = m.client.Database("admin").RunCommand(t.Context(), tc.command(m.config.Database)).Err()
				require.Error(t, cause)
			}

			// The path ReportFailure takes, with the cause wrapped the way the driver wraps it.
			got := errs.From(errs.Classify(fmt.Errorf("failed to read: %w", cause)))
			require.Equal(t, tc.want, errs.Failure{Category: got.Category, ClassifiedBy: got.ClassifiedBy, Code: got.Code, Component: got.Component})
		})
	}
}
