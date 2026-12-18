// Package mongodbtest gives each unit test its own database on the MongoDB replica set the integration suites share,
// or on the sharded cluster of the same compose file.
package mongodbtest

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// The root user of drivers/mongodb/docker-compose.yml, on its replica set and on its sharded cluster.
const (
	User     = "admin"
	Password = "password"
)

// Source gives each test its own database on the shared single-node replica set, so change streams work.
var Source testhandler.Source = mongoSource{service: mongoService}

// Sharded gives each test its own database on the sharded cluster: a config server, two shards and mongos.
var Sharded testhandler.Source = mongoSource{service: shardedService}

var mongoService = &testhandler.Service{
	Container: "primary_mongo",
	Port:      27017,
	Target:    "olake.mongodb.start",
	Ready: func(ctx context.Context, s *testhandler.Service) error {
		return connect(ctx, s, func(client *mongo.Client) error {
			var hello struct {
				IsWritablePrimary bool `bson:"isWritablePrimary"`
			}
			if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
				return err
			}
			if !hello.IsWritablePrimary {
				return errors.New("no primary yet")
			}
			return nil
		})
	},
}

var shardedService = &testhandler.Service{
	Container: "sharded_mongo",
	Port:      27030,
	Target:    "olake.mongodb.start",
	Ready: func(ctx context.Context, s *testhandler.Service) error {
		return connect(ctx, s, func(client *mongo.Client) error {
			var shards struct {
				Shards []bson.Raw `bson:"shards"`
			}
			if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "listShards", Value: 1}}).Decode(&shards); err != nil {
				return err
			}
			if len(shards.Shards) < 2 {
				return errors.New("mongos lists fewer than two shards yet")
			}
			return nil
		})
	},
}

type mongoSource struct {
	service *testhandler.Service
}

func (s mongoSource) Service() *testhandler.Service {
	return s.service
}

// Create does nothing: MongoDB creates a database on its first write.
func (mongoSource) Create(context.Context, string) error {
	return nil
}

// Drop also drops the user AddUser named after the database.
func (s mongoSource) Drop(ctx context.Context, database string) error {
	return connect(ctx, s.service, func(client *mongo.Client) error {
		if err := client.Database(database).RunCommand(ctx, bson.D{{Key: "dropAllUsersFromDatabase", Value: 1}}).Err(); err != nil {
			return err
		}
		return client.Database(database).Drop(ctx)
	})
}

// AddUser adds a user named after a test's database, with the root user's password and no roles. The database keeps the user.
func AddUser(ctx context.Context, database string) error {
	return connect(ctx, mongoService, func(client *mongo.Client) error {
		return client.Database(database).RunCommand(ctx, bson.D{
			{Key: "createUser", Value: database},
			{Key: "pwd", Value: Password},
			{Key: "roles", Value: bson.A{}},
		}).Err()
	})
}

// connect runs use with a root client of the service itself: the replica set advertises host.docker.internal,
// which a client on the host may not resolve.
func connect(ctx context.Context, s *testhandler.Service, use func(*mongo.Client) error) error {
	client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://"+s.Addr()+"/?directConnection=true").
		SetAuth(options.Credential{Username: User, Password: Password, AuthSource: "admin"}))
	if err != nil {
		return err
	}
	defer func() { _ = client.Disconnect(context.Background()) }()
	return use(client)
}
