package driver

import (
	"context"
	"encoding/json"
	"maps"
	"math"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/mongodb/internal/mongodbtest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestMongoGetStreamNames(t *testing.T) {
	testCases := []struct {
		name        string
		collections []string
		// views are made on the first collection.
		views    []string
		canceled bool
		want     []string
		wantErr  string
	}{
		{
			name:        "lists the collections of the configured database",
			collections: []string{"users", "orders"},
			want:        []string{"users", "orders"},
		},
		{
			name: "a database without collections has no streams",
		},
		{
			name:        "views and the system collection that holds them are not streams",
			collections: []string{"users"},
			views:       []string{"active_users"},
			want:        []string{"users"},
		},
		{
			name:     "a canceled discover fails",
			canceled: true,
			wantErr:  "context canceled",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(testhandler.New(t), mongodbtest.Source)
			m := &Mongo{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close(context.Background()) })
			for _, collection := range tc.collections {
				require.NoError(t, m.client.Database(config.Database).CreateCollection(t.Context(), collection))
			}
			for _, view := range tc.views {
				require.NoError(t, m.client.Database(config.Database).CreateView(t.Context(), view, tc.collections[0], mongo.Pipeline{}))
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			got, err := m.GetStreamNames(ctx)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			want := make([]types.StreamID, 0, len(tc.want))
			for _, name := range tc.want {
				want = append(want, types.StreamID{Namespace: config.Database, Name: name})
			}
			require.ElementsMatch(t, want, got)
		})
	}
}

func TestMongoProduceSampledSchema(t *testing.T) {
	createdAt := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	testCases := []struct {
		name     string
		docs     []any
		limit    int
		cdc      bool
		canceled bool
		// stateVersion, when set, is the state version the documents are read for.
		stateVersion int
		// wantColumns holds each column's types, Null among them when the column is nullable.
		wantColumns   map[string][]types.DataType
		wantSyncModes []types.SyncMode
		wantErr       string
	}{
		{
			name: "infers each field's type from its BSON value",
			docs: []any{
				bson.D{
					{Key: "_id", Value: primitive.NewObjectID()},
					{Key: "count", Value: int32(7)},
					{Key: "total", Value: int64(1) << 40},
					{Key: "price", Value: 9.5},
					{Key: "name", Value: "widget"},
					{Key: "active", Value: true},
					{Key: "created", Value: createdAt},
					{Key: "created_ms", Value: createdAt.Add(123 * time.Millisecond)},
					{Key: "amount", Value: primitive.NewDecimal128(0, 1250)},
					{Key: "blob", Value: primitive.Binary{Data: []byte{0xde, 0xad}}},
					{Key: "tags", Value: bson.A{"a", "b"}},
					{Key: "address", Value: bson.D{{Key: "city", Value: "x"}}},
					{Key: "nothing", Value: nil},
				},
			},
			limit: 10,
			wantColumns: map[string][]types.DataType{
				"_id":        {types.String},
				"count":      {types.Int32},
				"total":      {types.Int64},
				"price":      {types.Float64},
				"name":       {types.String},
				"active":     {types.Bool},
				"created":    {types.Timestamp},
				"created_ms": {types.TimestampMilli},
				"amount":     {types.String},
				"blob":       {types.String},
				"tags":       {types.Array},
				"address":    {types.Object},
				"nothing":    {types.Null},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "samples only the first and the last documents up to the limit",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}, {Key: "first", Value: int32(1)}},
				bson.D{{Key: "_id", Value: int32(2)}, {Key: "middle", Value: int32(2)}},
				bson.D{{Key: "_id", Value: int32(3)}, {Key: "last", Value: int32(3)}},
			},
			limit: 1,
			wantColumns: map[string][]types.DataType{
				"_id":   {types.Int32},
				"first": {types.Int32},
				"last":  {types.Int32},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "a cdc source adds the resume token column and the cdc sync modes",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}},
			},
			limit: 10,
			cdc:   true,
			wantColumns: map[string][]types.DataType{
				"_id":          {types.Int32},
				CDCResumeToken: {types.String, types.Null},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL, types.CDC, types.STRICTCDC},
		},
		{
			name: "a canceled discover fails",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}},
			},
			limit:    10,
			canceled: true,
			wantErr:  "failed to produce schema",
		},
		{
			name: "a BSON timestamp field is an integer",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}, {Key: "ts", Value: primitive.Timestamp{T: 1700000000, I: 1}}},
			},
			limit: 10,
			wantColumns: map[string][]types.DataType{
				"_id": {types.Int32},
				"ts":  {types.Int32},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "a NaN or infinite double reads as null",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}, {Key: "score", Value: math.NaN()}, {Key: "ratio", Value: math.Inf(1)}},
			},
			limit: 10,
			wantColumns: map[string][]types.DataType{
				"_id":   {types.Int32},
				"score": {types.Null},
				"ratio": {types.Null},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
		{
			name: "a date read for a state before version 5 is a timestamp",
			docs: []any{
				bson.D{{Key: "_id", Value: int32(1)}, {Key: "created", Value: createdAt}},
			},
			limit:        10,
			stateVersion: 4,
			wantColumns: map[string][]types.DataType{
				"_id":     {types.Int32},
				"created": {types.Timestamp},
			},
			wantSyncModes: []types.SyncMode{types.FULLREFRESH, types.INCREMENTAL},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.stateVersion != 0 {
				loaded := constants.LoadedStateVersion
				constants.LoadedStateVersion = tc.stateVersion
				t.Cleanup(func() { constants.LoadedStateVersion = loaded })
			}
			m := setupTestMongo(t, "things", tc.docs)
			m.CDCSupport = tc.cdc
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stream, err := m.ProduceSampledSchema(ctx, types.StreamID{Namespace: m.config.Database, Name: "things"}, tc.limit)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, slices.Collect(maps.Keys(tc.wantColumns)), stream.Schema.ColumnNames())
			for column, want := range tc.wantColumns {
				_, property := stream.Schema.GetProperty(column)
				require.ElementsMatch(t, want, property.Type.Array(), "column %s", column)
			}
			require.ElementsMatch(t, []string{constants.MongoPrimaryID}, stream.SourceDefinedPrimaryKey.Array())
			// Every sampled field can be a cursor; the resume token column is not sampled.
			wantCursorFields := slices.DeleteFunc(slices.Collect(maps.Keys(tc.wantColumns)), func(column string) bool {
				return column == CDCResumeToken
			})
			require.ElementsMatch(t, wantCursorFields, stream.AvailableCursorFields.Array())
			require.ElementsMatch(t, tc.wantSyncModes, stream.SupportedSyncModes.Array())
		})
	}
}

func TestMongoSetup(t *testing.T) {
	testCases := []struct {
		name       string
		editConfig func(config *Config)
		wantCDC    bool
		// wantChecks are the names of the prerequisite checks Setup ran.
		wantChecks []string
		wantErr    string
	}{
		{
			name:       "a config without an update method keeps change streams and reports their checks",
			wantCDC:    true,
			wantChecks: []string{"change_streams", "oplog_retention"},
		},
		{
			name: "a standalone config runs no change stream check",
			editConfig: func(config *Config) {
				config.UpdateMethod = map[string]any{"type": constants.UpdateMethodStandalone}
			},
		},
		{
			name: "a cdc config whose change streams open keeps them",
			editConfig: func(config *Config) {
				config.UpdateMethod = map[string]any{"type": constants.UpdateMethodCDC}
			},
			wantCDC:    true,
			wantChecks: []string{"change_streams", "oplog_retention"},
		},
		{
			name: "a cdc config whose user may not open a change stream fails",
			editConfig: func(config *Config) {
				require.NoError(t, mongodbtest.AddUser(t.Context(), config.Database))
				config.AuthDB, config.Username = config.Database, config.Database
				config.UpdateMethod = map[string]any{"type": constants.UpdateMethodCDC}
			},
			wantErr: "change_streams",
		},
		{
			name: "a config without hosts fails",
			editConfig: func(config *Config) {
				config.Hosts = nil
			},
			wantErr: "failed to validate config",
		},
		{
			name: "an SSH bastion tunnels the connection",
			editConfig: func(config *Config) {
				config.SSHConfig = sshtest.Bastion(t)
				config.Hosts = []string{net.JoinHostPort(sshtest.PrivateHost, strconv.Itoa(mongodbtest.Source.Service().Port))}
			},
			wantCDC:    true,
			wantChecks: []string{"change_streams", "oplog_retention"},
		},
		{
			// Nothing listens on port 1.
			name: "an SSH host that refuses the connection fails",
			editConfig: func(config *Config) {
				config.SSHConfig = &utils.SSHConfig{Host: testhandler.Host, Port: 1, Username: "olake", Password: "olake"}
			},
			wantErr: "failed to setup SSH connection",
		},
		{
			name: "a server CA that is not a certificate fails",
			editConfig: func(config *Config) {
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeVerifyCA, ServerCA: "not a certificate"}
			},
			wantErr: "failed to build tls config",
		},
		{
			name: "a TLS connection to a server without TLS fails",
			editConfig: func(config *Config) {
				config.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeRequire}
				config.AdditionalParams["serverSelectionTimeoutMS"] = "500"
			},
			wantErr: "failed to connect to MongoDB",
		},
		{
			name: "connection options that do not parse fail",
			editConfig: func(config *Config) {
				config.AdditionalParams["maxPoolSize"] = "many"
			},
			wantErr: "error parsing uri",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := &Mongo{config: testConfig(testhandler.New(t), mongodbtest.Source)}
			if tc.editConfig != nil {
				tc.editConfig(m.config)
			}
			t.Cleanup(func() { _ = m.Close(context.Background()) })

			err := m.Setup(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantCDC, m.CDCSupported())
			var gotChecks []string
			for _, check := range m.Prerequisites() {
				gotChecks = append(gotChecks, check.Name)
			}
			require.ElementsMatch(t, tc.wantChecks, gotChecks)
		})
	}
}

func TestMongoSSHDialerDialContext(t *testing.T) {
	testCases := []struct {
		name    string
		dialer  *MongoSSHDialer
		wantErr string
	}{
		{
			name:    "a dialer without an SSH client fails",
			dialer:  &MongoSSHDialer{},
			wantErr: "SSH client is not initialized",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := tc.dialer.DialContext(t.Context(), "tcp", "127.0.0.1:27017")
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, conn)
		})
	}
}

func TestMongoGetConfigRef(t *testing.T) {
	testCases := []struct {
		name   string
		config string
		want   *Config
	}{
		{
			name:   "the config read into the reference is the source's config",
			config: `{"hosts": ["mongo.example.com:27017"], "database": "shop"}`,
			want: &Config{
				Hosts:    []string{"mongo.example.com:27017"},
				Database: "shop",
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := &Mongo{}
			require.NoError(t, json.Unmarshal([]byte(tc.config), m.GetConfigRef()))
			require.Equal(t, tc.want, m.config)
		})
	}
}

func TestMongoMaxConnections(t *testing.T) {
	testCases := []struct {
		name   string
		config *Config
		want   int
	}{
		{
			name: "a source opens as many connections as its threads",
			config: &Config{
				MaxThreads: 7,
			},
			want: 7,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Mongo{config: tc.config}).MaxConnections())
		})
	}
}
