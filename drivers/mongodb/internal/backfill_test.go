package driver

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/drivers/mongodb/internal/mongodbtest"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
)

// chunkTestDestination is the fake destination TestMongoGetOrSplitChunks builds its WriterPool on.
const chunkTestDestination types.DestinationType = "mongodb-chunk-test"

// checkOnlyWriter passes the pool's destination check; chunking writes nothing.
type checkOnlyWriter struct{ destination.Writer }

func (checkOnlyWriter) Check(context.Context) error { return nil }

// setupTestMongo connects to this test's own database and inserts docs into collection.
func setupTestMongo(t *testing.T, collection string, docs []any) *Mongo {
	t.Helper()
	m := &Mongo{config: testConfig(testhandler.New(t), mongodbtest.Source)}
	require.NoError(t, m.Setup(t.Context()))
	t.Cleanup(func() { _ = m.Close(context.Background()) })
	db := m.client.Database(m.config.Database)
	require.NoError(t, db.CreateCollection(t.Context(), collection))
	if len(docs) > 0 {
		_, err := db.Collection(collection).InsertMany(t.Context(), docs)
		require.NoError(t, err)
	}
	return m
}

func TestMongoGetOrSplitChunks(t *testing.T) {
	destination.RegisteredWriters[chunkTestDestination] = func(any) (destination.Writer, func(context.Context), error) {
		return checkOnlyWriter{}, nil, nil
	}
	t.Cleanup(func() { delete(destination.RegisteredWriters, chunkTestDestination) })
	pool, err := destination.NewWriterPool(t.Context(), &types.WriterConfig{Type: chunkTestDestination}, nil, 1)
	require.NoError(t, err)
	// objectIDDocs are 50 documents whose ObjectIDs are a minute apart.
	var objectIDDocs []any
	for i := range 50 {
		id := primitive.NewObjectIDFromTimestamp(time.Date(2024, 1, 1, 0, i, 0, 0, time.UTC))
		objectIDDocs = append(objectIDDocs, bson.D{{Key: "_id", Value: id}, {Key: "n", Value: i}})
	}
	// mixedIDDocs hold ids of three BSON types, which sort by type before value.
	var mixedIDDocs []any
	for i := range 5 {
		mixedIDDocs = append(mixedIDDocs,
			bson.D{{Key: "_id", Value: int32(i)}},
			bson.D{{Key: "_id", Value: fmt.Sprintf("key-%d", i)}},
			bson.D{{Key: "_id", Value: primitive.NewObjectID()}},
		)
	}

	testCases := []struct {
		name     string
		docs     []any
		strategy string
		// chunkBytes, when set, replaces the bytes a chunk targets.
		chunkBytes int64
		canceled   bool
		// wantChunks, when set, are the exact chunks; every case checks each document is read by one chunk.
		wantChunks []types.Chunk
		wantErr    string
	}{
		{
			name:       "an empty collection has no chunks",
			wantChunks: []types.Chunk{},
		},
		{
			name: "ObjectIDs under one split are one chunk open from the smallest id",
			docs: objectIDDocs,
			wantChunks: []types.Chunk{
				{
					Min: objectIDDocs[0].(bson.D)[0].Value.(primitive.ObjectID).Hex(),
					Max: nil,
				},
			},
		},
		{
			name:     "the timestamp strategy splits ObjectIDs by their time",
			docs:     objectIDDocs,
			strategy: "timestamp",
		},
		{
			name:       "ids of mixed types split into buckets that cross type brackets",
			docs:       mixedIDDocs,
			chunkBytes: 1,
		},
		{
			name:     "a canceled split fails",
			docs:     objectIDDocs,
			canceled: true,
			wantErr:  "failed to fetch collection stats",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.chunkBytes != 0 {
				defaultBytes := constants.EffectiveParquetSize
				constants.EffectiveParquetSize = tc.chunkBytes
				t.Cleanup(func() { constants.EffectiveParquetSize = defaultBytes })
			}
			m := setupTestMongo(t, "orders", tc.docs)
			m.config.ChunkingStrategy = tc.strategy
			stream := types.NewStream("orders", m.config.Database, nil).Wrap(0)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			chunks, err := m.GetOrSplitChunks(ctx, pool, stream)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.wantChunks != nil {
				require.ElementsMatch(t, tc.wantChunks, chunks.Array())
			}
			// Every document comes back from exactly one chunk.
			seen := map[string]int{}
			for _, chunk := range chunks.Array() {
				err := m.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, record map[string]any, _ int64) error {
					seen[fmt.Sprintf("%T:%v", record["_id"], record["_id"])]++
					return nil
				})
				require.NoError(t, err, "chunk %v", chunk)
			}
			for id, reads := range seen {
				require.Equal(t, 1, reads, "document %s read by more than one chunk", id)
			}
			require.Equal(t, len(tc.docs), len(seen), "distinct documents read")
		})
	}
}

func TestMongoChunkIterator(t *testing.T) {
	day := func(d int) time.Time { return time.Date(2024, 1, d, 0, 0, 0, 0, time.UTC) }
	// Item 4 has no date.
	items := []any{
		bson.D{{Key: "_id", Value: int32(1)}, {Key: "qty", Value: int32(1)}, {Key: "name", Value: "a"}, {Key: "active", Value: true}, {Key: "at", Value: day(1)}},
		bson.D{{Key: "_id", Value: int32(2)}, {Key: "qty", Value: int32(2)}, {Key: "name", Value: "b"}, {Key: "active", Value: false}, {Key: "at", Value: day(2)}},
		bson.D{{Key: "_id", Value: int32(3)}, {Key: "qty", Value: int32(3)}, {Key: "name", Value: "c"}, {Key: "active", Value: true}, {Key: "at", Value: day(3)}},
		bson.D{{Key: "_id", Value: int32(4)}, {Key: "qty", Value: int32(4)}, {Key: "name", Value: "d"}, {Key: "active", Value: false}},
	}
	// wholeCollection is a chunk read back from state, where JSON turned its bounds into floats.
	wholeCollection := types.Chunk{Min: float64(1), Max: nil}
	normalized := true
	errUnwritable := errors.New("destination is unwritable")

	testCases := []struct {
		name         string
		chunk        types.Chunk
		filter       string
		filterConfig *types.FilterConfig
		canceled     bool
		callbackErr  error
		wantIDs      []int32
		wantErr      string
	}{
		{
			name: "reads the documents from the chunk min up to its max",
			chunk: types.Chunk{
				Min: float64(2),
				Max: float64(4),
			},
			wantIDs: []int32{2, 3},
		},
		{
			name: "a chunk without a max reads to the end",
			chunk: types.Chunk{
				Min: float64(3),
				Max: nil,
			},
			wantIDs: []int32{3, 4},
		},
		{
			name:    "a legacy number filter keeps the matching documents",
			chunk:   wholeCollection,
			filter:  "qty > 2",
			wantIDs: []int32{3, 4},
		},
		{
			name:    "a legacy filter joins a quoted text and a number condition",
			chunk:   wholeCollection,
			filter:  `name = "a" or qty >= 4`,
			wantIDs: []int32{1, 4},
		},
		{
			name:    "a legacy boolean filter matches booleans",
			chunk:   wholeCollection,
			filter:  "active = true",
			wantIDs: []int32{1, 3},
		},
		{
			name:    "a legacy date filter compares dates",
			chunk:   wholeCollection,
			filter:  `at < "2024-01-02"`,
			wantIDs: []int32{1},
		},
		{
			name:    "a legacy null filter matches documents without the field",
			chunk:   wholeCollection,
			filter:  "at = null",
			wantIDs: []int32{4},
		},
		{
			name:  "a filter config joins typed conditions",
			chunk: wholeCollection,
			filterConfig: &types.FilterConfig{
				LogicalOperator: "AND",
				Conditions: []types.FilterCondition{
					{
						Column:   "qty",
						Operator: ">=",
						Value:    float64(2),
					},
					{
						Column:   "at",
						Operator: "<=",
						Value:    "2024-01-02T00:00:00Z",
					},
				},
			},
			wantIDs: []int32{2},
		},
		{
			name:    "a filter that does not parse fails",
			chunk:   wholeCollection,
			filter:  "qty >> 2",
			wantErr: "failed to parse filter during chunk iteration",
		},
		{
			name: "a chunk from null to a timestamp reads every number id",
			chunk: types.Chunk{
				Min: nil,
				Max: primitive.Timestamp{T: 1},
			},
			wantIDs: []int32{1, 2, 3, 4},
		},
		{
			name: "a chunk from an object to binary data reads no number id",
			chunk: types.Chunk{
				Min: map[string]any{"a": int32(1)},
				Max: primitive.Binary{Data: []byte{1}},
			},
		},
		{
			name: "a chunk from a boolean to a date reads no number id",
			chunk: types.Chunk{
				Min: true,
				Max: day(1),
			},
		},
		{
			name: "a chunk bound of a type an _id cannot hold fails",
			chunk: types.Chunk{
				Min: float64(1),
				Max: []string{"a"},
			},
			wantErr: "failed to build filter for chunk",
		},
		{
			name:    "a legacy filter with a fraction compares as a number",
			chunk:   wholeCollection,
			filter:  "qty > 2.5",
			wantIDs: []int32{3, 4},
		},
		{
			name:  "a filter config text that is not a date compares as text",
			chunk: wholeCollection,
			filterConfig: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "name",
						Operator: "=",
						Value:    "b",
					},
				},
			},
			wantIDs: []int32{2},
		},
		{
			name:  "a filter config column the server takes for an operator fails",
			chunk: wholeCollection,
			filterConfig: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "$qty",
						Operator: ">",
						Value:    float64(1),
					},
				},
			},
			wantErr: "failed to create cursor",
		},
		{
			name:        "a document the destination cannot take fails the read",
			chunk:       wholeCollection,
			callbackErr: errUnwritable,
			wantErr:     "failed to send message to writer",
		},
		{
			name:     "a canceled read fails",
			chunk:    wholeCollection,
			canceled: true,
			wantErr:  "failed to check if _id is ObjectID",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := setupTestMongo(t, "items", items)
			stream := types.NewStream("items", m.config.Database, nil).Wrap(0)
			stream.StreamMetadata.Filter = tc.filter
			if tc.filterConfig != nil {
				stream.StreamMetadata.Normalization = &normalized
				stream.StreamMetadata.FilterConfig = tc.filterConfig
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			var gotIDs []int32
			err := m.ChunkIterator(ctx, stream, tc.chunk, func(_ context.Context, record map[string]any, _ int64) error {
				gotIDs = append(gotIDs, record["_id"].(int32))
				return tc.callbackErr
			})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tc.wantIDs, gotIDs)
		})
	}
}

func idClause(op string, v any) bson.D {
	return bson.D{{Key: "_id", Value: bson.D{{Key: op, Value: v}}}}
}

func TestBuildChunkFilter(t *testing.T) {
	oid, err := primitive.ObjectIDFromHex("62a1c5577146a407536dbd74")
	require.NoError(t, err)
	stringBracket := bson.A{"string", "symbol"}

	testCases := []struct {
		name     string
		min, max any
		expected bson.D
	}{
		{
			name:     "same bracket uses a plain range",
			min:      float64(48),
			max:      int64(1200525751),
			expected: bson.D{{Key: "_id", Value: bson.D{{Key: "$gte", Value: float64(48)}, {Key: "$lt", Value: int64(1200525751)}}}},
		},
		{
			name: "number to ObjectID covers every bracket in between",
			min:  int32(1357415547),
			max:  oid,
			expected: bson.D{{Key: "$or", Value: bson.A{
				idClause("$gte", int32(1357415547)),
				idClause("$type", stringBracket),
				idClause("$type", "object"),
				idClause("$type", "binData"),
				idClause("$lt", oid),
			}}},
		},
		{
			name: "open number chunk covers every later bracket",
			min:  float64(1357415547),
			max:  nil,
			expected: bson.D{{Key: "$or", Value: bson.A{
				idClause("$gte", float64(1357415547)),
				idClause("$type", stringBracket),
				idClause("$type", "object"),
				idClause("$type", "binData"),
				idClause("$type", "objectId"),
				idClause("$type", "bool"),
				idClause("$type", "date"),
				idClause("$type", "timestamp"),
			}}},
		},
		{
			name: "open ObjectID chunk covers the brackets after ObjectID",
			min:  oid,
			max:  nil,
			expected: bson.D{{Key: "$or", Value: bson.A{
				idClause("$gte", oid),
				idClause("$type", "bool"),
				idClause("$type", "date"),
				idClause("$type", "timestamp"),
			}}},
		},
		{
			name: "first sampled chunk (nil min) covers every bracket below max",
			min:  nil,
			max:  oid,
			expected: bson.D{{Key: "$or", Value: bson.A{
				idClause("$gte", nil),
				idClause("$type", "number"),
				idClause("$type", stringBracket),
				idClause("$type", "object"),
				idClause("$type", "binData"),
				idClause("$lt", oid),
			}}},
		},
		{
			name: "single sampled chunk (nil min and max) covers every bracket",
			min:  nil,
			max:  nil,
			expected: bson.D{{Key: "$or", Value: bson.A{
				idClause("$gte", nil),
				idClause("$type", "number"),
				idClause("$type", stringBracket),
				idClause("$type", "object"),
				idClause("$type", "binData"),
				idClause("$type", "objectId"),
				idClause("$type", "bool"),
				idClause("$type", "date"),
				idClause("$type", "timestamp"),
			}}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			filter, err := buildChunkFilter(tc.min, tc.max)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, filter)
		})
	}

	t.Run("max before min fails", func(t *testing.T) {
		_, err := buildChunkFilter(oid, float64(5))
		assert.ErrorContains(t, err, "sorts before min")
	})

	t.Run("unsupported type fails", func(t *testing.T) {
		_, err := buildChunkFilter(primitive.Regex{Pattern: "a"}, nil)
		assert.ErrorContains(t, err, "unsupported _id type")
	})
}

func TestDecodeChunkBound(t *testing.T) {
	hex := "62a1c5577146a407536dbd74"
	oid, err := primitive.ObjectIDFromHex(hex)
	require.NoError(t, err)

	assert.Equal(t, oid, decodeChunkBound(hex, true), "hex string becomes ObjectID when the collection holds ObjectIDs")
	assert.Equal(t, hex, decodeChunkBound(hex, false), "hex string stays a string when the collection holds no ObjectIDs")
	assert.Equal(t, "order-1", decodeChunkBound("order-1", true), "non hex string stays a string")
	assert.Equal(t, float64(48), decodeChunkBound(float64(48), true), "number from state stays a number")
	assert.Nil(t, decodeChunkBound(nil, true))
}

func TestTierPlanned(t *testing.T) {
	split := []types.Chunk{{Min: nil, Max: "a"}, {Min: "a", Max: nil}}
	tests := []struct {
		name     string
		chunks   []types.Chunk
		err      error
		expected bool
	}{
		{name: "tier split the collection", chunks: split, expected: true},
		{name: "single chunk moves to the next tier", chunks: []types.Chunk{{}}, expected: false},
		{name: "no chunks moves to the next tier", expected: false},
		{name: "rejected read concern moves to the next tier", err: mongo.CommandError{Code: 72, Name: "InvalidOptions"}, expected: false},
		{name: "network error moves to the next tier", err: mongo.CommandError{Labels: []string{"NetworkError"}}, expected: false},
		{name: "canceled sync moves on and fails the next query", err: context.Canceled, expected: false},
		{name: "decode error moves to the next tier", err: errors.New("decode failed"), expected: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, tierPlanned("db.coll", "tier", tt.chunks, tt.err))
		})
	}
}

// shardCollection shards a collection on the given shard key.
// If the collection has its own default collation (set collation to true), MongoDB requires the
// command to ask for the simple collation for the shard key index, so we add it.
func shardCollection(ctx context.Context, client *mongo.Client, db, coll string, key bson.D, collation bool) error {
	cmd := bson.D{{Key: "shardCollection", Value: db + "." + coll}, {Key: "key", Value: key}}
	if collation {
		cmd = append(cmd, bson.E{Key: "collation", Value: bson.D{{Key: "locale", Value: "simple"}}})
	}
	return client.Database("admin").RunCommand(ctx, cmd).Err()
}

// sampleObjectID returns the ObjectID used as the _id of document n.
// Document n always gets the same ObjectID, and the ObjectIDs sort in the same order as n.
// This lets a test say "the split point is document 500" and know its exact value.
func sampleObjectID(n uint32) primitive.ObjectID {
	var oid primitive.ObjectID
	binary.BigEndian.PutUint32(oid[0:4], 1_700_000_000+n/10)
	binary.BigEndian.PutUint64(oid[4:12], uint64(n))
	return oid
}

// seedDocs is the number of documents each test inserts.
const seedDocs = 2000

var (
	hashedID  = bson.D{{Key: "_id", Value: "hashed"}}
	objectIDs = func(n uint32) any { return sampleObjectID(n) }
	int64IDs  = func(n uint32) any { return int64(n) }
	mixedIDs  = func(n uint32) any {
		if n%2 == 0 {
			return int64(n)
		}
		return sampleObjectID(n)
	}
	hexStringIDs = func(n uint32) any { return sampleObjectID(n).Hex() }
)

// chunkSeed describes the test collection to create.
type chunkSeed struct {
	// shardKey is the key the collection is sharded on
	shardKey bson.D
	// collation is the collection's default collation; nil means none
	collation *options.Collation
	// id returns the _id of document n
	id func(n uint32) any
	// chunkingStrategy is the chunking_strategy value in the source config
	chunkingStrategy string
}

// seedChunks creates the test collection on the sharded cluster and returns a connected driver.
// It creates collection "users" in a database of its own, shards it, and inserts seedDocs documents.
// Each document has two extra fields:
//   - doc_number: the document's number (0 to 1999), used to count how often each document is read
//   - non_id_shard_key: a value from 0 to 6, used by the test that shards on a field other than _id
func seedChunks(t *testing.T, seed chunkSeed) (*Mongo, *mongo.Collection, types.StreamInterface) {
	t.Helper()
	ctx := t.Context()
	h := testhandler.New(t)
	config := testConfig(h, mongodbtest.Sharded)
	config.ChunkingStrategy = seed.chunkingStrategy
	m := &Mongo{config: config}
	require.NoError(t, m.Setup(ctx))
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	db := m.client.Database(config.Database)
	require.NoError(t, db.CreateCollection(ctx, "users", options.CreateCollection().SetCollation(seed.collation)))
	require.NoError(t, shardCollection(ctx, m.client, config.Database, "users", seed.shardKey, seed.collation != nil))
	rows := make([]any, 0, seedDocs)
	for n := range uint32(seedDocs) {
		rows = append(rows, bson.D{
			{Key: "_id", Value: seed.id(n)},
			{Key: "doc_number", Value: int64(n)},
			{Key: "non_id_shard_key", Value: int64(n % 7)},
		})
	}
	collection := db.Collection("users", options.Collection().SetReadConcern(readconcern.Majority()))
	_, err := collection.InsertMany(ctx, rows)
	require.NoError(t, err)

	// Make sure both shards hold documents. Otherwise the test is no different from a replica set.
	// $collStats lists a shard even when it holds no documents, so check each shard's count too.
	cursor, err := collection.Aggregate(ctx, mongo.Pipeline{{{Key: "$collStats", Value: bson.D{{Key: "count", Value: bson.D{}}}}}})
	require.NoError(t, err)
	var perShard []struct {
		Shard string `bson:"shard"`
		Count int64  `bson:"count"`
	}
	require.NoError(t, cursor.All(ctx, &perShard))
	require.Len(t, perShard, 2, "shards holding the collection: %v", perShard)
	for _, shard := range perShard {
		require.Positive(t, shard.Count, "shard %s holds no documents", shard.Shard)
	}
	return m, collection, types.NewStream("users", config.Database, nil).Wrap(0)
}

// openChunks builds the chunks that the sampling code returns for the given split points.
// For split points a and b it returns: (no min, a), (a, b), (b, no max).
// With no split points it returns one chunk with no min and no max.
func openChunks(splits ...any) []types.Chunk {
	chunks := make([]types.Chunk, 0, len(splits)+1)
	var lower any
	for _, split := range splits {
		chunks = append(chunks, types.Chunk{Min: lower, Max: split})
		lower = split
	}
	return append(chunks, types.Chunk{Min: lower, Max: nil})
}

// requireEveryDocOnce reads every chunk the way a sync does and checks that each document is read
// exactly once: none missing and none read twice.
func requireEveryDocOnce(t *testing.T, m *Mongo, stream types.StreamInterface, chunks []types.Chunk) {
	t.Helper()
	seen := make(map[int64]int, seedDocs)
	for _, chunk := range chunks {
		require.NoError(t, m.ChunkIterator(t.Context(), stream, chunk, func(_ context.Context, doc map[string]any, _ int64) error {
			seen[doc["doc_number"].(int64)]++
			return nil
		}))
	}
	require.Len(t, seen, seedDocs, "every document is read")
	for docNumber, count := range seen {
		require.Equal(t, 1, count, "document %d is read once", docNumber)
	}
}

// storageForChunks returns a fake collection size that makes the planner want the given number of
// chunks. The test collections are tiny, so their real size would always give one chunk.
func storageForChunks(chunks int) float64 {
	return float64(chunks) * float64(constants.EffectiveParquetSize)
}

// requireSampledChunks checks chunks that come from a random sample.
// The split points change on every run, so instead of exact values it checks that:
//   - there are at least 2 chunks and at most the number asked for
//   - the first chunk has no min and the last chunk has no max
//   - each chunk starts exactly where the previous one ends (no gaps, no overlaps)
//   - each split point is the _id of a real document, stored as state stores it
//     (ObjectIDs as hex strings, integers as float64)
func requireSampledChunks(t *testing.T, chunks []types.Chunk, buckets int, id func(n uint32) any) {
	t.Helper()
	require.GreaterOrEqual(t, len(chunks), 2)
	require.LessOrEqual(t, len(chunks), buckets)
	require.Nil(t, chunks[0].Min, "first sampled chunk has no lower bound")
	require.Nil(t, chunks[len(chunks)-1].Max, "last sampled chunk has no upper bound")
	seeded := make(map[any]bool, seedDocs)
	for n := range uint32(seedDocs) {
		switch v := id(n).(type) {
		case primitive.ObjectID:
			seeded[v.Hex()] = true
		case int64:
			seeded[float64(v)] = true
		default:
			seeded[v] = true
		}
	}
	for i := 1; i < len(chunks); i++ {
		require.Equal(t, chunks[i-1].Max, chunks[i].Min, "chunk %d starts where chunk %d ends", i, i-1)
		require.True(t, seeded[chunks[i].Min], "split point %v (%T) is a seeded _id in state form", chunks[i].Min, chunks[i].Min)
	}
}

// TestShardedStrategy checks that shardedStrategy picks the right way to plan chunks:
//   - no sampling at all when one chunk is enough
//   - the index key sample (tier 1) by default
//   - the document sample (tier 2) when the collection has a non-simple collation
//   - the full scan (tier 3) when neither sample finds a usable split point
//
// The chunks each tier returns are checked in detail by that tier's own test.
func TestShardedStrategy(t *testing.T) {
	tests := []struct {
		name    string
		seed    chunkSeed
		buckets int
		// want is the expected chunks; nil when tier 2 runs, because its sample is random
		want []types.Chunk
	}{
		{
			name:    "storage that fits one chunk plans one open chunk without sampling",
			seed:    chunkSeed{shardKey: hashedID, id: objectIDs},
			buckets: 1, want: openChunks(),
		},
		{
			// With only 2000 documents, tier 1 reads every _id instead of a sample, so its result is
			// fixed: it splits the 2000 documents into 4 equal parts, at documents 500, 1000 and 1500.
			// Tier 2 is random, so getting exactly these chunks shows tier 1 ran.
			name:    "simple collation plans with the index key sample",
			seed:    chunkSeed{shardKey: hashedID, id: objectIDs},
			buckets: 4,
			want:    openChunks(sampleObjectID(500).Hex(), sampleObjectID(1000).Hex(), sampleObjectID(1500).Hex()),
		},
		{
			name:    "non-simple default collation skips the index key sample for the document sample",
			seed:    chunkSeed{shardKey: hashedID, collation: &options.Collation{Locale: "en"}, id: int64IDs},
			buckets: 4,
		},
		{
			// The samples never use a 24 character hex string as a split point, because state would
			// read it back as an ObjectID. So both samples find nothing and tier 3 (full scan) runs.
			// Unlike the samples, the full scan's first chunk starts at the smallest _id.
			name:    "no split point from either sample falls back to the full bucket auto scan",
			seed:    chunkSeed{shardKey: hashedID, id: hexStringIDs},
			buckets: 4,
			want: []types.Chunk{
				{Min: sampleObjectID(0).Hex(), Max: sampleObjectID(500).Hex()},
				{Min: sampleObjectID(500).Hex(), Max: sampleObjectID(1000).Hex()},
				{Min: sampleObjectID(1000).Hex(), Max: sampleObjectID(1500).Hex()},
				{Min: sampleObjectID(1500).Hex(), Max: nil},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, collection, stream := seedChunks(t, tt.seed)
			chunks, err := m.shardedStrategy(t.Context(), collection, stream, seedDocs, storageForChunks(tt.buckets))
			require.NoError(t, err)
			if tt.want != nil {
				assert.Equal(t, tt.want, chunks)
			} else {
				requireSampledChunks(t, chunks, tt.buckets, tt.seed.id)
			}
		})
	}
}

// TestIndexKeySampleStrategy checks tier 1, which samples the _id index.
// The test tells the strategy the collection has 100 times more documents than it really has.
// That makes it sample about a tenth of the _id values, like it would on a large collection.
func TestIndexKeySampleStrategy(t *testing.T) {
	tests := []struct {
		name string
		seed chunkSeed
	}{
		{name: "collection sharded on _id", seed: chunkSeed{shardKey: hashedID, id: objectIDs}},
		{name: "collection sharded on a field other than _id", seed: chunkSeed{shardKey: bson.D{{Key: "non_id_shard_key", Value: "hashed"}}, id: objectIDs}},
		{name: "integer and ObjectID _id values", seed: chunkSeed{shardKey: hashedID, id: mixedIDs}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, collection, stream := seedChunks(t, tt.seed)
			chunks, err := indexKeySampleStrategy(t.Context(), collection, seedDocs*100, 4)
			require.NoError(t, err)
			requireSampledChunks(t, chunks, 4, tt.seed.id)
			requireEveryDocOnce(t, m, stream, chunks)
		})
	}
}

func TestDocumentSampleStrategy(t *testing.T) {
	tests := []struct {
		name string
		id   func(n uint32) any
		// noSplits means the sample can not find a usable split point, so we expect one chunk
		noSplits bool
	}{
		{name: "integer and ObjectID _id values", id: mixedIDs},
		{name: "hex string _id values give no split points", id: hexStringIDs, noSplits: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, collection, stream := seedChunks(t, chunkSeed{shardKey: hashedID, id: tt.id})
			chunks, err := documentSampleStrategy(t.Context(), collection, seedDocs, 4)
			require.NoError(t, err)
			if tt.noSplits {
				assert.Equal(t, openChunks(), chunks)
			} else {
				requireSampledChunks(t, chunks, 4, tt.id)
			}
			requireEveryDocOnce(t, m, stream, chunks)
		})
	}
}

// TestSplitChunks checks that splitChunks sends a sharded collection to the right strategy:
// shardedStrategy, or timestampStrategy when chunking_strategy is "timestamp" and every _id is an
// ObjectID. It compares the chunks from splitChunks with the chunks from calling that strategy
// directly. This works because with this small seed shardedStrategy gives the same chunks every time.
func TestSplitChunks(t *testing.T) {
	tests := []struct {
		name string
		seed chunkSeed
		// timestamp means we expect timestampStrategy to be used instead of shardedStrategy
		timestamp bool
	}{
		{name: "ObjectID collection uses the sharded sample", seed: chunkSeed{shardKey: hashedID, id: objectIDs}},
		{name: "timestamp chunking strategy wins over the sharded sample for ObjectID _id values", seed: chunkSeed{shardKey: hashedID, id: objectIDs, chunkingStrategy: " Timestamp "}, timestamp: true},
		{name: "timestamp chunking strategy is ignored for other _id types", seed: chunkSeed{shardKey: hashedID, id: mixedIDs, chunkingStrategy: "timestamp"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			m, collection, stream := seedChunks(t, tt.seed)
			recordCount, _, sharded, err := m.collectionStats(ctx, collection)
			require.NoError(t, err)
			require.True(t, sharded)

			chunks, err := m.splitChunks(ctx, collection, stream, recordCount, storageForChunks(4), sharded)
			require.NoError(t, err)
			var want []types.Chunk
			if tt.timestamp {
				want, err = m.timestampStrategy(ctx, collection, stream)
			} else {
				want, err = m.shardedStrategy(ctx, collection, stream, recordCount, storageForChunks(4))
			}
			require.NoError(t, err)
			assert.Equal(t, want, chunks)
		})
	}
}

// TestSampleBucketChunks checks how sampleBucketChunks turns MongoDB's buckets into chunks.
//
// The test groups all 2000 _id values into 4 buckets, which start at documents 0, 500, 1000 and 1500.
// The first bucket start is never used, because the first chunk has no min. The other starts become
// split points, converted to the form state can store, or skipped when state can not store them.
//
// The chunks are then saved to JSON and loaded back, as state does between syncs. A resumed sync must
// load exactly the same chunks (so each chunk keeps its thread ID) and still read every document once.
func TestSampleBucketChunks(t *testing.T) {
	tests := []struct {
		name string
		id   func(n uint32) any
		want []types.Chunk
	}{
		{
			name: "ObjectID starts become hex split points",
			id:   objectIDs,
			want: openChunks(sampleObjectID(500).Hex(), sampleObjectID(1000).Hex(), sampleObjectID(1500).Hex()),
		},
		{
			name: "integer starts become float64 split points, the form state reads numbers back in",
			id:   int64IDs,
			want: openChunks(float64(500), float64(1000), float64(1500)),
		},
		{
			name: "plain string starts stay strings",
			id:   func(n uint32) any { return fmt.Sprintf("user-%05d", n) },
			want: openChunks("user-00500", "user-01000", "user-01500"),
		},
		{
			name: "hex string starts are skipped, since state would read them back as ObjectIDs",
			id:   hexStringIDs,
			want: openChunks(),
		},
		{
			name: "date starts are skipped, since state has no exact form for them",
			id:   func(n uint32) any { return primitive.NewDateTimeFromTime(time.Unix(1_700_000_000+int64(n), 0)) },
			want: openChunks(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, collection, stream := seedChunks(t, chunkSeed{shardKey: hashedID, id: tt.id})
			pipeline := mongo.Pipeline{{{Key: "$bucketAuto", Value: bson.D{{Key: "groupBy", Value: "$_id"}, {Key: "buckets", Value: 4}}}}}
			chunks, err := sampleBucketChunks(t.Context(), collection, pipeline, options.Aggregate())
			require.NoError(t, err)
			assert.Equal(t, tt.want, chunks)

			saved, err := json.Marshal(types.NewSet(chunks...))
			require.NoError(t, err)
			loaded := types.NewSet[types.Chunk]()
			require.NoError(t, json.Unmarshal(saved, loaded))
			assert.ElementsMatch(t, chunks, loaded.Array(), "chunks read back from state as planned")
			requireEveryDocOnce(t, m, stream, loaded.Array())
		})
	}
}

func TestCollectionStats(t *testing.T) {
	tests := []struct {
		name    string
		sharded bool
	}{
		{name: "unsharded collection through mongos is not sharded"},
		{name: "sharded collection through mongos is sharded", sharded: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			config := testConfig(testhandler.New(t), mongodbtest.Sharded)
			m := &Mongo{config: config}
			require.NoError(t, m.Setup(ctx))
			t.Cleanup(func() { _ = m.Close(context.Background()) })

			collection := m.client.Database(config.Database).Collection("users")
			require.NoError(t, m.client.Database(config.Database).CreateCollection(ctx, "users"))
			if tt.sharded {
				require.NoError(t, shardCollection(ctx, m.client, config.Database, "users", bson.D{{Key: "_id", Value: "hashed"}}, false))
			}
			_, err := collection.InsertMany(ctx, []any{bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "_id", Value: 2}}, bson.D{{Key: "_id", Value: 3}}})
			require.NoError(t, err)

			count, storageSize, sharded, err := m.collectionStats(ctx, collection)
			require.NoError(t, err)
			assert.Equal(t, int64(3), count)
			assert.Positive(t, storageSize)
			assert.Equal(t, tt.sharded, sharded)
		})
	}
}
