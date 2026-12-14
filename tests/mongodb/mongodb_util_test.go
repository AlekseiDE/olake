package mongodb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/performance"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var (
	nestedDoc = bson.M{
		"nested_string":    "nested_value",
		"nested_int":       42,
		"nested_timestamp": time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC),
	}
)

const (
	// memorySeedDocs documents of about 460 bytes of BSON each make about 0.9 GB.
	memorySeedDocs = 2_000_000
	// memoryUpdateDocs is how many seeded documents memory_update changes. The CDC and incremental syncs' memory
	// grows with it, so their ChangesMemoryLimitMiB holds for this count only.
	memoryUpdateDocs = 600_000
	// memoryNestedDocs, memoryLargeDocs and memoryBigDocs documents of their shape make 0.55 to 0.62 GB each. More
	// bigdocs let the Java writer grow its heap to its 75% of the limit, which beside Go's 1.5 GiB needs over 7 GiB.
	memoryNestedDocs = 250_000
	memoryLargeDocs  = 3_500
	memoryBigDocs    = 40
)

var (
	// memorySeedTime is the time the memory seeds' col_ts and created_at count back from, one second per id.
	memorySeedTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	memoryCities   = []string{"Mumbai", "San Francisco", "Berlin", "Sao Paulo", "Tokyo", "Toronto"}
)

// performanceCDCStreams is the CDC stream set the performance suite drives, shared between the
// performance.TestHandler config and the perf operations below.
var performanceCDCStreams = []string{"tweets_cdc"}

// ExecuteQuery runs operation on the source. A source-wide operation (the cases below) runs
// once; any other operation is a table operation and runs on every table in conf.Tables, in key
// order, through ExecuteTableQuery.
func ExecuteQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, operation string) {
	t.Helper()

	// directConnection because the replica set advertises its member as host.docker.internal,
	// which only the driver's container resolves; the harness dials the published port directly.
	config := conf.SourceBaseConfig
	connStr := fmt.Sprintf(
		"mongodb://%s:%s@%s/?authSource=%s&readPreference=%s&directConnection=true",
		config.String("username"),
		config.String("password"),
		strings.Join(config.Hosts("hosts"), ","),
		config.String("authdb"),
		config.String("read_preference"),
	)
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(connStr))
	require.NoError(t, err, "failed to connect to mongodb at %s", strings.Join(config.Hosts("hosts"), ","))
	defer func() {
		if err := client.Disconnect(ctx); err != nil {
			t.Logf("warning: failed to disconnect from MongoDB: %v", err)
		}
	}()
	db := client.Database(config.String("database"))

	switch operation {
	case "drop-all":
		require.NoError(t, db.Drop(ctx), "Failed to drop database")

	case "setup_cdc":
		// truncate the cdc tables
		for _, cdcStream := range performanceCDCStreams {
			_, err := client.Database(config.String("database")).Collection(cdcStream).DeleteMany(ctx, bson.D{})
			require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
		}
		return

	case "bulk_cdc_data_insert":
		backfillStreams := performance.GetBackfillStreamsFromCDC(performanceCDCStreams)
		totalRows := 15000000

		// TODO: insert data in batch
		// insert the data into the cdc tables concurrently
		err := testutils.Concurrent(ctx, performanceCDCStreams, len(performanceCDCStreams), func(ctx context.Context, cdcStream string, executionNumber int) error {
			srcColl := client.Database(config.String("database")).Collection(backfillStreams[executionNumber])
			destColl := client.Database(config.String("database")).Collection(cdcStream)

			cursor, err := srcColl.Find(ctx, bson.D{}, options.Find().SetLimit(int64(totalRows)))
			if err != nil {
				return fmt.Errorf("stream: %s, error: %s", cdcStream, err)
			}
			defer cursor.Close(ctx)

			var docs []interface{}
			for cursor.Next(ctx) {
				var doc bson.M
				if err := cursor.Decode(&doc); err != nil {
					return err
				}
				docs = append(docs, doc)
			}
			if err := cursor.Err(); err != nil {
				return err
			}
			if len(docs) == 0 {
				return nil
			}
			_, err = destColl.InsertMany(ctx, docs)
			if err != nil {
				return fmt.Errorf("stream: %s, error: %s", cdcStream, err)
			}
			return nil
		})
		require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
		return

	default:
		for _, tableKey := range conf.TableKeys(t) {
			ExecuteTableQuery(ctx, t, conf, tableKey, operation)
		}
		return
	}
}

// ExecuteTableQuery runs a table operation on the one table keyed by tableKey, named with
// conf.TableName(tableKey).
func ExecuteTableQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()

	// directConnection because the replica set advertises its member as host.docker.internal,
	// which only the driver's container resolves; the harness dials the published port directly.
	config := conf.SourceBaseConfig
	connStr := fmt.Sprintf(
		"mongodb://%s:%s@%s/?authSource=%s&readPreference=%s&directConnection=true",
		config.String("username"),
		config.String("password"),
		strings.Join(config.Hosts("hosts"), ","),
		config.String("authdb"),
		config.String("read_preference"),
	)
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(connStr))
	require.NoError(t, err, "failed to connect to mongodb at %s", strings.Join(config.Hosts("hosts"), ","))
	defer func() {
		if err := client.Disconnect(ctx); err != nil {
			t.Logf("warning: failed to disconnect from MongoDB: %v", err)
		}
	}()

	integrationTestCollection := conf.TableName(tableKey)
	db := client.Database(config.String("database"))
	collection := db.Collection(integrationTestCollection)

	switch operation {
	case "create":
		// Create collection by inserting a dummy document and then deleting it
		dummyDoc := bson.M{"_dummy": "create_collection"}
		_, err := collection.InsertOne(ctx, dummyDoc)
		require.NoError(t, err, "Failed to create collection")
		_, err = collection.DeleteOne(ctx, bson.M{"_dummy": "create_collection"})
		require.NoError(t, err, "Failed to clean up dummy document")

	case "drop":
		err := collection.Drop(ctx)
		require.NoError(t, err, "Failed to drop collection")

	case "clean":
		_, err := collection.DeleteMany(ctx, bson.M{})
		require.NoError(t, err, "Failed to clean collection")

	case "add":
		insertTestData(ctx, t, collection, "varchar_val")
		return

	case "add_mixed_id_mostly_objectid", "add_mixed_id_mostly_integer":
		mixedCase, _ := mixedIDCaseBySeedOp(operation)
		insertMixedIDData(ctx, t, collection, mixedCase.docs())
		return

	case "insert":
		insertCDCDocuments(ctx, t, collection, "varchar_val")

	case "insert_2pc":
		doc2 := bson.M{
			"id_bigint":             int64(123456789012345),
			"id_int":                int32(100),
			"id_timestamp":          time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC),
			"id_double":             float64(123.456),
			"id_bool":               true,
			"id_cursor":             int32(7),
			"created_timestamp":     primitive.Timestamp{T: uint32(1754905992), I: 1},
			"id_nil":                nil,
			"id_regex":              primitive.Regex{Pattern: "test.*", Options: "i"},
			"id_nested":             nestedDoc,
			"id_minkey":             primitive.MinKey{},
			"id_maxkey":             primitive.MaxKey{},
			"name_varchar":          "varchar_val",
			"id_int32_edge":         int32(-2147483648),
			"id_int64_edge":         int64(-9223372036854775808),
			"id_double_max":         float64(1.7976931348623157e308),
			"id_double_tiny":        float64(5e-324),
			"id_double_negzero":     math.Copysign(0, -1),
			"id_string_empty":       "",
			"id_string_special":     "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
			"id_string_long":        strings.Repeat("x", 100000),
			"id_date_edge":          time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
			"id_date_preepoch":      time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC),
			"id_val_to_null":        int32(5),
			"id_val_to_null_string": "x",
			"id_val_to_null_double": float64(2.5),
			"id_val_to_null_date":   time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC),
			"id_null_stay":          nil,
			"id_empty_doc":          bson.M{},
			"id_nested_deep":        bson.M{"a": bson.M{"b": bson.M{"c": bson.M{"d": "deep"}}}},
			"id_decimal128":         mustDecimal128("123.456"),
			"id_binary":             primitive.Binary{Subtype: 0, Data: []byte("binary_val")},
			"id_array":              bson.A{int32(1), int32(2), int32(3)},
			"id_double_nan":         math.NaN(),
			"id_double_inf":         math.Inf(1),
		}
		_, err2 := collection.InsertOne(ctx, doc2)
		require.NoError(t, err2, "Failed to insert document (insert_2pc)")

	case "update":
		updateCDCDocument(ctx, t, collection, "updated varchar")

	case "delete":
		filter := bson.M{"id": 1}
		_, err := collection.DeleteOne(ctx, filter)
		require.NoError(t, err, "Failed to delete document")

	case "memory_seed":
		seedMemoryDocs(ctx, t, collection, memorySeedDocs, 20_000, normalMemoryDoc)

	case "memory_nested_seed":
		seedMemoryDocs(ctx, t, collection, memoryNestedDocs, 5_000, nestedMemoryDoc)

	case "memory_large_seed":
		seedMemoryDocs(ctx, t, collection, memoryLargeDocs, 100, largeMemoryDoc)

	case "memory_bigdocs_seed":
		seedMemoryDocs(ctx, t, collection, memoryBigDocs, 2, bigMemoryDoc)

	case "memory_update":
		// col_ts = now puts the documents past the incremental cursor, the highest col_ts the backfill read.
		_, err := collection.UpdateMany(ctx, bson.M{"_id": bson.M{"$lte": memoryUpdateDocs}}, bson.M{"$set": bson.M{"col_ts": time.Now().UTC()}})
		require.NoError(t, err, "failed to update the memory test documents")
	}
}

// seedMemoryDocs inserts the documents newDoc builds for ids 1 to count, batchDocs at a time, four batches at once.
func seedMemoryDocs(ctx context.Context, t *testing.T, collection *mongo.Collection, count, batchDocs int, newDoc func(id int) bson.D) {
	t.Helper()
	var firstIDs []int
	for id := 1; id <= count; id += batchDocs {
		firstIDs = append(firstIDs, id)
	}
	err := testutils.Concurrent(ctx, firstIDs, 4, func(ctx context.Context, first int, _ int) error {
		docs := make([]any, 0, batchDocs)
		for id := first; id < min(first+batchDocs, count+1); id++ {
			docs = append(docs, newDoc(id))
		}
		_, err := collection.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false))
		return err
	})
	require.NoError(t, err, "failed to seed %d documents into %s", count, collection.Name())
	// Flushing the seed to disk settles storageSize, which sets the backfill's chunk count, whatever mongod's cache holds.
	err = collection.Database().Client().Database("admin").RunCommand(ctx, bson.D{{Key: "fsync", Value: 1}}).Err()
	require.NoError(t, err, "failed to flush the seeded documents to disk")
}

// memoryText is n random hex characters: text the writers cannot compress away.
func memoryText(n int) string {
	raw := make([]byte, (n+1)/2)
	_, _ = rand.Read(raw) // crypto/rand.Read never returns an error.
	return hex.EncodeToString(raw)[:n]
}

// normalMemoryDoc is an orders-style document of 15 fields and about 250 bytes of values: the postgres memory_seed
// row as a document, its JSON column a nested document.
func normalMemoryDoc(id int) bson.D {
	doc := bson.D{
		{Key: "_id", Value: int64(id)},
		//nolint:gosec // G115: ids stop at memorySeedDocs, well inside int32
		{Key: "col_int", Value: int32(id)},
		{Key: "col_bigint", Value: int64(id) * 7},
		{Key: "col_text", Value: memoryText(32)},
		{Key: "col_ts", Value: memorySeedTime.Add(-time.Duration(id) * time.Second)},
		{Key: "col_numeric", Value: float64(id) / 3},
		{Key: "col_bool", Value: id%2 == 0},
		{Key: "col_uuid", Value: memoryText(32)},
		{Key: "col_status", Value: []string{"pending", "paid", "shipped", "delivered", "canceled", "refunded"}[id%6]},
		{Key: "col_email", Value: fmt.Sprintf("user%d@mail%d.example.com", id, id%97)},
		{Key: "col_name", Value: memoryText(10 + id%13)},
		{Key: "col_address", Value: fmt.Sprintf("%d %s Street", id%9999+1, memoryText(20+id%41))},
		{Key: "col_city", Value: memoryCities[id%len(memoryCities)]},
		{Key: "col_postal_code", Value: fmt.Sprintf("%06d", id%1_000_000)},
	}
	if id%10 >= 3 {
		doc = append(doc, bson.E{Key: "col_json", Value: bson.D{
			{Key: "source", Value: []string{"web", "ios", "android"}[id%3]},
			{Key: "device", Value: []string{"mobile", "desktop", "tablet"}[id%3]},
			{Key: "coupon", Value: fmt.Sprintf("SAVE%d", id%50)},
		}})
	}
	return doc
}

// nestedMemoryDoc is a tweet-like document of about 2.2 KB: short values in nested documents and arrays.
func nestedMemoryDoc(id int) bson.D {
	createdAt := memorySeedTime.Add(-time.Duration(id) * time.Second)
	user := func(userID int64) bson.D {
		return bson.D{
			{Key: "id", Value: userID},
			{Key: "name", Value: memoryText(14)},
			{Key: "screen_name", Value: memoryText(10)},
			{Key: "location", Value: memoryCities[id%len(memoryCities)]},
			{Key: "description", Value: memoryText(160)},
			{Key: "url", Value: "https://example.com/" + memoryText(12)},
			{Key: "followers_count", Value: userID % 50_000},
			{Key: "friends_count", Value: userID % 2_000},
			{Key: "verified", Value: userID%50 == 0},
			{Key: "created_at", Value: createdAt.Add(-1000 * time.Hour)},
			{Key: "profile_image_url", Value: "https://images.example.com/profile/" + memoryText(24) + ".jpg"},
		}
	}
	return bson.D{
		{Key: "_id", Value: int64(id)},
		{Key: "created_at", Value: createdAt},
		{Key: "text", Value: memoryText(140 + id%141)},
		{Key: "lang", Value: []string{"en", "hi", "es", "pt", "ja"}[id%5]},
		{Key: "retweet_count", Value: int64(id % 1_000)},
		{Key: "favorite_count", Value: int64(id % 5_000)},
		{Key: "possibly_sensitive", Value: id%17 == 0},
		{Key: "user", Value: user(int64(id % 100_000))},
		{Key: "entities", Value: bson.D{
			{Key: "hashtags", Value: bson.A{
				bson.D{{Key: "text", Value: memoryText(8)}, {Key: "indices", Value: bson.A{int32(0), int32(8)}}},
				bson.D{{Key: "text", Value: memoryText(12)}, {Key: "indices", Value: bson.A{int32(20), int32(32)}}},
			}},
			{Key: "urls", Value: bson.A{bson.D{
				{Key: "url", Value: "https://t.example.com/" + memoryText(10)},
				{Key: "expanded_url", Value: "https://news.example.com/" + memoryText(60)},
				{Key: "display_url", Value: "news.example.com/" + memoryText(20)},
			}}},
			{Key: "user_mentions", Value: bson.A{bson.D{
				{Key: "id", Value: int64(id % 77_777)},
				{Key: "screen_name", Value: memoryText(10)},
				{Key: "name", Value: memoryText(14)},
			}}},
		}},
		{Key: "place", Value: bson.D{
			{Key: "country_code", Value: "IN"},
			{Key: "full_name", Value: memoryCities[id%len(memoryCities)]},
			{Key: "place_type", Value: "city"},
		}},
		{Key: "quoted_status", Value: bson.D{
			{Key: "id", Value: int64(id) * 3},
			{Key: "created_at", Value: createdAt.Add(-time.Hour)},
			{Key: "text", Value: memoryText(300)},
			{Key: "user", Value: user(int64(id % 33_333))},
		}},
	}
}

// largeMemoryDoc is a document of about 165 KiB that large text values dominate: a body, and eight attachments in a
// nested document.
func largeMemoryDoc(id int) bson.D {
	attachments := make(bson.D, 0, 8)
	for part := range 8 {
		attachments = append(attachments, bson.E{Key: fmt.Sprintf("part_%d", part), Value: memoryText(8 << 10)})
	}
	return bson.D{
		{Key: "_id", Value: int64(id)},
		{Key: "created_at", Value: memorySeedTime.Add(-time.Duration(id) * time.Second)},
		{Key: "title", Value: memoryText(64)},
		{Key: "body", Value: memoryText(100 << 10)},
		{Key: "attachments", Value: attachments},
		{Key: "author", Value: bson.D{{Key: "id", Value: int64(id % 1_000)}, {Key: "name", Value: memoryText(16)}}},
		{Key: "views", Value: int64(id) * 13},
	}
}

// bigMemoryDoc is a document of about 14.9 MiB, near MongoDB's 16 MiB limit: 1,000 text fields of 15,600 bytes,
// 250 at the top level and 750 in 15 nested documents.
func bigMemoryDoc(id int) bson.D {
	fields := func(count int) bson.D {
		doc := make(bson.D, 0, count)
		for field := range count {
			doc = append(doc, bson.E{Key: fmt.Sprintf("field_%03d", field), Value: memoryText(15_600)})
		}
		return doc
	}
	doc := append(bson.D{{Key: "_id", Value: int64(id)}}, fields(250)...)
	for nested := range 15 {
		doc = append(doc, bson.E{Key: fmt.Sprintf("nested_%02d", nested), Value: fields(50)})
	}
	return doc
}

// seedDocument is the document every seeded row starts from; callers set the per-row fields, and
// seedColumnTypes reads the types off it.
func seedDocument() bson.M {
	return bson.M{
		"id_bigint":             int64(123456789012345),
		"id_int":                int32(100),
		"id_timestamp":          time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC),
		"id_double":             float64(123.456),
		"id_bool":               true,
		"created_timestamp":     primitive.Timestamp{T: uint32(1754905992), I: 1},
		"id_nil":                nil,
		"id_regex":              primitive.Regex{Pattern: "test.*", Options: "i"},
		"id_nested":             nestedDoc,
		"id_minkey":             primitive.MinKey{},
		"id_maxkey":             primitive.MaxKey{},
		"name_varchar":          "varchar_val",
		"id_int32_edge":         int32(-2147483648),
		"id_int64_edge":         int64(-9223372036854775808),
		"id_double_max":         float64(1.7976931348623157e308),
		"id_double_tiny":        float64(5e-324),
		"id_double_negzero":     math.Copysign(0, -1),
		"id_string_empty":       "",
		"id_string_special":     "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
		"id_string_long":        strings.Repeat("x", 100000),
		"id_date_edge":          time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_date_preepoch":      time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_val_to_null":        int32(5),
		"id_val_to_null_string": "x",
		"id_val_to_null_double": float64(2.5),
		"id_val_to_null_date":   time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_null_stay":          nil,
		"id_empty_doc":          bson.M{},
		"id_nested_deep":        bson.M{"a": bson.M{"b": bson.M{"c": bson.M{"d": "deep"}}}},
		"id_decimal128":         mustDecimal128("123.456"),
		"id_binary":             primitive.Binary{Subtype: 0, Data: []byte("binary_val")},
		"id_array":              bson.A{int32(1), int32(2), int32(3)},
		"id_double_nan":         math.NaN(),
		"id_double_inf":         math.Inf(1),
		"excludedColumn":        100,
	}
}

// seedColumnTypes tags every seed field with its BSON type name (regex, date, ...), read off the
// seed document itself, so a data_types rule in compatibility_rules.json follows a seed edit with
// nothing to declare.
func seedColumnTypes() map[string][]string {
	types := map[string][]string{}
	for field, value := range seedDocument() {
		bsonType, _, err := bson.MarshalValue(value)
		if err != nil {
			continue
		}
		types[field] = []string{strings.ToLower(bsonType.String())}
	}
	return types
}

// insertCDCDocuments inserts the document the CDC insert case syncs, with varcharName in name_varchar, and a document
// the filter drops.
func insertCDCDocuments(ctx context.Context, t *testing.T, collection *mongo.Collection, varcharName string) {
	t.Helper()
	// Insert the same data as the add operation
	doc := bson.M{
		"id_bigint":             int64(123456789012345),
		"id_int":                int32(100),
		"id_timestamp":          time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC),
		"id_double":             float64(123.456),
		"id_bool":               true,
		"id_cursor":             int32(6),
		"created_timestamp":     primitive.Timestamp{T: uint32(1754905992), I: 1},
		"id_nil":                nil,
		"id_regex":              primitive.Regex{Pattern: "test.*", Options: "i"},
		"id_nested":             nestedDoc,
		"id_minkey":             primitive.MinKey{},
		"id_maxkey":             primitive.MaxKey{},
		"name_varchar":          varcharName,
		"id_int32_edge":         int32(-2147483648),
		"id_int64_edge":         int64(-9223372036854775808),
		"id_double_max":         float64(1.7976931348623157e308),
		"id_double_tiny":        float64(5e-324),
		"id_double_negzero":     math.Copysign(0, -1),
		"id_string_empty":       "",
		"id_string_special":     "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
		"id_string_long":        strings.Repeat("x", 100000),
		"id_date_edge":          time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_date_preepoch":      time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_val_to_null":        int32(5),
		"id_val_to_null_string": "x",
		"id_val_to_null_double": float64(2.5),
		"id_val_to_null_date":   time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC),
		"id_null_stay":          nil,
		"id_empty_doc":          bson.M{},
		"id_nested_deep":        bson.M{"a": bson.M{"b": bson.M{"c": bson.M{"d": "deep"}}}},
		"id_decimal128":         mustDecimal128("123.456"),
		"id_binary":             primitive.Binary{Subtype: 0, Data: []byte("binary_val")},
		"id_array":              bson.A{int32(1), int32(2), int32(3)},
		"id_double_nan":         math.NaN(),
		"id_double_inf":         math.Inf(1),
		"excludedColumn":        101,
	}
	_, err := collection.InsertOne(ctx, doc)
	require.NoError(t, err, "Failed to insert document")
	// insert a filtered doc, it would be filtered out by the filter, won't be synced into the destination
	filteredDoc := bson.M{
		"id":             999,
		"id_cursor":      -1,
		"id_bigint":      int64(111111111111111),
		"id_int":         int32(0),
		"id_timestamp":   time.Date(2022, 6, 15, 10, 0, 0, 0, time.UTC),
		"id_double":      float64(50.123),
		"excludedColumn": 200,
	}
	_, err = collection.InsertOne(ctx, filteredDoc)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// updateCDCDocument updates the document the CDC update case syncs, with updatedName in name_varchar.
func updateCDCDocument(ctx context.Context, t *testing.T, collection *mongo.Collection, updatedName string) {
	t.Helper()
	filter := bson.M{"id": int32(1)}
	update := bson.M{
		"$set": bson.M{
			"id_bigint":             int64(987654321098765),
			"id_int":                int64(200),
			"id_timestamp":          time.Date(2024, 7, 1, 15, 30, 0, 0, time.UTC),
			"id_double":             float64(202.456),
			"id_bool":               false,
			"id_cursor":             nil,
			"created_timestamp":     primitive.Timestamp{T: uint32(1754905699), I: 1},
			"id_nil":                nil,
			"id_regex":              primitive.Regex{Pattern: "updated.*", Options: "i"},
			"id_nested":             nestedDoc,
			"id_minkey":             primitive.MinKey{},
			"id_maxkey":             primitive.MaxKey{},
			"name_varchar":          updatedName,
			"id_int32_edge":         int32(2147483647),
			"id_int64_edge":         int64(9223372036854775807),
			"id_double_max":         float64(-1.7976931348623157e308),
			"id_double_tiny":        float64(-5e-324),
			"id_double_negzero":     float64(0),
			"id_string_empty":       nil,
			"id_string_special":     "",
			"id_string_long":        "short",
			"id_date_edge":          time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC),
			"id_date_preepoch":      time.Date(1969, 12, 31, 23, 59, 59, 999000000, time.UTC),
			"id_val_to_null":        nil,
			"id_val_to_null_string": nil,
			"id_val_to_null_double": nil,
			"id_val_to_null_date":   nil,
			"id_null_stay":          nil,
			"id_empty_doc":          bson.M{"k": nil, "arr": bson.A{int32(1), int32(2)}},
			"id_nested_deep":        bson.M{},
			"id_decimal128":         mustDecimal128("-987.654"),
			"id_binary":             primitive.Binary{Subtype: 0, Data: []byte("binary_upd")},
			"id_array":              bson.A{int32(4), "five"},
			"id_double_nan":         math.Inf(-1),
			"id_double_inf":         math.NaN(),
			"excludedColumn":        102,
			"includedColumn":        int32(202),
		},
	}
	_, err := collection.UpdateOne(ctx, filter, update)
	require.NoError(t, err, "Failed to update document")
}

func insertTestData(ctx context.Context, t *testing.T, collection *mongo.Collection, varcharName string) {
	t.Helper()
	for i := 1; i <= 5; i++ {
		doc := seedDocument()
		doc["id"] = i
		doc["id_cursor"] = i
		doc["name_varchar"] = varcharName

		_, err := collection.InsertOne(ctx, doc)
		require.NoError(t, err, "Failed to insert test data row %d", i)
	}
	// insert a filtered doc, it would be filtered out by the filter, won't be synced into the destination
	filteredDoc := bson.M{
		"id":             999,
		"id_cursor":      -1,
		"id_bigint":      int64(111111111111111),
		"id_int":         int32(0),
		"id_timestamp":   time.Date(2021, 6, 15, 10, 0, 0, 0, time.UTC),
		"id_double":      float64(500234.123),
		"excludedColumn": 200,
	}
	_, err := collection.InsertOne(ctx, filteredDoc)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

var ExpectedMongoData = map[string]interface{}{
	"id_bigint":             int64(123456789012345),
	"id_int":                int32(100),
	"id_timestamp":          arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"id_double":             float64(123.456),
	"id_bool":               true,
	"created_timestamp":     int32(1754905992),
	"id_regex":              `{"Pattern":"test.*","Options":"i"}`,
	"id_nested":             `{"nested_int":42,"nested_string":"nested_value","nested_timestamp":"2023-01-01T12:00:00Z"}`,
	"id_minkey":             `{}`,
	"id_maxkey":             `{}`,
	"name_varchar":          "varchar_val",
	"id_int32_edge":         int32(-2147483648),
	"id_int64_edge":         int64(-9223372036854775808),
	"id_double_max":         float64(1.7976931348623157e308),
	"id_double_tiny":        float64(5e-324),
	"id_double_negzero":     float64(0),
	"id_string_empty":       "",
	"id_string_special":     "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
	"id_string_long":        strings.Repeat("x", 100000),
	"id_date_edge":          arrow.Timestamp(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"id_date_preepoch":      arrow.Timestamp(time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"id_val_to_null":        int32(5),
	"id_val_to_null_string": "x",
	"id_val_to_null_double": float64(2.5),
	"id_val_to_null_date":   arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"id_null_stay":          nil,
	"id_empty_doc":          `{}`,
	"id_nested_deep":        `{"a":{"b":{"c":{"d":"deep"}}}}`,
	"id_decimal128":         "123.456",
	"id_binary":             "62696e6172795f76616c",
	"id_array":              "[1,2,3]",
	"id_double_nan":         nil,
	"id_double_inf":         nil,
}

var ExpectedUpdatedData = map[string]interface{}{
	"id_bigint":             int64(987654321098765),
	"id_int":                int64(200),
	"id_timestamp":          arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"id_double":             float64(202.456),
	"id_bool":               false,
	"created_timestamp":     int32(1754905699),
	"id_regex":              `{"Pattern":"updated.*","Options":"i"}`,
	"id_nested":             `{"nested_int":42,"nested_string":"nested_value","nested_timestamp":"2023-01-01T12:00:00Z"}`,
	"id_minkey":             `{}`,
	"id_maxkey":             `{}`,
	"name_varchar":          "updated varchar",
	"includedcolumn":        int32(202),
	"id_int32_edge":         int32(2147483647),
	"id_int64_edge":         int64(9223372036854775807),
	"id_double_max":         float64(-1.7976931348623157e308),
	"id_double_tiny":        float64(-5e-324),
	"id_double_negzero":     float64(0),
	"id_string_empty":       nil,
	"id_string_special":     "",
	"id_string_long":        "short",
	"id_date_edge":          arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC).UnixMicro()),
	"id_date_preepoch":      arrow.Timestamp(time.Date(1969, 12, 31, 23, 59, 59, 999000000, time.UTC).UnixMicro()),
	"id_val_to_null":        nil,
	"id_val_to_null_string": nil,
	"id_val_to_null_double": nil,
	"id_val_to_null_date":   nil,
	"id_null_stay":          nil,
	"id_empty_doc":          `{"arr":[1,2],"k":null}`,
	"id_nested_deep":        `{}`,
	"id_decimal128":         "-987.654",
	"id_binary":             "62696e6172795f757064",
	"id_array":              `[4,"five"]`,
	"id_double_nan":         nil,
	"id_double_inf":         nil,
}

var MongoToDestinationSchema = map[string]string{
	"id_bigint":             "bigint",
	"id_int":                "int",
	"id_timestamp":          "timestamp",
	"id_double":             "double",
	"id_bool":               "boolean",
	"created_timestamp":     "int",
	"id_nil":                "null",
	"id_regex":              "string",
	"id_nested":             "string",
	"id_minkey":             "string",
	"id_maxkey":             "string",
	"name_varchar":          "string",
	"id_int32_edge":         "int",
	"id_int64_edge":         "bigint",
	"id_double_max":         "double",
	"id_double_tiny":        "double",
	"id_double_negzero":     "double",
	"id_string_empty":       "string",
	"id_string_special":     "string",
	"id_string_long":        "string",
	"id_date_edge":          "timestamp",
	"id_date_preepoch":      "timestamp",
	"id_val_to_null":        "int",
	"id_val_to_null_string": "string",
	"id_val_to_null_double": "double",
	"id_val_to_null_date":   "timestamp",
	"id_null_stay":          "null",
	"id_empty_doc":          "string",
	"id_nested_deep":        "string",
	"id_decimal128":         "string",
	"id_binary":             "string",
	"id_array":              "string",
	"id_double_nan":         "null",
	"id_double_inf":         "null",
}

var UpdatedMongoToDestinationSchema = map[string]string{
	"id_bigint":             "bigint",
	"id_int":                "bigint",
	"id_timestamp":          "timestamp",
	"id_double":             "double",
	"id_bool":               "boolean",
	"created_timestamp":     "int",
	"id_nil":                "null",
	"id_regex":              "string",
	"id_nested":             "string",
	"id_minkey":             "string",
	"id_maxkey":             "string",
	"name_varchar":          "string",
	"includedcolumn":        "int",
	"id_int32_edge":         "int",
	"id_int64_edge":         "bigint",
	"id_double_max":         "double",
	"id_double_tiny":        "double",
	"id_double_negzero":     "double",
	"id_string_empty":       "string",
	"id_string_special":     "string",
	"id_string_long":        "string",
	"id_date_edge":          "timestamp",
	"id_date_preepoch":      "timestamp",
	"id_val_to_null":        "int",
	"id_val_to_null_string": "string",
	"id_val_to_null_double": "double",
	"id_val_to_null_date":   "timestamp",
	"id_null_stay":          "null",
	"id_empty_doc":          "string",
	"id_nested_deep":        "string",
	"id_decimal128":         "string",
	"id_binary":             "string",
	"id_array":              "string",
	"id_double_nan":         "null",
	"id_double_inf":         "null",
}

var ExpectedMongoDBDefaultCDCColumnsSchema = map[string]string{
	"_cdc_resume_token": "string",
	"_cdc_timestamp":    "timestamp",
}

// MongoTypeMapping returns a new map from the source types MongoToDestinationSchema declare to the
// type they land as in the destination. A declared type missing here fails the suite with "No
// mapping defined".
func MongoTypeMapping() map[string]string {
	return map[string]string{
		"bigint":    "bigint",
		"boolean":   "boolean",
		"double":    "double",
		"int":       "int",
		"null":      "string",
		"string":    "string",
		"timestamp": "timestamp",
	}
}

// MongoParquetTypeMapping is MongoTypeMapping for Parquet, which writes an always-null field as untyped bytes that Spark reads as binary.
// NOTE: this behavior was even before the binary column support was added in olake
func MongoParquetTypeMapping() map[string]string {
	mapping := MongoTypeMapping()
	mapping["null"] = "binary"
	return mapping
}

// mustDecimal128 parses a Decimal128 seed value.
func mustDecimal128(value string) primitive.Decimal128 {
	d, err := primitive.ParseDecimal128(value)
	if err != nil {
		panic(err)
	}
	return d
}
