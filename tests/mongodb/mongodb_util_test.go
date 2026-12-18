package mongodb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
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
	// bigdocs would let the Java heap grow towards its 75% of the limit, leaving too little for the Go process.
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
		insertFilteredSeedDocument(ctx, t, collection)
		return

	case "add_unfiltered":
		// "add" without the document the filter drops, for a suite that syncs without a filter
		insertTestData(ctx, t, collection, "varchar_val")
		return

	case mongodbNormalizationOffAddOp:
		// the normalization off suite's seed: "add_unfiltered", then the document without the partition fields
		insertTestData(ctx, t, collection, "varchar_val")
		insertMissingFieldDocument(ctx, t, collection)
		return

	// The partition suite's operations (see integration.PartitionAddOp): the standard documents without the document
	// the filter drops (no filter applies there), then one seeded document per partition field, the move of every
	// seeded document to another partition, and the delete of the first seeded document.
	case integration.PartitionAddOp:
		insertTestData(ctx, t, collection, "varchar_val")
		insertPartitionDocuments(ctx, t, collection, conf.Tables[tableKey].StreamSettings)
		return

	case integration.PartitionUpdateOp, integration.PartitionCDCUpdateOp:
		movePartitionDocuments(ctx, t, collection, conf.Tables[tableKey].StreamSettings)
		return

	case integration.PartitionDeleteOp:
		filter := bson.M{mongodbRowKey: integration.PartitionSeedID}
		_, err := collection.DeleteOne(ctx, filter)
		require.NoError(t, err, "Failed to delete document")

	case "add_mixed_id_mostly_objectid", "add_mixed_id_mostly_integer":
		mixedCase, _ := mixedIDCaseBySeedOp(operation)
		insertMixedIDData(ctx, t, collection, mixedCase.docs())
		return

	// The filter suite's seed (mongodb_filter_test.go): the standard "add", except on the mixed _id table, which gets
	// standard documents whose _id is an int64 or an ObjectID.
	case mongodbFilterAddOp:
		if tableKey == mongodbFilterMixedIDKey {
			documents := mongodbFilterMixedIDDocuments[operation]
			insertMixedIDFilterDocuments(ctx, t, collection, documents)
			return
		}
		insertTestData(ctx, t, collection, "varchar_val")
		insertFilteredSeedDocument(ctx, t, collection)
		return

	// The filter suite's CDC insert: the standard "insert", except on the mixed _id table, as above.
	case mongodbFilterInsertOp:
		if tableKey == mongodbFilterMixedIDKey {
			documents := mongodbFilterMixedIDDocuments[operation]
			insertMixedIDFilterDocuments(ctx, t, collection, documents)
			return
		}
		insertCDCDocument(ctx, t, collection, "varchar_val")
		insertFilteredCDCDocument(ctx, t, collection)

	case "insert":
		insertCDCDocument(ctx, t, collection, "varchar_val")
		insertFilteredCDCDocument(ctx, t, collection)

	case "insert_unfiltered":
		// "insert" without the document the filter drops, for a suite that syncs without a filter
		insertCDCDocument(ctx, t, collection, "varchar_val")

	case "insert_2pc":
		// the documents are built from one base: this document has no excludedColumn field
		document := mongodbDocument(7, nil)
		delete(document, "excludedColumn")
		_, err2 := collection.InsertOne(ctx, document)
		require.NoError(t, err2, "Failed to insert document (insert_2pc)")

	case "post_recovery":
		// the 2PC suite's sync after recovery reads what is already in the source
		return

	case "update", "cdc_update":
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

// normalMemoryDoc is an orders-style document of up to 15 fields and about 230 bytes of values, one of them a nested document.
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

// insertMissingFieldDocument inserts document mongodbNormalizationOffMissingID into collection: a standard document
// without id_val_to_null and excludedColumn, two fields the partitioned table partitions on (mongodbNormalizationOffAddOp,
// run by ExecuteTableQuery).
func insertMissingFieldDocument(ctx context.Context, t *testing.T, collection *mongo.Collection) {
	t.Helper()
	document := mongodbDocument(mongodbNormalizationOffMissingID, bson.M{"id_cursor": 0})
	delete(document, "id_val_to_null")
	delete(document, "excludedColumn")
	_, err := collection.InsertOne(ctx, document)
	require.NoErrorf(t, err, "failed to insert document %d into %s", mongodbNormalizationOffMissingID, collection.Name())
}

// insertPartitionDocuments writes the seeded documents of a table: for each, document 1 with its own id and its
// field set to its seeded value.
func insertPartitionDocuments(ctx context.Context, t *testing.T, collection *mongo.Collection, settings testutils.StreamSettings) {
	t.Helper()
	rows := mongodbPartitionOverrides(t, settings)
	for i, overrides := range rows {
		document, _ := mongodbOverriddenDocument(1, overrides)
		document[mongodbRowKey] = integration.PartitionSeedID + i
		_, err := collection.InsertOne(ctx, document)
		require.NoErrorf(t, err, "failed to insert seeded document %d into %s", integration.PartitionSeedID+i, collection.Name())
	}
	t.Logf("Seeded %d partition documents into %s", len(rows), collection.Name())
}

// movePartitionDocuments moves every seeded document of a table to the next seeded document's partitions
// (mongodbPartitionMoveTarget): every partition field takes the target document's value, which is document 1's when
// the target does not override it. The moved document gets a cursor above every earlier one, so the incremental sync
// reads it.
func movePartitionDocuments(ctx context.Context, t *testing.T, collection *mongo.Collection, settings testutils.StreamSettings) {
	t.Helper()
	rows := mongodbPartitionOverrides(t, settings)
	fields := integration.PartitionSeedColumns(settings)
	for i := range rows {
		targetOverrides := mongodbPartitionMoveTarget(rows, i)
		target, _ := mongodbOverriddenDocument(1, targetOverrides)
		set := bson.M{"id_cursor": integration.PartitionMovedCursor + i}
		for _, field := range fields {
			set[field] = target[field]
		}
		filter := bson.M{mongodbRowKey: integration.PartitionSeedID + i}
		update := bson.M{"$set": set}
		_, err := collection.UpdateOne(ctx, filter, update)
		require.NoErrorf(t, err, "failed to move document %d of %s", integration.PartitionSeedID+i, collection.Name())
	}
	t.Logf("Moved %d partition documents of %s to the next document's partitions", len(rows), collection.Name())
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

// insertCDCDocument inserts the document the CDC insert case syncs, with varcharName in name_varchar.
func insertCDCDocument(ctx context.Context, t *testing.T, collection *mongo.Collection, varcharName string) {
	t.Helper()
	overrides := bson.M{"name_varchar": varcharName, "excludedColumn": 101}
	document := mongodbDocument(6, overrides)
	_, err := collection.InsertOne(ctx, document)
	require.NoError(t, err, "Failed to insert document")
}

// insertFilteredCDCDocument inserts the document of the CDC insert case that the filter drops, so it is not synced
// into the destination: the standard document with a timestamp before the filter's bound.
func insertFilteredCDCDocument(ctx context.Context, t *testing.T, collection *mongo.Collection) {
	t.Helper()
	document, _ := mongodbOverriddenDocument(999, mongodbFilteredInsertOverrides)
	_, err := collection.InsertOne(ctx, document)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// updateCDCDocument updates the document the CDC update case syncs: document 1 gets every field of
// mongodbUpdateOverrides, with updatedName in name_varchar.
func updateCDCDocument(ctx context.Context, t *testing.T, collection *mongo.Collection, updatedName string) {
	t.Helper()
	filter := bson.M{"id": int32(1)}
	set := bson.M{}
	for field, override := range mongodbUpdateOverrides {
		set[field] = override.source
	}
	set["name_varchar"] = updatedName
	update := bson.M{"$set": set}
	_, err := collection.UpdateOne(ctx, filter, update)
	require.NoError(t, err, "Failed to update document")
}

func insertTestData(ctx context.Context, t *testing.T, collection *mongo.Collection, varcharName string) {
	t.Helper()
	for i := 1; i <= 5; i++ {
		overrides := bson.M{"name_varchar": varcharName}
		document := mongodbDocument(i, overrides)
		_, err := collection.InsertOne(ctx, document)
		require.NoError(t, err, "Failed to insert test data row %d", i)
	}
}

// insertFilteredSeedDocument inserts the seeded document the filter drops, so it is not synced into the destination:
// the standard document with the overrides of mongodbFilteredSeedOverrides.
func insertFilteredSeedDocument(ctx context.Context, t *testing.T, collection *mongo.Collection) {
	t.Helper()
	document, _ := mongodbOverriddenDocument(999, mongodbFilteredSeedOverrides)
	_, err := collection.InsertOne(ctx, document)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// mongodbDocument is the standard document id: seedDocument with id and id_cursor set to id, and overrides on top.
// A document that differs from the standard one names only the fields it changes. id is the row key the expected
// rows name the document by (mongodbRowKey).
func mongodbDocument(id int, overrides bson.M) bson.M {
	document := seedDocument()
	document["id"] = id
	document["id_cursor"] = id
	maps.Copy(document, overrides)
	return document
}

// mongodbOverride is one field of a document that differs from the standard document, on both sides: the value the
// source document holds and the value the destination returns for it. A nil expected value leaves the field
// unchecked; mongodbNull expects NULL in the destination.
type mongodbOverride struct {
	source   any
	expected any
}

// mongodbNullValue is the type of mongodbNull.
type mongodbNullValue struct{}

// mongodbNull is the expected value of an override whose field the destination holds as NULL. A nil expected value
// cannot say that, because it leaves the field unchecked.
var mongodbNull = mongodbNullValue{}

// mongodbOverriddenDocument is the standard document id with overrides on top, on both sides: the source document
// (mongodbDocument) and the expected row (ExpectedMongoData). The standard document is the one base; a document that
// differs from it names only the fields it changes. The expected row names a field by its destination column
// (testutils.Reformat: includedColumn lands as includedcolumn). overrides is only read.
func mongodbOverriddenDocument(id int, overrides map[string]mongodbOverride) (document bson.M, expected map[string]any) {
	document = mongodbDocument(id, nil)
	expected = maps.Clone(ExpectedMongoData)
	for field, override := range overrides {
		document[field] = override.source
		column := testutils.Reformat(field)
		switch override.expected.(type) {
		case nil:
			delete(expected, column)
		case mongodbNullValue:
			expected[column] = nil
		default:
			expected[column] = override.expected
		}
	}
	return document, expected
}

// mongodbFilteredInsertOverrides are the fields the filtered document of the insert step (document 999 of "insert")
// overrides on the standard document, with the value the destination returns for each: a cursor below every other,
// the fields a filter of the MongoDB suites reads, and the excluded column. Its timestamp is before the default
// filter's bound and its double under it, so the timestamp condition alone drops the document.
var mongodbFilteredInsertOverrides = map[string]mongodbOverride{
	"id_cursor":      {source: -1},
	"id_bigint":      {source: int64(111111111111111), expected: int64(111111111111111)},
	"id_int":         {source: int32(0), expected: int32(0)},
	"id_timestamp":   {source: time.Date(2022, 6, 15, 10, 0, 0, 0, time.UTC), expected: arrow.Timestamp(time.Date(2022, 6, 15, 10, 0, 0, 0, time.UTC).UnixMicro())},
	"id_double":      {source: float64(50.123), expected: float64(50.123)},
	"excludedColumn": {source: 200},
}

// mongodbFilteredSeedOverrides are the fields the filtered document of the add step (document 999 of "add") overrides
// on the standard document, with the value the destination returns for each: a cursor below every other, a timestamp
// before the default filter's bound, a double above it, and the excluded column. Only the filter suite syncs this
// document, in the tables whose filter keeps it (mongodb_filter_test.go).
var mongodbFilteredSeedOverrides = map[string]mongodbOverride{
	"id_cursor":      {source: -1},
	"id_bigint":      {source: int64(111111111111111), expected: int64(111111111111111)},
	"id_int":         {source: int32(0), expected: int32(0)},
	"id_timestamp":   {source: time.Date(2021, 6, 15, 10, 0, 0, 0, time.UTC), expected: arrow.Timestamp(time.Date(2021, 6, 15, 10, 0, 0, 0, time.UTC).UnixMicro())},
	"id_double":      {source: float64(500234.123), expected: float64(500234.123)},
	"excludedColumn": {source: 200},
}

// mongodbUpdateOverrides are the fields the update step ("update" and "cdc_update") sets on document 1, with the value
// the destination returns for each: every field of the standard document changes, the excluded column too, and
// includedColumn is new. updateCDCDocument sets name_varchar to its own argument.
var mongodbUpdateOverrides = map[string]mongodbOverride{
	"id_bigint":             {source: int64(987654321098765), expected: int64(987654321098765)},
	"id_int":                {source: int64(200), expected: int64(200)},
	"id_timestamp":          {source: time.Date(2024, 7, 1, 15, 30, 0, 0, time.UTC), expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 0, time.UTC).UnixMicro())},
	"id_double":             {source: float64(202.456), expected: float64(202.456)},
	"id_bool":               {source: false, expected: false},
	"id_cursor":             {source: nil},
	"created_timestamp":     {source: primitive.Timestamp{T: uint32(1754905699), I: 1}, expected: int32(1754905699)},
	"id_nil":                {source: nil},
	"id_regex":              {source: primitive.Regex{Pattern: "updated.*", Options: "i"}, expected: `{"Pattern":"updated.*","Options":"i"}`},
	"id_nested":             {source: nestedDoc, expected: `{"nested_int":42,"nested_string":"nested_value","nested_timestamp":"2023-01-01T12:00:00Z"}`},
	"id_minkey":             {source: primitive.MinKey{}, expected: `{}`},
	"id_maxkey":             {source: primitive.MaxKey{}, expected: `{}`},
	"name_varchar":          {source: "updated varchar", expected: "updated varchar"},
	"id_int32_edge":         {source: int32(2147483647), expected: int32(2147483647)},
	"id_int64_edge":         {source: int64(9223372036854775807), expected: int64(9223372036854775807)},
	"id_double_max":         {source: float64(-1.7976931348623157e308), expected: float64(-1.7976931348623157e308)},
	"id_double_tiny":        {source: float64(-5e-324), expected: float64(-5e-324)},
	"id_double_negzero":     {source: float64(0), expected: float64(0)},
	"id_string_empty":       {source: nil, expected: mongodbNull},
	"id_string_special":     {source: "", expected: ""},
	"id_string_long":        {source: "short", expected: "short"},
	"id_date_edge":          {source: time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC), expected: arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC).UnixMicro())},
	"id_date_preepoch":      {source: time.Date(1969, 12, 31, 23, 59, 59, 999000000, time.UTC), expected: arrow.Timestamp(time.Date(1969, 12, 31, 23, 59, 59, 999000000, time.UTC).UnixMicro())},
	"id_val_to_null":        {source: nil, expected: mongodbNull},
	"id_val_to_null_string": {source: nil, expected: mongodbNull},
	"id_val_to_null_double": {source: nil, expected: mongodbNull},
	"id_val_to_null_date":   {source: nil, expected: mongodbNull},
	"id_null_stay":          {source: nil, expected: mongodbNull},
	"id_empty_doc":          {source: bson.M{"k": nil, "arr": bson.A{int32(1), int32(2)}}, expected: `{"arr":[1,2],"k":null}`},
	"id_nested_deep":        {source: bson.M{}, expected: `{}`},
	"id_decimal128":         {source: mustDecimal128("-987.654"), expected: "-987.654"},
	"id_binary":             {source: primitive.Binary{Subtype: 0, Data: []byte("binary_upd")}, expected: "62696e6172795f757064"},
	"id_array":              {source: bson.A{int32(4), "five"}, expected: `[4,"five"]`},
	// the source values cross over (-Inf into id_double_nan, NaN into id_double_inf); both land as NULL
	"id_double_nan":  {source: math.Inf(-1), expected: mongodbNull},
	"id_double_inf":  {source: math.NaN(), expected: mongodbNull},
	"excludedColumn": {source: 102},
	"includedColumn": {source: int32(202), expected: int32(202)},
}

// mongodbRowKey is the field the expected rows are keyed by: the id every seeded and inserted document is
// written with. It is not _id, which MongoDB generates at insert.
const mongodbRowKey = "id"

// setMongoExpectedRows sets the rows each step of the sync suites writes: the backfill writes the seed documents
// 1..5, "insert" adds document 6, and "update" rewrites document 1.
func setMongoExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mongodbRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":        testutils.RowsOf(ExpectedMongoData, testutils.Keys(1, 5)),
		"insert":     testutils.RowsOf(ExpectedMongoData, []any{6}),
		"update":     testutils.RowsOf(ExpectedUpdatedData, []any{1}),
		"cdc_update": testutils.RowsOf(ExpectedUpdatedData, []any{1}),
	}
}

// setMongo2PCExpectedRows sets the rows each step of the 2PC suite writes (tests/testutils/integration/2pc.go): the
// backfill writes the seed documents 1..5, "insert" adds document 6, and "insert_2pc" adds document 7, which the sync after
// recovery writes. The recovery sync itself writes no new document. The 2PC suite runs no update.
func setMongo2PCExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mongodbRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":           testutils.RowsOf(ExpectedMongoData, testutils.Keys(1, 5)),
		"insert":        testutils.RowsOf(ExpectedMongoData, []any{6}),
		"post_recovery": testutils.RowsOf(ExpectedMongoData, []any{7}),
	}
}

// ExpectedMongoData is the base row: what every seed document and inserted document holds.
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

// ExpectedUpdatedData is document 1 after the update step: the standard expected row with mongodbUpdateOverrides on
// top.
var ExpectedUpdatedData = func() map[string]any {
	_, expected := mongodbOverriddenDocument(1, mongodbUpdateOverrides)
	return expected
}()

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
