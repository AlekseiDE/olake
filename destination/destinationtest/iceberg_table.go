package destinationtest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/linkedin/goavro/v2"
	"google.golang.org/grpc"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// IcebergTable is a test's own users table, for a test of one writer. The writer reaches the shared writer JVM through
// it, and the test reads the table back from the files the JVM stores in MinIO.
type IcebergTable struct {
	// Namespace is the test's own, so a thread named after it is the test's own too.
	Namespace string
	// Name is users, unless a test reads a table that the writer named.
	Name string
	// Schema is the Iceberg type of each column, the olake ones included.
	Schema map[string]string
	conn   *grpc.ClientConn
}

// NewIcebergTable names a table that has columns besides its olake ones. The first session opened on it creates it.
func NewIcebergTable(t testing.TB, columns map[string]string) *IcebergTable {
	t.Helper()
	return &IcebergTable{
		Namespace: testhandler.New(t).Destination(IcebergJVM).Database,
		Name:      "users",
		Schema:    IcebergSchema(columns),
		conn:      IcebergJVMConn(t),
	}
}

// IcebergSchema is the schema of a table that has columns besides its olake ones.
func IcebergSchema(columns map[string]string) map[string]string {
	schema := map[string]string{constants.OlakeID: "string", constants.OpType: "string"}
	maps.Copy(schema, columns)
	return schema
}

// IcebergRow is a users row as the table stores it: its olake columns and data.
func IcebergRow(id, op string, data map[string]any) map[string]any {
	row := map[string]any{constants.OlakeID: id, constants.OpType: op}
	maps.Copy(row, data)
	return row
}

// IcebergChange is the record of a users row, shaped as FlattenAndCleanData hands it to a writer.
func IcebergChange(id, op string, data map[string]any) types.RawRecord {
	return types.RawRecord{
		Data: IcebergRow(id, op, data),
		OlakeColumns: map[string]any{
			constants.OlakeID:        id,
			constants.OpType:         op,
			constants.OlakeTimestamp: time.Date(2024, 3, 5, 7, 8, 9, 0, time.UTC),
		},
	}
}

// SendClientRequest makes the table the server its writers send to.
func (i *IcebergTable) SendClientRequest(ctx context.Context, payload any) (any, error) {
	if arrow, ok := payload.(*proto.ArrowPayload); ok {
		return proto.NewArrowIngestServiceClient(i.conn).IcebergAPI(ctx, arrow)
	}
	return proto.NewRecordIngestServiceClient(i.conn).SendRecords(ctx, payload.(*proto.IcebergPayload))
}

// OpenSession opens a thread's session on the table, as a sync does before it makes the thread's writer, and returns the
// JVM's answer. session holds the thread, its delete mode and its partitions. CloseSession runs when the test ends.
func (i *IcebergTable) OpenSession(t testing.TB, session *proto.IcebergPayload_Metadata) *proto.RecordIngestResponse {
	t.Helper()
	identifierField := constants.OlakeID
	session.Namespace, session.DestTableName, session.Schema = i.Namespace, i.Name, schemaFields(i.Schema)
	session.IdentifierField, session.DeclareIdentifierFields = &identifierField, true
	response := i.request(t, proto.IcebergPayload_GET_OR_CREATE_TABLE, session)
	t.Cleanup(func() { i.CloseSession(t, session.GetThreadId()) })
	return response
}

// EvolveSchema changes the table's schema, as a sync does before it evolves the thread's writer.
func (i *IcebergTable) EvolveSchema(t testing.TB, thread string, schema map[string]string) {
	t.Helper()
	i.request(t, proto.IcebergPayload_EVOLVE_SCHEMA, &proto.IcebergPayload_Metadata{ThreadId: thread, Schema: schemaFields(schema)})
}

// CloseSession ends a thread's session; the JVM then refuses what the thread's writer still sends.
func (i *IcebergTable) CloseSession(t testing.TB, thread string) {
	t.Helper()
	i.request(t, proto.IcebergPayload_CLOSE_SESSION, &proto.IcebergPayload_Metadata{ThreadId: thread})
}

func (i *IcebergTable) request(t testing.TB, payloadType proto.IcebergPayload_PayloadType, metadata *proto.IcebergPayload_Metadata) *proto.RecordIngestResponse {
	t.Helper()
	response, err := i.SendClientRequest(context.WithoutCancel(t.Context()), &proto.IcebergPayload{Type: payloadType, Metadata: metadata})
	if err != nil {
		t.Fatalf("destinationtest: %s of thread %s: %s", payloadType, metadata.GetThreadId(), err)
	}
	return response.(*proto.RecordIngestResponse)
}

// schemaFields lists the columns of a schema as the JVM takes them.
func schemaFields(schema map[string]string) []*proto.IcebergPayload_SchemaField {
	fields := make([]*proto.IcebergPayload_SchemaField, 0, len(schema))
	for column, iceType := range schema {
		fields = append(fields, &proto.IcebergPayload_SchemaField{Key: column, IceType: iceType})
	}
	return fields
}

// IcebergFiles is what the files in a table's current snapshot hold.
type IcebergFiles struct {
	// Data are the Parquet data files by path, and Partitions the partition values of each.
	Data       map[string][]byte
	Partitions map[string]map[string]any
	// Rows are the rows of the data files by location, each by column name.
	Rows map[types.RowLocation]map[string]any
	// DeletedIDs are the ids the equality delete files delete.
	DeletedIDs []string
	// DeletedRows are the rows the positional delete files or deletion vectors delete, in each file's order.
	DeletedRows []types.RowLocation
	// Live are the rows left once the deletes apply, and Locations where each id's live row is.
	Live      []map[string]any
	Locations map[string]types.RowLocation
}

// StoredData lists the paths of the table's data files in MinIO, the ones no commit has added yet included.
func (i *IcebergTable) StoredData(t testing.TB) []string {
	t.Helper()
	client, err := minioClient(t.Context(), minioService)
	if err != nil {
		t.Fatalf("destinationtest: %s", err)
	}
	keys, err := listObjects(t.Context(), client, "iceberg_jdbc/"+i.Namespace+"/"+i.Name+"/data")
	if err != nil {
		t.Fatalf("destinationtest: %s", err)
	}
	for index, key := range keys {
		keys[index] = "s3a://" + bucket + "/" + key
	}
	return keys
}

// Files reads the table as any Iceberg reader does: from the catalog to the snapshot, its manifests and their files.
func (i *IcebergTable) Files(t testing.TB) IcebergFiles {
	t.Helper()
	files, err := i.readFiles(t.Context())
	if err != nil {
		t.Fatalf("destinationtest: reading table %s.%s: %s", i.Namespace, i.Name, err)
	}
	return files
}

func (i *IcebergTable) readFiles(ctx context.Context) (IcebergFiles, error) {
	files := IcebergFiles{Data: map[string][]byte{}, Partitions: map[string]map[string]any{}, Rows: map[types.RowLocation]map[string]any{}, Locations: map[string]types.RowLocation{}}
	client, err := minioClient(ctx, minioService)
	if err != nil {
		return files, err
	}
	entries, columns, err := i.snapshotFiles(ctx, client)
	if err != nil {
		return files, err
	}
	// A delete applies to the files committed before it, by sequence number.
	sequences, deletedIDs := map[string]int64{}, map[string]int64{}
	for _, entry := range entries {
		data, err := readObject(ctx, client, entry.path)
		if err != nil {
			return files, err
		}
		if entry.vectorOf != "" {
			for position := range slices.Chunk(data[entry.vectorEnd-2*entry.rows:entry.vectorEnd], 2) {
				files.DeletedRows = append(files.DeletedRows, types.RowLocation{FilePath: entry.vectorOf, Position: int64(binary.LittleEndian.Uint16(position))})
			}
			continue
		}
		rows, err := parquetRows(ctx, data, columns)
		if err != nil {
			return files, fmt.Errorf("%s: %w", entry.path, err)
		}
		if int64(len(rows)) != entry.rows {
			return files, fmt.Errorf("%s holds %d rows, its manifest says %d", entry.path, len(rows), entry.rows)
		}
		if entry.content == dataFile {
			files.Data[entry.path], files.Partitions[entry.path], sequences[entry.path] = data, entry.partition, entry.sequence
		}
		for position, row := range rows {
			switch entry.content {
			case dataFile:
				files.Rows[types.RowLocation{FilePath: entry.path, Position: int64(position)}] = row
			case positionalDeletes:
				files.DeletedRows = append(files.DeletedRows, types.RowLocation{FilePath: row["file_path"].(string), Position: int64(row["pos"].(float64))})
			case equalityDeletes:
				id := row[constants.OlakeID].(string)
				files.DeletedIDs = append(files.DeletedIDs, id)
				deletedIDs[id] = max(deletedIDs[id], entry.sequence)
			}
		}
	}
	for location, row := range files.Rows {
		id := row[constants.OlakeID].(string)
		if !slices.Contains(files.DeletedRows, location) && deletedIDs[id] <= sequences[location.FilePath] {
			files.Live = append(files.Live, row)
			files.Locations[id] = location
		}
	}
	return files, nil
}

// The contents a manifest gives its files.
const (
	dataFile int32 = iota
	positionalDeletes
	equalityDeletes
)

// manifestFile is one file of a snapshot, as its manifest describes it.
type manifestFile struct {
	path      string
	content   int32
	rows      int64
	sequence  int64
	partition map[string]any
	// vectorOf is the data file a deletion vector deletes rows of, and vectorEnd where its positions end in path. The
	// positions of a small vector, two bytes each, come last, before a four byte checksum.
	vectorOf  string
	vectorEnd int64
}

// snapshotFiles lists the files of the table's current snapshot, none when nothing was committed, and the columns they
// can hold by field id.
func (i *IcebergTable) snapshotFiles(ctx context.Context, client *s3.Client) ([]manifestFile, map[string]string, error) {
	location, err := psql(ctx, jdbcCatalogService, "SELECT metadata_location FROM iceberg_tables WHERE table_name = '"+i.Name+"' AND table_namespace = '"+i.Namespace+"'")
	if err != nil {
		return nil, nil, err
	}
	encoded, err := readObject(ctx, client, strings.TrimSpace(location))
	if err != nil {
		return nil, nil, err
	}
	var metadata struct {
		Schemas []struct {
			Fields []struct {
				ID   int    `json:"id"`
				Name string `json:"name"`
			} `json:"fields"`
		} `json:"schemas"`
		CurrentSnapshotID int64 `json:"current-snapshot-id"`
		Snapshots         []struct {
			ID           int64  `json:"snapshot-id"`
			ManifestList string `json:"manifest-list"`
		} `json:"snapshots"`
	}
	if err := json.Unmarshal(encoded, &metadata); err != nil {
		return nil, nil, err
	}
	// Iceberg keeps these ids for the columns of positional delete files.
	columns := map[string]string{"2147483546": "file_path", "2147483545": "pos"}
	for _, schema := range metadata.Schemas {
		for _, field := range schema.Fields {
			columns[strconv.Itoa(field.ID)] = field.Name
		}
	}
	var files []manifestFile
	for _, snapshot := range metadata.Snapshots {
		if snapshot.ID != metadata.CurrentSnapshotID {
			continue
		}
		manifests, err := avroRows(ctx, client, snapshot.ManifestList)
		if err != nil {
			return nil, nil, err
		}
		for _, manifest := range manifests {
			entries, err := avroRows(ctx, client, manifest["manifest_path"].(string))
			if err != nil {
				return nil, nil, err
			}
			for _, entry := range entries {
				if entry["status"] == int32(2) { // the snapshot dropped the file
					continue
				}
				described := entry["data_file"].(map[string]any)
				file := manifestFile{path: described["file_path"].(string), content: described["content"].(int32), rows: described["record_count"].(int64), partition: map[string]any{}}
				for column, value := range described["partition"].(map[string]any) {
					file.partition[column] = unionValue(value)
				}
				// An entry its own manifest adds takes the manifest's sequence number.
				file.sequence = cmp.Or(unionValue(entry["sequence_number"]), manifest["sequence_number"]).(int64)
				if offset := unionValue(described["content_offset"]); offset != nil {
					file.vectorOf = unionValue(described["referenced_data_file"]).(string)
					file.vectorEnd = offset.(int64) + unionValue(described["content_size_in_bytes"]).(int64) - 4
				}
				files = append(files, file)
			}
		}
	}
	return files, columns, nil
}

// readObject reads the object at an s3a path.
func readObject(ctx context.Context, client *s3.Client, path string) ([]byte, error) {
	key := strings.TrimPrefix(path, "s3a://"+bucket+"/")
	object, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	defer object.Body.Close()
	return io.ReadAll(object.Body)
}

// avroRows reads the records of an Avro file, each by field name.
func avroRows(ctx context.Context, client *s3.Client, path string) ([]map[string]any, error) {
	data, err := readObject(ctx, client, path)
	if err != nil {
		return nil, err
	}
	reader, err := goavro.NewOCFReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	var rows []map[string]any
	for reader.Scan() {
		row, err := reader.Read()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		rows = append(rows, row.(map[string]any))
	}
	return rows, reader.Err()
}

// unionValue is the value of an Avro union, which is read as a map from its branch's name; nil when it is null.
func unionValue(union any) any {
	branch, _ := union.(map[string]any)
	for _, value := range branch {
		return value
	}
	return nil
}

// parquetRows reads the rows of a Parquet file, each by column name. Arrow's JSON keeps decimals and times as text,
// bytes as base64 and every other number as a float64. An Iceberg reader finds a column by its field id, so each of the
// file's columns must have the id that columns gives its name.
func parquetRows(ctx context.Context, data []byte, columns map[string]string) ([]map[string]any, error) {
	table, err := pqarrow.ReadTable(ctx, bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return nil, err
	}
	defer table.Release()
	for _, field := range table.Schema().Fields() {
		if id, _ := field.Metadata.GetValue("PARQUET:field_id"); columns[id] != field.Name {
			return nil, fmt.Errorf("column %s has field id %q, which is column %q of the table", field.Name, id, columns[id])
		}
	}
	reader := array.NewTableReader(table, -1)
	defer reader.Release()
	var rows []map[string]any
	for reader.Next() {
		encoded, err := reader.Record().MarshalJSON()
		if err != nil {
			return nil, err
		}
		var read []map[string]any
		if err := json.Unmarshal(encoded, &read); err != nil {
			return nil, err
		}
		rows = append(rows, read...)
	}
	return rows, nil
}

// ErrIndexUnavailable is the error of MemoryIndex's failing method.
var ErrIndexUnavailable = errors.New("stream index unavailable")

// MemoryIndex is a stream index held in memory, which a test reads back after a writer synced it.
type MemoryIndex struct {
	Rows       map[string]types.RowLocation
	SnapshotID int64
	Truncated  bool
	// Failing names the method that fails: Lookup, LastCommittedSnapshot, Truncate or Commit.
	Failing string
}

func (m *MemoryIndex) Lookup(id string) (types.RowLocation, bool, error) {
	if m.Failing == "Lookup" {
		return types.RowLocation{}, false, ErrIndexUnavailable
	}
	location, found := m.Rows[id]
	return location, found, nil
}

func (m *MemoryIndex) LastCommittedSnapshot() (int64, error) {
	if m.Failing == "LastCommittedSnapshot" {
		return 0, ErrIndexUnavailable
	}
	return m.SnapshotID, nil
}

func (m *MemoryIndex) Commit(batch *types.StreamIndexThread, snapshotID *int64) error {
	if m.Failing == "Commit" {
		return ErrIndexUnavailable
	}
	if snapshotID != nil {
		m.SnapshotID = *snapshotID
	}
	if m.Rows == nil {
		m.Rows = map[string]types.RowLocation{}
	}
	if err := batch.Range(func(id string, location types.RowLocation) error {
		m.Rows[id] = location
		return nil
	}); err != nil {
		return err
	}
	return batch.RangeDeletes(func(id string) error {
		delete(m.Rows, id)
		return nil
	})
}

func (m *MemoryIndex) Truncate() error {
	if m.Failing == "Truncate" {
		return ErrIndexUnavailable
	}
	m.Rows, m.Truncated = map[string]types.RowLocation{}, true
	return nil
}

func (m *MemoryIndex) Close() error {
	return nil
}
