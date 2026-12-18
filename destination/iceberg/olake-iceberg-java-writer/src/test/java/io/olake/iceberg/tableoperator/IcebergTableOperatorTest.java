package io.olake.iceberg.tableoperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Pins the olake_2pc state Go reads back as metadata state on the next sync.
 */
class IcebergTableOperatorTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String STATE_KEY_2PC = "olake_2pc";

    private static final TableIdentifier TABLE_ID = TableIdentifier.of("db", "stream");

    private InMemoryCatalog catalog;
    private Table table;

    @BeforeEach
    void setUp() {
        catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of());
        catalog.createNamespace(Namespace.of("db"));
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        table = catalog.createTable(TABLE_ID, schema);
    }

    /** Commits a thread that produced no files, as a CDC or incremental sync with zero records does. */
    private long commitWithoutFiles(String threadId, String payload) {
        return new IcebergTableOperator(false).commitThread(threadId, payload, table, null);
    }

    /** Returns the stored state for the stream, from the state Go passes as the commit payload. */
    private JsonNode storedState() throws Exception {
        table.refresh();
        JsonNode root = MAPPER.readTree(table.properties().get(STATE_KEY_2PC));
        return MAPPER.readTree(root.get("state").asText());
    }

    /** Returns the LSN in the stored state, the position a Postgres CDC sync commits. */
    private String storedLSN() throws Exception {
        return storedState().get("lsn").asText();
    }

    // CDC positions move without records, so a sync with no files still persists its position
    @Test
    @DisplayName("sync without files commits the 2pc state")
    void commitsStateWithoutFiles() throws Exception {
        long snapshotId = commitWithoutFiles("cdc-thread", "{\"id\":\"cdc-thread\",\"state\":\"{\\\"lsn\\\":\\\"0/1\\\"}\"}");

        assertEquals(0L, snapshotId);
        assertNull(table.currentSnapshot(), "a state-only commit must not create a snapshot");
        assertEquals("0/1", storedLSN());
    }

    // Go recovers from the latest committed position, so each sync must overwrite the last one
    @Test
    @DisplayName("sync without files moves the 2pc state forward")
    void advancesStateWithoutFiles() throws Exception {
        commitWithoutFiles("cdc-thread", "{\"id\":\"cdc-thread\",\"state\":\"{\\\"lsn\\\":\\\"0/1\\\"}\"}");
        commitWithoutFiles("cdc-thread", "{\"id\":\"cdc-thread\",\"state\":\"{\\\"lsn\\\":\\\"0/2\\\"}\"}");

        assertEquals("0/2", storedLSN());
    }

    // backfill threads send no payload, so an empty chunk records nothing
    @Test
    @DisplayName("backfill without files leaves the 2pc state untouched")
    void skipsBackfillWithoutFiles() {
        long snapshotId = commitWithoutFiles("backfill-thread", "");

        assertEquals(0L, snapshotId);
        assertNull(table.properties().get(STATE_KEY_2PC));
    }

    private Table createUpsertTable(Path dir, int formatVersion) {
        Schema schema = new Schema(
                List.of(
                        Types.NestedField.required(1, "_olake_id", Types.StringType.get()),
                        Types.NestedField.optional(2, "_op_type", Types.StringType.get()),
                        Types.NestedField.optional(3, "val", Types.StringType.get())),
                Set.of(1));
        return new HadoopTables(new Configuration()).create(
                schema,
                PartitionSpec.unpartitioned(),
                Map.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)),
                dir.toUri().toString());
    }

    private RecordWrapper makeRecord(Table t, String id, String opType, String val, Operation op) {
        GenericRecord rec = GenericRecord.create(t.schema());
        rec.setField("_olake_id", id);
        rec.setField("_op_type", opType);
        rec.setField("val", val);
        return new RecordWrapper(rec, op);
    }

    private Map<String, String> readLiveRows(Table t) throws Exception {
        t.refresh();
        Map<String, String> rows = new HashMap<>();
        try (CloseableIterable<Record> it = IcebergGenerics.read(t).build()) {
            for (Record r : it) {
                rows.put(r.getField("_olake_id").toString(),
                        r.getField("_op_type") + ":" + r.getField("val"));
            }
        }
        return rows;
    }

    @Test
    @DisplayName("atomic truncate with no post-truncate rows empties the table and advances 2pc state")
    void truncateOnlyClearsExistingRows(@TempDir Path tempDir) throws Exception {
        Table upsertTable = createUpsertTable(tempDir.resolve("t_only"), 2);
        IcebergTableOperator op = new IcebergTableOperator(true, DeleteMode.EQUALITY, "_olake_id");

        op.addToTablePerSchema("t1", upsertTable, List.of(
                makeRecord(upsertTable, "1", "c", "alpha", Operation.CREATE),
                makeRecord(upsertTable, "2", "c", "beta", Operation.CREATE)));
        long s1 = op.commitThread("t1", "{\"id\":\"t1\",\"state\":\"{\\\"pos\\\":10}\"}", upsertTable, null, false);
        assertNotEquals(0L, s1);
        assertEquals(Map.of("1", "c:alpha", "2", "c:beta"), readLiveRows(upsertTable));

        long s2 = op.commitThread("t2", "{\"id\":\"t2\",\"state\":\"{\\\"pos\\\":20}\"}", upsertTable, s1, true);
        assertNotEquals(0L, s2);
        assertNotEquals(s1, s2);
        assertTrue(readLiveRows(upsertTable).isEmpty(), "table must be empty after truncate");
        upsertTable.refresh();
        JsonNode root = MAPPER.readTree(upsertTable.properties().get(STATE_KEY_2PC));
        assertEquals(20, MAPPER.readTree(root.get("state").asText()).get("pos").asInt());
    }

    @Test
    @DisplayName("atomic truncate discards pre-truncate staged writes, clears old equality deletes, and commits post-truncate reload")
    void truncateAndReloadReplacesTableAtomically(@TempDir Path tempDir) throws Exception {
        Table upsertTable = createUpsertTable(tempDir.resolve("t_reload"), 2);
        IcebergTableOperator op = new IcebergTableOperator(true, DeleteMode.EQUALITY, "_olake_id");

        // Sync 1: initial rows
        op.addToTablePerSchema("t1", upsertTable, List.of(
                makeRecord(upsertTable, "1", "c", "old1", Operation.CREATE),
                makeRecord(upsertTable, "2", "c", "old2", Operation.CREATE)));
        long s1 = op.commitThread("t1", "{\"id\":\"t1\",\"state\":\"{\\\"pos\\\":10}\"}", upsertTable, null, false);

        // Sync 2: update id=1 (produces an equality delete file for _olake_id="1")
        op.addToTablePerSchema("t2", upsertTable, List.of(
                makeRecord(upsertTable, "1", "u", "old1_v2", Operation.UPDATE)));
        long s2 = op.commitThread("t2", "{\"id\":\"t2\",\"state\":\"{\\\"pos\\\":20}\"}", upsertTable, s1, false);
        assertEquals(Map.of("1", "u:old1_v2", "2", "c:old2"), readLiveRows(upsertTable));

        // Sync 3: pre-truncate row (id=99) -> resetForTruncate() -> post-truncate reload reusing id=1 + updating id=1
        op.addToTablePerSchema("t3", upsertTable, List.of(
                makeRecord(upsertTable, "99", "c", "discarded", Operation.CREATE)));
        op.resetForTruncate();
        op.addToTablePerSchema("t3", upsertTable, List.of(
                makeRecord(upsertTable, "1", "c", "new1", Operation.CREATE),
                makeRecord(upsertTable, "3", "c", "new3", Operation.CREATE),
                makeRecord(upsertTable, "1", "u", "new1_v2", Operation.UPDATE)));
        long s3 = op.commitThread("t3", "{\"id\":\"t3\",\"state\":\"{\\\"pos\\\":30}\"}", upsertTable, s2, true);
        assertNotEquals(0L, s3);

        // Must contain ONLY post-truncate rows; old rows, discarded id=99, and pre-truncate equality delete on id=1 must not affect result
        assertEquals(Map.of("1", "u:new1_v2", "3", "c:new3"), readLiveRows(upsertTable));
    }

    @Test
    @DisplayName("atomic truncate on empty table without new files succeeds and commits 2pc state")
    void truncateOnEmptyTableSucceeds(@TempDir Path tempDir) throws Exception {
        Table upsertTable = createUpsertTable(tempDir.resolve("t_empty"), 2);
        IcebergTableOperator op = new IcebergTableOperator(true, DeleteMode.EQUALITY, "_olake_id");

        long snap = op.commitThread("t1", "{\"id\":\"t1\",\"state\":\"{\\\"pos\\\":5}\"}", upsertTable, null, true);
        assertEquals(0L, snap);
        assertTrue(readLiveRows(upsertTable).isEmpty());
        upsertTable.refresh();
        JsonNode root = MAPPER.readTree(upsertTable.properties().get(STATE_KEY_2PC));
        assertEquals(5, MAPPER.readTree(root.get("state").asText()).get("pos").asInt());
    }

    @Test
    @DisplayName("atomic truncate works in positional-delete mode and returns the new snapshot id for index checkpointing")
    void truncateWorksWithPositionalDeleteMode(@TempDir Path tempDir) throws Exception {
        Table posTable = createUpsertTable(tempDir.resolve("t_pos"), 2);
        IcebergTableOperator op = new IcebergTableOperator(true, DeleteMode.POSITION, "_olake_id");

        op.addToTablePerSchema("t1", posTable, List.of(
                makeRecord(posTable, "1", "c", "before", Operation.CREATE)));
        long s1 = op.commitThread("t1", "{\"id\":\"t1\",\"state\":\"{\\\"pos\\\":1}\"}", posTable, null, false);
        assertNotEquals(0L, s1);

        // Truncate + reload + update same key within same sync (in-batch positional delete referencing new file)
        op.resetForTruncate();
        op.addToTablePerSchema("t2", posTable, List.of(
                makeRecord(posTable, "1", "c", "after_v1", Operation.CREATE),
                makeRecord(posTable, "1", "u", "after_v2", Operation.UPDATE),
                makeRecord(posTable, "2", "c", "second", Operation.CREATE)));
        long s2 = op.commitThread("t2", "{\"id\":\"t2\",\"state\":\"{\\\"pos\\\":2}\"}", posTable, s1, true);
        assertNotEquals(0L, s2, "truncate commit must return new snapshot id so caller can checkpoint rebuilt index");
        assertEquals(Map.of("1", "u:after_v2", "2", "c:second"), readLiveRows(posTable));
    }

    private RecordWrapper makePosDeleteRecord(Table t, String id, String val, String deleteFilePath, long deletePosition) {
        GenericRecord rec = GenericRecord.create(t.schema());
        rec.setField("_olake_id", id);
        rec.setField("_op_type", "d");
        rec.setField("val", val);
        return new RecordWrapper(rec, Operation.DELETE, deleteFilePath, deletePosition);
    }

    @Test
    @DisplayName("hard delete in equality mode physically removes rows (delete-only batch) and allows re-insert of same PK")
    void hardDeleteEqualityMode(@TempDir Path tempDir) throws Exception {
        Table eqTable = createUpsertTable(tempDir.resolve("hd_eq"), 2);
        IcebergTableOperator op = new IcebergTableOperator(true, DeleteMode.EQUALITY, "_olake_id", false);

        // Sync 1: insert 2 rows
        op.addToTablePerSchema("t1", eqTable, List.of(
                makeRecord(eqTable, "1", "c", "alpha", Operation.CREATE),
                makeRecord(eqTable, "2", "c", "beta", Operation.CREATE)));
        long s1 = op.commitThread("t1", "{\"id\":\"t1\",\"state\":\"{\\\"pos\\\":1}\"}", eqTable, null, false);
        assertNotEquals(0L, s1);
        assertEquals(Map.of("1", "c:alpha", "2", "c:beta"), readLiveRows(eqTable));

        // Sync 2: delete-only batch hard-deleting id=1 (equality mode passes baseSnapshotId=null)
        op.addToTablePerSchema("t2", eqTable, List.of(
                makeRecord(eqTable, "1", "d", "alpha", Operation.DELETE)));
        op.commitThread("t2", "{\"id\":\"t2\",\"state\":\"{\\\"pos\\\":2}\"}", eqTable, null, false);
        eqTable.refresh();
        long s2 = eqTable.currentSnapshot().snapshotId();
        assertNotEquals(s1, s2);
        assertEquals(Map.of("2", "c:beta"), readLiveRows(eqTable), "hard-deleted row must not leave a tombstone");

        // Sync 3: re-insert id=1 and verify it is visible
        op.addToTablePerSchema("t3", eqTable, List.of(
                makeRecord(eqTable, "1", "c", "alpha_reborn", Operation.CREATE)));
        op.commitThread("t3", "{\"id\":\"t3\",\"state\":\"{\\\"pos\\\":3}\"}", eqTable, null, false);
        eqTable.refresh();
        long s3 = eqTable.currentSnapshot().snapshotId();
        assertNotEquals(s2, s3);
        assertEquals(Map.of("1", "c:alpha_reborn", "2", "c:beta"), readLiveRows(eqTable));

        // Sync 4: insert id=3 then hard-delete id=3 in the same batch; delete id=2 then re-insert id=2 in same batch
        op.addToTablePerSchema("t4", eqTable, List.of(
                makeRecord(eqTable, "3", "c", "ephemeral", Operation.CREATE),
                makeRecord(eqTable, "3", "d", "ephemeral", Operation.DELETE),
                makeRecord(eqTable, "2", "d", "beta", Operation.DELETE),
                makeRecord(eqTable, "2", "c", "beta_reborn", Operation.CREATE)));
        op.commitThread("t4", "{\"id\":\"t4\",\"state\":\"{\\\"pos\\\":4}\"}", eqTable, null, false);
        eqTable.refresh();
        long s4 = eqTable.currentSnapshot().snapshotId();
        assertNotEquals(s3, s4);
        assertEquals(Map.of("1", "c:alpha_reborn", "2", "c:beta_reborn"), readLiveRows(eqTable));
    }

    @Test
    @DisplayName("hard delete in positional mode skips non-written deletes in FilePositionMap, supports delete-only batches, and supports PK re-insert")
    void hardDeletePositionModeAndRunTracking(@TempDir Path tempDir) throws Exception {
        Table posTable = createUpsertTable(tempDir.resolve("hd_pos"), 2);
        IcebergTableOperator op = new IcebergTableOperator(true, DeleteMode.POSITION, "_olake_id", false);

        // Sync 1: insert 2 rows and capture exact file/position locations
        List<io.olake.iceberg.rpc.RecordIngest.FilePositionMap> maps1 = op.addToTablePerSchema("t1", posTable, List.of(
                makeRecord(posTable, "1", "c", "alpha", Operation.CREATE),
                makeRecord(posTable, "2", "c", "beta", Operation.CREATE)));
        assertEquals(1, maps1.size());
        String f1 = maps1.get(0).getFilePath();
        assertEquals(1, maps1.get(0).getRangesCount());
        assertEquals(0, maps1.get(0).getRanges(0).getBatchStartIdx());
        assertEquals(0L, maps1.get(0).getRanges(0).getStartPosition());
        assertEquals(2, maps1.get(0).getRanges(0).getCount());
        long s1 = op.commitThread("t1", "{\"id\":\"t1\",\"state\":\"{\\\"pos\\\":1}\"}", posTable, null, false);
        assertNotEquals(0L, s1);

        // Sync 2: mixed batch [insert id=3 (idx 0), hard-delete id=1 (idx 1), insert id=4 (idx 2)]
        // Hard-delete MUST NOT claim a position or merge idx 0 and idx 2 into one contiguous batch run.
        List<io.olake.iceberg.rpc.RecordIngest.FilePositionMap> maps2 = op.addToTablePerSchema("t2", posTable, List.of(
                makeRecord(posTable, "3", "c", "gamma", Operation.CREATE),
                makePosDeleteRecord(posTable, "1", "alpha", f1, 0L),
                makeRecord(posTable, "4", "c", "delta", Operation.CREATE)));
        assertEquals(1, maps2.size());
        assertEquals(2, maps2.get(0).getRangesCount(), "hard delete at idx 1 must split position map into two runs");
        assertEquals(0, maps2.get(0).getRanges(0).getBatchStartIdx());
        assertEquals(0L, maps2.get(0).getRanges(0).getStartPosition());
        assertEquals(1, maps2.get(0).getRanges(0).getCount());
        assertEquals(2, maps2.get(0).getRanges(1).getBatchStartIdx());
        assertEquals(1L, maps2.get(0).getRanges(1).getStartPosition());
        assertEquals(1, maps2.get(0).getRanges(1).getCount());
        long s2 = op.commitThread("t2", "{\"id\":\"t2\",\"state\":\"{\\\"pos\\\":2}\"}", posTable, s1, false);
        assertNotEquals(0L, s2);
        assertEquals(Map.of("2", "c:beta", "3", "c:gamma", "4", "c:delta"), readLiveRows(posTable));

        // Sync 3: delete-only batch hard-deleting id=2 (must return empty position maps and leave no tombstone)
        List<io.olake.iceberg.rpc.RecordIngest.FilePositionMap> maps3 = op.addToTablePerSchema("t3", posTable, List.of(
                makePosDeleteRecord(posTable, "2", "beta", f1, 1L)));
        assertTrue(maps3.isEmpty(), "delete-only hard-delete batch must emit no data FilePositionMaps");
        long s3 = op.commitThread("t3", "{\"id\":\"t3\",\"state\":\"{\\\"pos\\\":3}\"}", posTable, s2, false);
        assertNotEquals(0L, s3);
        assertEquals(Map.of("3", "c:gamma", "4", "c:delta"), readLiveRows(posTable));

        // Sync 4: re-insert previously hard-deleted PK id=1 + insert+hard-delete id=5 in the same batch
        List<io.olake.iceberg.rpc.RecordIngest.FilePositionMap> maps4 = op.addToTablePerSchema("t4", posTable, List.of(
                makeRecord(posTable, "1", "c", "alpha_reborn", Operation.CREATE),
                makeRecord(posTable, "5", "c", "ephemeral", Operation.CREATE),
                makeRecord(posTable, "5", "d", "ephemeral", Operation.DELETE)));
        assertEquals(1, maps4.size());
        assertEquals(1, maps4.get(0).getRangesCount());
        assertEquals(2, maps4.get(0).getRanges(0).getCount());
        long s4 = op.commitThread("t4", "{\"id\":\"t4\",\"state\":\"{\\\"pos\\\":4}\"}", posTable, s3, false);
        assertNotEquals(0L, s4);
        assertEquals(Map.of("1", "c:alpha_reborn", "3", "c:gamma", "4", "c:delta"), readLiveRows(posTable));
    }

    @Test
    @DisplayName("default keepDeletes=true preserves soft-delete tombstone row in equality and positional modes")
    void softDeleteDefaultKeepsTombstone(@TempDir Path tempDir) throws Exception {
        // Equality mode default
        Table eqTable = createUpsertTable(tempDir.resolve("sd_eq"), 2);
        IcebergTableOperator eqOp = new IcebergTableOperator(true, DeleteMode.EQUALITY, "_olake_id");
        eqOp.addToTablePerSchema("t1", eqTable, List.of(
                makeRecord(eqTable, "1", "c", "alpha", Operation.CREATE)));
        eqOp.commitThread("t1", "{\"id\":\"t1\",\"state\":\"{\\\"pos\\\":1}\"}", eqTable, null, false);
        eqOp.addToTablePerSchema("t2", eqTable, List.of(
                makeRecord(eqTable, "1", "d", "alpha", Operation.DELETE)));
        eqOp.commitThread("t2", "{\"id\":\"t2\",\"state\":\"{\\\"pos\\\":2}\"}", eqTable, null, false);
        assertEquals(Map.of("1", "d:alpha"), readLiveRows(eqTable));

        // Positional mode default
        Table posTable = createUpsertTable(tempDir.resolve("sd_pos"), 2);
        IcebergTableOperator posOp = new IcebergTableOperator(true, DeleteMode.POSITION, "_olake_id");
        List<io.olake.iceberg.rpc.RecordIngest.FilePositionMap> maps = posOp.addToTablePerSchema("t1", posTable, List.of(
                makeRecord(posTable, "1", "c", "alpha", Operation.CREATE)));
        long s1 = posOp.commitThread("t1", "{\"id\":\"t1\",\"state\":\"{\\\"pos\\\":1}\"}", posTable, null, false);
        List<io.olake.iceberg.rpc.RecordIngest.FilePositionMap> delMaps = posOp.addToTablePerSchema("t2", posTable, List.of(
                makePosDeleteRecord(posTable, "1", "alpha", maps.get(0).getFilePath(), 0L)));
        assertEquals(1, delMaps.size(), "soft delete must still record tombstone row position");
        posOp.commitThread("t2", "{\"id\":\"t2\",\"state\":\"{\\\"pos\\\":2}\"}", posTable, s1, false);
        assertEquals(Map.of("1", "d:alpha"), readLiveRows(posTable));
    }
}
