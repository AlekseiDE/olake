package io.olake.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;

import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import io.olake.iceberg.rpc.RecordIngest.ArrowPayload.FileMetadata.PartitionValue;
import io.olake.iceberg.rpc.RecordIngest.IcebergPayload.IceRecord;
import io.olake.iceberg.rpc.RecordIngest.IcebergPayload.IceRecord.FieldValue;
import io.olake.iceberg.rpc.RecordIngest.IcebergPayload.SchemaField;
import io.olake.iceberg.tableoperator.IcebergTableOperator;

class DateTimestampConversionTest {

    private static final SchemaConvertor CONVERTOR = new SchemaConvertor(null, List.of(
            SchemaField.newBuilder().setKey("born").setIceType("date").build(),
            SchemaField.newBuilder().setKey("seen").setIceType("timestamp").build(),
            SchemaField.newBuilder().setKey("at").setIceType("timestamptz").build()));

    // 2024-03-10 as days from 1970
    private static final int DAYS = 19792;
    // 2024-03-10 02:30:00.123456 as micros from 1970, read as UTC
    private static final long MICROS = 1710037800123456L;

    private static Record convert(FieldValue born, FieldValue seen, FieldValue at) {
        IceRecord record = IceRecord.newBuilder().addFields(born).addFields(seen).addFields(at).setRecordType("r").build();
        return CONVERTOR.convert(false, CONVERTOR.convertToIcebergSchema(), List.of(record)).get(0);
    }

    private static Record convert() {
        return convert(FieldValue.newBuilder().setIntValue(DAYS).build(),
                FieldValue.newBuilder().setLongValue(MICROS).build(),
                FieldValue.newBuilder().setLongValue(MICROS).build());
    }

    @Test
    void typesParseFromTheirIcebergNames() {
        Schema schema = CONVERTOR.convertToIcebergSchema();
        assertEquals(Types.DateType.get(), schema.findField("born").type());
        assertEquals(Types.TimestampType.withoutZone(), schema.findField("seen").type());
        assertEquals(Types.TimestampType.withZone(), schema.findField("at").type());
    }

    @Test
    void dateIsItsDaysFrom1970() {
        assertEquals(LocalDate.of(2024, 3, 10), convert().getField("born"));
    }

    @Test
    void timestampWithoutZoneIsItsWallClock() {
        assertEquals(LocalDateTime.of(2024, 3, 10, 2, 30, 0, 123456000), convert().getField("seen"));
    }

    @Test
    void timestamptzIsItsInstant() {
        assertEquals(OffsetDateTime.of(2024, 3, 10, 2, 30, 0, 123456000, ZoneOffset.UTC), convert().getField("at"));
    }

    @Test
    void valuesBefore1970() {
        Record record = convert(FieldValue.newBuilder().setIntValue(-1).build(),
                FieldValue.newBuilder().setLongValue(-1L).build(),
                FieldValue.newBuilder().setLongValue(-1L).build());
        assertEquals(LocalDate.of(1969, 12, 31), record.getField("born"));
        assertEquals(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999000), record.getField("seen"));
        assertEquals(OffsetDateTime.of(1969, 12, 31, 23, 59, 59, 999999000, ZoneOffset.UTC), record.getField("at"));
    }

    @Test
    void missingValuesAreNull() {
        Record record = convert(FieldValue.getDefaultInstance(), FieldValue.getDefaultInstance(), FieldValue.getDefaultInstance());
        assertNull(record.getField("born"));
        assertNull(record.getField("seen"));
        assertNull(record.getField("at"));
    }

    @Test
    void partitionValuesAreDaysAndMicros() {
        Schema schema = CONVERTOR.convertToIcebergSchema();
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("born").identity("seen").build();
        PartitionData partition = new IcebergTableOperator(false).partitionDataFromTypedValues(spec, List.of(
                PartitionValue.newBuilder().setIntValue(DAYS).build(),
                PartitionValue.newBuilder().setLongValue(MICROS).build()));
        assertEquals(DAYS, partition.get(0, Integer.class));
        assertEquals(MICROS, partition.get(1, Long.class));
    }
}
