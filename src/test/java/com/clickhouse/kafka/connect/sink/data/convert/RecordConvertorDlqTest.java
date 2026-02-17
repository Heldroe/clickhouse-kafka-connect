package com.clickhouse.kafka.connect.sink.data.convert;

import com.clickhouse.kafka.connect.sink.data.Record;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class RecordConvertorDlqTest {

    private SinkRecord createSchemalessRecord(String topic, int partition, long offset, ConnectHeaders headers) {
        Map<String, Object> value = new HashMap<>();
        value.put("field1", "value1");
        value.put("field2", 42);
        return new SinkRecord(
                topic,
                partition,
                null,
                null,
                null,
                value,
                offset,
                System.currentTimeMillis(),
                TimestampType.CREATE_TIME,
                headers
        );
    }

    @Test
    public void dlqModeUsesOriginalTopicFromHeader() {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString("__connect.errors.topic", "original-events-topic");

        SinkRecord record = createSchemalessRecord("my-dlq-topic", 0, 100L, headers);

        Record converted = Record.convert(record, false, "", "default", true);

        assertEquals("original-events-topic", converted.getTopic());
    }

    @Test
    public void dlqModeThrowsWhenHeaderMissing() {
        ConnectHeaders headers = new ConnectHeaders();
        // No __connect.errors.topic header

        SinkRecord record = createSchemalessRecord("my-dlq-topic", 0, 100L, headers);

        DataException ex = assertThrows(DataException.class, () ->
                Record.convert(record, false, "", "default", true));

        assertTrue(ex.getMessage().contains("__connect.errors.topic"));
        assertTrue(ex.getMessage().contains("my-dlq-topic"));
    }

    @Test
    public void dlqModeDisabledUsesActualTopic() {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString("__connect.errors.topic", "original-events-topic");

        SinkRecord record = createSchemalessRecord("my-dlq-topic", 0, 100L, headers);

        Record converted = Record.convert(record, false, "", "default", false);

        assertEquals("my-dlq-topic", converted.getTopic());
    }

    @Test
    public void dlqModeWithDbTopicSplit() {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString("__connect.errors.topic", "mydb.original-events-topic");

        SinkRecord record = createSchemalessRecord("my-dlq-topic", 0, 100L, headers);

        Record converted = Record.convert(record, true, ".", "default", true);

        assertEquals("original-events-topic", converted.getTopic());
        assertEquals("mydb", converted.getDatabase());
    }

    @Test
    public void dlqModePreservesPartitionAndOffset() {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString("__connect.errors.topic", "original-events-topic");

        SinkRecord record = createSchemalessRecord("my-dlq-topic", 2, 42L, headers);

        Record converted = Record.convert(record, false, "", "default", true);

        assertEquals("original-events-topic", converted.getTopic());
        assertEquals(2, converted.getRecordOffsetContainer().getPartition());
        assertEquals(42L, converted.getRecordOffsetContainer().getOffset());
    }
}
