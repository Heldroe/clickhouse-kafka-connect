package com.clickhouse.kafka.connect.sink.data.convert;

import com.clickhouse.kafka.connect.sink.data.Record;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.regex.Pattern;

public abstract class RecordConvertor {

    private static final Logger LOGGER = LoggerFactory.getLogger(RecordConvertor.class);
    private static final String DLQ_HEADER_ORIGINAL_TOPIC = "__connect.errors.topic";

    public Record convert(SinkRecord sinkRecord, boolean splitDBTopic, String dbTopicSeparatorChar, String configurationDatabase, boolean dlqProcessingMode) {
        String database = configurationDatabase;
        String topic = sinkRecord.topic();

        if (dlqProcessingMode) {
            Header originalTopicHeader = sinkRecord.headers().lastWithName(DLQ_HEADER_ORIGINAL_TOPIC);
            if (originalTopicHeader == null) {
                throw new DataException(String.format(
                        "DLQ processing mode is enabled but record from topic '%s' (partition %d, offset %d) is missing the '%s' header. " +
                        "Ensure the original connector had 'errors.deadletterqueue.context.headers.enable=true'.",
                        sinkRecord.topic(), sinkRecord.kafkaPartition(), sinkRecord.kafkaOffset(), DLQ_HEADER_ORIGINAL_TOPIC));
            }
            topic = originalTopicHeader.value().toString();
            LOGGER.debug("DLQ processing: resolved original topic '{}' from DLQ record (DLQ topic '{}', partition {}, offset {})",
                    topic, sinkRecord.topic(), sinkRecord.kafkaPartition(), sinkRecord.kafkaOffset());
        }

        if (splitDBTopic) {
            String[] parts = topic.split(Pattern.quote(dbTopicSeparatorChar));
            if (parts.length == 2) {
                database = parts[0];
                topic = parts[1];
            }
        }
        return doConvert(sinkRecord, topic, database);
    }
    public abstract Record doConvert(SinkRecord sinkRecord, String topic,String database);
}
