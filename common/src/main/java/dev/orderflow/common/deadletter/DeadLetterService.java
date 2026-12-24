package dev.orderflow.common.deadletter;

import dev.orderflow.common.correlation.CorrelationId;
import dev.orderflow.common.kafka.MessageHeaders;
import dev.orderflow.common.kafka.MessagePublisher;
import dev.orderflow.common.kafka.Topics;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Copies this service's dead-letter topics into a table, where one message can be found and replayed. */
@Service
public class DeadLetterService {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterService.class);

    private final JdbcClient jdbc;
    private final MessagePublisher publisher;

    public DeadLetterService(JdbcClient jdbc, MessagePublisher publisher) {
        this.jdbc = jdbc;
        this.publisher = publisher;
    }

    @KafkaListener(topics = "#{'${orderflow.dead-letter-topics}'.split(',')}",
            groupId = "${spring.application.name}-dead-letters", concurrency = "1")
    public void save(ConsumerRecord<String, String> record) {
        String topic = Topics.originalOf(record.topic());
        String error = header(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE);
        // The unique constraint on the topic position makes a second delivery harmless.
        jdbc.sql("""
                        INSERT INTO dead_letter
                            (original_topic, message_id, correlation_id, message_key, body, error, dlt_partition, dlt_offset)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING""")
                .params(topic, header(record, MessageHeaders.MESSAGE_ID),
                        header(record, CorrelationId.KAFKA_HEADER), storable(record.key()),
                        storable(record.value()), error, record.partition(), record.offset())
                .update();
        log.error("Dead letter from {}: {} because: {}", topic, record.value(), error);
    }

    public List<DeadLetter> findLatest() {
        return jdbc.sql("SELECT * FROM dead_letter ORDER BY id DESC LIMIT 100").query(DeadLetter.class).list();
    }

    /**
     * Puts the message back on its original topic, through the outbox. It keeps its message ID, so
     * if it was handled after all, the consumer skips it. If it fails again, it becomes a new dead letter.
     */
    @Transactional
    public void replay(long id) {
        DeadLetter letter = jdbc.sql("""
                        UPDATE dead_letter SET replayed_at = now()
                        WHERE id = ? AND replayed_at IS NULL RETURNING *""")
                .param(id).query(DeadLetter.class).optional()
                .orElseThrow(() -> new DeadLetterNotReplayableException(id));

        publisher.publishRaw(letter.originalTopic(), letter.messageKey(),
                letter.messageId() != null ? letter.messageId() : UUID.randomUUID().toString(),
                letter.correlationId(), letter.body());
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : storable(new String(header.value(), StandardCharsets.UTF_8));
    }

    /** Postgres text cannot hold NUL characters, and a broken message may contain them. */
    private static String storable(String text) {
        return text == null ? null : text.replace("\0", "");
    }
}
