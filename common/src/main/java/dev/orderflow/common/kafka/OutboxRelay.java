package dev.orderflow.common.kafka;

import dev.orderflow.common.correlation.CorrelationId;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * The read side of the transactional outbox: sends saved messages to Kafka, oldest first.
 *
 * <p>If the process dies after a send but before the commit, the row is still unpublished and is sent
 * again. Messages can therefore arrive twice, always with the same ID. ProcessedMessages handles that.
 */
@Component
@EnableScheduling
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final int BATCH_SIZE = 100;

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;

    public OutboxRelay(JdbcClient jdbc, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    private record OutboxRow(long id, String messageId, String correlationId, String topic,
                             String messageKey, String body) {
    }

    /** SKIP LOCKED lets several instances run at once: each takes rows the others are not holding. */
    @Scheduled(fixedDelayString = "${orderflow.outbox.poll-interval}")
    @Transactional
    public void publishPending() {
        List<OutboxRow> rows = jdbc.sql("""
                        SELECT id, message_id, correlation_id, topic, message_key, body FROM outbox
                        WHERE published_at IS NULL ORDER BY id LIMIT ?
                        FOR UPDATE SKIP LOCKED""")
                .param(BATCH_SIZE)
                .query(OutboxRow.class).list();

        for (OutboxRow row : rows) {
            if (!send(row)) {
                return; // keep the order: later messages wait until this one can be sent
            }
            jdbc.sql("UPDATE outbox SET published_at = now() WHERE id = ?").param(row.id()).update();
        }
    }

    private boolean send(OutboxRow row) {
        var record = new ProducerRecord<>(row.topic(), row.messageKey(), row.body());
        record.headers().add(MessageHeaders.MESSAGE_ID, row.messageId().getBytes(StandardCharsets.UTF_8));
        if (row.correlationId() != null) {
            record.headers().add(CorrelationId.KAFKA_HEADER, row.correlationId().getBytes(StandardCharsets.UTF_8));
        }
        try (var ignored = CorrelationId.use(row.correlationId())) {
            kafka.send(record).get(15, TimeUnit.SECONDS);
            log.info("Sent to {}: {}", row.topic(), row.body());
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            log.warn("Could not send outbox message {} to {}, will try again: {}", row.id(), row.topic(), e.toString());
            return false;
        }
    }
}
