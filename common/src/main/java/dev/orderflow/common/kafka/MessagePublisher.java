package dev.orderflow.common.kafka;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.json.JsonMapper;

/**
 * Sends a message to Kafka after the current database transaction commits.
 *
 * <p>KNOWN GAP (fixed in phase c by the transactional outbox): if the process dies between
 * the commit and the send, the database has changed but the message is lost.
 */
@Component
public class MessagePublisher {

    private static final Logger log = LoggerFactory.getLogger(MessagePublisher.class);
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;

    public MessagePublisher(KafkaTemplate<String, String> kafka, JsonMapper json) {
        this.kafka = kafka;
        this.json = json;
    }

    /** Must be called inside a transaction. If it rolls back, nothing is sent. */
    public void publishAfterCommit(String topic, UUID orderId, Object message) {
        String body = json.writeValueAsString(message);
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                send(topic, orderId, body);
            }
        });
    }

    private void send(String topic, UUID orderId, String body) {
        try {
            kafka.send(topic, orderId.toString(), body).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("Sent to {}: {}", topic, body);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while sending to " + topic, e);
        } catch (Exception e) {
            throw new IllegalStateException("Could not send to " + topic, e);
        }
    }
}
