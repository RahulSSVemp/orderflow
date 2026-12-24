package dev.orderflow.common.kafka;

import dev.orderflow.common.correlation.CorrelationId;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/**
 * The write side of the transactional outbox. A message is saved in the same transaction as the
 * business change, so either both happen or neither does. OutboxRelay sends it to Kafka afterwards.
 */
@Component
@Transactional(propagation = Propagation.MANDATORY) // fails if the caller has no transaction
public class MessagePublisher {

    private final JdbcClient jdbc;
    private final JsonMapper json;

    public MessagePublisher(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public void publish(String topic, UUID orderId, Object message) {
        publishRaw(topic, orderId.toString(), UUID.randomUUID().toString(), CorrelationId.current(),
                json.writeValueAsString(message));
    }

    /** For replays, which must keep the original IDs. */
    public void publishRaw(String topic, String key, String messageId, String correlationId, String body) {
        jdbc.sql("""
                        INSERT INTO outbox (message_id, correlation_id, topic, message_key, body)
                        VALUES (?, ?, ?, ?, ?)""")
                .params(messageId, correlationId, topic, key, body)
                .update();
    }
}
