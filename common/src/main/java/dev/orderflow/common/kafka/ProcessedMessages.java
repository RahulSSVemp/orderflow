package dev.orderflow.common.kafka;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Remembers which messages were handled, so a second delivery does nothing.
 * The primary key on message_id decides, which is safe even if two threads get the message at once.
 */
@Component
@Transactional(propagation = Propagation.MANDATORY)
public class ProcessedMessages {

    private final JdbcClient jdbc;

    public ProcessedMessages(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Returns false if the message was handled before. Must run in the same transaction as the work:
     * if the work fails, this row is rolled back too, and a retry or replay is allowed through.
     */
    public boolean markProcessed(String messageId) {
        return jdbc.sql("INSERT INTO processed_message (message_id) VALUES (?) ON CONFLICT DO NOTHING")
                .param(messageId)
                .update() == 1;
    }

    public boolean isProcessed(String messageId) {
        return jdbc.sql("SELECT count(*) FROM processed_message WHERE message_id = ?")
                .param(messageId)
                .query(Integer.class).single() > 0;
    }
}
