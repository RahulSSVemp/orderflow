package dev.orderflow.common.deadletter;

import java.time.Instant;

public record DeadLetter(long id, String originalTopic, String messageId, String correlationId,
                         String messageKey, String body, String error, Instant createdAt, Instant replayedAt) {
}
