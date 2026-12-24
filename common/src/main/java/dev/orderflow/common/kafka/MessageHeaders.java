package dev.orderflow.common.kafka;

public final class MessageHeaders {

    /** Identifies one message. It stays the same when the message is sent, delivered or replayed again. */
    public static final String MESSAGE_ID = "messageId";

    private MessageHeaders() {
    }
}
