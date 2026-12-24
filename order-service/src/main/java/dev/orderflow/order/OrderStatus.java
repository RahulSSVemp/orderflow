package dev.orderflow.order;

/** What the customer sees. The internal progress is in SagaState. */
public enum OrderStatus {
    PENDING, CONFIRMED, CANCELLED
}
