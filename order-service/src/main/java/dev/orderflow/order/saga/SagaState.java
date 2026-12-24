package dev.orderflow.order.saga;

/** Which reply the saga is waiting for, or how it ended. Phase (b) adds the payment states. */
public enum SagaState {
    RESERVING_STOCK,
    COMPLETED,
    CANCELLED
}
