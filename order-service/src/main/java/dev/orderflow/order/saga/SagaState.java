package dev.orderflow.order.saga;

/** Which reply the saga is waiting for, or how it ended. */
public enum SagaState {
    RESERVING_STOCK,
    CHARGING_PAYMENT,

    // Compensation: undoing the earlier steps, latest first.
    CANCELLING_PAYMENT,
    RELEASING_STOCK,

    // Final states.
    COMPLETED,
    CANCELLED
}
