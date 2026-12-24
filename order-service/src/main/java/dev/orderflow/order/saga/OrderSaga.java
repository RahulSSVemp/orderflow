package dev.orderflow.order.saga;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import java.time.Instant;
import java.util.UUID;

@Entity
public class OrderSaga {

    @Id
    private UUID orderId;

    @Enumerated(EnumType.STRING)
    private SagaState state;

    private String failureReason;
    private Instant updatedAt;

    protected OrderSaga() {
        // for JPA
    }

    OrderSaga(UUID orderId, SagaState state) {
        this.orderId = orderId;
        moveTo(state);
    }

    void moveTo(SagaState newState) {
        this.state = newState;
        this.updatedAt = Instant.now();
    }

    /** Starts undoing the saga, and remembers why. */
    void compensate(SagaState firstStep, String reason) {
        this.failureReason = reason;
        moveTo(firstStep);
    }

    UUID getOrderId() {
        return orderId;
    }

    SagaState getState() {
        return state;
    }

    String getFailureReason() {
        return failureReason;
    }
}
