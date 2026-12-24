package dev.orderflow.order.saga;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

@Entity
public class OrderSaga {

    @Id
    private UUID orderId;

    @Enumerated(EnumType.STRING)
    private SagaState state;

    private String failureReason;

    /** When to stop waiting for the current reply. Null if nothing is being waited for. */
    private Instant deadlineAt;

    private int compensationAttempts;

    /** Undoing kept failing. The saga still continues if the missing reply arrives later. */
    private boolean needsAttention;

    /** Kept for timeouts, which are not caused by a request or message that carries it. */
    private String correlationId;

    private Instant updatedAt;

    protected OrderSaga() {
        // for JPA
    }

    OrderSaga(UUID orderId, String correlationId) {
        this.orderId = orderId;
        this.correlationId = correlationId;
    }

    /** Moves to a state that waits for a reply. */
    void waitIn(SagaState newState, Duration timeout) {
        changeState(newState);
        this.deadlineAt = Instant.now().plus(timeout);
    }

    /** Moves to a final state. */
    void finish(SagaState finalState) {
        changeState(finalState);
        this.deadlineAt = null;
    }

    private void changeState(SagaState newState) {
        this.state = newState;
        this.compensationAttempts = 0;
        this.needsAttention = false;
        this.updatedAt = Instant.now();
    }

    void failBecause(String reason) {
        this.failureReason = reason;
    }

    boolean isOverdue() {
        return deadlineAt != null && deadlineAt.isBefore(Instant.now());
    }

    /** Waits twice as long after every attempt. */
    void countCompensationAttempt(Duration stepTimeout) {
        this.compensationAttempts++;
        this.deadlineAt = Instant.now().plus(stepTimeout.multipliedBy(1L << compensationAttempts));
    }

    void giveUpWaiting() {
        this.needsAttention = true;
        this.deadlineAt = null;
    }

    UUID getOrderId() {
        return orderId;
    }

    SagaState getState() {
        return state;
    }

    String getCorrelationId() {
        return correlationId;
    }

    String getFailureReason() {
        return failureReason;
    }

    int getCompensationAttempts() {
        return compensationAttempts;
    }
}
