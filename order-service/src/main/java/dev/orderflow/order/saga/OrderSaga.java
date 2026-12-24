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

    SagaState getState() {
        return state;
    }
}
