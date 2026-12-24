package dev.orderflow.order.saga;

import jakarta.persistence.Embeddable;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import java.time.Instant;

@Embeddable
public record SagaStep(@Enumerated(EnumType.STRING) SagaState state, Instant enteredAt) {
}
