package dev.orderflow.order.saga;

import dev.orderflow.order.OrderNotFoundException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/** Shows how far an order is and how it got there. Used by the web page and by operators. */
@RestController
public class SagaController {

    public record SagaResponse(SagaState state, String failureReason, Instant deadlineAt, int compensationAttempts,
                               boolean needsAttention, String correlationId, List<SagaStep> steps) {
    }

    private final OrderSagaRepository sagas;

    public SagaController(OrderSagaRepository sagas) {
        this.sagas = sagas;
    }

    @GetMapping("/orders/{orderId}/saga")
    public SagaResponse get(@PathVariable UUID orderId) {
        OrderSaga saga = sagas.findWithSteps(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
        return new SagaResponse(saga.getState(), saga.getFailureReason(), saga.getDeadlineAt(),
                saga.getCompensationAttempts(), saga.isNeedsAttention(), saga.getCorrelationId(), saga.getSteps());
    }
}
