package dev.orderflow.order.saga;

import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Limit;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Finds sagas whose reply is overdue. The deadlines are in the database, so they survive a restart.
 * Several instances may find the same saga: the row lock in onTimeout lets only the first one act.
 */
@Component
public class SagaTimeoutScheduler {

    private static final Logger log = LoggerFactory.getLogger(SagaTimeoutScheduler.class);

    private final OrderSagaRepository sagas;
    private final OrderSagaOrchestrator orchestrator;

    public SagaTimeoutScheduler(OrderSagaRepository sagas, OrderSagaOrchestrator orchestrator) {
        this.sagas = sagas;
        this.orchestrator = orchestrator;
    }

    @Scheduled(fixedDelayString = "${saga.check-interval}")
    public void handleOverdueSagas() {
        for (var orderId : sagas.findOverdue(Instant.now(), Limit.of(100))) {
            try {
                orchestrator.onTimeout(orderId);
            } catch (RuntimeException e) {
                log.error("Could not handle the timeout of order {}, will try again", orderId, e);
            }
        }
    }
}
