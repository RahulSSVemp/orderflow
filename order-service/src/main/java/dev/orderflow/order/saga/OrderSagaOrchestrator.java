package dev.orderflow.order.saga;

import static dev.orderflow.order.saga.SagaState.CANCELLED;
import static dev.orderflow.order.saga.SagaState.CANCELLING_PAYMENT;
import static dev.orderflow.order.saga.SagaState.CHARGING_PAYMENT;
import static dev.orderflow.order.saga.SagaState.COMPLETED;
import static dev.orderflow.order.saga.SagaState.RELEASING_STOCK;
import static dev.orderflow.order.saga.SagaState.RESERVING_STOCK;

import dev.orderflow.common.correlation.CorrelationId;
import dev.orderflow.common.kafka.MessagePublisher;
import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryCommand.Item;
import dev.orderflow.common.messages.InventoryCommand.ReleaseStock;
import dev.orderflow.common.messages.InventoryCommand.ReserveStock;
import dev.orderflow.common.messages.InventoryReply;
import dev.orderflow.common.messages.InventoryReply.PricedItem;
import dev.orderflow.common.messages.InventoryReply.StockRejected;
import dev.orderflow.common.messages.InventoryReply.StockReleased;
import dev.orderflow.common.messages.InventoryReply.StockReserved;
import dev.orderflow.common.messages.PaymentCommand.CancelPayment;
import dev.orderflow.common.messages.PaymentCommand.ChargePayment;
import dev.orderflow.common.messages.PaymentReply;
import dev.orderflow.common.messages.PaymentReply.PaymentCancelled;
import dev.orderflow.common.messages.PaymentReply.PaymentCharged;
import dev.orderflow.common.messages.PaymentReply.PaymentDeclined;
import dev.orderflow.order.Order;
import dev.orderflow.order.OrderRepository;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The order process in one place: which command to send, and what each reply leads to.
 *
 * <pre>
 * RESERVING_STOCK ──reserved──> CHARGING_PAYMENT ──charged──> COMPLETED
 *    │        │ timed out          │ declined │ timed out
 *    │        └──────────┐         │          v
 *    │ rejected          │         │   CANCELLING_PAYMENT
 *    v                   v         v          │ cancelled
 * CANCELLED <──released── RELEASING_STOCK <───┘
 * </pre>
 *
 * <p>Nothing is kept in memory. Every step loads the saga from the database, so any instance
 * can handle the next reply, including after a restart.
 */
@Service
@EnableConfigurationProperties(SagaProperties.class)
public class OrderSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaOrchestrator.class);

    private final OrderSagaRepository sagas;
    private final OrderRepository orders;
    private final MessagePublisher publisher;
    private final SagaProperties properties;

    public OrderSagaOrchestrator(OrderSagaRepository sagas, OrderRepository orders,
                                 MessagePublisher publisher, SagaProperties properties) {
        this.sagas = sagas;
        this.orders = orders;
        this.publisher = publisher;
        this.properties = properties;
    }

    /** Joins the transaction that creates the order. */
    @Transactional
    public void start(Order order) {
        OrderSaga saga = new OrderSaga(order.getId(), CorrelationId.current());
        saga.waitIn(RESERVING_STOCK, properties.stepTimeout());
        sagas.save(saga);

        List<Item> items = order.getItems().stream()
                .map(item -> new Item(item.getProductId(), item.getQuantity()))
                .toList();
        publisher.publish(Topics.INVENTORY_COMMANDS, order.getId(),
                new ReserveStock(order.getId(), items));
    }

    @Transactional
    public void onInventoryReply(InventoryReply reply) {
        OrderSaga saga = sagas.findAndLock(reply.orderId()).orElseThrow();
        switch (reply) {
            case StockReserved reserved when saga.getState() == RESERVING_STOCK -> chargePayment(saga, reserved);
            case StockRejected rejected when saga.getState() == RESERVING_STOCK -> cancelOrder(saga, rejected.reason());
            case StockReleased released when saga.getState() == RELEASING_STOCK -> cancelOrder(saga, saga.getFailureReason());
            default -> ignore(saga, reply);
        }
    }

    @Transactional
    public void onPaymentReply(PaymentReply reply) {
        OrderSaga saga = sagas.findAndLock(reply.orderId()).orElseThrow();
        switch (reply) {
            case PaymentCharged charged when saga.getState() == CHARGING_PAYMENT -> confirmOrder(saga);
            case PaymentDeclined declined when saga.getState() == CHARGING_PAYMENT -> {
                saga.failBecause(declined.reason());
                releaseStock(saga);
            }
            case PaymentCancelled cancelled when saga.getState() == CANCELLING_PAYMENT -> releaseStock(saga);
            default -> ignore(saga, reply);
        }
    }

    /**
     * The expected reply did not arrive in time. We cannot know whether the step happened, so it is
     * undone. The undo commands are safe either way: they also work if there is nothing to undo.
     */
    @Transactional
    public void onTimeout(UUID orderId) {
        OrderSaga saga = sagas.findAndLock(orderId).orElseThrow();
        if (!saga.isOverdue()) {
            return; // a reply, or another instance, moved the saga on just before us
        }
        try (var ignored = CorrelationId.use(saga.getCorrelationId())) {
            log.warn("Order {}: no reply in time while {}", orderId, saga.getState());
            giveUpOnCurrentStep(saga);
        }
    }

    private void giveUpOnCurrentStep(OrderSaga saga) {
        switch (saga.getState()) {
            case RESERVING_STOCK -> {
                saga.failBecause("Stock reservation timed out");
                releaseStock(saga);
            }
            case CHARGING_PAYMENT -> {
                saga.failBecause("Payment timed out");
                cancelPayment(saga);
            }
            case CANCELLING_PAYMENT, RELEASING_STOCK -> repeatCompensation(saga);
            case COMPLETED, CANCELLED -> throw new IllegalStateException("A finished saga has no deadline");
        }
    }

    private void chargePayment(OrderSaga saga, StockReserved reserved) {
        Order order = orders.findById(saga.getOrderId()).orElseThrow();
        order.applyPrices(reserved.items().stream()
                .collect(Collectors.toMap(PricedItem::productId, PricedItem::unitPrice)));
        saga.waitIn(CHARGING_PAYMENT, properties.stepTimeout());
        publisher.publish(Topics.PAYMENT_COMMANDS, order.getId(),
                new ChargePayment(order.getId(), order.getTotalAmount()));
    }

    private void cancelPayment(OrderSaga saga) {
        saga.waitIn(CANCELLING_PAYMENT, properties.stepTimeout());
        sendCancelPayment(saga);
    }

    private void releaseStock(OrderSaga saga) {
        saga.waitIn(RELEASING_STOCK, properties.stepTimeout());
        sendReleaseStock(saga);
    }

    /** Undoing must not be skipped: money or stock would be lost. So ask again, then call for help. */
    private void repeatCompensation(OrderSaga saga) {
        if (saga.getCompensationAttempts() >= properties.maxCompensationAttempts()) {
            saga.giveUpWaiting();
            log.error("Order {} needs attention: stuck in {}", saga.getOrderId(), saga.getState());
            return;
        }
        saga.countCompensationAttempt(properties.stepTimeout());
        if (saga.getState() == CANCELLING_PAYMENT) {
            sendCancelPayment(saga);
        } else {
            sendReleaseStock(saga);
        }
    }

    private void sendCancelPayment(OrderSaga saga) {
        publisher.publish(Topics.PAYMENT_COMMANDS, saga.getOrderId(), new CancelPayment(saga.getOrderId()));
    }

    private void sendReleaseStock(OrderSaga saga) {
        publisher.publish(Topics.INVENTORY_COMMANDS, saga.getOrderId(), new ReleaseStock(saga.getOrderId()));
    }

    private void confirmOrder(OrderSaga saga) {
        orders.findById(saga.getOrderId()).orElseThrow().confirm();
        saga.finish(COMPLETED);
        log.info("Order {} is CONFIRMED", saga.getOrderId());
    }

    private void cancelOrder(OrderSaga saga, String reason) {
        orders.findById(saga.getOrderId()).orElseThrow().cancel(reason);
        saga.finish(CANCELLED);
        log.info("Order {} is CANCELLED: {}", saga.getOrderId(), reason);
    }

    /**
     * A repeated or late reply. Safe to drop: if the saga has given up on a step,
     * the compensating command undoes that step whatever its outcome was.
     */
    private void ignore(OrderSaga saga, Object reply) {
        log.info("Ignoring {}: saga is {}", reply, saga.getState());
    }
}
