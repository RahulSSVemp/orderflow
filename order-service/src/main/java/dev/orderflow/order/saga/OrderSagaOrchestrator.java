package dev.orderflow.order.saga;

import static dev.orderflow.order.saga.SagaState.CANCELLED;
import static dev.orderflow.order.saga.SagaState.CANCELLING_PAYMENT;
import static dev.orderflow.order.saga.SagaState.CHARGING_PAYMENT;
import static dev.orderflow.order.saga.SagaState.COMPLETED;
import static dev.orderflow.order.saga.SagaState.RELEASING_STOCK;
import static dev.orderflow.order.saga.SagaState.RESERVING_STOCK;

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
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The order process in one place: which command to send, and what each reply leads to.
 *
 * <pre>
 * RESERVING_STOCK ──reserved──> CHARGING_PAYMENT ──charged──> COMPLETED
 *       │ rejected                 │ declined   │ timed out
 *       │                          │            v
 *       │                          │     CANCELLING_PAYMENT
 *       v                          v            │ cancelled
 *   CANCELLED <──released── RELEASING_STOCK <───┘
 * </pre>
 *
 * <p>Nothing is kept in memory. Every step loads the saga from the database, so any instance
 * can handle the next reply, including after a restart.
 */
@Service
public class OrderSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaOrchestrator.class);

    private final OrderSagaRepository sagas;
    private final OrderRepository orders;
    private final MessagePublisher publisher;

    public OrderSagaOrchestrator(OrderSagaRepository sagas, OrderRepository orders, MessagePublisher publisher) {
        this.sagas = sagas;
        this.orders = orders;
        this.publisher = publisher;
    }

    /** Joins the transaction that creates the order. */
    @Transactional
    public void start(Order order) {
        sagas.save(new OrderSaga(order.getId(), RESERVING_STOCK));

        List<Item> items = order.getItems().stream()
                .map(item -> new Item(item.getProductId(), item.getQuantity()))
                .toList();
        publisher.publishAfterCommit(Topics.INVENTORY_COMMANDS, order.getId(),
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
                saga.compensate(RELEASING_STOCK, declined.reason());
                releaseStock(saga);
            }
            case PaymentCancelled cancelled when saga.getState() == CANCELLING_PAYMENT -> {
                saga.moveTo(RELEASING_STOCK);
                releaseStock(saga);
            }
            default -> ignore(saga, reply);
        }
    }

    /**
     * No answer from payment-service. The customer may or may not have been charged, so the payment
     * is cancelled before the stock is released. Phase (c) adds the scheduler that calls this.
     */
    @Transactional
    public void onPaymentTimeout(UUID orderId) {
        OrderSaga saga = sagas.findAndLock(orderId).orElseThrow();
        if (saga.getState() != CHARGING_PAYMENT) {
            return; // the reply arrived just before the timeout did
        }
        saga.compensate(CANCELLING_PAYMENT, "Payment timed out");
        publisher.publishAfterCommit(Topics.PAYMENT_COMMANDS, orderId, new CancelPayment(orderId));
        log.info("Order {}: payment timed out, cancelling it", orderId);
    }

    private void chargePayment(OrderSaga saga, StockReserved reserved) {
        Order order = orders.findById(saga.getOrderId()).orElseThrow();
        order.applyPrices(reserved.items().stream()
                .collect(Collectors.toMap(PricedItem::productId, PricedItem::unitPrice)));
        saga.moveTo(CHARGING_PAYMENT);
        publisher.publishAfterCommit(Topics.PAYMENT_COMMANDS, order.getId(),
                new ChargePayment(order.getId(), order.getTotalAmount()));
    }

    private void releaseStock(OrderSaga saga) {
        publisher.publishAfterCommit(Topics.INVENTORY_COMMANDS, saga.getOrderId(),
                new ReleaseStock(saga.getOrderId()));
        log.info("Order {}: releasing stock because: {}", saga.getOrderId(), saga.getFailureReason());
    }

    private void confirmOrder(OrderSaga saga) {
        orders.findById(saga.getOrderId()).orElseThrow().confirm();
        saga.moveTo(COMPLETED);
        log.info("Order {} is CONFIRMED", saga.getOrderId());
    }

    private void cancelOrder(OrderSaga saga, String reason) {
        orders.findById(saga.getOrderId()).orElseThrow().cancel(reason);
        saga.moveTo(CANCELLED);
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
