package dev.orderflow.order.saga;

import dev.orderflow.common.kafka.MessagePublisher;
import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryCommand.Item;
import dev.orderflow.common.messages.InventoryCommand.ReserveStock;
import dev.orderflow.common.messages.InventoryReply;
import dev.orderflow.common.messages.InventoryReply.PricedItem;
import dev.orderflow.common.messages.InventoryReply.StockRejected;
import dev.orderflow.common.messages.InventoryReply.StockReserved;
import dev.orderflow.order.Order;
import dev.orderflow.order.OrderRepository;
import java.util.List;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The order process in one place: which command to send, and what each reply leads to.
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
        sagas.save(new OrderSaga(order.getId(), SagaState.RESERVING_STOCK));

        List<Item> items = order.getItems().stream()
                .map(item -> new Item(item.getProductId(), item.getQuantity()))
                .toList();
        publisher.publishAfterCommit(Topics.INVENTORY_COMMANDS, order.getId(),
                new ReserveStock(order.getId(), items));
    }

    @Transactional
    public void onInventoryReply(InventoryReply reply) {
        OrderSaga saga = sagas.findById(reply.orderId()).orElseThrow();

        // Kafka can deliver a reply twice. Only the state that waits for a reply may act on it.
        if (saga.getState() != SagaState.RESERVING_STOCK) {
            log.info("Ignoring {} for order {}: saga is already {}",
                    reply.getClass().getSimpleName(), reply.orderId(), saga.getState());
            return;
        }

        Order order = orders.findById(reply.orderId()).orElseThrow();
        switch (reply) {
            case StockReserved reserved -> {
                order.applyPrices(reserved.items().stream()
                        .collect(Collectors.toMap(PricedItem::productId, PricedItem::unitPrice)));
                // Phase (b) charges the payment here instead of confirming straight away.
                order.confirm();
                saga.moveTo(SagaState.COMPLETED);
            }
            case StockRejected rejected -> {
                order.cancel(rejected.reason());
                saga.moveTo(SagaState.CANCELLED);
            }
        }
        log.info("Order {} is now {}", order.getId(), order.getStatus());
    }
}
