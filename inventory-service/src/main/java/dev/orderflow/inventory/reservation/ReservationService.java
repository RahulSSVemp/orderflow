package dev.orderflow.inventory.reservation;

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
import dev.orderflow.inventory.product.Product;
import dev.orderflow.inventory.product.ProductRepository;
import dev.orderflow.inventory.product.Stock;
import dev.orderflow.inventory.product.StockRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);

    private final ReservationRepository reservations;
    private final ProductRepository products;
    private final StockRepository stock;
    private final MessagePublisher publisher;

    public ReservationService(ReservationRepository reservations, ProductRepository products,
                              StockRepository stock, MessagePublisher publisher) {
        this.reservations = reservations;
        this.products = products;
        this.stock = stock;
        this.publisher = publisher;
    }

    /** All or nothing: either every item is reserved, or no stock changes at all. */
    @Transactional
    public void reserve(ReserveStock command) {
        // Kafka can deliver a command twice. If this order was already handled, only repeat the reply.
        Reservation reservation = reservations.findById(command.orderId())
                .orElseGet(() -> reservations.save(decide(command)));

        publisher.publishAfterCommit(Topics.INVENTORY_REPLIES, command.orderId(), toReply(reservation));
        log.info("Order {}: {}", command.orderId(), reservation.getStatus());
    }

    /** Gives the stock back once, however often the command arrives. */
    @Transactional
    public void release(ReleaseStock command) {
        Reservation reservation = reservations.findById(command.orderId())
                .orElseGet(() -> reservations.save(Reservation.releasedBeforeReserving(command.orderId())));

        if (reservation.getStatus() == ReservationStatus.RESERVED) {
            giveBack(reservation.getItems());
        }
        reservation.markReleased();

        publisher.publishAfterCommit(Topics.INVENTORY_REPLIES, command.orderId(), toReply(reservation));
        log.info("Order {}: {}", command.orderId(), reservation.getStatus());
    }

    private void giveBack(List<ReservationItem> items) {
        Map<String, Integer> quantityById = items.stream()
                .collect(Collectors.toMap(ReservationItem::productId, ReservationItem::quantity));
        stock.findAllById(quantityById.keySet())
                .forEach(itemStock -> itemStock.giveBack(quantityById.get(itemStock.getProductId())));
    }

    private Reservation decide(ReserveStock command) {
        List<String> productIds = command.items().stream().map(Item::productId).toList();
        Map<String, Product> productById = products.findAllById(productIds).stream()
                .collect(Collectors.toMap(Product::getId, Function.identity()));
        Map<String, Stock> stockById = stock.findAllById(productIds).stream()
                .collect(Collectors.toMap(Stock::getProductId, Function.identity()));

        // First check every item, then change stock, so a rejection leaves nothing to undo.
        for (Item item : command.items()) {
            Stock itemStock = stockById.get(item.productId());
            if (itemStock == null) {
                return Reservation.rejected(command.orderId(), "Unknown product: " + item.productId());
            }
            if (!itemStock.has(item.quantity())) {
                return Reservation.rejected(command.orderId(), "Not enough stock: " + item.productId());
            }
        }

        List<ReservationItem> reserved = new ArrayList<>();
        for (Item item : command.items()) {
            stockById.get(item.productId()).take(item.quantity());
            reserved.add(new ReservationItem(item.productId(), item.quantity(),
                    productById.get(item.productId()).getPrice()));
        }
        return Reservation.reserved(command.orderId(), reserved);
    }

    private InventoryReply toReply(Reservation reservation) {
        return switch (reservation.getStatus()) {
            case RESERVED -> new StockReserved(reservation.getOrderId(), reservation.getItems().stream()
                    .map(item -> new PricedItem(item.productId(), item.quantity(), item.unitPrice()))
                    .toList());
            case REJECTED -> new StockRejected(reservation.getOrderId(), reservation.getRejectReason());
            case RELEASED -> new StockReleased(reservation.getOrderId());
        };
    }
}
