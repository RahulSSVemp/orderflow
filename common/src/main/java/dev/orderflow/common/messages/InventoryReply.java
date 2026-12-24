package dev.orderflow.common.messages;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/** Messages inventory-service sends back to order-service. */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = InventoryReply.StockReserved.class, name = "StockReserved"),
        @JsonSubTypes.Type(value = InventoryReply.StockRejected.class, name = "StockRejected"),
        @JsonSubTypes.Type(value = InventoryReply.StockReleased.class, name = "StockReleased")
})
public sealed interface InventoryReply {

    UUID orderId();

    /** Inventory owns prices, so the reply tells order-service what each item costs. */
    record StockReserved(UUID orderId, List<PricedItem> items) implements InventoryReply {
    }

    record StockRejected(UUID orderId, String reason) implements InventoryReply {
    }

    record StockReleased(UUID orderId) implements InventoryReply {
    }

    record PricedItem(String productId, int quantity, BigDecimal unitPrice) {
    }
}
