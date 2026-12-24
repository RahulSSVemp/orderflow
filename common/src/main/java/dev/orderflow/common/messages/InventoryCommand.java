package dev.orderflow.common.messages;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.util.List;
import java.util.UUID;

/**
 * Messages order-service sends to inventory-service.
 * The JSON carries a "type" field, so one topic can hold several message types.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = InventoryCommand.ReserveStock.class, name = "ReserveStock"),
        @JsonSubTypes.Type(value = InventoryCommand.ReleaseStock.class, name = "ReleaseStock")
})
public sealed interface InventoryCommand {

    UUID orderId();

    record ReserveStock(UUID orderId, List<Item> items) implements InventoryCommand {
    }

    /** Undoes ReserveStock. Safe to send whether or not the stock was ever reserved. */
    record ReleaseStock(UUID orderId) implements InventoryCommand {
    }

    record Item(String productId, int quantity) {
    }
}
