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
        @JsonSubTypes.Type(value = InventoryCommand.ReserveStock.class, name = "ReserveStock")
})
public sealed interface InventoryCommand {

    UUID orderId();

    record ReserveStock(UUID orderId, List<Item> items) implements InventoryCommand {
    }

    record Item(String productId, int quantity) {
    }
}
