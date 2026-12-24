package dev.orderflow.inventory.product;

import java.math.BigDecimal;

public record ProductWithStock(String id, String name, BigDecimal price, int available) {
}
