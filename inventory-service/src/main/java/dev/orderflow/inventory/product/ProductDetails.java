package dev.orderflow.inventory.product;

import java.math.BigDecimal;

/** What the API returns and what the cache stores. Stock is left out on purpose: it changes with every order. */
public record ProductDetails(String id, String name, BigDecimal price) {

    static ProductDetails from(Product product) {
        return new ProductDetails(product.getId(), product.getName(), product.getPrice());
    }
}
