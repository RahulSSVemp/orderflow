package dev.orderflow.inventory.product;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Version;

@Entity
public class Stock {

    @Id
    private String productId;

    private int available;

    /**
     * Hibernate adds "WHERE version = ?" to every update. If another transaction changed the row
     * first, no row matches, this transaction rolls back, and the message is tried again.
     */
    @Version
    private Long version;

    protected Stock() {
        // for JPA
    }

    public Stock(String productId, int available) {
        this.productId = productId;
        this.available = available;
    }

    public boolean has(int quantity) {
        return available >= quantity;
    }

    public void take(int quantity) {
        if (!has(quantity)) {
            throw new IllegalStateException("Not enough stock of " + productId);
        }
        available -= quantity;
    }

    public void giveBack(int quantity) {
        available += quantity;
    }

    public String getProductId() {
        return productId;
    }

    public int getAvailable() {
        return available;
    }
}
