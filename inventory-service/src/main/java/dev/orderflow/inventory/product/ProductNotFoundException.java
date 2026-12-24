package dev.orderflow.inventory.product;

public class ProductNotFoundException extends RuntimeException {

    public ProductNotFoundException(String id) {
        super("Product " + id + " does not exist");
    }
}
