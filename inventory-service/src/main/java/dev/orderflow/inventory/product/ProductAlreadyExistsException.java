package dev.orderflow.inventory.product;

public class ProductAlreadyExistsException extends RuntimeException {

    public ProductAlreadyExistsException(String id) {
        super("Product " + id + " already exists");
    }
}
