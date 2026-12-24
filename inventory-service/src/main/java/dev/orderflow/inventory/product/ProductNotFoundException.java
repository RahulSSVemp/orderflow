package dev.orderflow.inventory.product;

import dev.orderflow.common.web.ApiException;
import org.springframework.http.HttpStatus;

public class ProductNotFoundException extends ApiException {

    public ProductNotFoundException(String id) {
        super(HttpStatus.NOT_FOUND, "Product " + id + " does not exist");
    }
}
