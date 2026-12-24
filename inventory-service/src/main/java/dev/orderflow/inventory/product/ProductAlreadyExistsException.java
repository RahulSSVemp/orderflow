package dev.orderflow.inventory.product;

import dev.orderflow.common.web.ApiException;
import org.springframework.http.HttpStatus;

public class ProductAlreadyExistsException extends ApiException {

    public ProductAlreadyExistsException(String id) {
        super(HttpStatus.CONFLICT, "Product " + id + " already exists");
    }
}
