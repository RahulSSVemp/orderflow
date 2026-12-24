package dev.orderflow.order;

import dev.orderflow.common.web.ApiException;
import java.util.UUID;
import org.springframework.http.HttpStatus;

public class OrderNotFoundException extends ApiException {

    public OrderNotFoundException(UUID orderId) {
        super(HttpStatus.NOT_FOUND, "Order " + orderId + " does not exist");
    }
}
