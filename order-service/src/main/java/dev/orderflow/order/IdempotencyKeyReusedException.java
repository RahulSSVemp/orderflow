package dev.orderflow.order;

import dev.orderflow.common.web.ApiException;
import org.springframework.http.HttpStatus;

public class IdempotencyKeyReusedException extends ApiException {

    public IdempotencyKeyReusedException() {
        super(HttpStatus.UNPROCESSABLE_CONTENT, "This Idempotency-Key was already used for a different request");
    }
}
