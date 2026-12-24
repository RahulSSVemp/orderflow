package dev.orderflow.common.web;

import org.springframework.http.HttpStatus;

/** An error the caller should see, with the HTTP status it maps to. */
public abstract class ApiException extends RuntimeException {

    private final HttpStatus status;

    protected ApiException(HttpStatus status, String message) {
        super(message);
        this.status = status;
    }

    public HttpStatus getStatus() {
        return status;
    }
}
