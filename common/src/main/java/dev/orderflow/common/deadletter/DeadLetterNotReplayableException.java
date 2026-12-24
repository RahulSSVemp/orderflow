package dev.orderflow.common.deadletter;

import dev.orderflow.common.web.ApiException;
import org.springframework.http.HttpStatus;

public class DeadLetterNotReplayableException extends ApiException {

    public DeadLetterNotReplayableException(long id) {
        super(HttpStatus.CONFLICT, "Dead letter " + id + " does not exist or was already replayed");
    }
}
