package dev.orderflow.order.saga;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param stepTimeout              how long a step may wait for its reply
 * @param maxCompensationAttempts  how often an undo command is sent again before a person must look
 */
@ConfigurationProperties("saga")
public record SagaProperties(Duration stepTimeout, int maxCompensationAttempts) {
}
