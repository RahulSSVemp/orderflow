package dev.orderflow.common.correlation;

import org.slf4j.MDC;

/**
 * One ID that follows an order through every service, so all its log lines can be found together.
 * It travels as an HTTP header, then as a Kafka header, and is kept in the logging context (MDC).
 */
public final class CorrelationId {

    public static final String HTTP_HEADER = "X-Correlation-Id";
    public static final String KAFKA_HEADER = "correlationId";
    private static final String MDC_KEY = "correlationId";

    private CorrelationId() {
    }

    /** Null when the current work did not start from a request or a message. */
    public static String current() {
        return MDC.get(MDC_KEY);
    }

    /** Use in try-with-resources: log lines inside the block carry the ID. */
    public static MDC.MDCCloseable use(String correlationId) {
        return MDC.putCloseable(MDC_KEY, correlationId);
    }

    static void clear() {
        MDC.remove(MDC_KEY);
    }
}
