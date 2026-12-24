package dev.orderflow.order.api;

import dev.orderflow.order.Order;
import dev.orderflow.order.OrderStatus;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** An order without its items, so a list does not need an extra query for every order. */
public record OrderSummary(UUID id, String customerId, OrderStatus status, BigDecimal totalAmount,
                           String cancellationReason, Instant createdAt) {

    public static OrderSummary from(Order order) {
        return new OrderSummary(order.getId(), order.getCustomerId(), order.getStatus(), order.getTotalAmount(),
                order.getCancellationReason(), order.getCreatedAt());
    }
}
