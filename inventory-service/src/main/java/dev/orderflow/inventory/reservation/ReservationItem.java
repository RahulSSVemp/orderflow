package dev.orderflow.inventory.reservation;

import jakarta.persistence.Embeddable;
import java.math.BigDecimal;

@Embeddable
public record ReservationItem(String productId, int quantity, BigDecimal unitPrice) {
}
