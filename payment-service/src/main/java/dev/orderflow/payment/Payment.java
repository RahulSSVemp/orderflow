package dev.orderflow.payment;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
public class Payment {

    @Id
    private UUID orderId;

    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    private PaymentStatus status;

    private String declineReason;
    private Instant createdAt;

    protected Payment() {
        // for JPA
    }

    private Payment(UUID orderId, BigDecimal amount, PaymentStatus status) {
        this.orderId = orderId;
        this.amount = amount;
        this.status = status;
        this.createdAt = Instant.now();
    }

    static Payment pending(UUID orderId, BigDecimal amount) {
        return new Payment(orderId, amount, PaymentStatus.PENDING);
    }

    /** The marker left when CancelPayment arrives first, so a later ChargePayment does nothing. */
    static Payment cancelledBeforeCharging(UUID orderId) {
        return new Payment(orderId, null, PaymentStatus.CANCELLED);
    }

    void markCharged() {
        this.status = PaymentStatus.CHARGED;
    }

    void markDeclined(String reason) {
        this.status = PaymentStatus.DECLINED;
        this.declineReason = reason;
    }

    void markCancelled() {
        this.status = PaymentStatus.CANCELLED;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public String getDeclineReason() {
        return declineReason;
    }
}
