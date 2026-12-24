package dev.orderflow.payment;

/** PENDING means the provider's answer is not known yet: it may or may not have charged. */
public enum PaymentStatus {
    PENDING, CHARGED, DECLINED, CANCELLED
}
