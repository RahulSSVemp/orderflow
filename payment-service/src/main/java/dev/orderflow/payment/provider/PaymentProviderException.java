package dev.orderflow.payment.provider;

/** A technical failure. Worth retrying, unlike a decline. */
public class PaymentProviderException extends RuntimeException {

    public PaymentProviderException(String message) {
        super(message);
    }
}
