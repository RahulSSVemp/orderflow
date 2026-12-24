package dev.orderflow.payment.provider;

import java.math.BigDecimal;

/** The outside company that moves the money. A real one (Stripe, Adyen) would implement this. */
public interface PaymentProvider {

    /**
     * Repeating a call with the same key returns the first result instead of charging again.
     *
     * @throws PaymentProviderException if there is no answer, so the charge may or may not have happened
     */
    ChargeResult charge(String idempotencyKey, BigDecimal amount);

    /** Refunds the charge if there was one. Either way, the key can never be charged afterwards. */
    void cancel(String idempotencyKey);

    /** A decline is a normal answer, not an error, so it is a result and not an exception. */
    record ChargeResult(boolean approved, String declineReason) {

        static ChargeResult approve() {
            return new ChargeResult(true, null);
        }

        static ChargeResult decline(String reason) {
            return new ChargeResult(false, reason);
        }
    }
}
