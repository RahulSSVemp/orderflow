package dev.orderflow.payment;

import dev.orderflow.common.kafka.MessagePublisher;
import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.PaymentReply;
import dev.orderflow.common.messages.PaymentReply.PaymentCancelled;
import dev.orderflow.common.messages.PaymentReply.PaymentCharged;
import dev.orderflow.common.messages.PaymentReply.PaymentDeclined;
import dev.orderflow.payment.provider.PaymentProvider.ChargeResult;
import java.math.BigDecimal;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** The short database transactions around a provider call. See PaymentService for why they are separate. */
@Service
public class PaymentRecords {

    private static final Logger log = LoggerFactory.getLogger(PaymentRecords.class);

    private final PaymentRepository payments;
    private final MessagePublisher publisher;

    public PaymentRecords(PaymentRepository payments, MessagePublisher publisher) {
        this.payments = payments;
        this.publisher = publisher;
    }

    /**
     * Returns true if the provider should be called. If the outcome is already known,
     * the command is a repeat (or was cancelled), so only the reply is sent again.
     */
    @Transactional
    public boolean beginCharge(UUID orderId, BigDecimal amount) {
        Payment payment = payments.findAndLock(orderId)
                .orElseGet(() -> payments.save(Payment.pending(orderId, amount)));
        if (payment.getStatus() == PaymentStatus.PENDING) {
            return true;
        }
        publishOutcome(payment);
        return false;
    }

    @Transactional
    public void finishCharge(UUID orderId, ChargeResult result) {
        Payment payment = payments.findAndLock(orderId).orElseThrow();
        // Still PENDING unless a cancel got in while the provider was being called. The cancel wins.
        if (payment.getStatus() == PaymentStatus.PENDING) {
            if (result.approved()) {
                payment.markCharged();
            } else {
                payment.markDeclined(result.declineReason());
            }
        }
        publishOutcome(payment);
    }

    @Transactional
    public void finishCancel(UUID orderId) {
        Payment payment = payments.findAndLock(orderId)
                .orElseGet(() -> payments.save(Payment.cancelledBeforeCharging(orderId)));
        payment.markCancelled();
        publishOutcome(payment);
    }

    private void publishOutcome(Payment payment) {
        UUID orderId = payment.getOrderId();
        PaymentReply reply = switch (payment.getStatus()) {
            case CHARGED -> new PaymentCharged(orderId);
            case DECLINED -> new PaymentDeclined(orderId, payment.getDeclineReason());
            case CANCELLED -> new PaymentCancelled(orderId);
            case PENDING -> throw new IllegalStateException("Payment for order " + orderId + " has no outcome yet");
        };
        publisher.publishAfterCommit(Topics.PAYMENT_REPLIES, orderId, reply);
        log.info("Order {}: payment {}", orderId, payment.getStatus());
    }
}
