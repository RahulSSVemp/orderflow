package dev.orderflow.payment;

import dev.orderflow.common.messages.PaymentCommand.CancelPayment;
import dev.orderflow.common.messages.PaymentCommand.ChargePayment;
import dev.orderflow.payment.provider.PaymentProvider;
import dev.orderflow.payment.provider.PaymentProvider.ChargeResult;
import org.springframework.stereotype.Service;

/**
 * Deliberately not @Transactional. The provider can be slow, and a transaction around the call
 * would hold a database connection the whole time. So: short transaction, call, short transaction.
 *
 * <p>If the process dies in between, Kafka delivers the command again. The provider is then called
 * with the same idempotency key (the order ID), so the customer is not charged twice.
 */
@Service
public class PaymentService {

    private final PaymentRecords records;
    private final PaymentProvider provider;

    public PaymentService(PaymentRecords records, PaymentProvider provider) {
        this.records = records;
        this.provider = provider;
    }

    public void charge(String messageId, ChargePayment command) {
        if (records.beginCharge(messageId, command.orderId(), command.amount())) {
            ChargeResult result = provider.charge(command.orderId().toString(), command.amount());
            records.finishCharge(messageId, command.orderId(), result);
        }
    }

    /**
     * Always asks the provider, even if we have no record of a charge: when a charge got no answer,
     * only the provider knows whether money moved.
     */
    public void cancel(String messageId, CancelPayment command) {
        provider.cancel(command.orderId().toString());
        records.finishCancel(messageId, command.orderId());
    }
}
