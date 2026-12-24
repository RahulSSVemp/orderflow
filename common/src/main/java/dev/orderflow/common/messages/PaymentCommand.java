package dev.orderflow.common.messages;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.math.BigDecimal;
import java.util.UUID;

/** Messages order-service sends to payment-service. */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = PaymentCommand.ChargePayment.class, name = "ChargePayment"),
        @JsonSubTypes.Type(value = PaymentCommand.CancelPayment.class, name = "CancelPayment")
})
public sealed interface PaymentCommand {

    UUID orderId();

    record ChargePayment(UUID orderId, BigDecimal amount) implements PaymentCommand {
    }

    /** "Make sure this order is not charged": refunds a charge that happened, blocks one that has not. */
    record CancelPayment(UUID orderId) implements PaymentCommand {
    }
}
