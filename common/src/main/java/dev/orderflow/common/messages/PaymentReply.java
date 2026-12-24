package dev.orderflow.common.messages;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.util.UUID;

/** Messages payment-service sends back to order-service. */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = PaymentReply.PaymentCharged.class, name = "PaymentCharged"),
        @JsonSubTypes.Type(value = PaymentReply.PaymentDeclined.class, name = "PaymentDeclined"),
        @JsonSubTypes.Type(value = PaymentReply.PaymentCancelled.class, name = "PaymentCancelled")
})
public sealed interface PaymentReply {

    UUID orderId();

    record PaymentCharged(UUID orderId) implements PaymentReply {
    }

    record PaymentDeclined(UUID orderId, String reason) implements PaymentReply {
    }

    record PaymentCancelled(UUID orderId) implements PaymentReply {
    }
}
