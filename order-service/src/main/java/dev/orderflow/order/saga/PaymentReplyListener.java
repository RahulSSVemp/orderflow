package dev.orderflow.order.saga;

import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.PaymentReply;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class PaymentReplyListener {

    private final OrderSagaOrchestrator saga;
    private final JsonMapper json;

    public PaymentReplyListener(OrderSagaOrchestrator saga, JsonMapper json) {
        this.saga = saga;
        this.json = json;
    }

    @KafkaListener(topics = Topics.PAYMENT_REPLIES)
    public void onMessage(String body) {
        saga.onPaymentReply(json.readValue(body, PaymentReply.class));
    }
}
