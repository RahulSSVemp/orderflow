package dev.orderflow.payment;

import dev.orderflow.common.kafka.MessageHeaders;
import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.PaymentCommand;
import dev.orderflow.common.messages.PaymentCommand.CancelPayment;
import dev.orderflow.common.messages.PaymentCommand.ChargePayment;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class PaymentCommandListener {

    private final PaymentService payments;
    private final JsonMapper json;

    public PaymentCommandListener(PaymentService payments, JsonMapper json) {
        this.payments = payments;
        this.json = json;
    }

    @KafkaListener(topics = Topics.PAYMENT_COMMANDS)
    public void onMessage(String body, @Header(MessageHeaders.MESSAGE_ID) String messageId) {
        switch (json.readValue(body, PaymentCommand.class)) {
            case ChargePayment command -> payments.charge(messageId, command);
            case CancelPayment command -> payments.cancel(messageId, command);
        }
    }
}
