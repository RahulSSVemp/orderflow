package dev.orderflow.payment;

import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.PaymentCommand;
import dev.orderflow.common.messages.PaymentCommand.CancelPayment;
import dev.orderflow.common.messages.PaymentCommand.ChargePayment;
import org.springframework.kafka.annotation.KafkaListener;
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
    public void onMessage(String body) {
        switch (json.readValue(body, PaymentCommand.class)) {
            case ChargePayment command -> payments.charge(command);
            case CancelPayment command -> payments.cancel(command);
        }
    }
}
