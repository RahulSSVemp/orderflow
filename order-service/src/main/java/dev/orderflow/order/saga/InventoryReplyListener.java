package dev.orderflow.order.saga;

import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryReply;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class InventoryReplyListener {

    private final OrderSagaOrchestrator saga;
    private final JsonMapper json;

    public InventoryReplyListener(OrderSagaOrchestrator saga, JsonMapper json) {
        this.saga = saga;
        this.json = json;
    }

    @KafkaListener(topics = Topics.INVENTORY_REPLIES)
    public void onMessage(String body) {
        saga.onInventoryReply(json.readValue(body, InventoryReply.class));
    }
}
