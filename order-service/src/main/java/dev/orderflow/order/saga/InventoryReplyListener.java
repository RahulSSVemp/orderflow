package dev.orderflow.order.saga;

import dev.orderflow.common.kafka.MessageHeaders;
import dev.orderflow.common.kafka.ProcessedMessages;
import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryReply;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Component
public class InventoryReplyListener {

    private final OrderSagaOrchestrator saga;
    private final ProcessedMessages processed;
    private final JsonMapper json;

    public InventoryReplyListener(OrderSagaOrchestrator saga, ProcessedMessages processed, JsonMapper json) {
        this.saga = saga;
        this.processed = processed;
        this.json = json;
    }

    /** One transaction: the duplicate check, the work, and the outgoing messages all commit together. */
    @Transactional
    @KafkaListener(topics = Topics.INVENTORY_REPLIES)
    public void onMessage(String body, @Header(MessageHeaders.MESSAGE_ID) String messageId) {
        if (!processed.markProcessed(messageId)) {
            return;
        }
        saga.onInventoryReply(json.readValue(body, InventoryReply.class));
    }
}
