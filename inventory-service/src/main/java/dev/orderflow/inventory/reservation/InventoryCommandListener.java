package dev.orderflow.inventory.reservation;

import dev.orderflow.common.kafka.MessageHeaders;
import dev.orderflow.common.kafka.ProcessedMessages;
import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryCommand;
import dev.orderflow.common.messages.InventoryCommand.ReleaseStock;
import dev.orderflow.common.messages.InventoryCommand.ReserveStock;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Component
public class InventoryCommandListener {

    private final ReservationService reservations;
    private final ProcessedMessages processed;
    private final JsonMapper json;

    public InventoryCommandListener(ReservationService reservations, ProcessedMessages processed, JsonMapper json) {
        this.reservations = reservations;
        this.processed = processed;
        this.json = json;
    }

    /** One transaction: the duplicate check, the work, and the outgoing messages all commit together. */
    @Transactional
    @KafkaListener(topics = Topics.INVENTORY_COMMANDS)
    public void onMessage(String body, @Header(MessageHeaders.MESSAGE_ID) String messageId) {
        if (!processed.markProcessed(messageId)) {
            return;
        }
        switch (json.readValue(body, InventoryCommand.class)) {
            case ReserveStock command -> reservations.reserve(command);
            case ReleaseStock command -> reservations.release(command);
        }
    }
}
