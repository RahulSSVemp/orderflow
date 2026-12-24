package dev.orderflow.inventory.reservation;

import dev.orderflow.common.kafka.Topics;
import dev.orderflow.common.messages.InventoryCommand;
import dev.orderflow.common.messages.InventoryCommand.ReleaseStock;
import dev.orderflow.common.messages.InventoryCommand.ReserveStock;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class InventoryCommandListener {

    private final ReservationService reservations;
    private final JsonMapper json;

    public InventoryCommandListener(ReservationService reservations, JsonMapper json) {
        this.reservations = reservations;
        this.json = json;
    }

    @KafkaListener(topics = Topics.INVENTORY_COMMANDS)
    public void onMessage(String body) {
        switch (json.readValue(body, InventoryCommand.class)) {
            case ReserveStock command -> reservations.reserve(command);
            case ReleaseStock command -> reservations.release(command);
        }
    }
}
