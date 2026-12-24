package dev.orderflow.common.kafka;

public final class Topics {

    public static final String INVENTORY_COMMANDS = "inventory.commands";
    public static final String INVENTORY_REPLIES = "inventory.replies";

    /** Messages are keyed by order ID, so one order always stays on one partition, in order. */
    public static final int PARTITIONS = 3;

    private Topics() {
    }
}
