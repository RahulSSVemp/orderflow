package dev.orderflow.inventory.reservation;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** The outcome of one ReserveStock command. Rejections are stored too, so a repeat gets the same answer. */
@Entity
public class Reservation {

    @Id
    private UUID orderId;

    @Enumerated(EnumType.STRING)
    private ReservationStatus status;

    private String rejectReason;
    private Instant createdAt;

    @ElementCollection
    @CollectionTable(name = "reservation_item", joinColumns = @JoinColumn(name = "order_id"))
    private List<ReservationItem> items = new ArrayList<>();

    protected Reservation() {
        // for JPA
    }

    private Reservation(UUID orderId, ReservationStatus status, String rejectReason, List<ReservationItem> items) {
        this.orderId = orderId;
        this.status = status;
        this.rejectReason = rejectReason;
        this.items = new ArrayList<>(items);
        this.createdAt = Instant.now();
    }

    static Reservation reserved(UUID orderId, List<ReservationItem> items) {
        return new Reservation(orderId, ReservationStatus.RESERVED, null, items);
    }

    static Reservation rejected(UUID orderId, String reason) {
        return new Reservation(orderId, ReservationStatus.REJECTED, reason, List.of());
    }

    public UUID getOrderId() {
        return orderId;
    }

    public ReservationStatus getStatus() {
        return status;
    }

    public String getRejectReason() {
        return rejectReason;
    }

    public List<ReservationItem> getItems() {
        return items;
    }
}
