package com.orderflow.inventory.domain;

import com.orderflow.events.StockStatus;
import jakarta.persistence.*;
import java.util.UUID;

@Entity
public class StockReservation {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "order_id", nullable = false, unique = true)
    private UUID orderId;

    private String productId;
    private int quantity;
    private String status;

    protected StockReservation() {
    }

    public StockReservation(UUID orderId, String productId, int quantity, StockStatus status) {
        this.orderId = orderId;
        this.productId = productId;
        this.quantity = quantity;
        this.status = status.name();
    }

    public String productId() {
        return productId;
    }

    public int quantity() {
        return quantity;
    }

    public boolean markReleased() {
        if (!StockStatus.RESERVED.name().equals(status))
            return false;
        status = StockStatus.RELEASED.name();
        return true;
    }
}