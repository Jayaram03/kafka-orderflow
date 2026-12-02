package com.orderflow.inventory.domain;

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
    private String status;   // RESERVED or REJECTED

    protected StockReservation() { }
    public StockReservation(UUID orderId, String productId, int quantity, String status) {
        this.orderId = orderId;
        this.productId = productId;
        this.quantity = quantity;
        this.status = status;
    }
}