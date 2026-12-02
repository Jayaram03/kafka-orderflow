package com.orderflow.outbox;

import com.orderflow.events.SagaTopic;
import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "saga_outbox", indexes = @Index(name = "saga_outbox_owner_idx", columnList = "owner,created_at"))
public class OutboxMessage {
    @Id
    private UUID id;

    @Column(nullable = false)
    private String owner;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaTopic destination;

    @Column(nullable = false, columnDefinition = "text")
    private String payload;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected OutboxMessage() {
    }

    OutboxMessage(UUID id, String owner, UUID orderId, SagaTopic destination, String payload) {
        this.id = id;
        this.owner = owner;
        this.orderId = orderId;
        this.destination = destination;
        this.payload = payload;
        this.createdAt = Instant.now();
    }

    UUID id() {
        return id;
    }

    UUID orderId() {
        return orderId;
    }

    SagaTopic destination() {
        return destination;
    }

    String payload() {
        return payload;
    }
}