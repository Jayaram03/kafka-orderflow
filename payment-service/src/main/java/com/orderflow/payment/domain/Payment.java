package com.orderflow.payment.domain;

import com.orderflow.events.PaymentStatus;
import jakarta.persistence.*;
        import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payments")
public class Payment {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "order_id", nullable = false, unique = true)
    private UUID orderId;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentStatus status;

    private String reason;
    private Instant createdAt = Instant.now();

    protected Payment() { }
    public Payment(UUID orderId, BigDecimal amount, PaymentStatus status, String reason) {
        this.orderId = orderId;
        this.amount = amount;
        this.status = status;
        this.reason = reason;
    }
}