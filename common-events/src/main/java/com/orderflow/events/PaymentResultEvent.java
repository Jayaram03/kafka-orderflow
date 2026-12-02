package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

public record PaymentResultEvent(
        UUID eventId,
        UUID orderId,
        PaymentStatus status,
        String reason,
        Instant processedAt) {
}