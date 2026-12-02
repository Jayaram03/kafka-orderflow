package com.orderflow.events;

import java.time.Instant;
import java.util.UUID;

public record StockResultEvent(UUID eventId, UUID orderId, StockStatus status, Instant processedAt) {
}