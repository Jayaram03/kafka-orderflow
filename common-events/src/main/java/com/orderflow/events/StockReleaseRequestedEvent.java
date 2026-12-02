package com.orderflow.events;

import java.util.UUID;

public record StockReleaseRequestedEvent(UUID eventId, UUID orderId) {
}