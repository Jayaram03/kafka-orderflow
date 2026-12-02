package com.orderflow.events;

import java.math.BigDecimal;
import java.util.UUID;

public record PaymentRequestedEvent(UUID eventId, UUID orderId, String customerId, BigDecimal amount) {
}