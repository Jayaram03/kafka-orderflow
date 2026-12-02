package com.orderflow.order.api;

import com.orderflow.order.domain.Order;
import java.math.BigDecimal;
import java.util.UUID;

public record OrderResponse(UUID id, String customerId, String productId,
                            int quantity, BigDecimal amount, String status) {
    public static OrderResponse from(Order o) {
        return new OrderResponse(o.getId(), o.getCustomerId(), o.getProductId(),
                o.getQuantity(), o.getAmount(), o.getStatus().name());
    }
}