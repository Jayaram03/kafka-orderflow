package com.orderflow.order.api;

import jakarta.validation.constraints.*;
import java.math.BigDecimal;

public record CreateOrderRequest(
                @NotBlank String customerId,
                @NotBlank String productId,
                @Min(1) int quantity,
                @NotNull @DecimalMin("0.01") @Digits(integer = 17, fraction = 2) BigDecimal amount) {
}