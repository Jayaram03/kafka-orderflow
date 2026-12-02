package com.orderflow.order.messaging;

import com.orderflow.events.PaymentResultEvent;
import com.orderflow.events.StockResultEvent;
import com.orderflow.order.service.OrderService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentResultListener {

    private final OrderService orderService;

    public PaymentResultListener(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(topics = "payments", groupId = "order-service")
    public void onPaymentResult(PaymentResultEvent event) {
        orderService.applyPaymentResult(event);
    }

    @KafkaListener(topics = "stock-results", groupId = "order-service")
    public void onStockResult(StockResultEvent event) {
        orderService.applyStockResult(event);
    }
}