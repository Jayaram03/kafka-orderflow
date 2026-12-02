package com.orderflow.order.service;

import com.orderflow.events.PaymentResultEvent;
import com.orderflow.events.PaymentStatus;
import com.orderflow.events.StockResultEvent;
import com.orderflow.order.api.CreateOrderRequest;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderRepository;
import com.orderflow.order.messaging.OrderEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import static com.orderflow.order.domain.OrderStatus.*;

@Service
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventPublisher publisher;
    private final Logger log = LoggerFactory.getLogger(OrderService.class);

    public OrderService(OrderRepository orderRepository, OrderEventPublisher publisher) {
        this.orderRepository = orderRepository;
        this.publisher = publisher;
    }

    @Transactional
    public Order createOrder(CreateOrderRequest r) {
        Order order = orderRepository.save(
                new Order(r.customerId(), r.productId(), r.quantity(), r.amount()));
        publisher.publishOrderCreated(order);
        return order;
    }

    @Transactional
    public void applyStockResult(StockResultEvent event) {
        orderRepository.lockById(event.orderId()).ifPresentOrElse(order -> {
            switch (event.status()) {
                case RESERVED -> {
                    if (order.transition(CREATED, PAYMENT_PENDING)) {
                        publisher.requestPayment(order);
                    }
                }
                case REJECTED -> order.transition(CREATED, STOCK_REJECTED);
                case RELEASED -> order.transition(CANCELLATION_PENDING, PAYMENT_FAILED);
            }
        }, () -> log.warn("Stock result for unknown orderId={}", event.orderId()));
    }

    @Transactional
    public void applyPaymentResult(PaymentResultEvent event) {
        orderRepository.lockById(event.orderId()).ifPresentOrElse(order -> {
            if (event.status() == PaymentStatus.SUCCESS) {
                order.transition(PAYMENT_PENDING, PAID);
            } else if (event.status() == PaymentStatus.FAILED
                    && order.transition(PAYMENT_PENDING, CANCELLATION_PENDING)) {
                publisher.requestStockRelease(order);
            }
        }, () -> log.warn("Payment result for unknown orderId={}", event.orderId()));
    }
}