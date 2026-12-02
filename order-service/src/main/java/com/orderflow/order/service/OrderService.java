package com.orderflow.order.service;

import com.orderflow.events.PaymentResultEvent;
import com.orderflow.events.PaymentStatus;
import com.orderflow.order.api.CreateOrderRequest;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderRepository;
import com.orderflow.order.messaging.OrderEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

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
    public void applyPaymentResult(PaymentResultEvent event) {
        orderRepository.findById(event.orderId()).ifPresentOrElse(order -> {
            if (event.status() == PaymentStatus.SUCCESS) {
                order.markPaid();
            } else {
                order.markPaymentFailed();
            }
        }, () -> log.warn("Payment result for unknown orderId={}", event.orderId()));
    }
}