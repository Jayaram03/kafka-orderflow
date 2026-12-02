package com.orderflow.order.messaging;

import com.orderflow.events.OrderCreatedEvent;
import com.orderflow.events.PaymentRequestedEvent;
import com.orderflow.events.StockReleaseRequestedEvent;
import com.orderflow.order.domain.Order;
import com.orderflow.outbox.TransactionalOutbox;
import org.springframework.stereotype.Component;

import java.util.UUID;

import static com.orderflow.events.SagaTopic.*;

@Component
public class OrderEventPublisher {
    private final TransactionalOutbox outbox;

    public OrderEventPublisher(TransactionalOutbox outbox) {
        this.outbox = outbox;
    }

    public void publishOrderCreated(Order order) {
        var event = new OrderCreatedEvent(UUID.randomUUID(), order.getId(), order.getCustomerId(),
                order.getProductId(), order.getQuantity(), order.getAmount(), order.getCreatedAt());
        outbox.enqueue(ORDER_CREATED, event.eventId(), event.orderId(), event);
    }

    public void requestPayment(Order order) {
        var event = new PaymentRequestedEvent(UUID.randomUUID(), order.getId(), order.getCustomerId(),
                order.getAmount());
        outbox.enqueue(PAYMENT_REQUESTED, event.eventId(), event.orderId(), event);
    }

    public void requestStockRelease(Order order) {
        var event = new StockReleaseRequestedEvent(UUID.randomUUID(), order.getId());
        outbox.enqueue(STOCK_RELEASE_REQUESTED, event.eventId(), event.orderId(), event);
    }
}