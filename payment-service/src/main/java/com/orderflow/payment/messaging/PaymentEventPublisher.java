package com.orderflow.payment.messaging;

import com.orderflow.events.PaymentResultEvent;
import com.orderflow.events.SagaTopic;
import com.orderflow.outbox.TransactionalOutbox;
import org.springframework.stereotype.Component;

@Component
public class PaymentEventPublisher {

    private final TransactionalOutbox outbox;

    public PaymentEventPublisher(TransactionalOutbox outbox) {
        this.outbox = outbox;
    }

    public void publish(PaymentResultEvent event) {
        outbox.enqueue(SagaTopic.PAYMENT_RESULT, event.eventId(), event.orderId(), event);
    }
}