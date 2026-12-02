package com.orderflow.payment.messaging;

import com.orderflow.events.PaymentRequestedEvent;
import com.orderflow.payment.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final PaymentService paymentService;

    public OrderEventsListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaListener(topics = "payment-requests", groupId = "payment-service")
    public void onPaymentRequested(PaymentRequestedEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("Received orderId={} amount={} partition={} offset={}",
                event.orderId(), event.amount(), partition, offset);
        paymentService.process(event);
    }
}