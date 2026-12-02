package com.orderflow.payment.service;

import com.orderflow.events.*;
import com.orderflow.payment.domain.*;
import com.orderflow.payment.messaging.PaymentEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    private static final BigDecimal LIMIT = new BigDecimal("50000");

    private final PaymentRepository paymentRepository;
    private final PaymentEventPublisher publisher;

    public PaymentService(PaymentRepository paymentRepository, PaymentEventPublisher publisher) {
        this.paymentRepository = paymentRepository;
        this.publisher = publisher;
    }

    @Transactional
    public void process(PaymentRequestedEvent event) {
        if (paymentRepository.existsByOrderId(event.orderId())) {
            log.info("Duplicate event ignored orderId={}", event.orderId());
            return;
        }

        // Simulated infrastructure failure: a technical error, so we THROW and let
        // retry/DLT handle it
        if (event.customerId().startsWith("fail-")) {
            throw new GatewayUnavailableException();
        }

        // Business outcome: a decline is NOT an error, it is a normal result we publish
        // as an event
        PaymentStatus status = PaymentStatus.SUCCESS;
        String reason = null;
        if (event.amount().compareTo(LIMIT) > 0) {
            status = PaymentStatus.FAILED;
            reason = "Amount exceeds limit";
        }

        recordResult(event, status, reason);
    }

    @Transactional
    public void recordUnavailable(PaymentRequestedEvent event) {
        if (!paymentRepository.existsByOrderId(event.orderId())) {
            recordResult(event, PaymentStatus.FAILED, "Gateway unavailable after retries (not charged)");
        }
    }

    private void recordResult(PaymentRequestedEvent event, PaymentStatus status, String reason) {
        paymentRepository.save(new Payment(event.orderId(), event.amount(), status, reason));
        publisher.publish(new PaymentResultEvent(UUID.randomUUID(), event.orderId(), status, reason, Instant.now()));
        log.info("Payment {} for orderId={}", status, event.orderId());
    }
}