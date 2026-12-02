package com.orderflow.inventory.service;

import com.orderflow.events.*;
import com.orderflow.inventory.domain.*;
import com.orderflow.outbox.TransactionalOutbox;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);
    private final StockItemRepository stockRepo;
    private final StockReservationRepository reservationRepo;
    private final TransactionalOutbox outbox;

    public InventoryService(StockItemRepository stockRepo, StockReservationRepository reservationRepo,
            TransactionalOutbox outbox) {
        this.stockRepo = stockRepo;
        this.reservationRepo = reservationRepo;
        this.outbox = outbox;
    }

    @Transactional
    public void reserve(OrderCreatedEvent e) {
        if (e.quantity() < 1)
            throw new IllegalArgumentException("Quantity must be positive");
        if (reservationRepo.existsByOrderId(e.orderId())) {
            log.info("Duplicate event ignored orderId={}", e.orderId());
            return;
        }
        int updated = stockRepo.reserve(e.productId(), e.quantity());
        StockStatus status = updated == 1 ? StockStatus.RESERVED : StockStatus.REJECTED;
        reservationRepo.save(new StockReservation(e.orderId(), e.productId(), e.quantity(), status));
        enqueueResult(e.orderId(), status);
        log.info("Stock {} for orderId={} product={} qty={}", status, e.orderId(), e.productId(), e.quantity());
    }

    @Transactional
    public void release(StockReleaseRequestedEvent event) {
        StockReservation reservation = reservationRepo.lockByOrderId(event.orderId())
                .orElseThrow(() -> new IllegalStateException("No reservation for order " + event.orderId()));
        if (!reservation.markReleased())
            return;
        if (stockRepo.release(reservation.productId(), reservation.quantity()) != 1) {
            throw new IllegalStateException("Stock item missing for order " + event.orderId());
        }
        enqueueResult(event.orderId(), StockStatus.RELEASED);
        log.info("Stock RELEASED for orderId={}", event.orderId());
    }

    private void enqueueResult(UUID orderId, StockStatus status) {
        UUID eventId = UUID.randomUUID();
        outbox.enqueue(SagaTopic.STOCK_RESULT, eventId, orderId,
                new StockResultEvent(eventId, orderId, status, Instant.now()));
    }
}