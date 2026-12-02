package com.orderflow.inventory.service;

import com.orderflow.events.OrderCreatedEvent;
import com.orderflow.inventory.domain.*;
        import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);
    private final StockItemRepository stockRepo;
    private final StockReservationRepository reservationRepo;

    public InventoryService(StockItemRepository stockRepo, StockReservationRepository reservationRepo) {
        this.stockRepo = stockRepo;
        this.reservationRepo = reservationRepo;
    }

    @Transactional
    public void reserve(OrderCreatedEvent e) {
        if (reservationRepo.existsByOrderId(e.orderId())) {
            log.info("Duplicate event ignored orderId={}", e.orderId());
            return;
        }
        int updated = stockRepo.reserve(e.productId(), e.quantity());
        String status = updated == 1 ? "RESERVED" : "REJECTED";
        reservationRepo.save(new StockReservation(e.orderId(), e.productId(), e.quantity(), status));
        log.info("Stock {} for orderId={} product={} qty={}", status, e.orderId(), e.productId(), e.quantity());
    }
}