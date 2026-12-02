package com.orderflow.inventory.domain;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.UUID;

public interface StockReservationRepository extends JpaRepository<StockReservation, UUID> {
    boolean existsByOrderId(UUID orderId);
}