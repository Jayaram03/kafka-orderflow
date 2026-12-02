package com.orderflow.inventory.messaging;

import com.orderflow.events.OrderCreatedEvent;
import com.orderflow.events.StockReleaseRequestedEvent;
import com.orderflow.inventory.service.InventoryService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventsListener {

    private final InventoryService inventoryService;

    public OrderEventsListener(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @KafkaListener(topics = "orders", groupId = "inventory-service")
    public void onOrderCreated(OrderCreatedEvent event) {
        inventoryService.reserve(event);
    }

    @KafkaListener(topics = "stock-release-requests", groupId = "inventory-service")
    public void onStockRelease(StockReleaseRequestedEvent event) {
        inventoryService.release(event);
    }
}