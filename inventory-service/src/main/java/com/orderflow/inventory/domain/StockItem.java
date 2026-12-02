package com.orderflow.inventory.domain;

import jakarta.persistence.*;

@Entity
public class StockItem {
    @Id
    private String productId;
    private int available;

    protected StockItem() { }
    public StockItem(String productId, int available) {
        this.productId = productId;
        this.available = available;
    }
    public String getProductId() { return productId; }
    public int getAvailable() { return available; }
}