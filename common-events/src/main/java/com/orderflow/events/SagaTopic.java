package com.orderflow.events;

public enum SagaTopic {
    ORDER_CREATED("orders", OrderCreatedEvent.class),
    STOCK_RESULT("stock-results", StockResultEvent.class),
    PAYMENT_REQUESTED("payment-requests", PaymentRequestedEvent.class),
    PAYMENT_RESULT("payments", PaymentResultEvent.class),
    STOCK_RELEASE_REQUESTED("stock-release-requests", StockReleaseRequestedEvent.class);

    public final String topic;
    public final Class<?> payloadType;

    SagaTopic(String topic, Class<?> payloadType) {
        this.topic = topic;
        this.payloadType = payloadType;
    }
}