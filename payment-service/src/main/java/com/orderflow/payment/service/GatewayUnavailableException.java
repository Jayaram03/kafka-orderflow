package com.orderflow.payment.service;

/** The local simulator raises this before any charge can occur. */
public class GatewayUnavailableException extends RuntimeException {
    public GatewayUnavailableException() {
        super("Payment gateway unavailable before charge (simulated)");
    }
}