package com.orderflow.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.context.annotation.Import;
import com.orderflow.outbox.OutboxConfiguration;

@SpringBootApplication
@EntityScan({ "com.orderflow.payment.domain", "com.orderflow.outbox" })
@Import(OutboxConfiguration.class)
public class PaymentServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}