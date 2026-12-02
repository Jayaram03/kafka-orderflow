package com.orderflow.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.context.annotation.Import;
import com.orderflow.outbox.OutboxConfiguration;
import com.orderflow.outbox.SagaConsumerRetryConfiguration;

@SpringBootApplication
@EntityScan({ "com.orderflow.order.domain", "com.orderflow.outbox" })
@Import({ OutboxConfiguration.class, SagaConsumerRetryConfiguration.class })
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}