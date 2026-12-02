package com.orderflow.order.messaging;

import com.orderflow.events.OrderCreatedEvent;
import com.orderflow.order.domain.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import java.util.UUID;

@Component
public class OrderEventPublisher {

    public static final String ORDERS_TOPIC = "orders";
    private static final Logger log = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public OrderEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishOrderCreated(Order order) {
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(), order.getId(), order.getCustomerId(), order.getProductId(),
                order.getQuantity(), order.getAmount(), order.getCreatedAt());

        String key = order.getId().toString();

        kafkaTemplate.send(ORDERS_TOPIC, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish OrderCreatedEvent orderId={}", key, ex);
                    } else {
                        log.info("Published OrderCreatedEvent orderId={} partition={} offset={}",
                                key, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                    }
                });
    }
}