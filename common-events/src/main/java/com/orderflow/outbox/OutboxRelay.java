package com.orderflow.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.persistence.EntityManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private final EntityManager entityManager;
    private final ObjectMapper mapper;
    private final String owner;
    private final KafkaTemplate<String, Object> kafka;
    private final TransactionTemplate transaction;

    public OutboxRelay(EntityManager entityManager, ObjectMapper mapper,
            @Value("${spring.application.name}") String owner, KafkaTemplate<String, Object> kafka,
            TransactionTemplate transaction) {
        this.entityManager = entityManager;
        this.mapper = mapper;
        this.owner = owner;
        this.kafka = kafka;
        this.transaction = transaction;
    }

    @Scheduled(fixedDelayString = "${orderflow.outbox.poll-interval-ms:500}")
    public void relay() {
        try {
            for (int i = 0; i < 50 && Boolean.TRUE.equals(transaction.execute(status -> sendNext())); i++) {
                // Drain a bounded number of rows per poll, each in its own transaction.
            }
        } catch (RuntimeException e) {
            log.warn("Outbox relay for {} will retry: {}", owner, e.toString());
        }
    }

    private boolean sendNext() {
        List<?> rows = entityManager.createNativeQuery("""
                SELECT * FROM saga_outbox WHERE owner = :owner
                ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
                """, OutboxMessage.class).setParameter("owner", owner).getResultList();
        if (rows.isEmpty())
            return false;

        OutboxMessage row = (OutboxMessage) rows.getFirst();
        try {
            var destination = row.destination();
            Object value = mapper.readValue(row.payload(), destination.payloadType);
            var metadata = kafka.send(destination.topic, row.orderId().toString(), value)
                    .get(12, TimeUnit.SECONDS).getRecordMetadata();
            entityManager.remove(row);
            log.info("Sent eventId={} orderId={} topic={} partition={} offset={}",
                    row.id(), row.orderId(), metadata.topic(), metadata.partition(), metadata.offset());
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted relaying event " + row.id(), e);
        } catch (JsonProcessingException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Cannot relay event " + row.id(), e);
        }
    }
}