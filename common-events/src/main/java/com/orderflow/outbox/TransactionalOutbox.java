package com.orderflow.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.events.SagaTopic;
import jakarta.persistence.EntityManager;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

public class TransactionalOutbox {
    private final EntityManager entityManager;
    private final ObjectMapper mapper;
    private final String owner;

    public TransactionalOutbox(EntityManager entityManager, ObjectMapper mapper,
            @Value("${spring.application.name}") String owner) {
        this.entityManager = entityManager;
        this.mapper = mapper;
        this.owner = owner;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(SagaTopic destination, UUID eventId, UUID orderId, Object event) {
        try {
            entityManager.persist(new OutboxMessage(eventId, owner, orderId, destination,
                    mapper.writeValueAsString(event)));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize saga event " + eventId, e);
        }
    }
}