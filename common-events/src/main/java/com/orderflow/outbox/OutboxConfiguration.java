package com.orderflow.outbox;

import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@Import({ TransactionalOutbox.class, OutboxRelay.class })
public class OutboxConfiguration {
}