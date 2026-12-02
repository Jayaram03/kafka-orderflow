# Architecture and design

[Overview](../README.md) · [Contracts and schemas](contracts.md) · [Code and workflows](workflows.md) · [Local setup](local-setup.md)

## Runtime components

```mermaid
flowchart LR
    Client -->|POST and GET| O[Order service - saga coordinator]
    O -->|OrderCreatedEvent| I[Inventory service]
    I -->|StockResultEvent| O
    O -->|PaymentRequestedEvent| P[Payment service]
    P -->|PaymentResultEvent| O
    O -->|StockReleaseRequestedEvent| I
    P -->|Technical recovery| DLT[(payment-requests.DLT)]
```

All event arrows go through Kafka, not direct HTTP. This is **orchestration via asynchronous commands and replies**: order owns saga progress and decides when to request payment or release. Inventory and payment own their local transactions. No distributed transaction spans these services; a later failure can trigger a new compensating transaction rather than rolling back earlier commits.

```mermaid
flowchart LR
    Client[HTTP client]
    subgraph Host[Host JVMs]
        O[Order :8081]
        P[Payment :8082]
        I[Inventory :8083]
    end
    subgraph Compose[Docker Compose]
        K[Kafka broker and KRaft controller]
        DB[PostgreSQL: orderflow]
        K --- KV[(kafka_data)]
        DB --- DV[(postgres_data)]
    end
    Client --> O
    O & P & I <-->|Kafka via localhost:9092| K
    O & P & I -->|JDBC via localhost:5433| DB
```

Tables are logically owned by services but use one PostgreSQL database and login in the demo. No service updates another service's business tables. Kafka owns consumer group offsets separately from PostgreSQL.

The host endpoints in the diagram are what the Java services connect to, not a network access restriction. The checked-in Compose port mappings do not explicitly bind to loopback, and Kafka uses plaintext. Run this demo on a trusted development machine; see [local configuration](local-setup.md#local-configuration-and-git) for machine-specific overrides.

## Kafka topology

| Topic | Producer | Consumer group |
| --- | --- | --- |
| `orders` | Order | `inventory-service` |
| `stock-results` | Inventory | `order-service` |
| `payment-requests` | Order | `payment-service` |
| `payments` | Payment | `order-service` |
| `stock-release-requests` | Order | `inventory-service` |
| `payment-requests.DLT` | Payment listener error recoverer | None configured |

The order service declares the five saga topics; payment declares its DLT. Each has three partitions and one replica. All normal records use the order UUID string as the partition key. Kafka preserves log order within a partition, not across topics. Within a group a partition has at most one active consumer; more group members than partitions do not increase that topic's parallelism. Committing a group offset does not move another group's offset.

## Producer: transaction, outbox, broker

1. A business method writes local state and calls `TransactionalOutbox.enqueue()` in the **same JPA transaction**. The outbox uses mandatory transaction propagation. If the transaction rolls back, neither change becomes visible.
2. Each service runs `OutboxRelay` every 500 ms by default. It selects only rows matching its application name, locks one with PostgreSQL `FOR UPDATE SKIP LOCKED`, reconstructs the event from stored JSON, and sends via `KafkaTemplate` with the order ID as key. The Kafka serializers encode the string key and JSON value with a type header. The ordinary HTTP path never waits for Kafka.
3. The relay waits for the broker acknowledgment and removes the row on success. A send failure leaves the row for retry. `acks: all` waits for in-sync replicas, not for anyone to consume the message, and adds no redundancy with one replica. Producers enable Kafka idempotence; that does not prevent duplicate application publications if the broker acknowledges before the outbox delete commits.

## Consumer: polling, transactions, offsets

1. A Spring Kafka container polls assigned partitions. `ErrorHandlingDeserializer` delegates to the JSON deserializer, which resolves trusted classes in `com.orderflow.events` from the Kafka type header. The container dispatches to the topic's `@KafkaListener`.
2. Each listener calls a transactional service. `ack-mode: record` commits the next offset after successful handling, not before the JPA transaction commits. A crash between those commits can redeliver the record.
3. The order coordinator locks its row and accepts only transitions allowed from the current status. Inventory and payment check for an existing row keyed by `orderId`, backed by unique constraints. Compensation locks the reservation row and releases only `RESERVED` stock. These guards plus the outbox provide repeat-safe business changes, not Kafka or end-to-end exactly-once delivery.

`earliest` is used only when a group has no valid committed offset. An ordinary restart resumes from the committed position. Correlate logs across topics with `orderId`; the `eventId` identifies a particular message and stays the same when the outbox retries it.

## Limits of this demo

There is no real payment gateway, refund flow, automatic DLT replay, schema registry, or production authentication/TLS setup. A generic payment failure is quarantined, not treated as proof the customer was never charged. There is no automated provider reconciliation or expiry timer. A bad outbox row can delay other sends for that owner until fixed; the simple relay waits for acknowledgment while holding a row lock. For production, add monitoring, schema migrations, retention/replay controls, a redundant Kafka deployment, and real provider idempotency/reconciliation.