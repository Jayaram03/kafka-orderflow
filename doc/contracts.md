# API contracts and schemas

[Overview](../README.md) · [Architecture](architecture.md) · [Code and workflows](workflows.md) · [Local setup](local-setup.md)

## Order HTTP API

Base URL: `http://localhost:8081`. The order service is the only service with business endpoints. All three expose `/actuator/health` on their own ports.

| Method and route | Success | Client errors |
| --- | --- | --- |
| `POST /api/orders` | `201 Created` with a `CREATED` response; order and initial outbox row committed, not necessarily published to Kafka yet | `400` for invalid input or malformed JSON |
| `GET /api/orders/{id}` | `200 OK` with the latest committed state | `400` for malformed UUID; `404` for an unknown valid UUID |

Send `Content-Type: application/json` with a request like:

```json
{"customerId":"customer-1","productId":"p1","quantity":2,"amount":99.50}
```

Customer and product IDs must be nonblank. Quantity is an integer of at least `1`. Amount is a required decimal of at least `0.01`, with at most 17 integer digits and two fractional digits. The caller supplies the amount; there is no product pricing or currency field. Stock availability is evaluated asynchronously. POST has no idempotency key, so retrying it can create a separate order.

Both endpoints return this shape:

```json
{"id":"f8d47108-5a29-4855-a615-609d1bee58ee","customerId":"customer-1","productId":"p1","quantity":2,"amount":99.50,"status":"CREATED"}
```

| Status | Meaning |
| --- | --- |
| `CREATED` | Order accepted; waiting for inventory |
| `PAYMENT_PENDING` | Stock reserved; waiting for payment result |
| `CANCELLATION_PENDING` | Payment reported failure; waiting for stock release |
| `PAID` | Terminal success; reserved stock stays deducted |
| `STOCK_REJECTED` | Terminal failure; inventory rejected the reservation and no payment was requested |
| `PAYMENT_FAILED` | Terminal failure; inventory confirmed the reservation was released |

An immediate GET can already see a later state; intermediate states are not guaranteed to be observable by polling. The response omits internal timestamps, reservation status, and payment reason. Errors use Spring Boot default handling.

## Kafka event contracts

Normal records use the order UUID string as Kafka key and a JSON value, with `__TypeId__` identifying the event class in [common-events](../common-events/). All payloads have `eventId` and `orderId` UUID strings. `eventId` identifies a publication; `orderId` ties together the saga and its per-service idempotency guards. With the default Spring Kafka JSON serializer, `Instant` fields on the wire are numeric Unix timestamps in seconds with fractional precision.

| Topic | Event | Fields besides `eventId` and `orderId` |
| --- | --- | --- |
| `orders` | `OrderCreatedEvent` | `customerId`, `productId`, `quantity`, `amount`, `createdAt` |
| `stock-results` | `StockResultEvent` | `status`: `RESERVED`, `REJECTED`, or `RELEASED`; `processedAt` |
| `payment-requests` | `PaymentRequestedEvent` | `customerId`, `amount` |
| `payments` | `PaymentResultEvent` | `status`: `SUCCESS` or `FAILED`; `reason` (nullable); `processedAt` |
| `stock-release-requests` | `StockReleaseRequestedEvent` | None; inventory uses the saved reservation to determine product and quantity |
| `payment-requests.DLT` | Original payment request or raw value if deserialization failed | Recovery headers identify the source record and exception. Not a saga result. |

## Database configuration

The three services use `jdbc:postgresql://localhost:5433/orderflow` and local credentials `orderflow` / `orderflow123`. Compose maps host `5433` to PostgreSQL 16 port `5432` and persists data in `postgres_data`. Override with `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, and `SPRING_DATASOURCE_PASSWORD` if needed. These settings do not change roles in an existing database.

Shared defaults are versioned in the [order](../order-service/src/main/resources/application.yml), [inventory](../inventory-service/src/main/resources/application.yml), and [payment](../payment-service/src/main/resources/application.yml) configs. See [local configuration](local-setup.md#local-configuration-and-git) for overrides. The demo credentials are not for shared or production deployments.

Hibernate runs `ddl-auto: update` in all services. Order also runs an [idempotent SQL initializer](../order-service/src/main/resources/order-saga-schema.sql) before Hibernate to replace the previous demo's `orders_status_check` constraint when present. New installations let Hibernate create the tables. The migration does not replay orders created before the saga feature. Inventory seeds `p1=100` and `p2=5` only if no stock rows exist at startup.

## PostgreSQL schema

```mermaid
erDiagram
    ORDERS ||..o| PAYMENTS : "matches by order_id"
    ORDERS ||..o| STOCK_RESERVATION : "matches by order_id"
    STOCK_ITEM o|..o{ STOCK_RESERVATION : "matches by product_id"
    ORDERS ||..o{ SAGA_OUTBOX : "correlates by order_id"
    ORDERS {
        uuid id PK
        string customer_id
        string product_id
        integer quantity
        decimal amount
        string status
        timestamp created_at
    }
    PAYMENTS {
        uuid id PK
        uuid order_id UK
        decimal amount
        string status
        string reason
        timestamp created_at
    }
    STOCK_RESERVATION {
        uuid id PK
        uuid order_id UK
        string product_id
        integer quantity
        string status
    }
    STOCK_ITEM {
        string product_id PK
        integer available
    }
    SAGA_OUTBOX {
        uuid id PK
        uuid order_id
        string owner
        string destination
        text payload
        timestamp created_at
    }
```

Relationships in the diagram are logical, not declared foreign keys. A rejected reservation can reference an unknown product. Payment and reservation uniqueness on `order_id` allows at most one of each for an order. Order and payment amounts use `numeric(19,2)`. Outbox IDs are event IDs; the table is indexed by `owner, created_at` and holds pending delivery, not a saga audit history. Its acknowledged rows are deleted.