# Saga code and workflows

[Overview](../README.md) · [Architecture](architecture.md) · [Contracts and schemas](contracts.md) · [Local setup](local-setup.md)

## Order state machine

```mermaid
stateDiagram-v2
    [*] --> CREATED: Valid POST
    CREATED --> STOCK_REJECTED: Stock rejected
    CREATED --> PAYMENT_PENDING: Stock reserved
    PAYMENT_PENDING --> PAID: Payment succeeded
    PAYMENT_PENDING --> CANCELLATION_PENDING: Payment failed
    CANCELLATION_PENDING --> PAYMENT_FAILED: Stock released
    STOCK_REJECTED --> [*]
    PAID --> [*]
    PAYMENT_FAILED --> [*]
```

One order row is the saga state. Consumers lock it before applying a result. An out-of-phase or duplicate result does not move the order or create another command. The order can enter `PAID` only after a reservation moved it to `PAYMENT_PENDING`, and can enter `PAYMENT_FAILED` only after inventory reports release. A stock rejection never triggers a charge.

## Request-to-completion sequence

```mermaid
sequenceDiagram
    actor Client
    participant O as Order coordinator
    participant I as Inventory
    participant P as Payment simulator
    Client->>O: POST /api/orders
    Note over O: Commit CREATED and OrderCreatedEvent outbox row
    O-->>Client: HTTP 201 - CREATED
    O-)I: orders / OrderCreatedEvent
    Note over I: Commit reservation decision and result outbox row
    I-)O: stock-results / StockResultEvent
    alt Stock rejected
        Note over O: Commit STOCK_REJECTED, no payment command
    else Stock reserved
        Note over O: Commit PAYMENT_PENDING and payment command
        O-)P: payment-requests / PaymentRequestedEvent
        Note over P: Commit payment row and result outbox row
        P-)O: payments / PaymentResultEvent
        alt Payment success
            Note over O: Commit PAID
        else Known payment failure
            Note over O: Commit CANCELLATION_PENDING and release command
            O-)I: stock-release-requests / StockReleaseRequestedEvent
            Note over I: Restore stock, mark RELEASED, queue result
            I-)O: stock-results / RELEASED
            Note over O: Commit PAYMENT_FAILED
        end
    end
    Client->>O: GET /api/orders/{id}
    O-->>Client: Latest committed status
```

Async arrows represent Kafka records from the outbox relay; HTTP only connects the client to the order service. Consumers can advance before the client receives `201`; the POST body still reflects the newly created order.

## Code walkthrough

1. **Create the order.** [OrderController](../order-service/src/main/java/com/orderflow/order/api/OrderController.java) validates the request. [OrderService](../order-service/src/main/java/com/orderflow/order/service/OrderService.java) saves the order and uses [OrderEventPublisher](../order-service/src/main/java/com/orderflow/order/messaging/OrderEventPublisher.java) to queue `OrderCreatedEvent` in the same transaction. The publisher queues events; the relay actually sends them.
2. **Reserve stock.** The [inventory listener](../inventory-service/src/main/java/com/orderflow/inventory/messaging/OrderEventsListener.java) calls [InventoryService](../inventory-service/src/main/java/com/orderflow/inventory/service/InventoryService.java). Once per order, a conditional update decrements stock only when enough units exist. The service records `RESERVED` or `REJECTED` and queues a stock result in the same transaction. Unknown products are rejected.
3. **Request payment.** The [order result listener](../order-service/src/main/java/com/orderflow/order/messaging/PaymentResultListener.java) routes both result topics into `OrderService`. `RESERVED` changes `CREATED` to `PAYMENT_PENDING` and queues a `PaymentRequestedEvent` with the stored customer and amount. `REJECTED` ends in `STOCK_REJECTED` with no outgoing payment event.
4. **Process payment.** The [payment listener](../payment-service/src/main/java/com/orderflow/payment/messaging/OrderEventsListener.java) only consumes `payment-requests`. [PaymentService](../payment-service/src/main/java/com/orderflow/payment/service/PaymentService.java) checks for an existing payment, then simulates a charge. An amount of `50000.00` or less succeeds; more is declined with `Amount exceeds limit`. Customer IDs starting with `fail-` simulate a pre-charge outage before the amount rule. A normal result writes the payment row and uses [PaymentEventPublisher](../payment-service/src/main/java/com/orderflow/payment/messaging/PaymentEventPublisher.java) to queue the result atomically.
5. **Confirm or compensate.** `SUCCESS` moves `PAYMENT_PENDING` to `PAID`. `FAILED` moves it to `CANCELLATION_PENDING` and queues a release. Inventory locks the reservation, restores stock only if it was `RESERVED`, sets `RELEASED`, and queues that result atomically. Once order receives `RELEASED`, it changes `CANCELLATION_PENDING` to `PAYMENT_FAILED`. No refund occurs: there was no successful charge in this branch.

## Retries, dead letters, and recovery

| Failure | Behavior |
| --- | --- |
| Broker cannot accept a normal outgoing event | The [outbox relay](../common-events/src/main/java/com/orderflow/outbox/OutboxRelay.java) keeps the unsent row, retries, and deletes only after broker acknowledgment. Status stays pending until the next result arrives. |
| `fail-` simulated gateway outage | [Payment error handling](../payment-service/src/main/java/com/orderflow/payment/config/KafkaErrorHandlingConfig.java) tries delivery once plus three retries, with waits of roughly 1, 2, and 4 seconds. It sends the original record to the same partition number in `payment-requests.DLT`, then records and queues `FAILED` with reason `Gateway unavailable after retries (not charged)`. This is safe only because the simulator throws before any possible charge. |
| Other exhausted payment failures or malformed payment events | They are quarantined on the same DLT without fabricating a payment outcome. Non-retryable failures such as deserialization errors can bypass retries. If there is a known affected order, it can remain `PAYMENT_PENDING` until reviewed and safely recovered. There is no automatic DLT consumer. |
| Retryable order/inventory listener failure | Retry after roughly one second without an attempt limit. Valid work is not intentionally dropped, but poison records may block progress in the affected listener. Fatal records are logged and skipped by the default recoverer; no custom DLT for these groups. |
| Compensation cannot finish | The order remains `CANCELLATION_PENDING`; retryable inventory errors do not commit the release or emit a release result. |
| Redelivery after a broker or JVM crash | A unique reservation/payment per order, row-level locks on transitions/releases, and status guards prevent duplicate business changes. Delivery itself remains at least once on normal successfully relayed paths. |

DLT publication and the simulator's failure result are not one transaction. If recovery fails while persisting the result after a successful DLT publish, the record can be retried and appear in the DLT more than once. Treat DLT records as diagnostic evidence, not as instructions to refund, release stock, or retry a real charge without checking its outcome.

## Trace an order across services

| Latest order state | Check next |
| --- | --- |
| `CREATED` | Look for `ORDER_CREATED` in the outbox or the keyed record on `orders`. If inventory already wrote a reservation, check `stock-results` and the order consumer's lag. |
| `PAYMENT_PENDING` | Check `payment-requests` and the payment row. If payment already recorded an outcome, follow `payments`; if the request exhausted retries, inspect `payment-requests.DLT`. |
| `CANCELLATION_PENDING` | Follow `stock-release-requests` to the inventory listener, then look for a `RELEASED` reservation and the corresponding event on `stock-results`. |

For example, after a decline the stock release may commit just before inventory's consumer offset is saved. If the command is delivered again, inventory sees the reservation is already `RELEASED` and does not add the units back a second time. The release result was queued in the same transaction as the first stock update, so the duplicate command does not need to publish it again. Use the [inspection commands](local-setup.md#inspect-and-troubleshoot) to follow the same `orderId` in the API, database, and Kafka logs.