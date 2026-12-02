# Kafka OrderFlow

Kafka OrderFlow is a local demo of an **inventory-first saga** with Java 21, Spring Boot, Apache Kafka, and PostgreSQL. A `POST` commits a new order and returns `201` without waiting for inventory or payment. Kafka drives the subsequent steps; `GET` reports the latest committed order status.

Inventory reserves stock before payment can start. Insufficient stock ends the order in `STOCK_REJECTED` without charging. Successful simulated payment ends in `PAID`. If payment definitely fails, inventory restores the reserved quantity before the order reaches `PAYMENT_FAILED`. A transactional outbox queues events durably in PostgreSQL before a relay sends them to Kafka.

| Module | Responsibility |
| --- | --- |
| [order-service](order-service/) | Order REST API on port `8081`, saga state machine, and Kafka commands |
| [inventory-service](inventory-service/) | Reserves and restores stock; publishes reservation outcomes. HTTP health on `8083`. |
| [payment-service](payment-service/) | Processes simulated payments after reservation; publishes results and handles retries/DLT. HTTP health on `8082`. |
| [common-events](common-events/) | Shared Kafka contracts and transactional outbox; not a runnable service |

## Get started

Start Kafka and PostgreSQL using [Docker Compose](docker-compose.yml), build all modules from the repository root with `mvn clean package`, and launch the three Spring Boot services on the host. See the [local setup guide](doc/local-setup.md) for exact commands, a smoke test, debugging, and cleanup.

## What goes in Git

Commit the shared [Compose configuration](docker-compose.yml), Maven POMs, Java source, shared Spring configuration, schema initializer, [tests](tests/), and [docs](doc/). They let another developer build and run the same demo. The [ignore rules](.gitignore) keep Maven output, IDE metadata, local overrides, logs, and local environment files out of the repo. Commit example environment files only with placeholder values. Never commit real credentials; the checked-in database credentials are disposable local demo defaults.

## Documentation

| Guide | Covers |
| --- | --- |
| [Architecture and design](doc/architecture.md) | Component and deployment diagrams, Kafka producers and consumers, partitions, offsets, and delivery guarantees |
| [API and schemas](doc/contracts.md) | REST and Kafka contracts, PostgreSQL configuration, and an entity-relationship diagram |
| [End-to-end workflows](doc/workflows.md) | Implemented state machine, code walkthrough, success, retries, and stock compensation |
| [Local setup and operations](doc/local-setup.md) | Prerequisites, startup, smoke test, inspection, and shutdown |