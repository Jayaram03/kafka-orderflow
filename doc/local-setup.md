# Local setup and operations

[Overview](../README.md) · [Architecture](architecture.md) · [Contracts and schemas](contracts.md) · [Code and workflows](workflows.md)

## Prerequisites and startup

Use JDK 21, Maven, Docker with the Compose plugin, and `curl`. Run commands from the repository root. Check both `java -version` and `mvn -version`. On macOS, if several JDKs are installed, use `export JAVA_HOME=$(/usr/libexec/java_home -v 21)` and `export PATH="$JAVA_HOME/bin:$PATH"` in each terminal before building or launching.

Compose runs Kafka 4.1.1 at `localhost:9092` and PostgreSQL 16 at `localhost:5433`. The Java services run on the host. Kafka advertises `localhost:9092`, so a Java service in another container cannot use that address without changing its listener setup. The PostgreSQL database and login are described in [database configuration](contracts.md#database-configuration).

1. Start Docker, bring up infrastructure, and package the three services and shared module:

   ```sh
   docker compose up -d --wait
   docker compose ps
   mvn clean package
   ```

  Maven writes jars, compiled classes, and reports to each module's build output directory; these are ignored by Git and can be rebuilt from source. The order service automatically upgrades the old status constraint if it exists. Legacy orders already stuck in `CREATED` are not reconstructed automatically; create a new order to exercise the saga. Stop old app versions before starting the new jars.

2. Run each line in a separate terminal. Start order first and wait for startup before starting payment and inventory. Use the executable jars, not `.jar.original`:

   ```sh
   java -jar order-service/target/order-service-1.0.0.jar
   java -jar payment-service/target/payment-service-1.0.0.jar
   java -jar inventory-service/target/inventory-service-1.0.0.jar
   ```

3. Check health and the topics. Health does not establish that consumers are caught up:

   ```sh
   for port in 8081 8082 8083; do
     curl -fsS "http://localhost:$port/actuator/health"
     printf '\n'
   done
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 --list
   ```

## Exercise the saga

Create an order, copy its returned `id`, and rerun GET until it reaches its terminal status:

```sh
curl -i -sS http://localhost:8081/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"customer-1","productId":"p1","quantity":2,"amount":99.50}'

ORDER_ID='paste-id-here'
curl -fsS "http://localhost:8081/api/orders/$ORDER_ID"
```

Change the JSON to test these cases. Stock figures assume fresh seed data and the examples run in order:

| Case | `customerId` | `productId` | Quantity | Amount | Final status | Database effect |
| --- | --- | --- | --- | --- | --- | --- |
| Success | `customer-1` | `p1` | 2 | 99.50 | `PAID` | `RESERVED`, `SUCCESS`; `p1` falls to 98 |
| Insufficient stock | `customer-1` | `p2` | 6 | 99.50 | `STOCK_REJECTED` | `REJECTED`, no payment; `p2` stays at 5 |
| Business decline | `customer-1` | `p1` | 3 | 50000.01 | `PAYMENT_FAILED` | `RELEASED`, `FAILED`; `p1` returns to 98 |
| Gateway outage | `fail-demo` | `p1` | 4 | 25.00 | `PAYMENT_FAILED` after retries | DLT record, `RELEASED`, `FAILED`; `p1` returns to 98 |

## Inspect and troubleshoot

Trace using the same `ORDER_ID` across order/payment/inventory logs and database rows. Relay logs show `topic`, `partition`, and `offset` for each publication:

```sh
docker compose exec postgres psql -U orderflow -d orderflow \
  -c "SELECT id, status FROM orders WHERE id = '$ORDER_ID';" \
  -c "SELECT status, product_id, quantity FROM stock_reservation WHERE order_id = '$ORDER_ID';" \
  -c "SELECT status, reason FROM payments WHERE order_id = '$ORDER_ID';" \
  -c "SELECT owner, destination, created_at FROM saga_outbox WHERE order_id = '$ORDER_ID';" \
  -c 'SELECT product_id, available FROM stock_item ORDER BY product_id;'

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group inventory-service

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic payment-requests.DLT \
  --from-beginning --max-messages 10 --timeout-ms 5000 \
  --property print.key=true --property print.headers=true
```

The DLT command times out when there are no more records. Use `--group payment-service` or `--group order-service` to inspect the other groups in the group-describe command, not in the DLT consumer. An empty outbox for an order is normal once its events have been acknowledged.

| Symptom | Check |
| --- | --- |
| Startup cannot bind or connect | Check that `9092`, `5433`, and `8081`–`8083` are free for these processes, Compose is healthy, and database credentials match the initialized volume. |
| `CREATED` persists | Check for a queued `ORDER_CREATED` row, then the `orders` topic and inventory group's lag. |
| `PAYMENT_PENDING` persists | Check payment-group lag, the outbox, and the DLT. A DLT record not caused by the known simulator failure may require manual reconciliation. |
| `CANCELLATION_PENDING` persists | Check the release command and inventory logs. Do not manually increment stock while normal compensation may still run. |

## Automated end-to-end verification

After packaging, run `bash tests/saga-e2e.sh`. The [test harness](../tests/saga-e2e.sh) starts disposable Kafka and PostgreSQL containers and separate Java processes, without touching the Compose volumes. It checks success, stock rejection, decline, retries and DLT, duplicate commands, the legacy schema upgrade, and recovery after a broker outage. Default test ports are `19092`, `15433`, and `18081`–`18083`; the script accepts `TEST_KAFKA_PORT`, `TEST_POSTGRES_PORT`, `TEST_ORDER_PORT`, `TEST_PAYMENT_PORT`, and `TEST_INVENTORY_PORT` overrides.

## Local configuration and Git

Use the checked-in [Compose configuration](../docker-compose.yml) and Spring defaults for the demo. For machine-specific settings, use a local Compose override (see the [ignored filenames](../.gitignore)) and pass the base file and then the override with `-f` flags, or pass settings via your shell. Compose's `.env` supplies values for Compose interpolation; the current base file has literal demo defaults, and host-run Java processes do not automatically load `.env`. For a different database, configure PostgreSQL and pass the matching `SPRING_DATASOURCE_*` variables to the host JVMs. If the broker address changes, set `SPRING_KAFKA_BOOTSTRAP_SERVERS` for all three services and keep Kafka's advertised listener reachable from the host.

Kafka records, offsets, and PostgreSQL data are stored in Docker-managed named volumes, not in the repository. Do not commit exports or backups containing local data or credentials. If a real secret was already committed, rotate it; ignore rules do not remove it from Git history.

## Shutdown or reset

Stop the three Java processes with `Ctrl+C`, then run `docker compose down` to stop the infrastructure and retain its named volumes. `docker compose down -v` **deletes local PostgreSQL rows and Kafka records/offsets**. Only use it for an intentional clean demo reset; next startup recreates topics and tables and seeds stock.