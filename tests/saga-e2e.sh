#!/usr/bin/env bash
# Run after mvn clean package. Uses isolated containers and host ports, not Compose data.
set -euo pipefail
cd "$(dirname "$0")/.."

kafka_port=${TEST_KAFKA_PORT:-19092}
db_port=${TEST_POSTGRES_PORT:-15433}
order_port=${TEST_ORDER_PORT:-18081}
payment_port=${TEST_PAYMENT_PORT:-18082}
inventory_port=${TEST_INVENTORY_PORT:-18083}
work=$(mktemp -d)
kafka=''
db=''
pids=()
cleanup() {
    code=$?
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    wait || true
    if [[ -n "$kafka" ]]; then docker rm -f -v "$kafka" >/dev/null || true; fi
    if [[ -n "$db" ]]; then docker rm -f -v "$db" >/dev/null || true; fi
    if [[ "$code" -ne 0 ]]; then
        printf 'Saga test failed; startup and service logs are in %s\n' "$work" >&2
    else
        rm -rf "$work"
    fi
}
trap cleanup EXIT

wait_until() {
    for ((attempt=0; attempt<90; attempt++)); do
        if "$@"; then return; fi
        sleep 1
    done
    printf 'Timed out waiting for %s\n' "$*" >&2
    return 1
}

db=$(docker run --rm -d -p "127.0.0.1:$db_port:5432" \
    -e POSTGRES_DB=orderflow -e POSTGRES_USER=orderflow -e POSTGRES_PASSWORD=orderflow123 postgres:16)
kafka=$(docker run -d -p "127.0.0.1:$kafka_port:$kafka_port" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=PLAINTEXT://:$kafka_port,CONTROLLER://:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:$kafka_port" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_NUM_PARTITIONS=3 apache/kafka:4.1.1)

sql() { docker exec "$db" psql -X -U orderflow -d orderflow -qAt -v ON_ERROR_STOP=1 -c "$1"; }
broker_ready() {
    docker exec "$kafka" /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server "localhost:$kafka_port" --list >/dev/null 2>&1
}
wait_until docker exec "$db" pg_isready -h 127.0.0.1 -U orderflow -d orderflow
wait_until broker_ready

# Exercise startup against the previous enum constraint, not just an empty schema.
sql "CREATE TABLE orders (id uuid PRIMARY KEY, customer_id varchar(255) NOT NULL,
    product_id varchar(255) NOT NULL, quantity integer NOT NULL, amount numeric(19,2) NOT NULL,
    status varchar(255) NOT NULL CHECK (status IN ('CREATED','PAID','PAYMENT_FAILED')),
    created_at timestamp with time zone NOT NULL);"

launch() {
    local service=$1 port=$2
    "${JAVA_HOME:+$JAVA_HOME/bin/}java" -jar "$service/target/$service-1.0.0.jar" \
        --server.port="$port" --spring.datasource.url="jdbc:postgresql://localhost:$db_port/orderflow" \
        --spring.kafka.bootstrap-servers="localhost:$kafka_port" >"$work/$service.log" 2>&1 &
    pids+=("$!")
    wait_until curl -fs -o /dev/null "http://localhost:$port/actuator/health"
}
launch order-service "$order_port"
launch inventory-service "$inventory_port"
launch payment-service "$payment_port"

base="http://localhost:$order_port/api/orders"
post() {
    curl -fsS -H 'Content-Type: application/json' -d "{\"customerId\":\"$1\",\"productId\":\"$2\",\"quantity\":$3,\"amount\":$4}" "$base" |
        sed -En 's/.*"id":"([0-9a-f-]{36})".*/\1/p' | grep -E '^[0-9a-f-]{36}$'
}
is_status() { curl -fsS "$base/$1" | grep -q "\"status\":\"$2\""; }
check() {
    local actual
    actual=$(sql "$2")
    if [[ "$actual" != "$1" ]]; then
        printf 'Expected %s, got %s for %s\n' "$1" "$actual" "$2" >&2
        return 1
    fi
}
stock() { check "$1" "SELECT available FROM stock_item WHERE product_id='p1'"; }
reservation() { check "$2" "SELECT status FROM stock_reservation WHERE order_id='$1'"; }
payment() { check "$2" "SELECT status FROM payments WHERE order_id='$1'"; }

paid=$(post normal p1 2 99.50)
wait_until is_status "$paid" PAID
stock 98
reservation "$paid" RESERVED
payment "$paid" SUCCESS

rejected=$(post normal p2 6 99.50)
wait_until is_status "$rejected" STOCK_REJECTED
reservation "$rejected" REJECTED
check 0 "SELECT count(*) FROM payments WHERE order_id='$rejected'"

declined=$(post normal p1 3 50000.01)
wait_until is_status "$declined" PAYMENT_FAILED
stock 98
reservation "$declined" RELEASED
payment "$declined" FAILED

unavailable=$(post fail-test p1 4 25.00)
wait_until is_status "$unavailable" PAYMENT_FAILED
reservation "$unavailable" RELEASED
stock 98
check 'Gateway unavailable after retries (not charged)' "SELECT reason FROM payments WHERE order_id='$unavailable'"
docker exec "$kafka" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server "localhost:$kafka_port" --topic payment-requests.DLT \
    --from-beginning --max-messages 1 --timeout-ms 10000 | grep "$unavailable"

# Deliver duplicate commands and wait for both groups to commit through them.
publish() {
    printf '__TypeId__:com.orderflow.events.%s\t%s\t%s\n' "$2" "$3" "$4" |
        docker exec -i "$kafka" /opt/kafka/bin/kafka-console-producer.sh \
            --bootstrap-server "localhost:$kafka_port" --topic "$1" \
            --property parse.headers=true --property parse.key=true
}
group_caught_up() {
    docker exec "$kafka" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "localhost:$kafka_port" \
        --describe --group "$1" 2>/dev/null |
        awk -v topic="$2" '$2 == topic && $5 ~ /^[0-9]+$/ && $5 > 0 {seen=1; if ($4 != $5 || $6 != 0) bad=1} END {exit !seen || bad}'
}
event_id=10000000-0000-4000-8000-000000000001
publish stock-release-requests StockReleaseRequestedEvent "$declined" "{\"eventId\":\"$event_id\",\"orderId\":\"$declined\"}"
publish payment-requests PaymentRequestedEvent "$paid" "{\"eventId\":\"$event_id\",\"orderId\":\"$paid\",\"customerId\":\"normal\",\"amount\":99.50}"
wait_until group_caught_up inventory-service stock-release-requests
wait_until group_caught_up payment-service payment-requests
stock 98
check 1 "SELECT count(*) FROM payments WHERE order_id='$paid'"
is_status "$paid" PAID
is_status "$declined" PAYMENT_FAILED

docker stop "$kafka" >/dev/null
delayed=$(post normal p1 1 1.00)
is_status "$delayed" CREATED
check 1 "SELECT count(*) FROM saga_outbox WHERE order_id='$delayed' AND destination='ORDER_CREATED'"
docker start "$kafka" >/dev/null
wait_until broker_ready
wait_until is_status "$delayed" PAID
stock 97
printf 'Saga verified: success, rejection, decline, exhausted retries/DLT, duplicates, legacy constraint, and broker recovery.\n'