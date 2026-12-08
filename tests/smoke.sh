#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
project="shopflow-smoke-$$"
export PAYMENTS_AUTHORIZE_500_PERCENT=0
export PAYMENTS_LATENCY_P50_MS=250 PAYMENTS_LATENCY_P99_MS=800
export GATEWAY_PORT=0
export GATEWAY_AUTH_RATE_LIMIT=10000
export PAYMENTS_DUPLICATE_CALLBACK_PERCENT=100
export RABBITMQ_UI_PORT=0 JAEGER_UI_PORT=0 PROMETHEUS_PORT=0
export PAYMENTS_MOCK_DECLINE_AUTHORIZATION=0 PAYMENTS_MOCK_DECLINE_CAPTURE=0 PAYMENTS_CAPTURE_TIMEOUT_PERCENT=0
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://jaeger:4318/v1/traces

compose() {
  docker compose --env-file /dev/null -p "$project" "$@"
}

cleanup() {
  local status=$?
  if (( status != 0 )); then
    compose logs --tail=30 orders-worker catalog-worker payments-worker notifications-worker >&2 || true
  fi
  compose down --volumes >/dev/null 2>&1 || true
}
trap cleanup EXIT

sql() {
  local database=$1
  shift
  compose exec -T postgres psql -X -U shopflow_admin -d "$database" -v ON_ERROR_STOP=1 "$@"
}

create_order() {
  compose exec -T orders python - "$1" "$2" <<'PY'
import sys

import httpx

key, quantity = sys.argv[1:]
credentials = {"username": key, "password": "smoke-fixture-password"}
with httpx.Client(timeout=10, trust_env=False) as client:
    registered = client.post("http://gateway:8000/auth/register", json=credentials)
    assert registered.status_code == 201, registered.text
    login = client.post("http://gateway:8000/auth/login", json=credentials)
    login.raise_for_status()
    token = login.json()["access_token"]
    order = client.post(
        "http://gateway:8000/orders",
        headers={"Authorization": f"Bearer {token}", "Idempotency-Key": key},
        json={
            "items": [{"product_id": 1, "quantity": int(quantity)}],
            "latitude": 0,
            "longitude": 0,
        },
    )
    assert order.status_code == 202, order.text
    trace_id = order.headers["X-Trace-Id"]
    assert len(trace_id) == 32 and int(trace_id, 16)
    print(order.json()["order_id"], trace_id)
PY
}

await_value() {
  local database=$1 query=$2 expected=$3 actual=""
  for (( attempt = 0; attempt < 40; attempt++ )); do
    actual=$(sql "$database" -Atc "$query")
    if [[ "$actual" == "$expected" ]]; then
      return 0
    fi
    sleep 1
  done
  printf 'Expected %s, got %s (%s)\n' "$expected" "$actual" "$query" >&2
  return 1
}

compose --progress quiet up -d --build --wait --wait-timeout 120
sql catalog -q <<'SQL'
INSERT INTO products (id, name, price_minor) VALUES (1, 'Smoke fixture', 1250);
INSERT INTO warehouses (id, latitude, longitude) VALUES (1, 0, 0);
INSERT INTO stock (product_id, warehouse_id, on_hand) VALUES (1, 1, 3);
SQL

compose exec -T -e PGPASSWORD=orders_local postgres \
  psql -X -h 127.0.0.1 -U shopflow_orders -d orders -Atc 'SELECT 1' >/dev/null
if other_db=$(compose exec -T -e PGPASSWORD=orders_local postgres \
  psql -X -h 127.0.0.1 -U shopflow_orders -d catalog -Atc 'SELECT 1' 2>&1); then
  printf 'Orders unexpectedly connected to the Catalog database\n' >&2
  exit 1
fi
[[ "$other_db" == *'permission denied for database "catalog"'* ]]

compose stop orders-relay >/dev/null
created_order=$(create_order smoke-success 2)
read -r order_id confirmed_trace <<< "$created_order"
confirmed_order_id=$order_id
await_value orders "SELECT split_part(trace_headers->>'traceparent', '-', 2) FROM outbox WHERE order_id = $order_id AND message_type = 'catalog.reserve_stock.v1' AND published_at IS NULL" "$confirmed_trace"
compose start orders-relay >/dev/null
await_value orders "SELECT status FROM orders WHERE id = $order_id" CONFIRMED
await_value notifications "SELECT status FROM notifications WHERE order_id = $order_id" SENT
await_value catalog "SELECT on_hand || '/' || reserved FROM stock WHERE product_id=1" '1/0'
for callback in payment.authorized.v1 payment.captured.v1; do
  await_value orders "SELECT count(*) || '/' || count(DISTINCT payload->>'operation_id') FROM inbox WHERE order_id=$order_id AND message_type='$callback' AND processed_at IS NOT NULL" '2/1'
done
await_value orders "SELECT count(*) FROM outbox WHERE order_id=$order_id AND message_type='payments.capture.v1'" 1
await_value payments "SELECT count(*) || '/' || sum(amount_minor) FROM paymentoperation WHERE order_id=$order_id AND kind='CAPTURE' AND status='SUCCEEDED'" '1/2500'
await_value orders "SELECT count(*) FROM outbox WHERE order_id=$order_id AND destination='notifications'" 1
await_value payments "SELECT count(*) FROM outbox WHERE order_id=$order_id AND destination='orders' AND publish_after - created_at BETWEEN interval '250 milliseconds' AND interval '800 milliseconds' AND published_at >= publish_after" 2
printf 'PASS: authorization and capture callbacks published after their persisted deadlines\n'
printf 'PASS: two authorization callbacks, two capture callbacks, one capture and one confirmation\n'
printf 'PASS: isolated databases, confirmed order, notification, and stock deduction\n'
compose exec -T orders python - "$confirmed_trace" confirmed < tests/check_trace.py
compose logs --no-color --no-log-prefix notifications-worker | awk -v trace="$confirmed_trace" '
  /Email sent type=ORDER_CONFIRMED/ && index($0, "\"trace_id\": \"" trace "\"") { found=1 }
  END { exit !found }
'
printf 'PASS: persisted context survived relay restart and matches Notifications logs\n'

export PAYMENTS_DUPLICATE_CALLBACK_PERCENT=0
export PAYMENTS_LATENCY_P50_MS=0 PAYMENTS_LATENCY_P99_MS=0
compose --progress quiet up -d --no-deps payments-relay payments-worker

gateway_check() {
  compose exec -T orders python - "$@" < tests/check_gateway.py
}
gateway_check complete "$confirmed_order_id"
compose stop payments >/dev/null
gateway_check partial "$confirmed_order_id"
compose start payments >/dev/null
gateway_check recovered "$confirmed_order_id"

identity_check() {
  compose exec -T \
    -e "IDENTITY_GATEWAY_CLIENT_SECRET=${IDENTITY_GATEWAY_CLIENT_SECRET:-shopflow-gateway-local}" \
    -e "IDENTITY_NOTIFICATIONS_CLIENT_SECRET=${IDENTITY_NOTIFICATIONS_CLIENT_SECRET:-shopflow-notifications-local}" \
    orders python - "$1" "$order_id" < tests/check_identity.py
}
identity_check initial
compose exec -T identity python -m app.tokens rotate >/dev/null
identity_check rotated
compose stop identity >/dev/null
identity_check cached
compose start identity >/dev/null
compose up -d --no-deps --wait --wait-timeout 30 identity >/dev/null

sql orders -q <<'SQL'
INSERT INTO orders (id, user_id, status) VALUES (92001, 1, 'CANCELLED'), (92002, 1, 'CANCELLED');
INSERT INTO order_sagas (order_id, step, history) VALUES (92001, 'CANCELLED', '[]'), (92002, 'CANCELLED', '[]');
SQL
compose exec -T \
    -e "IDENTITY_ORDERS_CLIENT_SECRET=${IDENTITY_ORDERS_CLIENT_SECRET:-shopflow-orders-local}" \
    -e "IDENTITY_GATEWAY_CLIENT_SECRET=${IDENTITY_GATEWAY_CLIENT_SECRET:-shopflow-gateway-local}" \
    orders python - < tests/check_payment_requests.py
await_value payments "SELECT count(*) FROM paymentoperation WHERE order_id IN (92001,92002) AND status='SUCCEEDED'" 5
await_value payments "SELECT count(*) FROM outbox WHERE order_id IN (92001,92002)" 5
await_value payments "SELECT count(*) FROM payment_requests" 5
await_value payments "SELECT count(*) FROM inbox WHERE order_id IN (92001,92002) AND processed_at IS NOT NULL" 5

export PAYMENTS_AUTHORIZE_500_PERCENT=100
compose --progress quiet up -d --no-deps --wait payments
compose stop payments-consumer >/dev/null
created_order=$(create_order smoke-provider-error 1)
read -r failed_order _ <<< "$created_order"
auth_query="FROM outbox WHERE order_id=$failed_order AND message_type='payments.authorize.v1'"
await_value orders "SELECT count(*) $auth_query" 1
auth_body=$(sql orders -Atc "SELECT payload $auth_query")
check_authorize_500() {
  compose exec -T -e "IDENTITY_ORDERS_CLIENT_SECRET=${IDENTITY_ORDERS_CLIENT_SECRET:-shopflow-orders-local}" \
      orders python - "$auth_body" < tests/check_authorize_500.py
}
check_authorize_500
compose --progress quiet up -d --no-deps payments-consumer
await_value catalog "SELECT status FROM reservation WHERE order_id=$failed_order" RELEASED
created_order=$(create_order smoke-broker-provider-error 1)
read -r broker_failed_order _ <<< "$created_order"
for failed in "$failed_order" "$broker_failed_order"; do
  await_value orders "SELECT status FROM orders WHERE id=$failed" CANCELLED
  await_value orders "SELECT count(*) FROM order_sagas WHERE order_id=$failed AND history @> jsonb_build_array(jsonb_build_object('reason','authorization_provider_error'))" 1
  await_value catalog "SELECT status FROM reservation WHERE order_id=$failed" RELEASED
  await_value payments "SELECT count(*) FROM paymentoperation WHERE order_id=$failed AND kind='AUTHORIZE' AND status='FAILED'" 1
  await_value payments "SELECT count(*) FROM outbox WHERE order_id=$failed AND message_type='payment.authorization_failed.v1'" 1
  await_value payments "SELECT count(*) FROM paymentoperation WHERE order_id=$failed AND kind='CAPTURE'" 0
done
await_value catalog "SELECT on_hand || '/' || reserved FROM stock WHERE product_id=1" '1/0'
printf 'PASS: HTTP and broker authorization failures both cancel the order and release stock without capture\n'
export PAYMENTS_AUTHORIZE_500_PERCENT=0
compose --progress quiet up -d --no-deps --wait payments payments-consumer
check_authorize_500

export PAYMENTS_CAPTURE_TIMEOUT_PERCENT=100
compose --progress quiet up -d --no-deps payments-worker
created_order=$(create_order smoke-late-capture 1)
read -r late_order _ <<< "$created_order"
await_value payments "SELECT count(*) FROM outbox WHERE order_id=$late_order AND message_type='payment.captured.v1' AND publish_after > now() AND published_at IS NULL" 1
await_value payments "SELECT count(*) FROM paymentoperation WHERE order_id=$late_order AND kind='REFUND' AND status='SUCCEEDED' AND amount_minor=1250" 1
await_value orders "SELECT status FROM orders WHERE id=$late_order" CANCELLED
await_value orders "SELECT count(*) FROM inbox WHERE order_id=$late_order AND message_type='payment.captured.v1' AND processed_at IS NOT NULL" 1
await_value orders "SELECT count(*) FROM order_sagas WHERE order_id=$late_order AND history @> jsonb_build_array(jsonb_build_object('event','payment.capture_timeout'))" 1
await_value catalog "SELECT status FROM reservation WHERE order_id=$late_order" RESTORED
await_value catalog "SELECT on_hand || '/' || reserved FROM stock WHERE product_id=1" '1/0'
await_value payments "SELECT count(*) FROM paymentoperation WHERE order_id=$late_order AND kind='CAPTURE' AND status='SUCCEEDED' AND amount_minor=1250" 1
# No confirmation, only the cancellation email.
await_value orders "SELECT string_agg(message_type, ',') FROM outbox WHERE order_id=$late_order AND destination='notifications'" order.cancelled.v1
await_value notifications "SELECT string_agg(notification_type, ',') FROM notifications WHERE order_id=$late_order" ORDER_CANCELLED
printf 'PASS: delayed capture, deadline, full refund, restored stock and cancelled order\n'

export PAYMENTS_CAPTURE_TIMEOUT_PERCENT=0
export PAYMENTS_MOCK_DECLINE_AUTHORIZATION=1
compose --progress quiet up -d --no-deps payments-worker
created_order=$(create_order smoke-declined 1)
read -r order_id cancelled_trace <<< "$created_order"
await_value orders "SELECT status FROM orders WHERE id = $order_id" CANCELLED
await_value catalog "SELECT status FROM reservation WHERE order_id = $order_id" RELEASED
await_value payments "SELECT status FROM paymentoperation WHERE order_id = $order_id AND kind = 'AUTHORIZE'" FAILED
await_value catalog "SELECT on_hand || '/' || reserved FROM stock WHERE product_id=1" '1/0'
printf 'PASS: declined authorization, released reservation, cancelled order\n'
compose exec -T orders python - "$cancelled_trace" cancelled < tests/check_trace.py

compose exec -T orders python - < tests/check_metrics.py

compose stop payments notifications prometheus >/dev/null
compose --progress quiet up -d --no-deps --scale gateway=2 --wait --wait-timeout 30 gateway
replica_url() {
  local host
  host=$(compose exec -T --index "$1" gateway python -c 'import socket; print(socket.gethostbyname(socket.gethostname()))')
  printf 'http://%s:8000' "$host"
}
first=$(replica_url 1)
second=$(replica_url 2)
[[ "$first" != "$second" ]]
gateway_check limits "$confirmed_order_id" "$first" "$second"

compose stop catalog-worker >/dev/null
compose exec -T catalog python - < tests/check_expiry.py
compose start catalog-worker >/dev/null
await_value catalog "SELECT status FROM reservation WHERE order_id=98004" RELEASED
await_value catalog "SELECT on_hand || '/' || reserved FROM stock WHERE product_id=98001" '9/0'
printf 'PASS: restarted Catalog worker released overdue stock automatically\n'

# The remaining checks use the workers, broker, and databases.
compose stop gateway identity redis prometheus orders catalog payments notifications >/dev/null
compose exec -T orders-worker python - < tests/check_dlq.py

sql orders -q <<'SQL'
INSERT INTO orders (id, user_id, status) VALUES (91001, 1, 'CANCELLED'), (91002, 1, 'CANCELLED');
INSERT INTO order_sagas (order_id, step, history) VALUES (91001, 'CANCELLED', '[]'), (91002, 'CANCELLED', '[]');
SQL

compose exec -T catalog-worker python - catalog 91001 < tests/check_service_dlq.py &
catalog_test=$!
compose exec -T payments-worker python - payments 91002 < tests/check_service_dlq.py &
payments_test=$!
compose exec -T notifications-worker python - notifications 91003 < tests/check_service_dlq.py &
notifications_test=$!

retry_test_status=0
for test in "$catalog_test" "$payments_test" "$notifications_test"; do
  wait "$test" || retry_test_status=1
done
(( retry_test_status == 0 ))

# Keep only the HTTP APIs needed for order submission during the load test.
export PAYMENTS_MOCK_DECLINE_AUTHORIZATION=0
compose up -d --no-deps --wait payments-worker identity redis orders gateway >/dev/null
sql catalog -q <<'SQL'
INSERT INTO products (id, name, price_minor) VALUES (98005, 'Concurrent orders', 100);
INSERT INTO stock (product_id, warehouse_id, on_hand) VALUES (98005, 1, 50);
SQL
compose up -d --no-deps --scale catalog-worker=2 catalog-worker >/dev/null
load_ids=$(compose exec -T orders python - < tests/check_concurrent_orders.py)
await_value orders "SELECT count(*) FROM orders WHERE id IN ($load_ids) AND status IN ('CONFIRMED','CANCELLED')" 200
await_value orders "SELECT count(*) FROM orders WHERE id IN ($load_ids) AND status='CONFIRMED'" 50
await_value catalog "SELECT count(*) FROM outbox WHERE order_id IN ($load_ids) AND payload->>'reason'='insufficient_stock'" 150
await_value catalog "SELECT on_hand || '/' || reserved FROM stock WHERE product_id=98005" '0/0'
compose up -d --no-deps --scale catalog-worker=1 catalog-worker >/dev/null
printf 'PASS: 200 concurrent orders, 50 confirmed, 150 rejected for insufficient stock\n'


compose stop rabbitmq >/dev/null
compose exec -T orders python - <<'PY'
import httpx
with httpx.Client(base_url="http://localhost:8000", timeout=5) as client:
    assert client.get("/health/live").status_code == 200
    response = client.get("/health/ready")
    assert response.status_code == 503 and response.json()["failed"] == ["broker"], response.text
print("PASS: Orders stays live and reports unready during broker outage")
PY
