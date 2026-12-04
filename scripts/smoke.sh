#!/usr/bin/env bash
# Smoke test against a running docker-compose stack: places one order per
# saga path and waits for each to reach its expected terminal status.
set -euo pipefail
API=${API:-http://localhost:8080}
DASH=${DASH:-http://localhost:8090}

wait_ready() {
  for url in "$API/readyz" "$DASH/readyz" http://localhost:8081/readyz http://localhost:8082/readyz http://localhost:8083/readyz; do
    for _ in $(seq 1 60); do
      curl -fsS "$url" >/dev/null 2>&1 && break
      sleep 1
    done
    curl -fsS "$url" >/dev/null || { echo "not ready: $url"; exit 1; }
  done
}

place() { # token country sku qty
  curl -fsS -X POST "$API/v1/orders" -H 'Content-Type: application/json' -H "Idempotency-Key: smoke-$RANDOM-$RANDOM" \
    -d "{\"customer_id\":\"smoke\",\"currency\":\"USD\",\"ship_country\":\"$2\",\"payment_token\":\"$1\",\"items\":[{\"sku\":\"$3\",\"quantity\":$4,\"unit_price_cents\":1999}]}" |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])'
}

expect() { # id status
  for _ in $(seq 1 60); do
    got=$(curl -fsS "$API/v1/orders/$1" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')
    [ "$got" = "$2" ] && { echo "ok   $1 -> $2"; return 0; }
    sleep 1
  done
  echo "FAIL $1: status $got, want $2"; return 1
}

wait_ready
# Keep the smoke run deterministic regardless of the compose failure rates.
curl -fsS -X PUT localhost:8082/admin/gateway -H 'Content-Type: application/json' -d '{"failure_rate":0}' >/dev/null

expect "$(place tok_visa US SKU-MOUSE 1)" COMPLETED
expect "$(place tok_declined US SKU-MOUSE 1)" CANCELLED
expect "$(place tok_visa AQ SKU-MOUSE 1)" CANCELLED
expect "$(place tok_visa US SKU-RARE 5)" CANCELLED

id=$(place tok_gateway_down US SKU-MOUSE 1)
for _ in $(seq 1 90); do
  # Count this order's own dead letters, so a rerun against a used stack
  # does not pass on an older order's.
  n=$(curl -fsS "$DASH/api/dlq?status=pending" | python3 -c '
import json, sys
print(sum(d.get("order_id") == sys.argv[1] for d in json.load(sys.stdin)["dead_letters"]))' "$id")
  [ "$n" -ge 1 ] && break
  sleep 1
done
[ "$n" -ge 1 ] || { echo "FAIL: gateway-down order never reached the DLQ"; exit 1; }
echo "ok   $id dead-lettered ($n dead letter(s) for it)"

# The dead-lettered order shows up as stuck, blocked by its dead letter.
blocked=$(curl -fsS "$DASH/api/stuck?min_age=1ms" | python3 -c '
import json, sys
for o in json.load(sys.stdin)["orders"]:
    if o["id"] == sys.argv[1]:
        print(len(o["dead_letters"]))' "$id")
[ "${blocked:-0}" -ge 1 ] || { echo "FAIL: $id not listed as stuck with its dead letter (${blocked:-absent})"; exit 1; }
echo "ok   $id listed as stuck, blocked by $blocked dead letter(s)"
if [ "${SMOKE_DLQCTL:-1}" = 1 ]; then
  out=$(docker compose exec -T dashboard dlqctl stuck -min-age 1ms)
  grep -q "$id.*(payment)" <<<"$out" || { echo "FAIL: dlqctl stuck does not show $id with its dead letter:"; echo "$out"; exit 1; }
  echo "ok   dlqctl stuck shows $id blocked by its payment dead letter"
fi

# Every service exposes Prometheus metrics, and they agree with what happened.
for port in 8080 8081 8082 8083 8090; do
  body=$(curl -fsS "localhost:$port/metrics")
  grep -q '^eop_' <<<"$body" || { echo "FAIL: no eop_ metrics on :$port"; exit 1; }
done
completed=$(curl -fsS "$API/metrics" | awk '$1 == "eop_orders{status=\"COMPLETED\"}" {print $2}')
[ "${completed:-0}" -ge 1 ] || { echo "FAIL: eop_orders{status=COMPLETED} = ${completed:-missing}"; exit 1; }
pending=$(curl -fsS "$DASH/metrics" | awk '$1 == "eop_dead_letters{status=\"pending\"}" {print $2}')
[ "${pending:-0}" -ge 1 ] || { echo "FAIL: eop_dead_letters{status=pending} = ${pending:-missing}"; exit 1; }
echo "ok   /metrics on every service (completed=$completed, dead letters pending=$pending)"
echo "smoke test passed"
