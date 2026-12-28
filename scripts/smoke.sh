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

done_id=$(place tok_visa US SKU-MOUSE 1)
expect "$done_id" COMPLETED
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

# The customer gives up on the stuck order: cancelling it (through the
# dashboard) stops the saga, voids the dead-lettered charge and releases the
# stock. A completed order cannot be cancelled.
cancel_code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$DASH/api/orders/$id/cancel" -H 'Content-Type: application/json' -d '{"reason":"smoke"}')
# 200 means its step deadline (SAGA_STEP_TIMEOUT) passed first and it is
# already being cancelled; on a slow runner that can win the race.
[ "$cancel_code" = 202 ] || [ "$cancel_code" = 200 ] || { echo "FAIL: cancel $id returned $cancel_code, want 202"; exit 1; }
expect "$id" CANCELLED
reason=$(curl -fsS "$API/v1/orders/$id" | python3 -c 'import json,sys; print(json.load(sys.stdin)["failure_reason"])')
[ "$cancel_code" = 200 ] || [ "$reason" = "cancelled by customer: smoke" ] || { echo "FAIL: $id reason $reason"; exit 1; }
code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$API/v1/orders/$done_id/cancel")
[ "$code" = 409 ] || { echo "FAIL: cancelling completed $done_id returned $code, want 409"; exit 1; }
echo "ok   customer cancel: stuck $id -> CANCELLED, completed $done_id refused (409)"

# Gateway outage: the breaker opens, the charges wait instead of going to the
# DLQ, and every order completes by itself once the gateway is back.
gateway() { curl -fsS -X PUT localhost:8082/admin/gateway -H 'Content-Type: application/json' -d "{\"failure_rate\":$1}" >/dev/null; }
breaker() { curl -fsS localhost:8082/metrics | awk '$1 == "eop_breaker_state{dependency=\"payment-gateway\"}" {print $2}'; }
gateway 1
outage_ids=()
for _ in $(seq 1 15); do outage_ids+=("$(place tok_visa US SKU-MOUSE 1)"); done
for _ in $(seq 1 30); do [ "$(breaker)" = 2 ] && break; sleep 0.5; done
[ "$(breaker)" = 2 ] || { echo "FAIL: gateway is down but its breaker is $(breaker), want 2 (open)"; exit 1; }
sleep 3
gateway 0
for oid in "${outage_ids[@]}"; do expect "$oid" COMPLETED >/dev/null || { echo "FAIL: $oid did not survive the gateway outage"; exit 1; }; done
echo "ok   gateway outage: breaker opened, ${#outage_ids[@]} orders waited and completed"

# Every service exposes Prometheus metrics, and they agree with what happened.
for port in 8080 8081 8082 8083 8090; do
  body=$(curl -fsS "localhost:$port/metrics")
  grep -q '^eop_' <<<"$body" || { echo "FAIL: no eop_ metrics on :$port"; exit 1; }
done
completed=$(curl -fsS "$API/metrics" | awk '$1 == "eop_orders{status=\"COMPLETED\"}" {print $2}')
[ "${completed:-0}" -ge 1 ] || { echo "FAIL: eop_orders{status=COMPLETED} = ${completed:-missing}"; exit 1; }
pending=$(curl -fsS "$DASH/metrics" | awk '$1 == "eop_dead_letters{status=\"pending\"}" {print $2}')
[ "${pending:-0}" -ge 1 ] || { echo "FAIL: eop_dead_letters{status=pending} = ${pending:-missing}"; exit 1; }
cancels=$(curl -fsS "$API/metrics" | awk '$1 == "eop_order_cancel_requests_total{result=\"accepted\"}" {print $2}')
[ "$cancel_code" = 200 ] || [ "${cancels:-0}" -ge 1 ] || { echo "FAIL: eop_order_cancel_requests_total{result=accepted} = ${cancels:-missing}"; exit 1; }
echo "ok   /metrics on every service (completed=$completed, dead letters pending=$pending, cancels accepted=$cancels)"
echo "smoke test passed"
