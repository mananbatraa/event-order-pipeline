#!/usr/bin/env bash
# Checks the monitoring profile end to end against a running stack started
# with `make up-observability`:
#   1. one completed order produces one Jaeger trace spanning all four services,
#   2. Prometheus scrapes every service and has loaded the alert rules,
#   3. Grafana is up with the pipeline dashboard provisioned.
set -euo pipefail
API=${API:-http://localhost:8080}
JAEGER=${JAEGER:-http://localhost:16686}
PROM=${PROM:-http://localhost:9090}
GRAFANA=${GRAFANA:-http://localhost:3000}

json() { python3 -c "import json,sys; d=json.load(sys.stdin); $1"; }

poll() { # tries cmd...: retries cmd once a second
  local tries=$1; shift
  for _ in $(seq 1 "$tries"); do "$@" && return 0; sleep 1; done
  "$@"
}

for url in "$API/readyz" "$JAEGER/" "$PROM/-/ready" "$GRAFANA/api/health"; do
  poll 90 curl -fsS -o /dev/null "$url" || { echo "FAIL: not ready: $url"; exit 1; }
done
curl -fsS -X PUT localhost:8082/admin/gateway -H 'Content-Type: application/json' -d '{"failure_rate":0}' >/dev/null

# 1. Traces: place an order, wait for COMPLETED, find its trace in Jaeger.
id=$(curl -fsS -X POST "$API/v1/orders" -H 'Content-Type: application/json' -H "Idempotency-Key: obs-$RANDOM-$RANDOM" \
  -d '{"customer_id":"obs","currency":"USD","ship_country":"US","payment_token":"tok_visa","items":[{"sku":"SKU-MOUSE","quantity":1,"unit_price_cents":1999}]}' |
  json 'print(d["id"])')
completed() { [ "$(curl -fsS "$API/v1/orders/$id" | json 'print(d["status"])')" = COMPLETED ]; }
poll 60 completed || { echo "FAIL: order $id did not complete"; exit 1; }
trace_id=$(curl -fsS "$API/v1/orders/$id" | json 'print(d.get("trace_id", ""))')
[ -n "$trace_id" ] || { echo "FAIL: order $id has no trace_id"; exit 1; }

# The exporter batches spans, so the trace fills in over a few seconds.
trace_complete() {
  curl -fsS "$JAEGER/api/traces/$trace_id" 2>/dev/null | json '
want = {"order-service", "inventory-service", "payment-service", "shipping-service"}
spans = [s for t in d.get("data") or [] for s in t["spans"]]
procs = {p["serviceName"] for t in d.get("data") or [] for p in t["processes"].values()}
ops = {s["operationName"] for s in spans}
missing = want - procs
print(f"{len(spans)} spans, services {sorted(procs)}, missing {sorted(missing)}", file=sys.stderr)
sys.exit(0 if not missing and len(spans) >= 12 and any(o.startswith("POST /v1/orders") for o in ops) else 1)'
}
poll 30 trace_complete 2>/dev/null || { echo "FAIL: trace $trace_id of order $id is incomplete:"; trace_complete || true; exit 1; }
spans=$(curl -fsS "$JAEGER/api/traces/$trace_id" | json 'print(sum(len(t["spans"]) for t in d["data"]))')
echo "ok   order $id -> trace $trace_id: $spans spans across all four services"

# 2. Prometheus: every scrape target up, every alert rule loaded.
targets_up() {
  curl -fsS "$PROM/api/v1/targets?state=active" | json '
ts = d["data"]["activeTargets"]
down = [t["labels"]["instance"] for t in ts if t["health"] != "up"]
print(f"{len(ts)} targets, down: {down}", file=sys.stderr)
sys.exit(0 if len(ts) >= 5 and not down else 1)'
}
poll 60 targets_up 2>/dev/null || { echo "FAIL: Prometheus targets not all up:"; targets_up || true; exit 1; }
rules=$(curl -fsS "$PROM/api/v1/rules?type=alert" | json 'print(sum(len(g["rules"]) for g in d["data"]["groups"]))')
want_rules=$(grep -c -- '- alert:' deploy/prometheus/alerts.yml)
[ "$rules" -eq "$want_rules" ] || { echo "FAIL: Prometheus loaded $rules alert rules, alerts.yml has $want_rules"; exit 1; }
echo "ok   Prometheus: all targets up, $rules alert rules loaded"

# 3. Grafana: the provisioned dashboard exists and its datasources work.
title=$(curl -fsS "$GRAFANA/api/search?query=" | json 'print(next((x["title"] for x in d if x.get("type") == "dash-db"), ""))')
[ -n "$title" ] || { echo "FAIL: Grafana has no provisioned dashboard"; exit 1; }
for uid in prometheus jaeger; do
  curl -fsS "$GRAFANA/api/datasources/uid/$uid/health" >/dev/null || { echo "FAIL: Grafana datasource $uid unhealthy"; exit 1; }
done
echo "ok   Grafana: dashboard \"$title\" provisioned, prometheus + jaeger datasources healthy"
echo "observability check passed"
