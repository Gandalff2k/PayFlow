#!/usr/bin/env bash
# Runs one k6 scenario against a running stack (make up), then the invariants, then prints what
# k6 cannot see from outside, read from Prometheus over the run (make load SCENARIO=steady).
set -euo pipefail

scenario=${SCENARIO:-steady}
compose=(docker compose -f deploy/compose/compose.yaml)
prom=http://localhost:19090

# promq EXPR: one number from Prometheus, at the end of the run, over the run's length.
promq() {
  curl -fsS --get "${prom}/api/v1/query" --data-urlencode "query=$1" | python3 -c 'import json,sys
r=json.load(sys.stdin)["data"]["result"]
print("%.4g" % float(r[0]["value"][1]) if r else "n/a")'
}

start=$(date +%s)
k6_status=0
"${compose[@]}" --profile load run --rm --no-deps -e SCENARIO="$scenario" -e DURATION="${DURATION:-}" -e RATE="${RATE:-}" k6 || k6_status=$?
secs=$(($(date +%s) - start))
w="${secs}s"

echo
echo "== Inside the system over the last ${w} =="
printf '%-46s %s\n' \
  "payments POST p99 (server side, s)" "$(promq "histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{job=\"payments\",route=\"POST /v1/payments\"}[${w}])))")" \
  "antifraud Check p99 (s)" "$(promq "histogram_quantile(0.99, sum by (le) (rate(antifraud_check_duration_seconds_bucket[${w}])))")" \
  "ledger consumer lag p99 (s, from Kafka)" "$(promq "histogram_quantile(0.99, sum by (le) (rate(consumer_lag_seconds_bucket{job=\"ledger\"}[${w}])))")" \
  "payments outbox, oldest unpublished (max s)" "$(promq "max_over_time(max(outbox_oldest_unpublished_seconds{job=\"payments\"})[${w}:15s])")" \
  "captured share of answered payments" "$(promq "sum(increase(payments_requests_total{endpoint=\"create_payment\",outcome=\"captured\"}[${w}])) / sum(increase(payments_requests_total{endpoint=\"create_payment\",outcome=~\"captured|declined\"}[${w}]))")" \
  "payments db pool: waits per s (api, worker)" "$(promq "sum(rate(db_pool_empty_acquire_total{job=\"payments\",pool=\"api\"}[${w}]))"), $(promq "sum(rate(db_pool_empty_acquire_total{job=\"payments\",pool=\"worker\"}[${w}]))")" \
  "breaker transitions" "$(promq "sum(increase(payments_breaker_transitions_total[${w}]))")"

echo
echo "== Invariants =="
inv_status=0
go run ./cmd/invariants || inv_status=$?
if ((k6_status != 0 || inv_status != 0)); then
  echo "load ${scenario}: k6 exit ${k6_status}, invariants exit ${inv_status}" >&2
  exit 1
fi
