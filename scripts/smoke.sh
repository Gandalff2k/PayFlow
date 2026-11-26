#!/usr/bin/env bash
# Brings the stack up, checks every replica, runs the payment flow end to end, verifies graceful
# shutdown, tears down.
set -euo pipefail

compose=(docker compose -f deploy/compose/compose.yaml)
replicas=("payments-1:18081" "payments-2:18082" "ledger-1:18083" "ledger-2:18084" "billing-1:18085" "billing-2:18086"
  "webhooks-1:18087" "webhooks-2:18088" "bank-sim:18089" "merchant-sim:18091" "console:18080")

cleanup() { "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true; }
trap cleanup EXIT

"${compose[@]}" up -d --build --wait

wait_ready() {
  local port=$1
  for _ in $(seq 1 60); do
    if curl -fsS "http://localhost:${port}/readyz" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "replica on :${port} never became ready" >&2
  return 1
}

for r in "${replicas[@]}"; do
  name=${r%%:*}; port=${r##*:}
  wait_ready "$port"
  curl -fsS "http://localhost:${port}/healthz" >/dev/null
  # Read the whole body first: `curl | grep -q` fails under pipefail when grep exits early.
  metrics=$(curl -fsS "http://localhost:${port}/metrics")
  grep -q '^go_goroutines' <<<"$metrics"
  echo "ok: ${name} ready, healthz and metrics served"
done

curl -fsS "http://localhost:13000/api/datasources/uid/prometheus" >/dev/null
echo "ok: grafana has the prometheus datasource"

up_targets=0
for _ in $(seq 1 30); do
  up_targets=$(curl -fsS -G 'http://localhost:19090/api/v1/query' --data-urlencode 'query=sum(up{job="payments"})' \
    | grep -oE '"value":\[[^]]*"([0-9]+)"\]' | grep -oE '"[0-9]+"\]$' | tr -dc '0-9')
  [[ "$up_targets" == "2" ]] && break
  sleep 1
done
if [[ "$up_targets" != "2" ]]; then
  echo "prometheus sees ${up_targets:-0}/2 payments targets up" >&2
  exit 1
fi
echo "ok: prometheus scrapes both payments replicas"

dbs=$("${compose[@]}" exec -T postgres psql -U payflow -d payflow -Atc "select count(*) from pg_database where datname in ('payments','vault','antifraud','billing','ledger','webhooks','disputes','settlement')")
if [[ "$dbs" != "8" ]]; then
  echo "postgres has ${dbs}/8 service databases" >&2
  exit 1
fi
echo "ok: postgres has a database per service"

json() { curl -sS -H 'Content-Type: application/json' -H 'X-Merchant-Id: m_smoke' "$@"; }
field() { python3 -c 'import json,sys; v=json.load(sys.stdin)
for k in sys.argv[1].split("."): v=v[int(k)] if isinstance(v, list) else v[k]
print(v)' "$1"; }
pay() { json -w '\n%{http_code}' -H "Idempotency-Key: $1" -d "{\"amount\":{\"minor\":$2,\"currency\":\"USD\"},\"card_token\":\"$3\"}" "http://localhost:$4/v1/payments"; }
expect_status() {
  local got=${1##*$'\n'}
  [[ "$got" == "$2" ]] || { echo "$3: got HTTP $got, want $2: ${1%$'\n'*}" >&2; exit 1; }
}
wait_balance() {
  local want=$1 got=""
  for _ in $(seq 1 50); do
    got=$(curl -fsS http://localhost:18083/v1/merchants/m_smoke/balances | field balances.0.available_minor 2>/dev/null || true)
    [[ "$got" == "$want" ]] && return 0
    sleep 0.1
  done
  echo "ledger balance ${got:-none}, want ${want} within 5s" >&2
  exit 1
}

# 10.99 USD: fee = round_half_even(1099 × 290 / 10000) + 30 = 32 + 30 = 62
paid=$(pay smoke-pay 1099 tok_ok 18081)
expect_status "$paid" 201 "pay"
payment_id=$(field id <<<"${paid%$'\n'*}")
wait_balance 1037
echo "ok: payment captured, ledger balance amount - fee"

replay=$(pay smoke-pay 1099 tok_ok 18082)
[[ "$replay" == "$paid" ]] || { echo "replay on the other replica differs" >&2; exit 1; }
echo "ok: same Idempotency-Key on another replica replays the stored response"

half=$(json -w '\n%{http_code}' -H 'Idempotency-Key: smoke-refund-1' -d '{"amount":{"minor":549,"currency":"USD"}}' "http://localhost:18082/v1/payments/${payment_id}/refunds")
expect_status "$half" 201 "refund half"
rest=$(json -w '\n%{http_code}' -H 'Idempotency-Key: smoke-refund-2' -X POST "http://localhost:18081/v1/payments/${payment_id}/refunds")
expect_status "$rest" 201 "refund the rest"
wait_balance -62
echo "ok: full refund through both replicas, ledger balance -fee"

# Ledger ignores payment.declined; the ignored counter shows it has seen the event, so the
# absence of a posting is checked after the fact, not after a guessed delay.
ignored() {
  local total=0 port n
  for port in 18083 18084; do
    n=$(curl -fsS "http://localhost:${port}/metrics" | awk '/^consumer_records_total\{.*result="ignored"/ {s += $2} END {printf "%d", s}')
    total=$((total + n))
  done
  echo "$total"
}
ignored_before=$(ignored)
declined=$(pay smoke-stolen 500 tok_stolen 18081)
expect_status "$declined" 201 "stolen card"
[[ $(field status <<<"${declined%$'\n'*}") == declined ]] || { echo "tok_stolen not declined" >&2; exit 1; }
declined_id=$(field id <<<"${declined%$'\n'*}")
for _ in $(seq 1 50); do
  (( $(ignored) > ignored_before )) && break
  sleep 0.1
done
(( $(ignored) > ignored_before )) || { echo "ledger never consumed payment.declined within 5s" >&2; exit 1; }
postings=$("${compose[@]}" exec -T postgres psql -U payflow -d ledger -Atc "select count(*) from postings where payment_id = '${declined_id}'")
[[ "$postings" == "0" ]] || { echo "declined payment has ${postings} ledger postings" >&2; exit 1; }
slow=$(pay smoke-slow 500 tok_slow 18082)
expect_status "$slow" 202 "slow bank"
echo "ok: decline returns 201 declined with no ledger posting, bank timeout returns 202 processing"

# Stage 2: a subscription whose second month is declined and recovered by the retry.
sub() { curl -sS -H 'Content-Type: application/json' -H 'X-Merchant-Id: m_sub' "$@"; }
wait_until() {
  local what=$1 seconds=$2; shift 2
  for _ in $(seq 1 "$seconds"); do
    if "$@"; then return 0; fi
    sleep 1
  done
  echo "timed out after ${seconds}s waiting for ${what}" >&2
  exit 1
}

secret=$(sub -d '{"url":"http://merchant-sim:8080/webhooks/m_sub"}' http://localhost:18087/v1/webhook-endpoints | field secret)
curl -fsS -X PUT -H 'Content-Type: application/json' -d "{\"secret\":\"${secret}\"}" http://localhost:18091/v1/endpoints/m_sub/secret
curl -fsS -X PUT -H 'Content-Type: application/json' -d '{"outcomes":["approved","insufficient_funds","approved"]}' \
  http://localhost:18089/v1/test/cards/tok_smoke_sub/script
plan_id=$(sub -H 'Idempotency-Key: smoke-plan' \
  -d '{"name":"Smoke","amount":{"minor":999,"currency":"USD"},"interval":"minute","interval_count":1}' \
  http://localhost:18085/v1/plans | field id)
sub_id=$(sub -H 'Idempotency-Key: smoke-sub' \
  -d "{\"plan_id\":\"${plan_id}\",\"customer_ref\":\"cus_smoke\",\"card_token\":\"tok_smoke_sub\"}" \
  http://localhost:18085/v1/subscriptions | field id)
sub_field() { sub "http://localhost:18086/v1/subscriptions/${sub_id}" | field "$1"; }
sub_status_is() { [[ $(sub_field status) == "$1" ]]; }

wait_until "subscription active" 20 sub_status_is active
echo "ok: first period charged merchant-initiated, subscription active"
wait_until "second period declined" 90 sub_status_is past_due
echo "ok: second period declined (soft), subscription past_due"
recovered() { sub_status_is active && [[ $(sub_field paid_periods) == 2 ]]; }
wait_until "retry recovered the month" 45 recovered
echo "ok: retry captured, subscription active with 2 paid periods"

# Each period: 999 - (round_half_even(999 × 290 / 10000) + 30) = 999 - 59 = 940
sub_balance() { [[ $(curl -fsS http://localhost:18084/v1/merchants/m_sub/balances | field balances.0.available_minor 2>/dev/null) == 1880 ]]; }
wait_until "ledger balance 2 × (amount - fee)" 10 sub_balance
echo "ok: ledger balance holds both paid periods"

webhooks_arrived() {
  python3 - "$(curl -fsS 'http://localhost:18091/v1/received?endpoint=m_sub')" <<'PY'
import json, sys
received = json.loads(sys.argv[1])["received"]
delivered = [r for r in received if r["answered_status"] == 200]
types = sorted(r["type"] for r in delivered)
want = sorted(["payment.captured", "payment.captured", "payment.declined",
               "subscription.activated", "subscription.past_due", "subscription.renewed"])
sys.exit(0 if types == want and all(r["signature_valid"] for r in received) else 1)
PY
}
wait_until "signed webhooks for every step" 20 webhooks_arrived
echo "ok: merchant-sim received every payment and subscription event with a valid signature"

"${compose[@]}" stop payments-1
code=$(docker inspect -f '{{.State.ExitCode}}' "$("${compose[@]}" ps -aq payments-1)")
if [[ "$code" != "0" ]]; then
  echo "payments-1 exited with code ${code} after SIGTERM" >&2
  "${compose[@]}" logs payments-1 >&2
  exit 1
fi
logs=$("${compose[@]}" logs payments-1)
grep -q '"msg":"stopped"' <<<"$logs"
echo "ok: payments-1 stopped cleanly on SIGTERM"

curl -fsS "http://localhost:18082/readyz" >/dev/null
echo "ok: payments-2 still serving"
