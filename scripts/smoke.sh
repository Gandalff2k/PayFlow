#!/usr/bin/env bash
# Brings the stack up, checks every replica, runs the payment flow end to end, verifies graceful
# shutdown, tears down.
set -euo pipefail

compose=(docker compose -f deploy/compose/compose.yaml)
replicas=("payments-1:18081" "payments-2:18082" "ledger-1:18083" "ledger-2:18084" "billing-1:18085" "billing-2:18086"
  "webhooks-1:18087" "webhooks-2:18088" "bank-sim:18089" "merchant-sim:18091" "console:18080"
  "antifraud-1:18092" "antifraud-2:18093" "trafficgen:18094")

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
slow_id=$(field id <<<"${slow%$'\n'*}")
echo "ok: decline returns 201 declined with no ledger posting, bank timeout returns 202 processing"

# Stage 3: failover, a late approval captured by inquiry, a lost charge reversed.
wait_until() {
  local what=$1 seconds=$2; shift 2
  for _ in $(seq 1 "$seconds"); do
    if "$@"; then return 0; fi
    sleep 1
  done
  echo "timed out after ${seconds}s waiting for ${what}" >&2
  exit 1
}
script_card() {
  curl -fsS -X PUT -H 'Content-Type: application/json' -d "{\"outcomes\":$2}" "http://localhost:18089/v1/test/cards/$1/script"
}
payment_field() { json "http://localhost:18081/v1/payments/$1" | field "$2"; }
payment_is() { [[ $(payment_field "$1" status) == "$2" ]]; }

script_card tok_smoke_fo '["do_not_honor","approved"]'
fo=$(pay smoke-fo 1000 tok_smoke_fo 18081)
expect_status "$fo" 201 "failover"
fo_body=${fo%$'\n'*}
[[ $(field status <<<"$fo_body") == captured && $(field attempts.0.bank <<<"$fo_body") == bank_a &&
   $(field attempts.0.decline.code <<<"$fo_body") == do_not_honor && $(field attempts.1.bank <<<"$fo_body") == bank_b ]] ||
  { echo "failover: $fo_body" >&2; exit 1; }
echo "ok: do_not_honor on bank_a, captured on bank_b in the same request"

wait_until "the slow payment captured by inquiry" 20 payment_is "$slow_id" captured
slow_charges=$(curl -fsS http://localhost:18089/v1/test/cards/tok_slow/charges)
python3 -c 'import json,sys; c=json.loads(sys.argv[1]); sys.exit(0 if len(c) == 1 and c[0]["requests"] == 1 and c[0]["status"] == "approved" else 1)' "$slow_charges" ||
  { echo "slow card charges: $slow_charges" >&2; exit 1; }
[[ $(payment_field "$slow_id" attempts.0.inquiries) -ge 1 ]] || { echo "slow payment captured without an inquiry" >&2; exit 1; }
echo "ok: the bank answered after the timeout, inquiry captured it, the card was charged once"

script_card tok_smoke_lost '["lost","approved"]'
lost=$(pay smoke-lost 700 tok_smoke_lost 18082)
expect_status "$lost" 202 "lost charge"
lost_id=$(field id <<<"${lost%$'\n'*}")
wait_until "the lost charge reversed" 30 payment_is "$lost_id" declined
[[ $(payment_field "$lost_id" decline.code) == bank_timeout && $(payment_field "$lost_id" attempts.0.status) == reversed ]] ||
  { echo "lost charge: $(json "http://localhost:18081/v1/payments/${lost_id}")" >&2; exit 1; }
echo "ok: a charge the bank never received ends declined bank_timeout after inquiries and a reversal"

# -62 after the refunds, + 500 - 44 (slow), + 1000 - 59 (failover); the reversed charge posts nothing.
wait_balance 1335
echo "ok: ledger balance counts the late approval and the failover once each, the reversal not at all"

# Stage 2: a subscription whose second month is declined and recovered by the retry.
sub() { curl -sS -H 'Content-Type: application/json' -H 'X-Merchant-Id: m_sub' "$@"; }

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

# Stage 3 across services: a subscription's first charge times out at the bank, inquiry captures
# it, and billing activates the subscription from the late payment.captured.
slow_sub() { curl -sS -H 'Content-Type: application/json' -H 'X-Merchant-Id: m_slow_sub' "$@"; }
script_card tok_smoke_slow_sub '["slow","approved"]'
slow_plan=$(slow_sub -H 'Idempotency-Key: smoke-slow-plan' \
  -d '{"name":"Slow","amount":{"minor":999,"currency":"USD"},"interval":"month","interval_count":1}' \
  http://localhost:18085/v1/plans | field id)
slow_sub_id=$(slow_sub -H 'Idempotency-Key: smoke-slow-sub' \
  -d "{\"plan_id\":\"${slow_plan}\",\"customer_ref\":\"cus_slow\",\"card_token\":\"tok_smoke_slow_sub\"}" \
  http://localhost:18085/v1/subscriptions | field id)
slow_sub_active() { [[ $(slow_sub "http://localhost:18085/v1/subscriptions/${slow_sub_id}" | field status) == active ]]; }
wait_until "subscription activated by a payment captured through inquiry" 30 slow_sub_active
slow_renewal_payment=$(slow_sub "http://localhost:18085/v1/subscriptions/${slow_sub_id}" | field renewals.0.payment_id)
[[ $(curl -fsS -H 'X-Merchant-Id: m_slow_sub' "http://localhost:18081/v1/payments/${slow_renewal_payment}" | field attempts.0.inquiries) -ge 1 ]] ||
  { echo "the renewal payment was captured without an inquiry" >&2; exit 1; }
echo "ok: a renewal that timed out at the bank was captured by inquiry and activated the subscription"

# Stage 4: antifraud before the bank, labelled traffic, the dashboard, antifraud down.
shop() { curl -sS -H 'Content-Type: application/json' -H "X-Merchant-Id: $1" "${@:2}"; }
customer_pay() { # merchant key card email device
  shop "$1" -H "Idempotency-Key: $2" \
    -d "{\"amount\":{\"minor\":500,\"currency\":\"USD\"},\"card_token\":\"$3\",\"customer\":{\"email\":\"$4\",\"device_id\":\"$5\",\"ip\":\"203.0.113.50\"}}" \
    http://localhost:18081/v1/payments
}
for i in 1 2 3; do
  r=$(customer_pay m_fraud "smoke-velocity-$i" "tok_ok_smoke_v$i" v@example.com dev_smoke_velocity)
  [[ $(field status <<<"$r") == captured ]] || { echo "card $i on one device: $r" >&2; exit 1; }
done
fourth=$(customer_pay m_fraud smoke-velocity-4 tok_ok_smoke_v4 v@example.com dev_smoke_velocity)
[[ $(field status <<<"$fourth") == declined && $(field decline.code <<<"$fourth") == fraud_suspected &&
   $(field risk.rules.0 <<<"$fourth") == device_card_velocity ]] || { echo "4th card on one device: $fourth" >&2; exit 1; }
[[ $(curl -fsS http://localhost:18089/v1/test/cards/tok_ok_smoke_v4/charges) == "[]" ]] ||
  { echo "a fraud decline reached the bank" >&2; exit 1; }
echo "ok: the 4th distinct card from one device is declined fraud_suspected before any bank call"

curl -fsS -X POST -H 'Content-Type: application/json' -d '{"kind":"email","value":"banned@example.com","reason":"smoke"}' \
  http://localhost:18092/v1/blocklist >/dev/null
banned=$(customer_pay m_fraud smoke-banned tok_ok_smoke_banned banned@example.com dev_smoke_banned)
[[ $(field decline.code <<<"$banned") == fraud_suspected && $(field risk.rules.0 <<<"$banned") == blocklist ]] ||
  { echo "blocklisted email: $banned" >&2; exit 1; }
echo "ok: a blocklisted email is declined"

curl -fsS -X PUT -H 'Content-Type: application/json' -d '{"rate":10}' http://localhost:18094/v1/scenarios/legit >/dev/null
curl -fsS -X PUT -H 'Content-Type: application/json' -d '{"rate":3}' http://localhost:18094/v1/scenarios/card_testing >/dev/null
sleep 20
curl -fsS -X PUT -H 'Content-Type: application/json' -d '{"rate":0}' http://localhost:18094/v1/scenarios/legit >/dev/null
curl -fsS -X PUT -H 'Content-Type: application/json' -d '{"rate":0}' http://localhost:18094/v1/scenarios/card_testing >/dev/null
sleep 3
traffic=$(curl -fsS http://localhost:18094/metrics)
counted() { awk -v want="$1" '$0 ~ /^trafficgen_payments_total\{/ && index($0, want) {s += $2} END {printf "%d", s}' <<<"$traffic"; }
fraud_caught=$(counted 'label="fraud",merchant="m_shop",outcome="declined_fraud"')
legit_captured=$(counted 'label="legit",merchant="m_shop",outcome="captured"')
errors=$(counted 'outcome="error"')
(( fraud_caught > 0 && legit_captured > 0 && errors == 0 )) ||
  { echo "trafficgen: fraud caught ${fraud_caught}, legit captured ${legit_captured}, errors ${errors}" >&2; exit 1; }
echo "ok: trafficgen ran 20 s: ${fraud_caught} card-testing payments declined as fraud, ${legit_captured} legit captured on m_shop"

curl -fsS http://localhost:13000/api/dashboards/uid/payflow-overview >/dev/null
echo "ok: grafana has the PayFlow overview dashboard"

"${compose[@]}" stop antifraud-1 antifraud-2 >/dev/null 2>&1
open_pay=$(customer_pay m_open smoke-af-open tok_ok_smoke_open o@example.com dev_smoke_open)
[[ $(field status <<<"$open_pay") == captured && $(field risk.unavailable <<<"$open_pay") == True ]] ||
  { echo "fail-open merchant with antifraud down: $open_pay" >&2; exit 1; }
closed_pay=$(customer_pay m_strict smoke-af-closed tok_ok_smoke_closed c@example.com dev_smoke_closed)
[[ $(field status <<<"$closed_pay") == declined && $(field decline.code <<<"$closed_pay") == risk_unavailable ]] ||
  { echo "fail-closed merchant with antifraud down: $closed_pay" >&2; exit 1; }
"${compose[@]}" start antifraud-1 antifraud-2 >/dev/null 2>&1
wait_ready 18092
wait_ready 18093
echo "ok: antifraud down: fail-open merchant captured, fail-closed merchant declined risk_unavailable"

# Once antifraud is back, payments must use it again within seconds, not keep applying the fail
# policy while its gRPC client backs off. A fresh card, device and IP each try, so no rule fires.
back_try=0
checked_again() {
  back_try=$((back_try + 1))
  local r
  r=$(shop m_strict -H "Idempotency-Key: smoke-af-back-${back_try}" \
    -d "{\"amount\":{\"minor\":500,\"currency\":\"USD\"},\"card_token\":\"tok_ok_smoke_back_${back_try}\",\"customer\":{\"device_id\":\"dev_smoke_back_${back_try}\",\"ip\":\"198.18.0.${back_try}\"}}" \
    http://localhost:18081/v1/payments)
  [[ $(field status <<<"$r") == captured && $(field risk.unavailable <<<"$r" 2>/dev/null || echo False) != True ]]
}
wait_until "payments checking with antifraud again after its restart" 5 checked_again
echo "ok: after antifraud restarts, a fail-closed merchant's payments are checked again within ${back_try}s"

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
