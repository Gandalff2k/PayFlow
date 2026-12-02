#!/usr/bin/env bash
# Brings the stack up, checks every replica, runs the payment flow end to end, verifies graceful
# shutdown, tears down.
set -euo pipefail

compose=(docker compose -f deploy/compose/compose.yaml)
replicas=("payments-1:18081" "payments-2:18082" "ledger-1:18083" "ledger-2:18084" "billing-1:18085" "billing-2:18086"
  "webhooks-1:18087" "webhooks-2:18088" "bank-sim:18089" "merchant-sim:18091" "console:18080"
  "antifraud-1:18092" "antifraud-2:18093" "trafficgen:18094" "vault:18095" "disputes-1:18096" "disputes-2:18097"
  "settlement-1:18098" "settlement-2:18099")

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
# What the ledger owes the merchant in all: pending (the bank has not settled the capture yet)
# plus available. Settlement files arrive every two minutes and move money between the two at any
# moment, so the checks before stage 7 read the sum.
owed() { python3 -c 'import json,sys; b=json.load(sys.stdin)["balances"][0]; print(b["pending_minor"]+b["available_minor"])'; }
pay() { json -w '\n%{http_code}' -H "Idempotency-Key: $1" -d "{\"amount\":{\"minor\":$2,\"currency\":\"USD\"},\"card_token\":\"$3\"}" "http://localhost:$4/v1/payments"; }
expect_status() {
  local got=${1##*$'\n'}
  [[ "$got" == "$2" ]] || { echo "$3: got HTTP $got, want $2: ${1%$'\n'*}" >&2; exit 1; }
}
# Cards go to vault first, as a checkout page would send them; payments and billing get tokens.
# Simulator cards: 999999, two outcome digits bank-sim reads, a serial, the Luhn digit.
sim_pan() {
  python3 - "$1" "$2" <<'PY'
import sys
body = "999999%s%07d" % (sys.argv[1], int(sys.argv[2]))
total = 0
for i, c in enumerate(reversed(body + "0")):
    d = int(c) * (2 if i % 2 else 1)
    total += d - 9 if d > 9 else d
print(body + str((10 - total % 10) % 10))
PY
}
tokenize() {
  curl -fsS -H 'Content-Type: application/json' -d "{\"pan\":\"$1\",\"exp_month\":12,\"exp_year\":2031}" \
    http://localhost:18095/v1/cards | field token
}
script_card() {
  curl -fsS -X PUT -H 'Content-Type: application/json' -d "{\"pan\":\"$1\",\"outcomes\":$2}" http://localhost:18089/v1/test/cards/script
}
card_charges() {
  curl -fsS -H 'Content-Type: application/json' -d "{\"pan\":\"$1\"}" http://localhost:18089/v1/test/cards/charges
}

ok_token=$(tokenize 4242424242424242)
[[ $ok_token == card_* ]] || { echo "vault tokenize: $ok_token" >&2; exit 1; }
detok=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "http://localhost:18095/v1/cards/${ok_token}/detokenize")
[[ "$detok" == 401 ]] || { echo "detokenize without a caller key: HTTP $detok" >&2; exit 1; }
echo "ok: vault tokenizes a card and refuses to detokenize without a caller key"

wait_balance() {
  local want=$1 got=""
  for _ in $(seq 1 50); do
    got=$(curl -fsS http://localhost:18083/v1/merchants/m_smoke/balances | owed 2>/dev/null || true)
    [[ "$got" == "$want" ]] && return 0
    sleep 0.1
  done
  echo "ledger balance ${got:-none}, want ${want} within 5s" >&2
  exit 1
}

# 10.99 USD: fee = round_half_even(1099 × 290 / 10000) + 30 = 32 + 30 = 62
paid=$(pay smoke-pay 1099 "$ok_token" 18081)
expect_status "$paid" 201 "pay"
payment_id=$(field id <<<"${paid%$'\n'*}")
[[ $(field card.last4 <<<"${paid%$'\n'*}") == 4242 && $(field card.brand <<<"${paid%$'\n'*}") == visa ]] ||
  { echo "payment card summary: ${paid%$'\n'*}" >&2; exit 1; }
wait_balance 1037
echo "ok: payment captured, ledger balance amount - fee"

replay=$(pay smoke-pay 1099 "$ok_token" 18082)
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
declined=$(pay smoke-stolen 500 "$(tokenize 4000000000009979)" 18081)
expect_status "$declined" 201 "stolen card"
[[ $(field status <<<"${declined%$'\n'*}") == declined ]] || { echo "stolen card not declined" >&2; exit 1; }
declined_id=$(field id <<<"${declined%$'\n'*}")
for _ in $(seq 1 50); do
  (( $(ignored) > ignored_before )) && break
  sleep 0.1
done
(( $(ignored) > ignored_before )) || { echo "ledger never consumed payment.declined within 5s" >&2; exit 1; }
postings=$("${compose[@]}" exec -T postgres psql -U payflow -d ledger -Atc "select count(*) from postings where payment_id = '${declined_id}'")
[[ "$postings" == "0" ]] || { echo "declined payment has ${postings} ledger postings" >&2; exit 1; }
slow_pan=$(sim_pan 04 1)
slow=$(pay smoke-slow 500 "$(tokenize "$slow_pan")" 18082)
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
payment_field() { json "http://localhost:18081/v1/payments/$1" | field "$2"; }
payment_is() { [[ $(payment_field "$1" status) == "$2" ]]; }

fo_pan=$(sim_pan 00 2)
script_card "$fo_pan" '["do_not_honor","approved"]'
fo=$(pay smoke-fo 1000 "$(tokenize "$fo_pan")" 18081)
expect_status "$fo" 201 "failover"
fo_body=${fo%$'\n'*}
[[ $(field status <<<"$fo_body") == captured && $(field attempts.0.bank <<<"$fo_body") == bank_a &&
   $(field attempts.0.decline.code <<<"$fo_body") == do_not_honor && $(field attempts.1.bank <<<"$fo_body") == bank_b ]] ||
  { echo "failover: $fo_body" >&2; exit 1; }
echo "ok: do_not_honor on bank_a, captured on bank_b in the same request"

wait_until "the slow payment captured by inquiry" 20 payment_is "$slow_id" captured
slow_charges=$(card_charges "$slow_pan")
python3 -c 'import json,sys; c=json.loads(sys.argv[1]); sys.exit(0 if len(c) == 1 and c[0]["requests"] == 1 and c[0]["status"] == "approved" else 1)' "$slow_charges" ||
  { echo "slow card charges: $slow_charges" >&2; exit 1; }
[[ $(payment_field "$slow_id" attempts.0.inquiries) -ge 1 ]] || { echo "slow payment captured without an inquiry" >&2; exit 1; }
echo "ok: the bank answered after the timeout, inquiry captured it, the card was charged once"

lost_pan=$(sim_pan 00 3)
script_card "$lost_pan" '["lost","approved"]'
lost=$(pay smoke-lost 700 "$(tokenize "$lost_pan")" 18082)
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
sub_pan=$(sim_pan 00 4)
script_card "$sub_pan" '["approved","insufficient_funds","approved"]'
sub_token=$(tokenize "$sub_pan")
plan_id=$(sub -H 'Idempotency-Key: smoke-plan' \
  -d '{"name":"Smoke","amount":{"minor":999,"currency":"USD"},"interval":"minute","interval_count":1}' \
  http://localhost:18085/v1/plans | field id)
sub_id=$(sub -H 'Idempotency-Key: smoke-sub' \
  -d "{\"plan_id\":\"${plan_id}\",\"customer_ref\":\"cus_smoke\",\"card_token\":\"${sub_token}\"}" \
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
sub_balance() { [[ $(curl -fsS http://localhost:18084/v1/merchants/m_sub/balances | owed 2>/dev/null) == 1880 ]]; }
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
slow_sub_pan=$(sim_pan 00 5)
script_card "$slow_sub_pan" '["slow","approved"]'
slow_sub_token=$(tokenize "$slow_sub_pan")
slow_plan=$(slow_sub -H 'Idempotency-Key: smoke-slow-plan' \
  -d '{"name":"Slow","amount":{"minor":999,"currency":"USD"},"interval":"month","interval_count":1}' \
  http://localhost:18085/v1/plans | field id)
slow_sub_id=$(slow_sub -H 'Idempotency-Key: smoke-slow-sub' \
  -d "{\"plan_id\":\"${slow_plan}\",\"customer_ref\":\"cus_slow\",\"card_token\":\"${slow_sub_token}\"}" \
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
  r=$(customer_pay m_fraud "smoke-velocity-$i" "$(tokenize "$(sim_pan 00 $((10 + i)))")" v@example.com dev_smoke_velocity)
  [[ $(field status <<<"$r") == captured ]] || { echo "card $i on one device: $r" >&2; exit 1; }
done
# Card 1 again under a new token: vault's fingerprint makes it the same card, not a 4th.
again=$(customer_pay m_fraud smoke-velocity-again "$(tokenize "$(sim_pan 00 11)")" v@example.com dev_smoke_velocity)
[[ $(field status <<<"$again") == captured ]] || { echo "the same card under a new token: $again" >&2; exit 1; }
echo "ok: one card tokenized twice counts as one card for antifraud"
fourth_pan=$(sim_pan 00 14)
fourth=$(customer_pay m_fraud smoke-velocity-4 "$(tokenize "$fourth_pan")" v@example.com dev_smoke_velocity)
[[ $(field status <<<"$fourth") == declined && $(field decline.code <<<"$fourth") == fraud_suspected &&
   $(field risk.rules.0 <<<"$fourth") == device_card_velocity ]] || { echo "4th card on one device: $fourth" >&2; exit 1; }
[[ $(card_charges "$fourth_pan") == "[]" ]] ||
  { echo "a fraud decline reached the bank" >&2; exit 1; }
echo "ok: the 4th distinct card from one device is declined fraud_suspected before any bank call"

curl -fsS -X POST -H 'Content-Type: application/json' -d '{"kind":"email","value":"banned@example.com","reason":"smoke"}' \
  http://localhost:18092/v1/blocklist >/dev/null
banned=$(customer_pay m_fraud smoke-banned "$(tokenize "$(sim_pan 00 15)")" banned@example.com dev_smoke_banned)
[[ $(field decline.code <<<"$banned") == fraud_suspected && $(field risk.rules.0 <<<"$banned") == blocklist ]] ||
  { echo "blocklisted email: $banned" >&2; exit 1; }
echo "ok: a blocklisted email is declined"

missing=$(customer_pay m_fraud smoke-missing card_doesnotexist m@example.com dev_smoke_missing)
[[ $(field status <<<"$missing") == declined && $(field decline.code <<<"$missing") == card_not_found ]] ||
  { echo "unknown token: $missing" >&2; exit 1; }
echo "ok: a token vault does not know is declined card_not_found"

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

open_token=$(tokenize "$(sim_pan 00 16)")
closed_token=$(tokenize "$(sim_pan 00 17)")
"${compose[@]}" stop antifraud-1 antifraud-2 >/dev/null 2>&1
open_pay=$(customer_pay m_open smoke-af-open "$open_token" o@example.com dev_smoke_open)
[[ $(field status <<<"$open_pay") == captured && $(field risk.unavailable <<<"$open_pay") == True ]] ||
  { echo "fail-open merchant with antifraud down: $open_pay" >&2; exit 1; }
closed_pay=$(customer_pay m_strict smoke-af-closed "$closed_token" c@example.com dev_smoke_closed)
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
  local r token
  token=$(tokenize "$(sim_pan 00 $((100 + back_try)))")
  r=$(shop m_strict -H "Idempotency-Key: smoke-af-back-${back_try}" \
    -d "{\"amount\":{\"minor\":500,\"currency\":\"USD\"},\"card_token\":\"${token}\",\"customer\":{\"device_id\":\"dev_smoke_back_${back_try}\",\"ip\":\"198.18.0.${back_try}\"}}" \
    http://localhost:18081/v1/payments)
  [[ $(field status <<<"$r") == captured && $(field risk.unavailable <<<"$r" 2>/dev/null || echo False) != True ]]
}
wait_until "payments checking with antifraud again after its restart" 5 checked_again
echo "ok: after antifraud restarts, a fail-closed merchant's payments are checked again within ${back_try}s"

# Stage 6: disputes. Chargebacks come from bank-sim's test endpoint with short deadlines; the
# saga finds the payment, freezes the amount, waits for the merchant and settles in the ledger.
dsp() { curl -sS -H 'Content-Type: application/json' -H 'X-Merchant-Id: m_dispute' "$@"; }
secret=$(dsp -d '{"url":"http://merchant-sim:8080/webhooks/m_dispute"}' http://localhost:18087/v1/webhook-endpoints | field secret)
curl -fsS -X PUT -H 'Content-Type: application/json' -d "{\"secret\":\"${secret}\"}" http://localhost:18091/v1/endpoints/m_dispute/secret
dispute_pay() { # key pan device
  local r
  r=$(dsp -H "Idempotency-Key: $1" \
    -d "{\"amount\":{\"minor\":2000,\"currency\":\"USD\"},\"card_token\":\"$(tokenize "$2")\",\"customer\":{\"device_id\":\"$3\",\"ip\":\"198.18.1.1\"}}" \
    http://localhost:18081/v1/payments)
  [[ $(field status <<<"$r") == captured ]] || { echo "dispute payment $1: $r" >&2; exit 1; }
  echo "$r"
}
chargeback() { # payment-json reason outcome-if-contested respond-within
  local body
  body=$(python3 - "$1" "$2" "$3" "$4" <<'PY'
import json, sys
p = json.loads(sys.argv[1])
a = next(a for a in p["attempts"] if a["status"] == "approved")
print(json.dumps({"bank": a["bank"], "attempt_id": a["id"], "reason": sys.argv[2],
                  "outcome_if_contested": sys.argv[3], "respond_within": sys.argv[4]}))
PY
)
  curl -fsS -H 'Content-Type: application/json' -d "$body" http://localhost:18089/v1/test/chargebacks | field case_id
}
dispute_of() { dsp "http://localhost:18096/v1/disputes?payment_id=$1" | field "disputes.0.$2" 2>/dev/null; }
dispute_is() { [[ $(dispute_of "$1" status) == "$2" && $(dispute_of "$1" funds) == "$3" ]]; }
dispute_balance() { curl -fsS http://localhost:18084/v1/merchants/m_dispute/balances | field "balances.0.$1"; }
balance_is() {
  [[ $(curl -fsS http://localhost:18084/v1/merchants/m_dispute/balances | owed) == "$1" && $(dispute_balance reserved_minor) == "$2" ]]
}
payment_knows_dispute() { [[ $(dsp "http://localhost:18081/v1/payments/$1" | field disputes.0.status 2>/dev/null) == "$2" ]]; }

# Each 20.00 payment: fee round_half_even(2000 × 290 / 10000) + 30 = 88, so 1912 available.
won_pay=$(dispute_pay smoke-dsp-won 4242424242424242 dev_dsp_won)
won_id=$(field id <<<"$won_pay")
chargeback "$won_pay" product_not_received won 2m >/dev/null
wait_until "dispute frozen and waiting for the merchant" 30 dispute_is "$won_id" needs_response frozen
# The freeze moves the amount out of what the merchant can be paid: 1912 - 2000 = -88.
wait_until "the disputed amount reserved in the ledger" 10 balance_is -88 2000
echo "ok: a chargeback became a dispute with the amount frozen (available 1912 - 2000, reserved 2000)"
wait_until "payments to learn of the dispute" 10 payment_knows_dispute "$won_id" open
refused=$(dsp -w '\n%{http_code}' -H 'Idempotency-Key: smoke-dsp-refund' -d '{}' "http://localhost:18082/v1/payments/${won_id}/refunds")
expect_status "$refused" 409 "refund during a dispute"
[[ $(field error.code <<<"${refused%$'\n'*}") == payment_disputed ]] || { echo "refund during a dispute: $refused" >&2; exit 1; }
echo "ok: a refund of a disputed payment is refused 409 payment_disputed"
won_dispute=$(dispute_of "$won_id" id)
contested=$(dsp -w '\n%{http_code}' -d '{"action":"contest","evidence":{"text":"delivered, tracking 1Z999"}}' \
  "http://localhost:18097/v1/disputes/${won_dispute}/respond")
expect_status "$contested" 200 "contest"
wait_until "the bank to decide the contested dispute" 60 dispute_is "$won_id" won released
wait_until "the reserve released" 10 balance_is 1912 0
wait_until "payments to learn the dispute was won" 10 payment_knows_dispute "$won_id" won
echo "ok: contested and won: funds released, payment shows the dispute won"

# Unanswered fraud disputes, one on a payment with a device, one on a subscription's payment.
fraud_pan=$(sim_pan 00 40)
fraud_pay=$(dispute_pay smoke-dsp-fraud "$fraud_pan" dev_dsp_fraud)
fraud_id=$(field id <<<"$fraud_pay")
dsub_plan=$(dsp -H 'Idempotency-Key: smoke-dsp-plan' \
  -d '{"name":"Dispute","amount":{"minor":999,"currency":"USD"},"interval":"month","interval_count":1}' \
  http://localhost:18085/v1/plans | field id)
dsub_id=$(dsp -H 'Idempotency-Key: smoke-dsp-sub' \
  -d "{\"plan_id\":\"${dsub_plan}\",\"customer_ref\":\"cus_dispute\",\"card_token\":\"$(tokenize "$(sim_pan 00 41)")\"}" \
  http://localhost:18085/v1/subscriptions | field id)
dsub_field() { dsp "http://localhost:18085/v1/subscriptions/${dsub_id}" | field "$1"; }
dsub_active() { [[ $(dsub_field status) == active ]]; }
wait_until "dispute subscription active" 20 dsub_active
dsub_pay=$(dsp "http://localhost:18081/v1/payments/$(dsub_field renewals.0.payment_id)")
dsub_pay_id=$(field id <<<"$dsub_pay")
chargeback "$fraud_pay" fraudulent lost 15s >/dev/null
chargeback "$dsub_pay" fraudulent lost 15s >/dev/null
wait_until "the unanswered fraud dispute lost and debited" 60 dispute_is "$fraud_id" lost debited
wait_until "the subscription's fraud dispute lost and debited" 30 dispute_is "$dsub_pay_id" lost debited
for id in "$fraud_id" "$dsub_pay_id"; do
  # Our deadline and the bank's own close of an unanswered case come at the same time; either
  # closes it lost.
  [[ $(dispute_of "$id" resolution) =~ ^(deadline|bank)$ && $(dispute_of "$id" response.by 2>/dev/null || echo deadline) == deadline ]] ||
    { echo "unanswered dispute on ${id}: $(dsp "http://localhost:18096/v1/disputes?payment_id=${id}")" >&2; exit 1; }
done
# 1912 + (1912 - 2000 - 1500) + (999 - 59 - 999 - 1500) = -1235
wait_until "the debits and fees in the ledger" 10 balance_is -1235 0
echo "ok: unanswered fraud disputes lost at the deadline: amount and a 15.00 fee debited"
dsub_canceled() { [[ $(dsub_field status) == canceled && $(dsub_field end_reason) == dispute_lost ]]; }
wait_until "the subscription canceled for the lost dispute" 15 dsub_canceled
echo "ok: the lost dispute canceled the subscription (dispute_lost)"
learned() {
  python3 - "$(curl -fsS http://localhost:18092/v1/blocklist)" <<'PY'
import json, sys
entries = [e for e in json.loads(sys.argv[1])["entries"] if e["reason"].startswith("dispute_lost:")]
kinds = sorted(e["kind"] for e in entries)
sys.exit(0 if kinds == ["card", "card", "device"] and any(e["value"] == "dev_dsp_fraud" for e in entries) else 1)
PY
}
wait_until "antifraud to block the cards and the device" 15 learned
same_card=$(customer_pay m_dispute smoke-dsp-again "$(tokenize "$fraud_pan")" again@example.com dev_dsp_new)
[[ $(field decline.code <<<"$same_card") == fraud_suspected && $(field risk.rules.0 <<<"$same_card") == blocklist ]] ||
  { echo "the charged-back card under a new token: $same_card" >&2; exit 1; }
same_device=$(customer_pay m_dispute smoke-dsp-device "$(tokenize "$(sim_pan 00 42)")" other@example.com dev_dsp_fraud)
[[ $(field decline.code <<<"$same_device") == fraud_suspected ]] ||
  { echo "a new card from the charged-back device: $same_device" >&2; exit 1; }
echo "ok: antifraud learned from the lost fraud disputes: the card (any token) and the device are declined"

wd_pay=$(dispute_pay smoke-dsp-wd 4242424242424242 dev_dsp_wd)
wd_id=$(field id <<<"$wd_pay")
wd_case=$(chargeback "$wd_pay" general won 2m)
wait_until "the dispute to be withdrawn waiting" 30 dispute_is "$wd_id" needs_response frozen
curl -fsS -X POST "http://localhost:18089/v1/test/chargebacks/${wd_case}/withdraw"
wait_until "the withdrawn dispute released" 30 dispute_is "$wd_id" withdrawn released
wait_until "the reserve back to zero" 10 balance_is $((-1235 + 1912)) 0
echo "ok: a withdrawn chargeback released the frozen funds"

# Crash: ledger is down while the freeze runs, then a disputes replica dies; the freeze still
# happens exactly once.
"${compose[@]}" stop ledger-1 >/dev/null 2>&1
cr_pay=$(dispute_pay smoke-dsp-crash 4242424242424242 dev_dsp_crash)
cr_id=$(field id <<<"$cr_pay")
chargeback "$cr_pay" general won 2m >/dev/null
freeze_retrying() {
  local id
  id=$(dispute_of "$cr_id" id) || return 1
  [[ -n "$id" ]] || return 1
  python3 - "$(dsp "http://localhost:18096/v1/disputes/${id}")" <<'PY'
import json, sys
steps = {s["step"]: s for s in json.loads(sys.argv[1])["steps"]}
sys.exit(0 if "freeze" in steps and steps["freeze"]["status"] == "pending" and steps["freeze"]["attempts"] >= 2 else 1)
PY
}
wait_until "the freeze step retrying while ledger is down" 40 freeze_retrying
"${compose[@]}" kill disputes-1 >/dev/null 2>&1
"${compose[@]}" start ledger-1 >/dev/null 2>&1
wait_ready 18083
dispute_of_2() { [[ $(curl -sS -H 'X-Merchant-Id: m_dispute' "http://localhost:18097/v1/disputes?payment_id=${cr_id}" | field disputes.0.status 2>/dev/null) == needs_response ]]; }
wait_until "the surviving replica to finish the freeze" 90 dispute_of_2
freezes=$("${compose[@]}" exec -T postgres psql -U payflow -d ledger -Atc \
  "select count(*) from postings where kind = 'dispute_freeze' and payment_id = '${cr_id}'")
[[ "$freezes" == 1 ]] || { echo "${freezes} freeze postings after the crash" >&2; exit 1; }
"${compose[@]}" start disputes-1 >/dev/null 2>&1
wait_ready 18096
echo "ok: ledger down and a disputes replica killed mid-saga: the freeze posted exactly once"

off=$("${compose[@]}" exec -T postgres psql -U payflow -d ledger -Atc \
  "select count(*) from (select currency from entries group by currency having sum(amount_minor) <> 0) x")
[[ "$off" == 0 ]] || { echo "ledger does not sum to zero in ${off} currencies" >&2; exit 1; }
echo "ok: the ledger sums to zero per currency after every dispute path"
dispute_webhooks() {
  python3 - "$(curl -fsS 'http://localhost:18091/v1/received?endpoint=m_dispute')" <<'PY'
import json, sys
received = json.loads(sys.argv[1])["received"]
types = {r["type"] for r in received if r["answered_status"] == 200}
sys.exit(0 if {"dispute.opened", "dispute.won", "dispute.lost"} <= types and all(r["signature_valid"] for r in received) else 1)
PY
}
wait_until "signed dispute webhooks" 20 dispute_webhooks
echo "ok: merchant-sim received dispute.opened, dispute.won and dispute.lost with valid signatures"

# Stage 7: settlement and payouts. bank-sim closes a business period every two minutes and
# serves each bank's file ten seconds later; settlement reconciles it against the ledger.
bank_period=$(curl -fsS http://localhost:18089/v1/test/settlement/period | field settlement_period)
"${compose[@]}" logs settlement-1 | grep -q "\"settlement_period\":\"${bank_period}\"" \
  || { echo "settlement and bank-sim disagree on SETTLEMENT_PERIOD (bank-sim: ${bank_period})" >&2; exit 1; }
echo "ok: settlement and bank-sim use the same business period (${bank_period})"

stl() { curl -sS -H 'Content-Type: application/json' -H "X-Merchant-Id: $1" "${@:2}"; }
stl_balance() { curl -fsS "http://localhost:18083/v1/merchants/$1/balances" | field "balances.0.$2" 2>/dev/null; }
for m in m_settle m_payfail; do
  secret=$(stl "$m" -d "{\"url\":\"http://merchant-sim:8080/webhooks/${m}\"}" http://localhost:18087/v1/webhook-endpoints | field secret)
  curl -fsS -X PUT -H 'Content-Type: application/json' -d "{\"secret\":\"${secret}\"}" "http://localhost:18091/v1/endpoints/${m}/secret"
done
# The rail rejects m_payfail before it has money, so no scheduled run can pay it first.
curl -fsS -X PUT -H 'Content-Type: application/json' -d '{"fail":true}' http://localhost:18089/v1/test/payouts/merchants/m_payfail
settle_pay() { # merchant key serial; a scripted approval, so bank_a's own declines and failover stay out
  local pan r
  pan=$(sim_pan 00 "$3")
  script_card "$pan" '["approved"]'
  r=$(stl "$1" -H "Idempotency-Key: $2" -d "{\"amount\":{\"minor\":1000,\"currency\":\"USD\"},\"card_token\":\"$(tokenize "$pan")\"}" \
    http://localhost:18081/v1/payments)
  python3 - "$r" <<'PY'
import json, sys
p = json.loads(sys.argv[1])
bank = next((a["bank"] for a in p.get("attempts", []) if a["status"] == "approved"), "")
if p.get("status") != "captured" or bank != "bank_a":
    sys.exit("settlement payment: %s" % sys.argv[1])
print(p["id"])
PY
}
s_drop=$(settle_pay m_settle stl-drop 7101)
s_amount=$(settle_pay m_settle stl-amount 7102)
s_dup=$(settle_pay m_settle stl-dup 7103)
s_clean=$(settle_pay m_settle stl-clean 7104)
settle_pay m_payfail stl-fail 7105 >/dev/null
faults=$(curl -fsS -H 'Content-Type: application/json' -d "{\"bank\":\"bank_a\",\"faults\":[{\"drop\":\"${s_drop}\"},
  {\"amount\":\"${s_amount}\",\"delta_minor\":-1},{\"duplicate\":\"${s_dup}\"},{\"unknown\":{\"currency\":\"USD\",\"gross_minor\":777}}]}" \
  http://localhost:18089/v1/test/settlement/faults)
s_unknown=$(field unknown_refs.0 <<<"$faults")
# 10.00 USD: fee round_half_even(1000 × 290 / 10000) + 30 = 59, so 941 net per payment.
pending_only() { [[ $(stl_balance m_settle pending_minor) == 3764 && $(stl_balance m_settle available_minor) == 0 ]]; }
wait_until "four captures pending" 10 pending_only
echo "ok: captures land in pending, not available"

stl_started=$SECONDS
disc_kinds() {
  python3 - "$(curl -fsS 'http://localhost:18098/v1/discrepancies?limit=500')" "$s_drop" "$s_amount" "$s_dup" "$s_unknown" <<'PY'
import json, sys
d = json.loads(sys.argv[1])["discrepancies"]
want = dict(zip(sys.argv[2:], ["missing_in_bank", "amount_mismatch", "duplicate_in_bank", "missing_in_ledger"]))
ours = [x for x in d if x["item_ref"] in want and x["status"] == "open"]
got = {x["item_ref"]: x["kind"] for x in ours}
sys.exit(0 if len(ours) == 4 and got == want else 1)
PY
}
# Matched captures become available after the file of their period: the clean one, and the first
# line of the duplicated one.
released() { [[ $(stl_balance m_settle pending_minor) == 1882 ]]; }
wait_until "the clean captures released by the bank's file" 200 released
echo "ok: matched captures moved to available after the file ($((SECONDS - stl_started))s)"

curl -fsS -X POST http://localhost:18098/v1/payout-runs >/dev/null
payout_status() { stl "$1" "http://localhost:18098/v1/payouts?limit=5" | field payouts.0.status 2>/dev/null; }
paid_out() { [[ $(payout_status m_settle) == paid && $(stl_balance m_settle available_minor) == 0 && $(stl_balance m_settle in_transit_minor) == 0 ]]; }
wait_until "m_settle paid out" 30 paid_out
[[ $(stl_balance m_settle pending_minor) == 1882 ]] || { echo "the dropped and the changed capture must stay pending" >&2; exit 1; }
echo "ok: payout drained m_settle's available balance to zero; the dropped and changed captures stay pending"
payfail_back() {
  [[ $(stl_balance m_payfail available_minor) == 941 ]] || return 1
  [[ $(payout_status m_payfail) == failed ]] && return 0
  curl -fsS -X POST http://localhost:18098/v1/payout-runs >/dev/null; return 1
}
wait_until "m_payfail's failed payout returned to available" 200 payfail_back
echo "ok: a payout the rail rejects is cancelled and the money is available again"
payout_webhooks() {
  python3 - "$(curl -fsS 'http://localhost:18091/v1/received?endpoint=m_settle')" "$(curl -fsS 'http://localhost:18091/v1/received?endpoint=m_payfail')" <<'PY'
import json, sys
ok, fail = (json.loads(a)["received"] for a in sys.argv[1:])
good = lambda rs, t: any(r["type"] == t and r["answered_status"] == 200 and r["signature_valid"] for r in rs)
sys.exit(0 if good(ok, "payout.completed") and good(fail, "payout.failed") else 1)
PY
}
wait_until "payout webhooks" 20 payout_webhooks
echo "ok: merchant-sim received payout.completed and payout.failed with valid signatures"

wait_until "all four planted faults as discrepancies" 300 disc_kinds
echo "ok: exactly the four planted faults became discrepancies of the right kinds ($((SECONDS - stl_started))s)"
disc_events=$("${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic settlement.events --from-beginning --timeout-ms 5000 2>/dev/null \
  | grep '"settlement.discrepancy_found"' | grep -cE "${s_drop}|${s_amount}|${s_dup}|${s_unknown}" || true)
(( disc_events == 4 )) || { echo "${disc_events} discrepancy events for the planted faults, want 4" >&2; exit 1; }
echo "ok: settlement.discrepancy_found × 4 in Kafka"

unbalanced=$("${compose[@]}" exec -T postgres psql -U payflow -d ledger -Atc \
  "select count(*) from (select currency from entries group by currency having sum(amount_minor) <> 0) x")
[[ "$unbalanced" == 0 ]] || { echo "the ledger does not sum to zero in ${unbalanced} currencies" >&2; exit 1; }
echo "ok: the ledger sums to zero per currency"

rss() { curl -fsS http://localhost:18098/metrics | awk '/^process_resident_memory_bytes/ {printf "%d", $2 / 1048576}'; }
rss_before=$(rss)
last=$(curl -fsS http://localhost:18089/v1/test/settlement/period | field period)
load_period=$((last - 1000))
curl -fsS -H 'Content-Type: application/json' -d "{\"bank\":\"bank_load\",\"period\":${load_period},\"lines\":100000}" \
  http://localhost:18089/v1/test/settlement/synthetic >/dev/null
load_start=$(date +%s.%N)
curl -fsS -H 'Content-Type: application/json' -d "{\"bank\":\"bank_load\",\"period\":${load_period}}" http://localhost:18098/v1/files/fetch >/dev/null
load_booked() { [[ $(curl -fsS 'http://localhost:18098/v1/files?bank=bank_load' | field files.0.status 2>/dev/null) == booked ]]; }
wait_until "the 100 000-line file ingested and matched" 30 load_booked
load_secs=$(python3 -c "import time; print(round(time.time() - $load_start, 1))")
lines=$(curl -fsS 'http://localhost:18098/v1/files?bank=bank_load' | field files.0.lines)
[[ "$lines" == 100000 ]] || { echo "large file has ${lines} lines" >&2; exit 1; }
echo "ok: a 100 000-line file streamed in and matched in ${load_secs}s (settlement-1 RSS ${rss_before} → $(rss) MiB, either replica may have run it)"

# Stage 5: card numbers live only in vault. Every PAN used above and by trafficgen (published
# test cards and the simulator range) is looked for in every other service's database, every
# Kafka topic and every container's log, and in vault's database too, which holds only ciphertext.
# The look-arounds keep a hex run inside a ciphertext from matching by chance.
pan_regex='(?<![0-9a-fA-F])(999999[0-9]{10}|4242424242424242|4000000000009995|4000000000000002|4000000000009979)(?![0-9a-fA-F])'
pan_hits() { grep -cP "$pan_regex" || true; }
for db in payments billing antifraud ledger webhooks vault disputes settlement; do
  hits=$("${compose[@]}" exec -T postgres pg_dump -U payflow -d "$db" --data-only | pan_hits)
  [[ "$hits" == 0 ]] || { echo "${hits} lines with a card number in the ${db} database" >&2; exit 1; }
done
vault_cards=$("${compose[@]}" exec -T postgres psql -U payflow -d vault -Atc "select count(*) from cards")
(( vault_cards > 100 )) || { echo "vault holds only ${vault_cards} cards after trafficgen" >&2; exit 1; }
topics=$("${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep -v '^__')
kafka_hits=0
for topic in $topics; do
  n=$("${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic "$topic" --from-beginning --timeout-ms 4000 2>/dev/null | pan_hits)
  kafka_hits=$((kafka_hits + n))
done
(( kafka_hits == 0 )) || { echo "${kafka_hits} Kafka messages with a card number" >&2; exit 1; }
log_hits=$("${compose[@]}" logs --no-color 2>&1 | pan_hits)
(( log_hits == 0 )) || { echo "${log_hits} log lines with a card number" >&2; exit 1; }
echo "ok: no card number in any database (vault: ciphertext only, ${vault_cards} cards), Kafka topic or container log"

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
