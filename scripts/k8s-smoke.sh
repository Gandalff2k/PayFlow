#!/usr/bin/env bash
# The main flows on the cluster of make k8s-up, through its ingress and kubectl only. The full
# behaviour stays with the compose smoke; this one proves the cluster runs it: a payment and its
# refund, a decline, a renewal, an erasure, antifraud's fail policy, then the invariants.
# It leaves the cluster running and can be rerun: every run uses its own merchant ids and cards.
set -euo pipefail
source "$(dirname "$0")/k8s-lib.sh"

exec > >(while IFS= read -r line; do printf '[%4ds] %s\n' "$SECONDS" "$line"; done) 2>&1

api=http://api.localhost:18000
run=$(date +%s)
serial=$(((run % 99999) * 50)) # 50 simulator cards per run, never reused across runs

pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; }
trap cleanup EXIT
# forward NAMESPACE SERVICE LOCAL_PORT REMOTE_PORT
forward() {
  kubectl -n "$1" port-forward "svc/$2" "$3:$4" >/dev/null 2>&1 &
  pids+=($!)
}
forward payflow vault 28095 8080
forward payflow ledger 28083 8080
forward payflow billing 28085 8080
for port in 28095 28083 28085; do
  timeout 15 bash -c "until (echo > /dev/tcp/127.0.0.1/$port) 2>/dev/null; do sleep 0.2; done"
done

kubectl -n payflow wait deploy --all --for=condition=Available --timeout=2m >/dev/null
echo "ok: every Deployment available"

field() { python3 -c 'import json,sys; v=json.load(sys.stdin)
for k in sys.argv[1].split("."): v=v[int(k)] if isinstance(v, list) else v[k]
print(v)' "$1"; }
owed() { python3 -c 'import json,sys; b=json.load(sys.stdin)["balances"]; print(b[0]["pending_minor"]+b[0]["available_minor"] if b else 0)'; }
shop() { curl -sS -H 'Content-Type: application/json' -H "X-Merchant-Id: $1" "${@:2}"; }
wait_until() {
  local what=$1 seconds=$2; shift 2
  for _ in $(seq 1 "$seconds"); do
    if "$@"; then return 0; fi
    sleep 1
  done
  echo "timed out after ${seconds}s waiting for ${what}" >&2
  exit 1
}
# Simulator card: 999999, two outcome digits bank-sim reads, a serial, the Luhn digit.
sim_pan() {
  python3 - "$1" "$((serial + $2))" <<'PY'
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
    http://localhost:28095/v1/cards | field token
}
balance_is() { [[ $(curl -fsS "http://localhost:28083/v1/merchants/$1/balances" | owed) == "$2" ]]; }

# A payment, a full refund, a decline.
merchant=m_k8s_${run}
paid=$(shop "$merchant" -H "Idempotency-Key: k8s-pay-${run}" \
  -d "{\"amount\":{\"minor\":1099,\"currency\":\"USD\"},\"card_token\":\"$(tokenize "$(sim_pan 00 1)")\"}" "$api/v1/payments")
[[ $(field status <<<"$paid") == captured ]] || { echo "payment: $paid" >&2; exit 1; }
payment_id=$(field id <<<"$paid")
# 10.99 USD: fee = round_half_even(1099 × 290 / 10000) + 30 = 62
wait_until "ledger balance amount - fee" 10 balance_is "$merchant" 1037
echo "ok: payment captured through the ingress, ledger balance amount - fee"
refund=$(shop "$merchant" -o /dev/null -w '%{http_code}' -H "Idempotency-Key: k8s-refund-${run}" -X POST "$api/v1/payments/${payment_id}/refunds")
[[ "$refund" == 201 ]] || { echo "refund: HTTP $refund" >&2; exit 1; }
wait_until "ledger balance -fee" 10 balance_is "$merchant" -62
echo "ok: full refund, ledger balance -fee"
declined=$(shop "$merchant" -H "Idempotency-Key: k8s-stolen-${run}" \
  -d "{\"amount\":{\"minor\":500,\"currency\":\"USD\"},\"card_token\":\"$(tokenize 4000000000009979)\"}" "$api/v1/payments")
[[ $(field status <<<"$declined") == declined ]] || { echo "stolen card: $declined" >&2; exit 1; }
echo "ok: a stolen card is declined"

# A subscription and its renewal a minute later.
sub_merchant=m_k8s_sub_${run}
sub() { shop "$sub_merchant" "$@"; }
plan_id=$(sub -H "Idempotency-Key: k8s-plan-${run}" \
  -d '{"name":"k8s","amount":{"minor":999,"currency":"USD"},"interval":"minute","interval_count":1}' \
  http://localhost:28085/v1/plans | field id)
sub_id=$(sub -H "Idempotency-Key: k8s-sub-${run}" \
  -d "{\"plan_id\":\"${plan_id}\",\"customer_ref\":\"cus_k8s_${run}\",\"card_token\":\"$(tokenize "$(sim_pan 00 2)")\"}" \
  http://localhost:28085/v1/subscriptions | field id)
renewed() { [[ $(sub "http://localhost:28085/v1/subscriptions/${sub_id}" | field paid_periods) == 2 ]]; }
wait_until "the second period" 90 renewed
# Each period: 999 - (round_half_even(999 × 290 / 10000) + 30) = 940
wait_until "ledger balance of two periods" 10 balance_is "$sub_merchant" 1880
echo "ok: subscription renewed after a minute, ledger holds both periods"

# An erasure: two payments of one customer, then the customer is forgotten.
email="erase-${run}@example.com"
ids=()
for i in 1 2; do
  r=$(shop "$merchant" -H "Idempotency-Key: k8s-erase-${run}-$i" \
    -d "{\"amount\":{\"minor\":500,\"currency\":\"USD\"},\"card_token\":\"$(tokenize "$(sim_pan 00 $((2 + i)))")\",\"customer\":{\"email\":\"${email}\",\"device_id\":\"dev_k8s_${run}_$i\",\"ip\":\"198.51.100.$((run % 200 + 1))\"}}" \
    "$api/v1/payments")
  [[ $(field status <<<"$r") == captured ]] || { echo "erasure payment $i: $r" >&2; exit 1; }
  ids+=("$(field id <<<"$r")")
done
r=$(shop "$merchant" -d "{\"email\":\"${email}\"}" "$api/v1/customers/erasures")
erasure_id=$(field id <<<"$r")
erasure_done() { [[ $(shop "$merchant" "$api/v1/customers/erasures/${erasure_id}" | field status) == done ]]; }
wait_until "the erasure applied in payments and antifraud" 15 erasure_done
for id in "${ids[@]}"; do
  [[ $(shop "$merchant" "$api/v1/payments/${id}" | field customer.erased) == True ]] || { echo "payment ${id} not erased" >&2; exit 1; }
done
echo "ok: a customer erased in payments and antifraud"

# antifraud at 0 replicas: each merchant's fail policy; back at 2: checked again.
kubectl -n payflow scale deploy/antifraud --replicas=0 >/dev/null
kubectl -n payflow wait pod -l app.kubernetes.io/name=antifraud --for=delete --timeout=60s >/dev/null
af_pay() { # merchant key card-serial
  shop "$1" -H "Idempotency-Key: $2" \
    -d "{\"amount\":{\"minor\":500,\"currency\":\"USD\"},\"card_token\":\"$(tokenize "$(sim_pan 00 "$3")")\",\"customer\":{\"device_id\":\"dev_$2\",\"ip\":\"198.18.$((run % 250)).$(($3 % 250))\"}}" \
    "$api/v1/payments"
}
open=$(af_pay m_open "k8s-af-open-${run}" 10)
[[ $(field status <<<"$open") == captured && $(field risk.unavailable <<<"$open") == True ]] ||
  { echo "fail-open merchant with antifraud down: $open" >&2; exit 1; }
closed=$(af_pay m_strict "k8s-af-closed-${run}" 11)
[[ $(field status <<<"$closed") == declined && $(field decline.code <<<"$closed") == risk_unavailable ]] ||
  { echo "fail-closed merchant with antifraud down: $closed" >&2; exit 1; }
kubectl -n payflow scale deploy/antifraud --replicas=2 >/dev/null
kubectl -n payflow rollout status deploy/antifraud --timeout=2m >/dev/null
try=0
checked_again() {
  try=$((try + 1))
  local r
  r=$(af_pay m_strict "k8s-af-back-${run}-${try}" $((20 + try)))
  [[ $(field status <<<"$r") == captured && $(field risk.unavailable <<<"$r" 2>/dev/null || echo False) != True ]]
}
# Up to half a minute: while antifraud had no pods its headless Service resolved to nothing, and
# gRPC's resolver backs off exponentially between failed lookups (not configurable). The merchant's
# fail policy covers that time.
wait_until "payments checking with antifraud again" 40 checked_again
echo "ok: antifraud down: fail-open captured, fail-closed declined; back up: checked again within ${try}s"

k8s_invariants
echo "ok: k8s smoke passed"
