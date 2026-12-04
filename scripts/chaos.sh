#!/usr/bin/env bash
# One chaos experiment under load (stage 11): steady k6 traffic, a minute of steady state, the
# fault, the recovery, then the invariants and the numbers before, during and after.
#
#   make chaos-up                      the stack with toxiproxy in front of each bank
#   make chaos EXP=bank-down           one experiment; without EXP, all of them one after another
#
# Experiments: bank-down bank-slow bank-blackhole payments-kill antifraud-down redis-down
#              kafka-restart postgres-restart
set -euo pipefail

compose=(docker compose -f deploy/compose/compose.yaml -f deploy/compose/chaos.yaml)
prom=http://localhost:19090
toxi=http://localhost:18474
banksim=http://localhost:18089
grafana=http://localhost:13000
steady=${STEADY:-60}  # seconds of steady state before the fault
hold=${HOLD:-60}      # seconds the fault lasts
recover=${RECOVER:-60} # seconds watched after it is removed
rate=${RATE:-100}

all=(bank-down bank-slow bank-blackhole payments-kill antifraud-down redis-down kafka-restart postgres-restart)

promq() {
  curl -fsS --get "${prom}/api/v1/query" --data-urlencode "query=$1" | python3 -c 'import json,sys
r=json.load(sys.stdin)["data"]["result"]
print("%.4g" % float(r[0]["value"][1]) if r else "n/a")'
}

# window SECONDS: approval share, p99 of POST /v1/payments and requests in flight per bank over
# the last SECONDS.
window() {
  local w="$1s"
  printf 'approved %s · p99 %ss · over 4 s %s · 5xx/s %s · attempts/s a=%s b=%s c=%s · skipped/s %s' \
    "$(promq "sum(increase(payments_requests_total{endpoint=\"create_payment\",outcome=\"captured\"}[${w}])) / sum(increase(payments_requests_total{endpoint=\"create_payment\"}[${w}]))")" \
    "$(promq "histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{job=\"payments\",route=\"POST /v1/payments\"}[${w}])))")" \
    "$(promq "1 - sum(rate(http_request_duration_seconds_bucket{job=\"payments\",route=\"POST /v1/payments\",le=\"4.0\"}[${w}])) / sum(rate(http_request_duration_seconds_count{job=\"payments\",route=\"POST /v1/payments\"}[${w}]))")" \
    "$(promq "sum(rate(http_request_duration_seconds_count{job=\"payments\",route=\"POST /v1/payments\",code=~\"5..\"}[${w}]))")" \
    "$(promq "sum(rate(payments_attempts_total{bank=\"bank_a\"}[${w}]))")" \
    "$(promq "sum(rate(payments_attempts_total{bank=\"bank_b\"}[${w}]))")" \
    "$(promq "sum(rate(payments_attempts_total{bank=\"bank_c\"}[${w}]))")" \
    "$(promq "sum(rate(payments_bank_skipped_total[${w}]))")"
}

annotate() {
  curl -fsS -u admin:admin -H 'Content-Type: application/json' \
    -d "{\"text\":\"chaos: $1\",\"tags\":[\"chaos\"]}" "${grafana}/api/annotations" >/dev/null 2>&1 || true
}

toxic() { # proxy name type attributes-json
  curl -fsS -H 'Content-Type: application/json' \
    -d "{\"name\":\"$2\",\"type\":\"$3\",\"attributes\":$4}" "${toxi}/proxies/$1/toxics" >/dev/null
}
untoxic() { curl -fsS -X DELETE "${toxi}/proxies/$1/toxics/$2" >/dev/null; }
bank_mode() { curl -fsS -X PUT -H 'Content-Type: application/json' -d "{\"mode\":\"$2\"}" "${banksim}/v1/test/banks/$1/mode" >/dev/null; }

inject() {
  case "$1" in
    bank-down) bank_mode bank_a down ;;
    bank-slow) toxic bank_a slow latency '{"latency":2500,"jitter":0}' ;;
    bank-blackhole) toxic bank_a blackhole timeout '{"timeout":0}' ;;
    payments-kill) "${compose[@]}" kill -s KILL payments-1 >/dev/null ;;
    antifraud-down) "${compose[@]}" stop antifraud-1 antifraud-2 >/dev/null ;;
    redis-down) "${compose[@]}" stop redis >/dev/null ;;
    kafka-restart) "${compose[@]}" stop kafka >/dev/null ;;
    postgres-restart) "${compose[@]}" stop postgres >/dev/null ;;
    *) echo "unknown experiment $1" >&2; exit 2 ;;
  esac
}

remove() {
  case "$1" in
    bank-down) bank_mode bank_a normal ;;
    bank-slow) untoxic bank_a slow ;;
    bank-blackhole) untoxic bank_a blackhole ;;
    payments-kill) "${compose[@]}" start payments-1 >/dev/null ;;
    antifraud-down) "${compose[@]}" start antifraud-1 antifraud-2 >/dev/null ;;
    redis-down) "${compose[@]}" start redis >/dev/null ;;
    kafka-restart) "${compose[@]}" start kafka >/dev/null ;;
    postgres-restart) "${compose[@]}" start postgres >/dev/null ;;
  esac
}

# How long a fault lasts: killing payments is a moment, a restart is as long as it takes.
held() {
  case "$1" in
    payments-kill) echo 20 ;;
    kafka-restart | postgres-restart) echo 30 ;;
    *) echo "$hold" ;;
  esac
}

breaker_a() { curl -fsS "http://localhost:$1/metrics" 2>/dev/null | awk '$1 == "payments_breaker_state{target=\"bank_a\"}" {printf "%d", $2}'; }

# watch_fault EXP SECONDS: lasts the fault, and measures what it should show: how soon
# bank_a's breaker opens on each replica, or whether readiness reports a Postgres that is down.
watch_fault() {
  local exp=$1 secs=$2 start now open1="" open2="" ready=""
  start=$(date +%s.%N)
  while :; do
    now=$(date +%s.%N)
    python3 -c "import sys; sys.exit(0 if $now - $start < $secs else 1)" || break
    case "$exp" in
      bank-*)
        [[ -z $open1 && $(breaker_a 18081) == 2 ]] && open1=$(python3 -c "print(round($now - $start, 1))")
        [[ -z $open2 && $(breaker_a 18082) == 2 ]] && open2=$(python3 -c "print(round($now - $start, 1))")
        ;;
      postgres-restart)
        [[ -z $ready ]] && ready=$(curl -s -o /dev/null -w '%{http_code}' -m 2 http://localhost:18082/readyz)
        ;;
    esac
    sleep 0.5
  done
  case "$exp" in
    bank-*) echo "bank_a breaker open after: payments-1 ${open1:-never}s, payments-2 ${open2:-never}s" ;;
    postgres-restart) echo "payments-2 /readyz with Postgres down: HTTP ${ready}" ;;
  esac
}

experiment() {
  local exp=$1 fault
  fault=$(held "$exp")
  local total=$((steady + fault + recover + 30))
  echo "== ${exp}: ${rate}/s for ${total}s (steady ${steady}s, fault ${fault}s, recovery ${recover}s) =="
  # --no-deps: the stack is up; run would otherwise recreate payments from compose's defaults,
  # dropping a BANK_BREAKERS=off given to chaos-up.
  "${compose[@]}" --profile load run --rm --no-deps -e SCENARIO=chaos -e RATE="$rate" -e DURATION="${total}s" k6 \
    >"${TMPDIR:-/tmp}/chaos-${exp}-k6.log" 2>&1 &
  local k6=$!
  sleep "$((steady + 20))" # k6 setup tokenizes cards for about 20 s
  echo "before: $(window "$steady")"
  annotate "${exp} start"
  inject "$exp"
  watch_fault "$exp" "$fault"
  echo "during: $(window "$fault")"
  remove "$exp"
  annotate "${exp} end"
  sleep "$recover"
  echo "after:  $(window "$((recover / 2))")"
  case "$exp" in
    bank-*) echo "bank_a breaker after recovery: payments-1 $(breaker_a 18081), payments-2 $(breaker_a 18082) (0 closed)" ;;
  esac
  wait "$k6" || echo "k6 exited with $? (log: ${TMPDIR:-/tmp}/chaos-${exp}-k6.log)"
  echo "-- invariants --"
  go run ./cmd/invariants -settle 60s || { echo "${exp}: invariants FAILED" >&2; return 1; }
}

exp=${EXP:-}
[[ -n "$exp" ]] || { echo "EXP is required: one of ${all[*]} or all" >&2; exit 2; }
curl -fsS "${toxi}/version" >/dev/null || { echo "toxiproxy is not up: make chaos-up" >&2; exit 2; }
if [[ "$exp" == all ]]; then
  failed=0
  for e in "${all[@]}"; do experiment "$e" || failed=1; done
  exit "$failed"
fi
experiment "$exp"
