#!/usr/bin/env bash
# One experiment on the cluster under k6 traffic: a minute of steady state, the action, the rest
# of the run, then the numbers and the invariants.
#
#   make k8s-experiment EXP=rollout       rolling restart of payments, antifraud, ledger in turn
#   make k8s-experiment EXP=pg-failover   the Postgres primary pod deleted
#   make k8s-experiment EXP=rekey         vault's card master key rotated (scripts/k8s-rekey.sh)
#   make k8s-experiment EXP=keda-ledger   the ledger held at 0 replicas for 2 minutes, then released
set -euo pipefail
source "$(dirname "$0")/k8s-lib.sh"

exp=${EXP:?EXP is rollout, pg-failover, rekey or keda-ledger}
rate=${RATE:-200}
duration=${DURATION:-6m}
steady=${STEADY:-60}

exec > >(while IFS= read -r line; do printf '[%4ds] %s\n' "$SECONDS" "$line"; done) 2>&1

# window SECONDS: what k6 and payments saw over the last SECONDS.
window() {
  local w="$1s"
  printf 'k6 requests %s · failed %s (5xx %s, no answer %s) · p99 %ss · approved %s' \
    "$(promq "sum(increase(k6_http_reqs_total{name=\"create\"}[${w}]))")" \
    "$(promq "sum(increase(k6_http_reqs_total{name=\"create\",status!~\"20.|409\"}[${w}]))")" \
    "$(promq "sum(increase(k6_http_reqs_total{name=\"create\",status=~\"5..\"}[${w}]))")" \
    "$(promq "sum(increase(k6_http_reqs_total{name=\"create\",status=\"0\"}[${w}]))")" \
    "$(promq "histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{job=\"payments\",route=\"POST /v1/payments\"}[${w}])))")" \
    "$(promq "sum(increase(payments_requests_total{endpoint=\"create_payment\",outcome=\"captured\"}[${w}])) / sum(increase(payments_requests_total{endpoint=\"create_payment\"}[${w}]))")"
}
restarts() { kubectl -n payflow get pods -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | awk '{s+=$1} END {print s+0}'; }

# Right after make k8s-up the replica may still be joining.
if [[ $exp == pg-failover ]]; then
  kubectl -n payflow-platform wait cluster/pg --for=condition=Ready --timeout=6m >/dev/null
fi
echo "== ${exp}: k6 at ${rate}/s for ${duration} through Traefik =="
k6_start chaos "$rate" "$duration"
sleep "$steady"
echo "before: $(window "$steady")"
restarts_before=$(restarts)
start=$SECONDS

case "$exp" in
  rollout)
    for d in payments antifraud ledger; do
      t=$SECONDS
      kubectl -n payflow rollout restart "deploy/$d" >/dev/null
      kubectl -n payflow rollout status "deploy/$d" --timeout=5m >/dev/null
      echo "${d} rolled in $((SECONDS - t))s"
    done
    ;;
  pg-failover)
    old=$(kubectl -n payflow-platform get cluster pg -o jsonpath='{.status.currentPrimary}')
    kubectl -n payflow-platform delete pod "$old" --wait=false >/dev/null
    t=$SECONDS
    until [[ $(kubectl -n payflow-platform get cluster pg -o jsonpath='{.status.currentPrimary}') != "$old" ]]; do sleep 0.5; done
    echo "primary ${old} deleted; $(kubectl -n payflow-platform get cluster pg -o jsonpath='{.status.currentPrimary}') promoted after $((SECONDS - t))s"
    kubectl -n payflow-platform wait cluster/pg --for=condition=Ready --timeout=5m >/dev/null
    echo "both instances ready again after $((SECONDS - t))s"
    kubectl -n payflow wait deploy --all --for=condition=Available --timeout=2m >/dev/null
    ;;
  rekey)
    "$(dirname "$0")/k8s-rekey.sh"
    ;;
  keda-ledger)
    # KEDA's pause holds the ledger at 0 replicas while payments go on; then the lag it left.
    lag() {
      kubectl -n payflow-platform exec kafka-dual-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:9092 --describe --group ledger 2>/dev/null |
        awk '$6 ~ /^[0-9]+$/ {s += $6} END {print s + 0}'
    }
    kubectl -n payflow annotate scaledobject ledger autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
    sleep "${HOLD:-120}"
    echo "ledger held at 0 for ${HOLD:-120}s: lag $(lag) records"
    kubectl -n payflow annotate scaledobject ledger autoscaling.keda.sh/paused-replicas- >/dev/null
    t=$SECONDS peak=0
    while :; do
      n=$(lag) r=$(kubectl -n payflow get deploy ledger -o jsonpath='{.status.readyReplicas}')
      ((${r:-0} > peak)) && peak=${r:-0}
      ((n < 200)) && break
      ((SECONDS - t > 300)) && { echo "lag still ${n} after 300s" >&2; break; }
      sleep 2
    done
    echo "released: lag under 200 after $((SECONDS - t))s; ledger ready replicas peaked at ${peak}"
    ;;
  *) echo "unknown experiment ${exp}" >&2; exit 2 ;;
esac

took=$((SECONDS - start + 10))
sleep 10
echo "during: $(window "$took")"
echo "service restarts during the experiment: $(($(restarts) - restarts_before))"
k6_wait
echo "whole run: $(window "$(( ${duration%m} * 60 ))")"
echo "-- invariants --"
k8s_invariants
