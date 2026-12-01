#!/usr/bin/env bash
# Starts or stops the demo traffic on a running stack (make up).
set -euo pipefail

trafficgen=http://localhost:18094
rate() {
  curl -fsS -X PUT -H 'Content-Type: application/json' -d "{\"rate\":$2}" "${trafficgen}/v1/scenarios/$1" >/dev/null
}

case "${1:-start}" in
  start)
    for _ in $(seq 1 30); do
      curl -fsS "${trafficgen}/readyz" >/dev/null 2>&1 && break
      sleep 1
    done
    rate legit "${LEGIT_RATE:-10}"
    rate card_testing "${CARD_TESTING_RATE:-2}"
    # 20 devices at 0.08/s: each pays every 250 s, under the 3-cards-per-10-minutes device limit,
    # so only the chargebacks (30 s later, lost at the 2-minute deadline) can stop them.
    rate stolen_cards "${STOLEN_CARDS_RATE:-0.08}"
    cat <<MSG
Traffic running: legit ${LEGIT_RATE:-10}/s, card_testing ${CARD_TESTING_RATE:-2}/s, stolen_cards ${STOLEN_CARDS_RATE:-0.08}/s.
  Dashboard: http://localhost:13000/d/payflow-overview
  Console:   http://localhost:18080 (merchant m_shop, tabs Fraud and Disputes)
  Kafka UI:  http://localhost:18090
Stop the traffic with: make demo-stop
MSG
    ;;
  stop)
    rate legit 0
    rate card_testing 0
    rate stolen_cards 0
    echo "Traffic stopped."
    ;;
  *)
    echo "usage: $0 start|stop" >&2
    exit 2
    ;;
esac
