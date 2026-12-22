#!/usr/bin/env bash
# A k6 scenario on the cluster (make k8s-load SCENARIO=ramp), then a minute-by-minute table of what
# moved inside: answered RPS, p99s, replicas, pool waits, Postgres CPU, consumer lag. AFTER is how
# long to keep recording once k6 stops, to see the scale-down.
set -euo pipefail
source "$(dirname "$0")/k8s-lib.sh"

scenario=${SCENARIO:-ramp}
after=${AFTER:-0}

start=$(date +%s)
echo "== ${scenario} on the cluster =="
k6_start "$scenario" "${RATE:-}" "${DURATION:-}"
k6_status=0
k6_wait 40m || k6_status=$?
if ((after > 0)); then
  echo "recording ${after}s after the load"
  sleep "$after"
fi
end=$(date +%s)

# Per minute; the first is the k6 setup.
python3 - "$prom" "$start" "$end" <<'PY'
import json, sys, urllib.parse, urllib.request
prom, start, end = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
def series(q):
    url = prom + "/api/v1/query_range?" + urllib.parse.urlencode({"query": q, "start": start + 60, "end": end, "step": 60})
    out = {}
    for r in json.load(urllib.request.urlopen(url))["data"]["result"]:
        key = r["metric"].get("deployment", "")
        out[key] = {int(t): float(v) for t, v in r["values"]}
    return out
cols = [
    ("RPS", 'sum(rate(payments_requests_total{endpoint="create_payment"}[1m]))', "%.0f"),
    ("p99 s", 'histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{job="payments",route="POST /v1/payments"}[1m])))', "%.2f"),
    ("Check p99 ms", '1000 * histogram_quantile(0.99, sum by (le) (rate(antifraud_check_duration_seconds_bucket[1m])))', "%.0f"),
    ("pool waits/s", 'sum(rate(db_pool_empty_acquire_total{job="payments",pool="api"}[1m]))', "%.0f"),
    ("pg CPU", 'sum(rate(container_cpu_usage_seconds_total{namespace="payflow-platform",pod=~"pg-[0-9]+",container="postgres"}[1m]))', "%.2f"),
    ("ledger lag p99 s", 'histogram_quantile(0.99, sum by (le) (rate(consumer_lag_seconds_bucket{job="ledger"}[1m])))', "%.2f"),
]
replicas = series('max by (deployment) (max_over_time(kube_deployment_status_replicas_available{namespace="payflow",deployment=~"payments|antifraud|vault|ledger|billing|webhooks"}[1m]))')
data = [(name, series(q).get("", {}), fmt) for name, q, fmt in cols]
deps = ["payments", "antifraud", "vault", "ledger", "billing", "webhooks"]
print("| min | " + " | ".join(n for n, _, _ in data) + " | replicas " + "/".join(d[:4] for d in deps) + " |")
print("|" + "---|" * (len(data) + 2))
times = sorted(set(t for _, s, _ in data for t in s))
for i, t in enumerate(times):
    cells = [(fmt % s[t]) if t in s and s[t] == s[t] else "–" for _, s, fmt in data]
    reps = "/".join(str(int(replicas.get(d, {}).get(t, 0))) for d in deps)
    print(f"| {i + 1} | " + " | ".join(cells) + f" | {reps} |")
PY

echo "-- invariants --"
inv_status=0
k8s_invariants || inv_status=$?
((k6_status == 0 && inv_status == 0)) || { echo "k6 exit ${k6_status}, invariants exit ${inv_status}" >&2; exit 1; }
