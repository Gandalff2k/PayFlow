# Shared by the k8s scripts: k6 inside the cluster, Prometheus queries, the invariants.
# shellcheck shell=bash

prom=http://prometheus.localhost:18000

# promq EXPR: one number from Prometheus now.
promq() {
  curl -fsS --get "${prom}/api/v1/query" --data-urlencode "query=$1" | python3 -c 'import json,sys
r=json.load(sys.stdin)["data"]["result"]
print("%.4g" % float(r[0]["value"][1]) if r else "0")'
}

# k6_start SCENARIO [RATE DURATION]: k6 as a Job in the cluster, sending through Traefik, the path
# a merchant's request takes. Returns once its first requests reach Prometheus.
k6_start() {
  kubectl -n payflow create configmap k6-script --from-file=deploy/load/payments.js --dry-run=client -o yaml |
    kubectl apply -f - >/dev/null
  kubectl -n payflow delete job k6 --ignore-not-found --wait >/dev/null
  kubectl apply -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: k6, namespace: payflow}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: k6
          image: grafana/k6:1.0.0
          args: [run, -o, experimental-prometheus-rw, /load/payments.js]
          env:
            - {name: SCENARIO, value: "$1"}
            - {name: RATE, value: "${2:-}"}
            - {name: DURATION, value: "${3:-}"}
            - {name: PAYMENTS_URLS, value: http://traefik.kube-system.svc.cluster.local}
            - {name: PAYMENTS_HOST, value: api.localhost}
            - {name: VAULT_URL, value: http://vault:8080}
            - {name: K6_PROMETHEUS_RW_SERVER_URL, value: http://monitoring-kube-prometheus-prometheus.payflow-platform.svc:9090/api/v1/write}
            - {name: K6_PROMETHEUS_RW_TREND_STATS, value: "p(50),p(95),p(99)"}
          volumeMounts: [{name: script, mountPath: /load}]
      volumes: [{name: script, configMap: {name: k6-script}}]
YAML
  local before
  before=$(promq 'sum(k6_http_reqs_total{name="create"})')
  timeout 300 bash -c "until [[ \$(curl -fsS --get '${prom}/api/v1/query' --data-urlencode 'query=sum(k6_http_reqs_total{name=\"create\"})' |
    python3 -c 'import json,sys; r=json.load(sys.stdin)[\"data\"][\"result\"]; print(r[0][\"value\"][1] if r else 0)') != ${before} ]]; do sleep 2; done"
}

# k6_wait: until the k6 Job ends; fails when k6 did, which includes crossing its thresholds.
k6_wait() {
  local status=""
  until [[ -n $status ]]; do
    sleep 5
    status=$(kubectl -n payflow get job k6 -o jsonpath='{.status.conditions[?(@.status=="True")].type}' | grep -oE 'Complete|Failed' || true)
  done
  kubectl -n payflow logs job/k6 | grep -E 'http_req_failed|http_reqs|dropped_iterations|create|thresholds' | sed 's/^/k6: /' || true
  [[ $status == Complete ]]
}

# k8s_invariants: cmd/invariants through a port-forward to the primary, as the read-only role.
k8s_invariants() {
  kubectl -n payflow-platform port-forward svc/pg-rw 25432:5432 >/dev/null 2>&1 &
  local pf=$! password status=0
  timeout 15 bash -c 'until (echo > /dev/tcp/127.0.0.1/25432) 2>/dev/null; do sleep 0.2; done'
  password=$(kubectl -n payflow-platform get secret pg-role-readonly -o jsonpath='{.data.password}' | base64 -d)
  go run ./cmd/invariants -postgres "postgres://payflow_readonly:${password}@localhost:25432" \
    -bank-sim http://bank.localhost:18000 -settle 60s || status=$?
  kill "$pf" 2>/dev/null || true
  return "$status"
}
