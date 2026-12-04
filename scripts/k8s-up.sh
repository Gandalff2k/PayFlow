#!/usr/bin/env bash
# The whole stack on a local k3d cluster, from zero or over a running one:
# cluster, operators, monitoring, Secrets, images, the platform chart, then the services chart.
set -euo pipefail

cluster=payflow
registry=localhost:15000
cnpg_chart=0.29.2       # CloudNativePG 1.30.2
strimzi_chart=1.3.1
monitoring_chart=94.4.2 # kube-prometheus-stack
keda_chart=2.21.1
autoscale=${AUTOSCALE:-1}
images=(payments ledger billing webhooks antifraud vault disputes settlement bank-sim merchant-sim trafficgen console)

for tool in k3d helm kubectl docker; do
  command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 2; }
done

step() { printf '\n== %s (%ds)\n' "$1" "$SECONDS"; }

step cluster
k3d cluster list "$cluster" >/dev/null 2>&1 || k3d cluster create --config deploy/k8s/k3d.yaml --wait
kubectl config use-context "k3d-${cluster}" >/dev/null
# Strimzi's RBAC goes into the namespace it watches, so that namespace comes first.
for ns in payflow-platform payflow; do
  kubectl get ns "$ns" >/dev/null 2>&1 || kubectl create ns "$ns" >/dev/null
done

step "operators and monitoring"
helm repo add cnpg https://cloudnative-pg.github.io/charts >/dev/null
helm repo add strimzi https://strimzi.io/charts/ >/dev/null
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null
helm repo add kedacore https://kedacore.github.io/charts >/dev/null
helm repo update cnpg strimzi prometheus-community kedacore >/dev/null
helm upgrade --install cnpg cnpg/cloudnative-pg --version "$cnpg_chart" \
  -n cnpg-system --create-namespace --wait >/dev/null
helm upgrade --install strimzi strimzi/strimzi-kafka-operator --version "$strimzi_chart" \
  -n strimzi --create-namespace --set 'watchNamespaces={payflow-platform}' --wait >/dev/null
./scripts/k8s-secrets.sh
helm upgrade --install keda kedacore/keda --version "$keda_chart" -n keda --create-namespace --wait >/dev/null
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack --version "$monitoring_chart" \
  -n payflow-platform -f deploy/k8s/monitoring.yaml --wait --timeout 10m >/dev/null

step images
docker compose -f deploy/compose/compose.yaml build --quiet
tags=()
for image in "${images[@]}"; do
  tag=$(docker image inspect --format '{{.Id}}' "payflow/${image}:dev" | cut -d: -f2 | cut -c1-12)
  docker tag "payflow/${image}:dev" "${registry}/payflow/${image}:${tag}"
  docker push --quiet "${registry}/payflow/${image}:${tag}" >/dev/null
  tags+=(--set "image.tags.${image}=${tag}")
done

step "platform: Postgres, Kafka, Redis"
helm upgrade --install platform deploy/helm/platform -n payflow-platform >/dev/null
kubectl -n payflow-platform wait cluster/pg --for=condition=Ready --timeout=5m
timeout 120 bash -c 'until kubectl -n payflow-platform get deploy pg-pooler-rw >/dev/null 2>&1; do sleep 2; done'
kubectl -n payflow-platform rollout status deploy/pg-pooler-rw --timeout=3m >/dev/null
kubectl -n payflow-platform wait kafka/kafka --for=condition=Ready --timeout=5m
kubectl -n payflow-platform wait kafkatopic --all --for=condition=Ready --timeout=2m >/dev/null
# A Database can be reconciled before its role exists; the operator retries it.
kubectl -n payflow-platform wait database --all --for=jsonpath='{.status.applied}'=true --timeout=2m >/dev/null

# The compose dashboard, one JSON for both; Grafana's sidecar loads labelled ConfigMaps.
kubectl -n payflow-platform create configmap payflow-dashboard \
  --from-file=deploy/compose/grafana/dashboards/payflow-overview.json --dry-run=client -o yaml |
  kubectl label --local -f - grafana_dashboard=1 -o yaml | kubectl apply -f - >/dev/null

step "services"
if [[ $autoscale == 0 ]]; then tags+=(--set autoscaling.enabled=false); fi
helm upgrade --install payflow deploy/helm/payflow -n payflow "${tags[@]}" --wait --timeout 5m >/dev/null
kubectl -n payflow get deploy

step done
cat <<'EOF'
console     http://console.localhost:18000
API         http://api.localhost:18000
Grafana     http://grafana.localhost:18000
Prometheus  http://prometheus.localhost:18000
EOF
