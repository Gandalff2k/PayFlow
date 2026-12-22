#!/usr/bin/env bash
# What a failed e2e run leaves for its artifact: pods, events, Helm history, the description of
# every pod that is not ready, the last 200 log lines of each payflow container.
set -uo pipefail

out=${1:?usage: k8s-dump.sh DIR}
mkdir -p "$out/logs"
kubectl get pods -A -o wide > "$out/pods.txt" 2>&1
kubectl get events -A --sort-by=.lastTimestamp > "$out/events.txt" 2>&1
kubectl get cluster,pooler,kafka,kafkatopic,database,scaledobject,hpa,jobs -A > "$out/resources.txt" 2>&1
for release in platform:payflow-platform payflow:payflow; do
  helm history "${release%%:*}" -n "${release##*:}" > "$out/helm-${release%%:*}.txt" 2>&1
done
kubectl get pods -A --no-headers | awk '{split($3, r, "/"); if (r[1] != r[2] && $4 != "Completed") print $1, $2}' |
  while read -r ns pod; do kubectl -n "$ns" describe pod "$pod"; done > "$out/not-ready.txt" 2>&1
for ns in payflow payflow-platform; do
  for pod in $(kubectl -n "$ns" get pods -o name); do
    kubectl -n "$ns" logs "$pod" --all-containers --tail=200 --prefix > "$out/logs/${ns}_${pod#pod/}.log" 2>&1
    kubectl -n "$ns" logs "$pod" --all-containers --tail=200 --prefix --previous >> "$out/logs/${ns}_${pod#pod/}.log" 2>/dev/null
  done
done
echo "cluster state in $out"
