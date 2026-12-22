#!/usr/bin/env bash
# Argo CD on the current cluster, then one root Application; Argo CD installs the rest from git.
# PROFILE is laptop or ci. REVISION is the branch to follow (default: the chart's).
set -euo pipefail

profile=${PROFILE:-laptop}
values=deploy/gitops/apps/values.yaml
value() { awk -v key="$1:" '$1 == key { print $2; found = 1 } END { exit !found }' "$values"; }
repo=$(value repoURL)
revision=${REVISION:-$(value revision)}
argocd_chart=$(value argocd)

step() { printf '\n== %s (%ds)\n' "$1" "$SECONDS"; }

step "sealing key"
./scripts/sealing-key.sh load

step "Argo CD"
helm upgrade --install argocd argo-cd --repo https://argoproj.github.io/argo-helm --version "$argocd_chart" \
  -n argocd --create-namespace -f deploy/gitops/argocd.yaml --wait --timeout 5m >/dev/null

step "root Application: ${profile}, ${revision}"
kubectl apply -f - >/dev/null <<YAML
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata: {name: root, namespace: argocd}
spec:
  project: default
  destination: {server: https://kubernetes.default.svc, namespace: argocd}
  source:
    repoURL: ${repo}
    targetRevision: ${revision}
    path: deploy/gitops/apps
    helm:
      valuesObject: {profile: ${profile}, revision: ${revision}}
  syncPolicy:
    automated: {prune: true, selfHeal: true}
    retry:
      limit: 10
      backoff: {duration: 10s, factor: 2, maxDuration: 2m}
YAML

# The root is healthy only once its last wave is, so it stands for all of them.
state() { kubectl -n argocd get application root -o jsonpath='{.status.sync.status}/{.status.health.status}'; }
deadline=$((SECONDS + ${TIMEOUT:-1200}))
seen=
until [[ $(state) == Synced/Healthy ]]; do
  now=$(kubectl -n argocd get applications --no-headers -o custom-columns=N:.metadata.name,S:.status.sync.status,H:.status.health.status | awk '$1 != "root" { printf "%s=%s/%s ", $1, $2, $3 }')
  [[ $now == "$seen" ]] || printf '[%4ds] %s\n' "$SECONDS" "$now"
  seen=$now
  if ((SECONDS > deadline)); then
    echo "Argo CD did not settle in time" >&2
    kubectl -n argocd get applications >&2
    exit 1
  fi
  sleep 3
done

step done
kubectl -n argocd get applications
