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
REPO=$repo REVISION=$revision PROFILE=$profile envsubst '$REPO $REVISION $PROFILE' <deploy/gitops/root.yaml |
  kubectl apply -f - >/dev/null

./scripts/gitops-wait.sh

step done
kubectl -n argocd get applications
