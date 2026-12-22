#!/usr/bin/env bash
# The stack on an empty local k3d cluster, installed by Argo CD from GitHub: what runs is what is
# pushed, not the working tree. make k8s-up is the path for local changes.
set -euo pipefail

cluster=payflow
if k3d cluster list "$cluster" >/dev/null 2>&1; then
  echo "cluster ${cluster} exists; make k8s-down first" >&2
  exit 1
fi
k3d cluster create --config deploy/k8s/k3d.yaml --wait
kubectl config use-context "k3d-${cluster}" >/dev/null
./scripts/gitops-bootstrap.sh
cat <<'EOF'
Argo CD     http://argocd.localhost:18000 (admin; password:
            kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d)
console     http://console.localhost:18000
API         http://api.localhost:18000
EOF
