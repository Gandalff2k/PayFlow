#!/usr/bin/env bash
# Creates the cluster's Secrets with freshly generated keys, once: a Secret that exists is kept, so
# rerunning never rotates a key under running services. Values go from openssl straight to
# kubectl through a pipe; nothing is written to disk or printed.
set -euo pipefail

platform=payflow-platform
apps=payflow
databases=(payments vault antifraud billing ledger webhooks disputes settlement)

kubectl get ns "$platform" >/dev/null 2>&1 || kubectl create ns "$platform" >/dev/null
kubectl get ns "$apps" >/dev/null 2>&1 || kubectl create ns "$apps" >/dev/null

exists() { kubectl -n "$1" get secret "$2" >/dev/null 2>&1; }
hex() { openssl rand -hex "$1"; }
key() { openssl rand -base64 32; }

# secret NAMESPACE NAME TYPE: KEY=VALUE lines on stdin.
secret() {
  kubectl -n "$1" create secret generic "$2" --type="$3" --from-env-file=/dev/stdin \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  echo "created secret $1/$2"
}

for db in "${databases[@]}" readonly; do
  name=pg-role-$db
  role=$db
  [[ $db == readonly ]] && role=payflow_readonly
  exists "$platform" "$name" && continue
  # The services read the same password from their own namespace.
  password=$(hex 24)
  printf 'username=%s\npassword=%s\n' "$role" "$password" | secret "$platform" "$name" kubernetes.io/basic-auth
  printf 'username=%s\npassword=%s\n' "$role" "$password" | secret "$apps" "$name" kubernetes.io/basic-auth
done

vault_api_key=$(hex 24)
if ! exists "$apps" vault-keys; then
  printf 'VAULT_KEYS=k1:%s\nVAULT_ACTIVE_KEY=k1\nVAULT_FINGERPRINT_KEY=%s\nVAULT_CALLERS=payments:%s\n' \
    "$(key)" "$(key)" "$vault_api_key" | secret "$apps" vault-keys Opaque
  # The caller key payments presents to vault; only written together with vault's side.
  printf 'VAULT_API_KEY=%s\n' "$vault_api_key" | secret "$apps" payments-vault-key Opaque
fi

exists "$apps" pii-keys ||
  printf 'PII_KEYS=k1:%s\nPII_ACTIVE_KEY=k1\nPII_SUBJECT_KEY=%s\n' "$(key)" "$(key)" | secret "$apps" pii-keys Opaque
