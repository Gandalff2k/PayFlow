#!/usr/bin/env bash
# The cluster's Secrets with freshly generated keys, each made once: one that exists is kept, so
# rerunning never rotates a key under running services.
#   apply (default)  into the current cluster
#   seal             encrypted for Sealed Secrets into deploy/gitops/secrets, for git; also asks for
#                    the token that pulls the private images from GHCR
# Values go from openssl straight to kubectl or kubeseal through a pipe; nothing is written to disk
# or printed in the clear.
set -euo pipefail

mode=${1:-apply}
platform=payflow-platform
apps=payflow
databases=(payments vault antifraud billing ledger webhooks disputes settlement)
sealed=deploy/gitops/secrets

hex() { openssl rand -hex "$1"; }
key() { openssl rand -base64 32; }

case "$mode" in
  apply)
    for ns in "$platform" "$apps"; do
      kubectl get ns "$ns" >/dev/null 2>&1 || kubectl create ns "$ns" >/dev/null
    done
    exists() { kubectl -n "$1" get secret "$2" >/dev/null 2>&1; }
    # store NAMESPACE NAME: a Secret manifest on stdin.
    store() { kubectl apply -f - >/dev/null; }
    ;;
  seal)
    cert=$(./scripts/sealing-key.sh cert)
    mkdir -p "$sealed"
    exists() { [[ -s $sealed/$1.$2.yaml ]]; }
    store() {
      local file=$sealed/$1.$2.yaml
      kubeseal --cert "$cert" --format yaml >"$file.tmp" || { rm -f "$file.tmp"; return 1; }
      mv "$file.tmp" "$file"
    }
    ;;
  *) echo "usage: $0 [apply|seal]" >&2; exit 2 ;;
esac

# secret NAMESPACE NAME TYPE KUBECTL_SOURCE: the data on stdin, KEY=VALUE lines by default.
secret() {
  kubectl -n "$1" create secret generic "$2" --type="$3" "${4:---from-env-file=/dev/stdin}" \
    --dry-run=client -o yaml | store "$1" "$2"
  echo "created secret $1/$2"
}

# Of two Secrets that share a value, the one checked for is written last: an interrupted run makes
# both again instead of leaving them apart.
for db in "${databases[@]}" readonly; do
  name=pg-role-$db
  role=$db
  [[ $db == readonly ]] && role=payflow_readonly
  exists "$platform" "$name" && continue
  # The services read the same password from their own namespace.
  password=$(hex 24)
  printf 'username=%s\npassword=%s\n' "$role" "$password" | secret "$apps" "$name" kubernetes.io/basic-auth
  printf 'username=%s\npassword=%s\n' "$role" "$password" | secret "$platform" "$name" kubernetes.io/basic-auth
done

if ! exists "$apps" vault-keys; then
  vault_api_key=$(hex 24)
  # The caller key payments presents to vault; only written together with vault's side.
  printf 'VAULT_API_KEY=%s\n' "$vault_api_key" | secret "$apps" payments-vault-key Opaque
  printf 'VAULT_KEYS=k1:%s\nVAULT_ACTIVE_KEY=k1\nVAULT_FINGERPRINT_KEY=%s\nVAULT_CALLERS=payments:%s\n' \
    "$(key)" "$(key)" "$vault_api_key" | secret "$apps" vault-keys Opaque
fi

exists "$apps" pii-keys ||
  printf 'PII_KEYS=k1:%s\nPII_ACTIVE_KEY=k1\nPII_SUBJECT_KEY=%s\n' "$(key)" "$(key)" | secret "$apps" pii-keys Opaque

if [[ $mode == seal ]] && ! exists "$apps" ghcr-pull; then
  token=
  if [[ -t 0 ]]; then
    read -rsp 'GitHub token (classic, read:packages only; empty to skip): ' token
    echo
  fi
  if [[ -z $token ]]; then
    echo "skipped secret $apps/ghcr-pull: no token given"
  else
    # GHCR takes any user name with a token.
    printf '{"auths":{"ghcr.io":{"auth":"%s"}}}' "$(printf 'payflow:%s' "$token" | base64 -w0)" |
      secret "$apps" ghcr-pull kubernetes.io/dockerconfigjson --from-file=.dockerconfigjson=/dev/stdin
  fi
fi
