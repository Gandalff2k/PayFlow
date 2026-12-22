#!/usr/bin/env bash
# Rotates vault's card master key on the cluster with no downtime:
#   1. a new key joins VAULT_KEYS as the active one; rolling restart: new cards use it, old open;
#   2. vault rekey moves every stored card onto it;
#   3. no card is left on an old key;
#   4. the old keys leave VAULT_KEYS; rolling restart.
# "k8s-rekey.sh cards" does steps 2 and 3 alone, onto the key that is active now: for a cluster whose
# keys come from git, where steps 1 and 4 are commits.
# Key material goes from openssl to the Secret through kubectl; it is never printed.
set -euo pipefail

ns=payflow
secret=vault-keys

get() { kubectl -n "$ns" get secret "$secret" -o jsonpath="{.data.$1}" | base64 -d; }
# put KEY VALUE...: replaces those keys of the Secret, keeping the others.
put() {
  local patch="{}"
  while (($#)); do
    patch=$(python3 -c 'import base64,json,sys; p=json.loads(sys.argv[1]); p[sys.argv[2]]=base64.b64encode(sys.argv[3].encode()).decode(); print(json.dumps(p))' "$patch" "$1" "$2")
    shift 2
  done
  kubectl -n "$ns" patch secret "$secret" --type merge -p "{\"data\":${patch}}" >/dev/null
}
# A finished rollout is not enough: the old pods keep answering on open keep-alive connections
# while they terminate. Before rekey they hold only the old key, and a card already moved to the
# new one fails to open there; so the restart counts as done once they are gone.
restart_vault() {
  local pods
  pods=$(kubectl -n "$ns" get pods -l app.kubernetes.io/name=vault -o name)
  kubectl -n "$ns" rollout restart deploy/vault >/dev/null
  kubectl -n "$ns" rollout status deploy/vault --timeout=3m >/dev/null
  # shellcheck disable=SC2086
  kubectl -n "$ns" wait --for=delete $pods --timeout=2m >/dev/null 2>&1 || true
}

# move_cards KEY: every stored card onto KEY, the active one; fails if any is left behind.
move_cards() {
  local image pull left
  echo "2. vault rekey"
  image=$(kubectl -n "$ns" get deploy vault -o jsonpath='{.spec.template.spec.containers[0].image}')
  # The kubelet checks the pull secret even for an image already on the node.
  pull=$(kubectl -n "$ns" get deploy vault -o jsonpath='{.spec.template.spec.imagePullSecrets}')
  kubectl -n "$ns" delete job vault-rekey --ignore-not-found --wait >/dev/null
  kubectl apply -f - >/dev/null <<EOF
apiVersion: batch/v1
kind: Job
metadata: {name: vault-rekey, namespace: ${ns}}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      imagePullSecrets: ${pull:-[]}
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: rekey
          image: ${image}
          args: [rekey]
          env:
            - name: DB_USER
              valueFrom: {secretKeyRef: {name: pg-role-vault, key: username}}
            - name: DB_PASSWORD
              valueFrom: {secretKeyRef: {name: pg-role-vault, key: password}}
            - name: DATABASE_URL
              value: postgres://\$(DB_USER):\$(DB_PASSWORD)@pg-rw.payflow-platform.svc:5432/vault?sslmode=require&connect_timeout=3
          envFrom: [{secretRef: {name: ${secret}}}]
          securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
EOF
  kubectl -n "$ns" wait job/vault-rekey --for=condition=Complete --timeout=10m >/dev/null ||
    { kubectl -n "$ns" logs job/vault-rekey | tail -5 >&2; exit 1; }
  kubectl -n "$ns" logs job/vault-rekey | grep '"rekey done"'
  echo "3. cards left on other keys"
  left=$(kubectl -n "$ns" logs job/vault-rekey | grep '"rekey done"' |
    python3 -c 'import json,sys; print(sum(n for k,n in json.load(sys.stdin)["cards_by_key"].items() if k!=sys.argv[1]))' "$1")
  [[ $left == 0 ]] || { echo "${left} cards still on an old key; not removing it" >&2; exit 1; }
}

if [[ ${1:-} == cards ]]; then
  move_cards "$(get VAULT_ACTIVE_KEY)"
  exit
fi

# The controller would later restore the sealed value over the patched one, and the new key, which
# the cards are encrypted with by then, exists nowhere else.
owner=$(kubectl -n "$ns" get secret "$secret" -o jsonpath='{.metadata.ownerReferences[*].kind}')
if [[ $owner == *SealedSecret* ]]; then
  echo "${secret} comes from git through a SealedSecret; patching it here would lose the new key" >&2
  exit 1
fi

keys=$(get VAULT_KEYS)
old=$(get VAULT_ACTIVE_KEY)
new="k$(( $(tr ',' '\n' <<<"$keys" | cut -d: -f1 | tr -dc '0-9\n' | sort -n | tail -1) + 1 ))"
echo "1. ${new} added and active (was ${old}); rolling restart of vault"
put VAULT_KEYS "${keys},${new}:$(openssl rand -base64 32)" VAULT_ACTIVE_KEY "$new"
restart_vault

move_cards "$new"

echo "4. old keys removed; rolling restart of vault"
put VAULT_KEYS "$(tr ',' '\n' <<<"$(get VAULT_KEYS)" | grep "^${new}:")"
restart_vault
echo "vault rotated to ${new}"
