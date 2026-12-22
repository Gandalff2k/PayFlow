#!/usr/bin/env bash
# Waits until Argo CD has installed everything on the current cluster. TIMEOUT in seconds.
set -euo pipefail

# The root alone is not enough: it turns Healthy the moment it has created the last wave's
# Application, before that one reports anything. Once the root is Synced, every Application exists.
apps() { kubectl -n argocd get applications --no-headers -o custom-columns=N:.metadata.name,S:.status.sync.status,H:.status.health.status; }
settled() { awk '$1 == "root" { root = 1 } $2 != "Synced" || $3 != "Healthy" { bad = 1 } END { exit !(root && !bad) }' <<<"$1"; }
deadline=$((SECONDS + ${TIMEOUT:-1200}))
seen=
while now=$(apps); ! settled "$now"; do
  line=$(awk '{ printf "%s=%s/%s ", $1, $2, $3 }' <<<"$now")
  [[ $line == "$seen" ]] || printf '[%4ds] %s\n' "$SECONDS" "$line"
  seen=$line
  if ((SECONDS > deadline)); then
    echo "Argo CD did not settle in time" >&2
    kubectl -n argocd get applications >&2
    exit 1
  fi
  sleep 3
done
