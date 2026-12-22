#!/usr/bin/env bash
# The key pair Sealed Secrets decrypts deploy/gitops/secrets with. It is ours, not the controller's
# own, so that every new cluster can open what is in git. Lost: everything has to be sealed again.
#   cert   prints the certificate's path, creating the pair the first time
#   load   puts the pair into the current cluster; before the controller starts, or it makes its own
set -euo pipefail

dir=${PAYFLOW_KEY_DIR:-$HOME/.config/payflow}
key=$dir/sealed-secrets.key
cert=$dir/sealed-secrets.crt
ns=sealed-secrets

case "${1:-}" in
  cert)
    # Never over an existing key, even one left without its certificate.
    if [[ ! -e $key ]]; then
      umask 077
      mkdir -p "$dir"
      openssl req -x509 -newkey rsa:4096 -nodes -days 3650 -subj /CN=payflow-sealed-secrets \
        -keyout "$key" -out "$cert" 2>/dev/null
      echo "created the sealing key $key: back it up" >&2
    fi
    [[ -s $cert ]] || { echo "$cert is missing next to its key" >&2; exit 1; }
    echo "$cert"
    ;;
  load)
    [[ -s $key && -s $cert ]] || { echo "no sealing key in $dir" >&2; exit 1; }
    kubectl get ns "$ns" >/dev/null 2>&1 || kubectl create ns "$ns" >/dev/null
    kubectl -n "$ns" create secret tls sealing-key --key="$key" --cert="$cert" --dry-run=client -o yaml |
      kubectl label --local -f - sealedsecrets.bitnami.com/sealed-secrets-key=active -o yaml |
      kubectl apply -f - >/dev/null
    ;;
  *) echo "usage: $0 cert|load" >&2; exit 2 ;;
esac
