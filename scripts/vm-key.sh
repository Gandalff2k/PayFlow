#!/usr/bin/env bash
# The SSH key of the VMs, apart from the owner's own keys: it opens nothing else.
set -euo pipefail

key="${PAYFLOW_KEY_DIR:-$HOME/.config/payflow}/vm_ed25519"
if [ ! -f "$key" ]; then
  mkdir -p "$(dirname "$key")"
  ssh-keygen -q -t ed25519 -N '' -C payflow-vm -f "$key"
fi
echo "$key"
