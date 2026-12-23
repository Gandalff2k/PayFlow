#!/usr/bin/env bash
# From nothing to a green smoke on a local VM.
set -euo pipefail
cd "$(dirname "$0")/.."

./scripts/vm-image.sh >/dev/null
./scripts/node-up.sh libvirt -auto-approve -input=false
echo "make vm-down      deletes the VM and its disks"
