#!/usr/bin/env bash
# From nothing to a green smoke on an EC2 server. It costs money until make cloud-down, so Terraform
# shows its plan and waits for a yes.
set -euo pipefail
cd "$(dirname "$0")/.."

. ./scripts/cloud-env.sh
./scripts/node-up.sh aws
echo "make cloud-down   deletes the server and everything around it; until then it is billed"
