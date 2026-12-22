#!/usr/bin/env bash
# Deletes the VM, its disks and what was only good for reaching it. The image and SSH key stay.
set -euo pipefail
cd "$(dirname "$0")/.."

terraform -chdir=deploy/terraform/libvirt destroy -auto-approve -input=false
rm -f deploy/ansible/ssh_config ~/.config/payflow/vm.kubeconfig ~/.config/payflow/vm_known_hosts
