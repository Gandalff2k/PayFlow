#!/usr/bin/env bash
# node-up.sh ROOT [terraform apply flags]: from nothing to a green smoke on the machine of
# deploy/terraform/ROOT. Terraform makes it, Ansible the k3s node, Argo CD installs what is pushed.
# Run again, it brings an existing machine back to that state. vm-up.sh and cloud-up.sh call it.
set -euo pipefail
cd "$(dirname "$0")/.."

root=$1
shift

step() { printf '\n== %s (%ds)\n' "$1" "$SECONDS"; }
tf() { terraform -chdir="deploy/terraform/$root" "$@"; }

for port in 18000 16443; do
  if (echo >"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    echo "port $port is taken: stop k3d (k3d cluster stop payflow) or another make vm-tunnel" >&2
    exit 1
  fi
done

step tools
./scripts/ansible-tools.sh
key=$(./scripts/vm-key.sh)

step "Terraform: the machine"
tf init -input=false >/dev/null
tf apply "$@"

# Its own known_hosts: a new machine may get an old one's address.
cat >deploy/ansible/ssh_config <<CONF
Host payflow
  HostName $(tf output -raw ip)
  User $(tf output -raw user)
  IdentityFile $key
  IdentitiesOnly yes
  StrictHostKeyChecking accept-new
  UserKnownHostsFile ~/.config/payflow/vm_known_hosts
CONF
vm() { ssh -F deploy/ansible/ssh_config -o BatchMode=yes -o ConnectTimeout=5 payflow "$@"; }
timeout 120 bash -c "until ssh -F deploy/ansible/ssh_config -o BatchMode=yes -o ConnectTimeout=5 payflow true 2>/dev/null; do sleep 1; done"
vm cloud-init status --wait >/dev/null

step "Ansible: k3s and Argo CD"
(cd deploy/ansible && .venv/bin/ansible-playbook site.yml)

# A kubeconfig of its own: ~/.kube/config stays as it is.
(umask 077 && vm sudo cat /etc/rancher/k3s/k3s.yaml |
  sed 's#https://127.0.0.1:6443#https://127.0.0.1:16443#' >~/.config/payflow/vm.kubeconfig)
export KUBECONFIG=~/.config/payflow/vm.kubeconfig

step "Argo CD: everything else"
./scripts/vm-tunnel.sh &
tunnel=$!
trap 'kill "$tunnel" 2>/dev/null || true' EXIT
timeout 30 bash -c 'until (echo >/dev/tcp/127.0.0.1/16443) 2>/dev/null; do sleep 0.5; done'
./scripts/gitops-wait.sh

step smoke
./scripts/k8s-smoke.sh

step done
cat <<'TXT'
make vm-tunnel    keeps these open: http://console.localhost:18000, http://argocd.localhost:18000
kubectl           export KUBECONFIG=~/.config/payflow/vm.kubeconfig
TXT
