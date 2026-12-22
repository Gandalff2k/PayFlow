#!/usr/bin/env bash
# The VM's ingress on 18000 and its Kubernetes API on 16443, until Ctrl+C: only SSH is open on it.
set -euo pipefail
cd "$(dirname "$0")/../deploy/ansible"

ip=$(ssh -F ssh_config -G payflow | awk '$1 == "hostname" { print $2 }')
# To the node's address, not its loopback, where k3s's load balancer does not listen.
exec ssh -F ssh_config -NT -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 \
  -L "18000:$ip:80" -L "16443:$ip:6443" payflow
