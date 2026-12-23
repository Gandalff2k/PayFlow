#!/usr/bin/env bash
# The node's ingress on 18000 and its Kubernetes API on 16443, until Ctrl+C: only SSH is open on it.
set -euo pipefail
cd "$(dirname "$0")/../deploy/ansible"

# To the node's address, not its loopback, where k3s's load balancer does not listen. The node is
# asked for it: a cloud server does not carry the public address it is reached by.
ip=$(ssh -F ssh_config payflow ip -4 route get 1.1.1.1 | awk '{ for (i = 1; i < NF; i++) if ($i == "src") print $(i + 1) }')
exec ssh -F ssh_config -NT -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 \
  -L "18000:$ip:80" -L "16443:$ip:6443" payflow
