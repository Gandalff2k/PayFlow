#!/usr/bin/env bash
# Deletes the EC2 server and everything around it, then asks AWS itself whether anything is left.
set -euo pipefail
cd "$(dirname "$0")/.."

. ./scripts/cloud-env.sh
terraform -chdir=deploy/terraform/aws init -input=false >/dev/null
terraform -chdir=deploy/terraform/aws destroy
rm -f deploy/ansible/ssh_config ~/.config/payflow/vm.kubeconfig ~/.config/payflow/vm_known_hosts

# The resources themselves, not describe-tags: that one goes on listing what is already deleted. A
# terminated instance stays listed for about an hour and costs nothing. Subnets, gateways and
# firewalls are not asked for, because a VPC cannot be deleted before them.
list() { cloud ec2 "describe-$1" --output text --filters Name=tag:project,Values=payflow "${@:3}" --query "$2"; }
rest=$(
  set -e
  list instances 'Reservations[].Instances[].[InstanceId]' \
    Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down
  list volumes 'Volumes[].[VolumeId]'
  list addresses 'Addresses[].[AllocationId]'
  list key-pairs 'KeyPairs[].[KeyPairId]'
  list vpcs 'Vpcs[].[VpcId]'
)
if [[ -n $rest ]]; then
  printf 'STILL THERE in %s, delete by hand:\n%s\n' "$AWS_REGION" "$rest" >&2
  exit 1
fi
echo "nothing with the tag project=payflow is left in $AWS_REGION"
