# Sourced by cloud-up.sh and cloud-down.sh: where the server is, whose key makes it, who may reach it.
export AWS_PROFILE=${AWS_PROFILE:-payflow}
export AWS_REGION=eu-central-1
export AWS_DEFAULT_REGION=$AWS_REGION # the CLI reads only this one, Terraform the other
export AWS_PAGER=

cloud() { uvx -q --from awscli==1.46.3 aws "$@"; }

cloud sts get-caller-identity >/dev/null || {
  echo "no working AWS key in profile $AWS_PROFILE: uvx --from awscli==1.46.3 aws configure --profile $AWS_PROFILE" >&2
  exit 1
}

ip=$(curl -4fsS --max-time 10 https://checkip.amazonaws.com)
export TF_VAR_ssh_from="$ip/32"
