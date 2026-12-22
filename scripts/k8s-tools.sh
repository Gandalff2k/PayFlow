#!/usr/bin/env bash
# k3d, helm, kubectl, kubeconform, kubeseal, terraform and tflint at the versions they were run with, each
# checked against the sha256 its release publishes. Installs into TOOLS_DIR (default ~/.local/bin)
# and skips a tool already there at its version. Linux amd64 only: CI and the laptop.
set -euo pipefail

dir=${TOOLS_DIR:-$HOME/.local/bin}
[[ $(uname -s)/$(uname -m) == Linux/x86_64 ]] || { echo "linux amd64 only" >&2; exit 2; }
mkdir -p "$dir"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# fetch URL SHA256 FILE: downloads URL into tmp/FILE and refuses it unless the sum matches.
fetch() {
  curl -fsSL --retry 3 -o "$tmp/$3" "$1"
  echo "$2  $tmp/$3" | sha256sum --check --quiet || { echo "sha256 mismatch: $1" >&2; exit 1; }
}
have() { [[ -x $dir/$1 ]] && "$dir/$1" "${@:3}" 2>/dev/null | grep -qF "$2"; }

v=v5.9.0
if ! have k3d "$v" version; then
  fetch "https://github.com/k3d-io/k3d/releases/download/$v/k3d-linux-amd64" \
    06d8f25bc3a971c4eb29e0ff08429b180402db0f4dec838c9eac427e296800a0 k3d
  install -m 0755 "$tmp/k3d" "$dir/k3d"
fi

v=v4.3.2
if ! have helm "$v" version --short; then
  fetch "https://get.helm.sh/helm-$v-linux-amd64.tar.gz" \
    d1c0278d46beab79582d7e50f5b3dc206944ba8e577cde618513fd07daa53983 helm.tar.gz
  tar -xzf "$tmp/helm.tar.gz" -C "$tmp" linux-amd64/helm
  install -m 0755 "$tmp/linux-amd64/helm" "$dir/helm"
fi

v=v1.37.3
if ! have kubectl "$v" version --client; then
  fetch "https://dl.k8s.io/release/$v/bin/linux/amd64/kubectl" \
    9a1b55af2795b25dd288dbef62387db9b5530087ab918d28c6ad067f2e3cb07c kubectl
  install -m 0755 "$tmp/kubectl" "$dir/kubectl"
fi

v=v0.8.0
if ! have kubeconform "$v" -v; then
  fetch "https://github.com/yannh/kubeconform/releases/download/$v/kubeconform-linux-amd64.tar.gz" \
    9bc2bffbf71f261128533edaf912153948b7ff238f9a531ae6d34466ec287883 kubeconform.tar.gz
  tar -xzf "$tmp/kubeconform.tar.gz" -C "$tmp" kubeconform
  install -m 0755 "$tmp/kubeconform" "$dir/kubeconform"
fi

v=0.41.2
if ! have kubeseal "$v" --version; then
  fetch "https://github.com/bitnami/sealed-secrets/releases/download/v$v/kubeseal-$v-linux-amd64.tar.gz" \
    666b5db6788ad1dedb56e2d97064e1cc3779aa77bbd6f4b56b62beeb1941ed79 kubeseal.tar.gz
  tar -xzf "$tmp/kubeseal.tar.gz" -C "$tmp" kubeseal
  install -m 0755 "$tmp/kubeseal" "$dir/kubeseal"
fi

v=1.17.3
if ! have terraform "v$v" version; then
  fetch "https://releases.hashicorp.com/terraform/$v/terraform_${v}_linux_amd64.zip" \
    c020da3e2b9e6ab1484119034bfe4233aa2b1669fc10e2455edded020ccd0510 terraform.zip
  unzip -qo "$tmp/terraform.zip" terraform -d "$tmp"
  install -m 0755 "$tmp/terraform" "$dir/terraform"
fi

v=0.66.0
if ! have tflint "$v" --version; then
  fetch "https://github.com/terraform-linters/tflint/releases/download/v$v/tflint_linux_amd64.zip" \
    22be11cadc25cd02401e94c0ccc91aa63467debb8485c2a755d98f4c0a9d1e2e tflint.zip
  unzip -qo "$tmp/tflint.zip" tflint -d "$tmp"
  install -m 0755 "$tmp/tflint" "$dir/tflint"
fi

echo "k3d helm kubectl kubeconform kubeseal terraform tflint in $dir"
