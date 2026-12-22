#!/usr/bin/env bash
# Downloads the Ubuntu cloud image of the local VM (850 MB, once) and checks its sha256.
set -euo pipefail

release=20261212
sha=3deac6366b7ab3a2f0c60e96292362ec707ea245c8a5d3cbdff02f5afaa6f1c0
image="$HOME/.cache/payflow/ubuntu-26.04-$release.img"

if [ ! -f "$image" ]; then
  mkdir -p "$(dirname "$image")"
  curl -fL --progress-bar -o "$image.part" \
    "https://cloud-images.ubuntu.com/releases/resolute/release-$release/ubuntu-26.04-server-cloudimg-amd64.img"
  echo "$sha  $image.part" | sha256sum -c --quiet -
  mv "$image.part" "$image"
fi
echo "$image"
