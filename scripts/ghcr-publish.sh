#!/usr/bin/env bash
# Pushes the images e2e tested (payflow/<service>:dev, loaded from its artifact) to
# ghcr.io/<owner>/payflow-<service>: sha-<7> always, main on main, the version and latest on a v* tag.
set -euo pipefail

owner=${GITHUB_REPOSITORY_OWNER,,} # GHCR names are lowercase
sha=${GITHUB_SHA:0:7}
tags=("sha-${sha}")
case "$GITHUB_REF" in
  refs/heads/main) tags+=(main) ;;
  refs/tags/v*) tags+=("${GITHUB_REF#refs/tags/}" latest) ;;
esac

mapfile -t images < <(docker images --format '{{.Repository}}' --filter 'reference=payflow/*:dev' | sort -u)
((${#images[@]})) || { echo "no payflow/*:dev images loaded" >&2; exit 1; }
for image in "${images[@]}"; do
  repo="ghcr.io/${owner}/payflow-${image#payflow/}"
  for tag in "${tags[@]}"; do
    docker tag "${image}:dev" "${repo}:${tag}"
    # The first push of a new package can be denied while GHCR links it to the repository
    # (seen on the first run: the package appeared, the push failed); the next attempt passes.
    for attempt in 1 2 3; do
      docker push --quiet "${repo}:${tag}" && break
      ((attempt < 3)) || exit 1
      sleep $((attempt * 10))
    done
  done
  echo "${repo}: ${tags[*]}"
done
