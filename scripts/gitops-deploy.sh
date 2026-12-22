#!/usr/bin/env bash
# Puts a main commit on the deploy branch, which Argo CD follows: one commit holding that commit's
# whole tree with deploy/gitops/image.yaml pointing at its images. Charts and tag move together, so
# `git revert` of a deploy restores both. Run by CI after the images are published.
set -euo pipefail

sha=$(git rev-parse "${1:-${GITHUB_SHA:?}}")
branch=deploy
image=deploy/gitops/image.yaml
tag=sha-${sha:0:7} # as in ghcr-publish.sh

export GIT_AUTHOR_NAME='github-actions[bot]' GIT_COMMITTER_NAME='github-actions[bot]'
export GIT_AUTHOR_EMAIL='41898282+github-actions[bot]@users.noreply.github.com'
export GIT_COMMITTER_EMAIL=$GIT_AUTHOR_EMAIL

parent=()
if git ls-remote --exit-code origin "refs/heads/$branch" >/dev/null; then
  git fetch --quiet origin "+refs/heads/$branch:refs/remotes/origin/$branch"
  parent=(-p "origin/$branch")
  # The last deploy, even when a revert followed it: rerunning an old run must neither go back in
  # time nor undo a rollback.
  last=$(git log -1 --grep='^Main-Commit: ' --format='%(trailers:key=Main-Commit,valueonly)' "origin/$branch")
  if [[ -n $last ]] && git merge-base --is-ancestor "$sha" "$last"; then
    echo "skipped ${tag}: ${last:0:7} was deployed after it, or is it"
    exit 0
  fi
fi

# Built in a separate index: the checkout stays as it is.
GIT_INDEX_FILE=$(mktemp -u)
export GIT_INDEX_FILE
trap 'rm -f "$GIT_INDEX_FILE"' EXIT
git read-tree "$sha"
blob=$(git show "$sha:$image" | sed -E "s/^(  tag:) .*/\1 $tag/" | git hash-object -w --stdin)
git cat-file blob "$blob" | grep -qx "  tag: $tag" || { echo "no tag line in $image" >&2; exit 1; }
git update-index --cacheinfo "100644,$blob,$image"

subject=$(git log -1 --format=%s "$sha")
commit=$(printf 'deploy %s: %s\n\nMain-Commit: %s\n' "$tag" "$subject" "$sha" |
  git commit-tree "$(git write-tree)" "${parent[@]}")
# Not forced: if the branch moved meanwhile (a revert), this fails and the job can be rerun.
git push --quiet origin "$commit:refs/heads/$branch"
echo "deployed ${tag} as ${commit:0:7}"
