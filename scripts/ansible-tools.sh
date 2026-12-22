#!/usr/bin/env bash
# Ansible and ansible-lint at the versions of deploy/ansible/requirements.txt, in a venv next to it.
set -euo pipefail
cd "$(dirname "$0")/../deploy/ansible"

# Ubuntu ships python3 without ensurepip, so uv makes the venv where there is one.
if command -v uv >/dev/null; then
  [[ -d .venv ]] || uv venv -q .venv
  uv pip install -q -p .venv -r requirements.txt
else
  [[ -d .venv ]] || python3 -m venv .venv
  .venv/bin/pip install -q -r requirements.txt
fi
