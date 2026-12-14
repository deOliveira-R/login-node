#!/usr/bin/env bash
# Put the `job` command on the login user's PATH. Idempotent.
# Expects this repository cloned on the node; `job` runs from the clone, so
# `git pull` updates it.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$HOME/.local/bin" "$HOME/jobs/runs" "$HOME/jobs/cache"
for tool in job ts-runner-key; do ln -sf "$repo/bin/$tool" "$HOME/.local/bin/$tool"; done
command -v pueue >/dev/null || { echo "job queues its runs through pueue: run modules/pueue.sh first" >&2; exit 1; }
"$HOME/.local/bin/job" ls >/dev/null && echo "job installed: $(readlink "$HOME/.local/bin/job")"
