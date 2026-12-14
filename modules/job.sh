#!/usr/bin/env bash
# Put the `job` command on the login user's PATH. Idempotent.
# Expects this repository cloned on the node; `job` runs from the clone, so
# `git pull` updates it.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$HOME/.local/bin" "$HOME/jobs/runs"
ln -sf "$repo/bin/job" "$HOME/.local/bin/job"
sudo loginctl enable-linger "$USER"   # runs are systemd user units; they must outlive the login
"$HOME/.local/bin/job" ls >/dev/null && echo "job installed: $(readlink "$HOME/.local/bin/job")"
