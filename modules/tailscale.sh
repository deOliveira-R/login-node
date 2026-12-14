#!/usr/bin/env bash
# Join the node to a tailnet with Tailscale SSH enabled. Idempotent.
# The auth key is read from the environment and never written to disk:
#   TS_AUTHKEY=tskey-auth-... bash modules/tailscale.sh
set -euo pipefail
command -v tailscale >/dev/null || curl -fsSL https://tailscale.com/install.sh | sh
if tailscale status >/dev/null 2>&1; then
  sudo tailscale set --ssh          # already joined: only make sure SSH is on
else
  : "${TS_AUTHKEY:?set TS_AUTHKEY to a Tailscale auth key}"
  sudo tailscale up --auth-key="$TS_AUTHKEY" --ssh
fi
tailscale status --self --peers=false
