#!/usr/bin/env bash
# Rex server for the login user, started at boot by systemd's user manager.
# Idempotent. Run on the node itself. A Tailscale SSH session has no systemd
# user session, so lingering is enabled first and the user bus is addressed
# explicitly; without that, `rex server install` cannot reach systemd.
# From a client the binary can instead be installed with
#   rex server install ssh://USER@HOST
# which fails at the same systemd step until lingering is on.
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
sudo loginctl enable-linger "$USER"
export XDG_RUNTIME_DIR="/run/user/$(id -u)"
export DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
for _ in 1 2 3 4 5; do [ -S "$XDG_RUNTIME_DIR/bus" ] && break; sleep 1; done
command -v rex >/dev/null || { echo "rex binary missing: run 'rex server install ssh://$USER@$(hostname)' from a client first" >&2; exit 1; }
rex server install
systemctl --user is-active rex.socket
