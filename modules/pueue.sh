#!/usr/bin/env bash
# pueue: the command queue of the login node (queue, concurrency caps per group,
# logs, restart of failed tasks). Idempotent. Installs the release binaries,
# runs the daemon as a systemd user service, creates the "colab" and "gce" groups, and
# points the completion callback at bin/pueue-event so every finished task
# appends one line to ~/jobs/events.jsonl.
set -euo pipefail
PUEUE_VERSION=${PUEUE_VERSION:-v4.0.5}
COLAB_PARALLEL=${COLAB_PARALLEL:-4}
GCE_PARALLEL=${GCE_PARALLEL:-32}    # no bound in practice: `job _dispatch` starts a run when the CPU quota has room for it
repo=$(cd "$(dirname "$0")/.." && pwd)
bin="$HOME/.local/bin"; mkdir -p "$bin" "$HOME/jobs"
export PATH="$bin:$PATH" XDG_RUNTIME_DIR="/run/user/$(id -u)"

if ! { command -v pueue >/dev/null && [ "$(pueue --version)" = "pueue ${PUEUE_VERSION#v}" ]; }; then
  for name in pueue pueued; do
    curl -fsSL -o "$bin/$name.new" "https://github.com/Nukesor/pueue/releases/download/$PUEUE_VERSION/$name-x86_64-unknown-linux-musl"
    chmod +x "$bin/$name.new"; mv "$bin/$name.new" "$bin/$name"
  done
fi
ln -sf "$repo/bin/pueue-event" "$bin/pueue-event"

sudo loginctl enable-linger "$USER"
mkdir -p "$HOME/.config/systemd/user"
cat > "$HOME/.config/systemd/user/pueued.service" <<UNIT
[Unit]
Description=Pueue command queue

[Service]
ExecStart=%h/.local/bin/pueued -v
Restart=on-failure
Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin

[Install]
WantedBy=default.target
UNIT
systemctl --user daemon-reload
systemctl --user enable --now pueued
for _ in 1 2 3 4 5; do pueue status >/dev/null 2>&1 && break; sleep 1; done

config="$HOME/.config/pueue/pueue.yml"
wanted='  callback: "pueue-event {{ id }} {{ group }} {{ result }} {{ exit_code }}"'
if ! grep -qxF "$wanted" "$config"; then
  sed -i "s|^  callback:.*|$wanted|" "$config"
  grep -qxF "$wanted" "$config" || { echo "could not set the callback in $config" >&2; exit 1; }
  systemctl --user restart pueued   # only when the queue is idle: a restart fails running tasks
  for _ in 1 2 3 4 5; do pueue status >/dev/null 2>&1 && break; sleep 1; done
fi
pueue group | grep -q '"colab"' || pueue group add colab
pueue parallel "$COLAB_PARALLEL" --group colab
pueue group | grep -q '"gce"' || pueue group add gce   # Compute Engine machines; the project's CPU quota is the real limit
pueue parallel "$GCE_PARALLEL" --group gce
pueue group
