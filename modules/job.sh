#!/usr/bin/env bash
# Put the `job` command on the login user's PATH. Idempotent.
# Expects this repository cloned on the node; `job` runs from the clone, so
# `git pull` updates it.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
export XDG_RUNTIME_DIR="/run/user/$(id -u)"      # a Tailscale SSH session has none, and systemctl --user needs it
mkdir -p "$HOME/.local/bin" "$HOME/jobs/runs" "$HOME/jobs/cache"
for tool in job ts-runner-key; do ln -sf "$repo/bin/$tool" "$HOME/.local/bin/$tool"; done
command -v pueue >/dev/null || { echo "job queues its runs through pueue: run modules/pueue.sh first" >&2; exit 1; }

# Once a day, the report of the day before: kept in ~/jobs/reports/, and mailed if
# ~/.config/login-node/report-mail.env says where to (see `job --help`).
mkdir -p "$HOME/.config/systemd/user"
cat > "$HOME/.config/systemd/user/job-report.service" <<UNIT
[Unit]
Description=Daily report of the job queue

[Service]
Type=oneshot
Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=/bin/sh -c 'if [ -f %h/.config/login-node/report-mail.env ]; then exec %h/.local/bin/job report --save --mail; else exec %h/.local/bin/job report --save; fi'
UNIT
cat > "$HOME/.config/systemd/user/job-report.timer" <<UNIT
[Unit]
Description=Daily report of the job queue

[Timer]
OnCalendar=*-*-* 06:00:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
UNIT
# Compute Engine runs wait stashed until the CPU quota has room (see dispatch in bin/job). Every submission and
# every end of a run looks at the line; this looks for room that something else has left.
cat > "$HOME/.config/systemd/user/job-dispatch.service" <<UNIT
[Unit]
Description=Start the Compute Engine runs whose turn it is

[Service]
Type=oneshot
Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=%h/.local/bin/job _dispatch
UNIT
cat > "$HOME/.config/systemd/user/job-dispatch.timer" <<UNIT
[Unit]
Description=Start the Compute Engine runs whose turn it is

[Timer]
OnBootSec=1min
OnUnitInactiveSec=1min

[Install]
WantedBy=timers.target
UNIT
# Every five minutes: is a job stuck, or the queue itself? Whoever it concerns is told (see check in bin/job).
cat > "$HOME/.config/systemd/user/job-health.service" <<UNIT
[Unit]
Description=Look for stuck jobs and tell their owners

[Service]
Type=oneshot
Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=%h/.local/bin/job _check
UNIT
cat > "$HOME/.config/systemd/user/job-health.timer" <<UNIT
[Unit]
Description=Look for stuck jobs and tell their owners

[Timer]
OnBootSec=3min
OnUnitInactiveSec=5min

[Install]
WantedBy=timers.target
UNIT
systemctl --user daemon-reload
systemctl --user enable --now job-dispatch.timer job-health.timer
systemctl --user enable --now job-report.timer

"$HOME/.local/bin/job" ls >/dev/null && echo "job installed: $(readlink "$HOME/.local/bin/job")"
