#!/usr/bin/env bash
# Put the `job` command on the login user's PATH. Idempotent.
# Expects this repository cloned on the node; `job` runs from the clone, so
# `git pull` updates it.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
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
systemctl --user daemon-reload
systemctl --user enable --now job-report.timer

"$HOME/.local/bin/job" ls >/dev/null && echo "job installed: $(readlink "$HOME/.local/bin/job")"
