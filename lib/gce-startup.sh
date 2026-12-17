#!/bin/bash
# The machine's side of a Compute Engine job (`job submit --backend gce`): the
# startup script of a machine made for one run. It reads the job from its own
# metadata, runs lib/job_runner.py as a Colab runtime would, reports through
# the job bucket and powers off. Nothing connects to the machine; the node
# deletes it.
#
# Metadata the node sets: job-id, job-bucket, job-files (names of the files
# to fetch from gs://BUCKET/runs/ID/in/), job-spec and job-runner (the files
# themselves: the spec carries the job's environment, which stays out of the
# bucket, where every job's token could read it).
#
# What it writes to gs://BUCKET/runs/ID/vm/: log and files (every 20 s, so the
# node can show them), then result.json and out.tar.gz, then `done`; or, when the
# machine could not be prepared and ran nothing, `unprepared` and `done`.
#
# The job root is /content/job and the user root with HOME=/root, as on Colab:
# caches hold absolute paths, so one cache serves both kinds of runtime.
export HOME=/root DEBIAN_FRONTEND=noninteractive PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/snap/bin
cd /root
ROOT=/content/job
mkdir -p /content

metadata() { curl --silent --fail --header Metadata-Flavor:Google "http://metadata.google.internal/computeMetadata/v1/instance/$1"; }
ID=$(metadata attributes/job-id)
OBJECTS="https://storage.googleapis.com/$(metadata attributes/job-bucket)/runs/$ID"

# The machine's account reaches the job bucket and nothing else. The runner reads the token from a file, as it does
# on Colab, where the node puts it; here the machine asks for its own, and again before one can expire.
token() {
  metadata service-accounts/default/token | python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])' > "$ROOT.token.new" &&
    chmod 600 "$ROOT.token.new" && mv "$ROOT.token.new" "$ROOT.token"
  { printf 'Authorization: Bearer '; cat "$ROOT.token"; } > "$ROOT.header.new" && chmod 600 "$ROOT.header.new" && mv "$ROOT.header.new" "$ROOT.header"
}
put() { [ -f "$1" ] && curl --silent --fail --retry 3 --request PUT --header "@$ROOT.header" --upload-file "$1" --output /dev/null "$OBJECTS/vm/$2"; }
token
( while sleep 300; do token; done ) &

metadata attributes/job-spec > "$ROOT.spec.json"
metadata attributes/job-runner > /content/job_runner.py
: > "$ROOT.log"
for name in $(metadata attributes/job-files); do
  curl --silent --fail --retry 3 --header "@$ROOT.header" --output "$ROOT.$name" "$OBJECTS/in/$name" ||
    echo "[job] could not fetch $name from the bucket" >> "$ROOT.log"
done
# A time cap raised while the job runs (`job extend`) is an object the node writes; until then there is none.
newer_cap() { curl --silent --fail --header "@$ROOT.header" --output "$ROOT.cap.new" "$OBJECTS/in/cap" && mv "$ROOT.cap.new" "$ROOT.cap"; }
( while sleep 20; do put "$ROOT.log" log; put "$ROOT.files" files; newer_cap; done ) &
reporter=$!

{
  echo "[job] machine $(metadata machine-type | sed 's#.*/##') in $(metadata zone | sed 's#.*/##'): $(nproc) CPUs"
  # What a Colab runtime has and a stock Ubuntu image lacks, as far as jobs have needed it: a compiler, pigz, uv.
  # The image updates itself after boot: on a machine made for one job that only takes the package lock and the CPU.
  # Each step says when it was done: preparing takes some 30 s, but one machine in seven took up to 400 s, in the
  # package step: the download from the region's mirror stalls (2026-12-15). It takes some 5 s when it does not, so it
  # is cut after 25 s and asked of Ubuntu's main server. That one can be slow without being stuck (2026-12-16, two
  # machines), so each attempt is given more time than the one before. uv does not wait for any of it.
  # A machine that could not be prepared runs nothing and says so (`unprepared`): the node makes another one.
  updates="apt-daily.timer apt-daily-upgrade.timer apt-daily.service apt-daily-upgrade.service unattended-upgrades.service"
  steps=""
  step() { steps="$steps $1 $SECONDS s,"; }
  step began
  { echo "holding the package lock at the start: $(fuser /var/lib/dpkg/lock-frontend /var/lib/apt/lists/lock 2>&1 | tr -s ' \n' ' ')"
    ps -eo pid,etimes,args | grep -E "apt|dpkg|unattended" | grep -v grep
    systemctl mask --now $updates; dpkg --configure -a; } > /var/log/job-prepare.log 2>&1
  step "updates off"
  apt() { NEEDRESTART_SUSPEND=1 timeout "$1" apt-get -o DPkg::Lock::Timeout=300 -o Acquire::Retries=2 -o Acquire::http::Timeout=10 -qq "${@:2}"; }
  packages="build-essential pkg-config pigz unzip python3-venv"
  download() { apt 60 update && step "package lists" && apt "$1" install -y --download-only $packages && step download; }
  elsewhere() {
    step "download stalled"
    sed -i -E 's#https?://[a-z0-9.-]*archive\.ubuntu\.com#http://archive.ubuntu.com#' /etc/apt/sources.list /etc/apt/sources.list.d/*
    download "$1"
  }
  get_uv() {
    for _ in 1 2 3; do
      curl --location --silent --show-error --fail --max-time 60 https://astral.sh/uv/install.sh |
        env UV_INSTALL_DIR=/usr/local/bin INSTALLER_NO_MODIFY_PATH=1 timeout 120 sh
      uv --version && step uv && return
      sleep 5
    done
    return 1
  }
  prepared=yes
  { get_uv && { download 25 || elsewhere 90 || elsewhere 400; } && apt 600 install -y $packages && step packages; } >> /var/log/job-prepare.log 2>&1 ||
    { prepared=; echo "[job] preparing the machine failed, so nothing was run on it:"; tail -n 20 /var/log/job-prepare.log; }
  echo "[job] prepared:${steps%,}"
  [ "$SECONDS" -lt 90 ] || { echo "[job] that was slow; what the package tools were doing:"; head -n 12 /var/log/job-prepare.log; }
  echo "[job] machine prepared $SECONDS s after its start script began"
} >> "$ROOT.log" 2>&1

if [ "$prepared" ]; then
  JOB_ROOT=$ROOT python3 /content/job_runner.py >> "$ROOT.log" 2>&1
  echo "[job] runner ended with $?" >> "$ROOT.log"
fi

kill "$reporter" 2>/dev/null
token
put "$ROOT.result.json" result.json
put "$ROOT.out.tar.gz" out.tar.gz
put "$ROOT.log" log
date --utc > "$ROOT.done"
[ "$prepared" ] || put "$ROOT.done" unprepared
put "$ROOT.done" done
shutdown -h now
