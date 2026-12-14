#!/usr/bin/env bash
# Login-node skeleton: idempotent base setup for a small persistent GCE instance
# (Debian 13) that launches and watches jobs running elsewhere (Colab, GCE workers).
# Run as the login user, who has passwordless sudo:  bash bootstrap.sh
# Re-running is safe: every step checks its own state first.
# Project-specific parts (ORPHEUS, ...) do NOT belong here; they go in modules/.
set -euo pipefail

SWAP_SIZE=${SWAP_SIZE:-4G}
log() { printf '\n== %s\n' "$*"; }

log "root filesystem fills the disk"
root_part=$(findmnt -no SOURCE /)                 # e.g. /dev/sda1
root_disk=/dev/$(lsblk -no PKNAME "$root_part")   # e.g. /dev/sda
part_num=${root_part##*[!0-9]}
command -v growpart >/dev/null || { sudo apt-get update -q; sudo apt-get install -yq cloud-guest-utils; }
sudo growpart "$root_disk" "$part_num" || true    # exits 1 when there is nothing to grow
sudo resize2fs "$root_part"

log "swap file ($SWAP_SIZE)"
if ! sudo swapon --show=NAME --noheadings | grep -qx /swapfile; then
  sudo fallocate -l "$SWAP_SIZE" /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile
  sudo swapon /swapfile
  grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi

log "base packages"
sudo apt-get update -q
sudo DEBIAN_FRONTEND=noninteractive apt-get install -yq \
  git curl ca-certificates tmux htop jq rsync unzip build-essential unattended-upgrades

log "unattended security upgrades"
printf 'APT::Periodic::Update-Package-Lists "1";\nAPT::Periodic::Unattended-Upgrade "1";\n' \
  | sudo tee /etc/apt/apt.conf.d/20auto-upgrades >/dev/null
sudo systemctl enable --now unattended-upgrades

log "uv (Python toolchain manager)"
export PATH="$HOME/.local/bin:$PATH"
command -v uv >/dev/null || curl -LsSf https://astral.sh/uv/install.sh | sh

log "Colab CLI"
uv tool list | grep -q '^google-colab-cli ' || uv tool install google-colab-cli

log "Claude Code"
command -v claude >/dev/null || curl -fsSL https://claude.ai/install.sh | bash

log "directories"
mkdir -p "$HOME/git" "$HOME/jobs/queue" "$HOME/jobs/logs" "$HOME/jobs/events"

log "done"
df -h / | tail -1; free -h | sed -n 3p
for tool in git uv colab claude; do printf '%-7s %s\n' "$tool" "$(command -v "$tool" || echo MISSING)"; done
