#!/usr/bin/env bash
# Antigravity CLI (`agy`), installed for the login user. Idempotent.
# Sign-in is interactive and done once by the user: run `agy` on the node.
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
command -v agy >/dev/null || curl -fsSL https://antigravity.google/cli/install.sh | bash
agy --version
