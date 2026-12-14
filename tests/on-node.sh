#!/usr/bin/env bash
# Test this working copy on the login node before deploying it:
#   tests/on-node.sh user@host
# Copies the tree to ~/login-node-test there and runs the suite. The node's
# installed `job` and its ~/jobs are not touched.
set -euo pipefail
node=${1:?usage: tests/on-node.sh user@host}
here=$(cd "$(dirname "$0")/.." && pwd)
rsync -a --delete --exclude .git --exclude __pycache__ "$here/" "$node:login-node-test/"
ssh "$node" 'cd ~/login-node-test && python3 -m unittest discover -s tests 2>&1; code=$?; rm -rf ~/login-node-test; exit $code'
