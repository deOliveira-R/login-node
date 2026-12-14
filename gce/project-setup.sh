#!/usr/bin/env bash
# Cloud-side setup for the login node, run from a workstation with gcloud:
#   PROJECT=... ZONE=... INSTANCE=... bash gce/project-setup.sh
# 1. SSH only through Identity-Aware Proxy (Tailscale is the everyday path).
# 2. A dedicated least-privilege service account for the instance.
# Idempotent, except that switching the service account restarts the instance.
set -euo pipefail
: "${PROJECT:?}" "${ZONE:?}" "${INSTANCE:?}"
SA_NAME=${SA_NAME:-login-node}
SA="$SA_NAME@$PROJECT.iam.gserviceaccount.com"
g() { gcloud --project "$PROJECT" --quiet "$@"; }

g compute firewall-rules describe allow-ssh-from-iap >/dev/null 2>&1 ||
  g compute firewall-rules create allow-ssh-from-iap --network default --direction INGRESS \
    --allow tcp:22 --source-ranges 35.235.240.0/20
for rule in default-allow-ssh default-allow-rdp; do
  g compute firewall-rules describe "$rule" >/dev/null 2>&1 && g compute firewall-rules delete "$rule"
done

g iam service-accounts describe "$SA" >/dev/null 2>&1 ||
  g iam service-accounts create "$SA_NAME" --display-name "Login node"
for role in roles/logging.logWriter roles/monitoring.metricWriter; do
  g projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:$SA" --role "$role" --condition=None >/dev/null
done

current=$(g compute instances describe "$INSTANCE" --zone "$ZONE" --format='value(serviceAccounts[0].email)')
if [ "$current" != "$SA" ]; then
  g compute instances stop "$INSTANCE" --zone "$ZONE"
  g compute instances set-service-account "$INSTANCE" --zone "$ZONE" --service-account "$SA" --scopes cloud-platform
  g compute instances start "$INSTANCE" --zone "$ZONE"
fi
