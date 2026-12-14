#!/usr/bin/env bash
# Cloud-side storage for jobs, run from a workstation with gcloud:
#   PROJECT=... BUCKET=... [LOCATION=us-central1] bash gce/job-storage.sh
# 1. A bucket for what jobs keep between runs (build caches, shared data).
# 2. A service account, job-runner, that can read and write the objects of
#    that bucket and nothing else. Runtimes act as it.
# 3. The login node's account may mint short-lived tokens for job-runner.
#    That is how a runtime gets access: `job` puts a one-hour token on it and
#    renews it. No key is created (an organization may forbid keys anyway).
# Then, on the node, name both in ~/.config/login-node/job-storage.env:
#   JOB_BUCKET=<bucket>
#   JOB_BUCKET_ACCOUNT=job-runner@<project>.iam.gserviceaccount.com
# Idempotent. A new binding can take a few minutes to take effect.
set -euo pipefail
: "${PROJECT:?}" "${BUCKET:?}"
LOCATION=${LOCATION:-us-central1}
NODE="${SA_NAME:-login-node}@$PROJECT.iam.gserviceaccount.com"
RUNNER="${RUNNER_NAME:-job-runner}@$PROJECT.iam.gserviceaccount.com"
g() { gcloud --project "$PROJECT" --quiet "$@"; }

g services enable iamcredentials.googleapis.com
g storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 ||
  g storage buckets create "gs://$BUCKET" --location "$LOCATION" \
    --uniform-bucket-level-access --public-access-prevention
g iam service-accounts describe "$RUNNER" >/dev/null 2>&1 ||
  g iam service-accounts create "${RUNNER%%@*}" --display-name "Job runtimes: objects of the job bucket"
for member in "$NODE" "$RUNNER"; do
  g storage buckets add-iam-policy-binding "gs://$BUCKET" --member "serviceAccount:$member" \
    --role roles/storage.objectUser >/dev/null
done
g iam service-accounts add-iam-policy-binding "$RUNNER" --member "serviceAccount:$NODE" \
  --role roles/iam.serviceAccountTokenCreator >/dev/null
echo "bucket gs://$BUCKET in $LOCATION; runtimes act as $RUNNER through tokens minted by $NODE"
