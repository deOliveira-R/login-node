#!/usr/bin/env bash
# Cloud side of `job submit --backend gce`, run from a workstation with gcloud,
# after gce/job-storage.sh (it uses that script's bucket and job-runner account):
#   PROJECT=... [BILLING_ACCOUNT=... [BUDGET_USD=60]] bash gce/job-compute.sh
# 1. The login node's account may create and delete machines in the project
#    (roles/compute.instanceAdmin.v1). That role covers every machine of the
#    project, the node itself included: keep the project for this purpose.
# 2. It may attach the job-runner account to the machines it creates
#    (roles/iam.serviceAccountUser on that one account). A job machine thus
#    reaches the job bucket and nothing else, and no token has to be sent.
# 3. With BILLING_ACCOUNT: a monthly budget on what is labelled purpose=job,
#    as every job machine is, with alerts at 50, 90 and 100 percent. An alert
#    is an email to the billing account's administrators; it stops nothing.
#    What bounds a single machine is its maximum run time (see bin/job).
# Idempotent, except that a second run with BILLING_ACCOUNT adds a second budget.
set -euo pipefail
: "${PROJECT:?}"
NODE="${SA_NAME:-login-node}@$PROJECT.iam.gserviceaccount.com"
RUNNER="${RUNNER_NAME:-job-runner}@$PROJECT.iam.gserviceaccount.com"
g() { gcloud --project "$PROJECT" --quiet "$@"; }

g services enable compute.googleapis.com
g services enable cloudbilling.googleapis.com   # to read Google's public price list: `job machines` and each run say dollars
g projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:$NODE" \
  --role roles/compute.instanceAdmin.v1 --condition=None >/dev/null
g iam service-accounts add-iam-policy-binding "$RUNNER" --member "serviceAccount:$NODE" \
  --role roles/iam.serviceAccountUser >/dev/null
if [ -n "${BILLING_ACCOUNT:-}" ]; then
  g services enable billingbudgets.googleapis.com
  gcloud billing budgets create --billing-account "$BILLING_ACCOUNT" --billing-project "$PROJECT" \
    --display-name "Job machines: Compute Engine" --budget-amount "${BUDGET_USD:-60}USD" --calendar-period month \
    --filter-projects "projects/$PROJECT" --filter-labels purpose=job --credit-types-treatment exclude-all-credits \
    --threshold-rule percent=0.5 --threshold-rule percent=0.9 --threshold-rule percent=1.0 >/dev/null
fi
echo "$NODE may create job machines in $PROJECT, which act as $RUNNER"
