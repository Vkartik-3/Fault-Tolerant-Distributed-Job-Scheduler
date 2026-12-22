#!/usr/bin/env bash
# One-time Google Cloud setup. Creates the VM, firewall rules and keyless GitHub
# access, then prints the values to add to GitHub.
#
#   PROJECT_ID=my-project deploy/gcp/setup.sh
set -euo pipefail
cd "$(dirname "$0")"

: "${PROJECT_ID:?set PROJECT_ID}"
REPO=${REPO:-Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler}
REGION=${REGION:-us-central1} # free tier: us-west1, us-central1 or us-east1
ZONE=${ZONE:-$REGION-a}
VM=job-scheduler
SA=github-deployer
SA_EMAIL=$SA@$PROJECT_ID.iam.gserviceaccount.com
g() { gcloud --project "$PROJECT_ID" --quiet "$@"; }

g services enable compute.googleapis.com iap.googleapis.com iam.googleapis.com \
  iamcredentials.googleapis.com sts.googleapis.com cloudresourcemanager.googleapis.com

# A dedicated network: the default one allows SSH from the whole internet.
g compute networks create $VM --subnet-mode=custom
g compute networks subnets create $VM --network=$VM --region="$REGION" --range=10.10.0.0/24
g compute firewall-rules create $VM-http --network=$VM --allow=tcp:8081 --source-ranges=0.0.0.0/0
# 35.235.240.0/20 is Google's Identity-Aware Proxy, not the public internet.
g compute firewall-rules create $VM-iap-ssh --network=$VM --allow=tcp:22 --source-ranges=35.235.240.0/20

g compute instances create $VM --zone="$ZONE" --machine-type=e2-micro --subnet=$VM \
  --image-family=debian-12 --image-project=debian-cloud \
  --boot-disk-type=pd-standard --boot-disk-size=30GB \
  --no-service-account --no-scopes \
  --metadata=enable-oslogin=TRUE --metadata-from-file=startup-script=vm-startup.sh

g iam service-accounts create $SA --display-name="GitHub Actions deployer"
for role in roles/compute.osAdminLogin roles/compute.viewer roles/iap.tunnelResourceAccessor; do
  g projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$SA_EMAIL" --role="$role" --condition=None >/dev/null
done

# Only workflows on this repository's main branch can act as the deployer.
g iam workload-identity-pools create github --location=global
g iam workload-identity-pools providers create-oidc github --location=global \
  --workload-identity-pool=github --issuer-uri=https://token.actions.githubusercontent.com \
  --attribute-mapping=google.subject=assertion.sub,attribute.repository=assertion.repository \
  --attribute-condition="assertion.repository == '$REPO' && assertion.ref == 'refs/heads/main'"
NUMBER=$(g projects describe "$PROJECT_ID" --format='value(projectNumber)')
POOL=projects/$NUMBER/locations/global/workloadIdentityPools/github
g iam service-accounts add-iam-policy-binding "$SA_EMAIL" --role=roles/iam.workloadIdentityUser \
  --member="principalSet://iam.googleapis.com/$POOL/attribute.repository/$REPO" >/dev/null

cat <<OUT

Add these GitHub repository VARIABLES (Settings > Secrets and variables > Actions > Variables):
  GCP_PROJECT_ID                  $PROJECT_ID
  GCP_ZONE                        $ZONE
  GCP_VM                          $VM
  GCP_SERVICE_ACCOUNT             $SA_EMAIL
  GCP_WORKLOAD_IDENTITY_PROVIDER  $POOL/providers/github
  GCP_DEPLOY                      true
Add this repository SECRET:
  POSTGRES_PASSWORD               (choose one, e.g. the output of: openssl rand -hex 24)
OUT
