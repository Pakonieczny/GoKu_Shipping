#!/usr/bin/env bash
# cloud-run/charm-nest/setup.sh — one time: turns on the Google Cloud services the Cloud Run service needs and makes its own service account.
# Safe to run again. Needs gcloud, signed in as an owner of the project (gcloud auth login). See README.md.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

echo "Turning on Cloud Run, Cloud Build, Artifact Registry and Secret Manager in ${PROJECT}…"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com secretmanager.googleapis.com --project "$PROJECT"

if ! gcloud iam service-accounts describe "$SA" --project "$PROJECT" >/dev/null 2>&1; then
  echo "Making the service account ${SA} (no project roles: it can read its own secrets, nothing else)…"
  gcloud iam service-accounts create "$SA_NAME" --project "$PROJECT" --display-name "charm-nest Cloud Run"
fi

# A source deploy builds the image with Cloud Build under the project's default compute service account, which needs the Cloud Run Builder role.
NUM="$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')"
gcloud projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:${NUM}-compute@developer.gserviceaccount.com" --role roles/run.builder --condition=None >/dev/null
echo "Done. Next: bash cloud-run/charm-nest/secrets.sh"
