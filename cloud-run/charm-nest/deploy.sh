#!/usr/bin/env bash
# cloud-run/charm-nest/deploy.sh — builds the image from this checkout (Cloud Build) and deploys the Cloud Run service, then checks it answers.
# Deploying changes nothing on Netlify: no call reaches the service until Netlify's CHARM_NEST_CLOUD_* switch is set (README.md, "Switching over").
# A redeploy restarts the service: a pass under way is cut short and the next is dispatched once its lease goes stale (at most 5 minutes). Deploy when quiet.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$HERE/common.sh"

STAGE="$(mktemp -d)"; trap 'rm -rf "$STAGE"' EXIT
node "$HERE/stage.cjs" "$STAGE"

SECRETS=()
for n in "${REQUIRED_SECRETS[@]}" "${OPTIONAL_SECRETS[@]}"; do
  if gcloud secrets describe "$n" --project "$PROJECT" >/dev/null 2>&1; then SECRETS+=("${n}=${n}:latest")
  else for r in "${REQUIRED_SECRETS[@]}"; do [ "$r" = "$n" ] && { echo "Missing required secret $n: run secrets.sh first." >&2; exit 1; }; done; fi
done
NUM="$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')"
RUN_URL="https://${SERVICE}-${NUM}.${REGION}.run.app"   # (Cloud Run's deterministic URL: known before the first deploy)

# Instance-based billing (--no-cpu-throttling) keeps the CPU for a background run after its 202; one instance always up (--min-instances 1) means no cold
# start and no instance stopped under a run for being idle. The service calls itself for the functions it runs (CHARM_NEST_CLOUD_*), and Netlify for the rest (URL).
gcloud run deploy "$SERVICE" --project "$PROJECT" --region "$REGION" --source "$STAGE" --quiet \
  --service-account "$SA" --allow-unauthenticated \
  --no-cpu-throttling --cpu 1 --memory 2Gi --min-instances 1 --max-instances 2 --concurrency 40 --timeout 900 --cpu-boost \
  --set-env-vars "^@^CHARM_NEST_FUNCTIONS=${FUNCTIONS}@CHARM_NEST_CLOUD_FNS=${FUNCTIONS}@CHARM_NEST_CLOUD_URL=${RUN_URL}@URL=${SITE_URL}@CONTEXT=production@CHARM_NEST_WORKERS=${WORKERS}" \
  --set-secrets "$(IFS=,; echo "${SECRETS[*]}")" \
  --labels app=charm-nest

echo "Checking ${RUN_URL}…"
curl -fsS "${RUN_URL}/healthz" >/dev/null && echo "  health: ok"
code="$(curl -s -o /dev/null -w '%{http_code}' -X POST "${RUN_URL}/.netlify/functions/${FUNCTIONS%%,*}" -H 'Content-Type: application/json' -d '{}')"
[ "$code" = 401 ] && echo "  without the key: refused (401), as it should be" || echo "  WARNING: without the key it answered ${code}, expected 401" >&2
echo
echo "Deployed. Service URL (Netlify's CHARM_NEST_CLOUD_URL): ${RUN_URL}"
echo "Logs: gcloud run services logs tail ${SERVICE} --project ${PROJECT} --region ${REGION}"
