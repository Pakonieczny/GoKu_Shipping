#!/usr/bin/env bash
# cloud-run/charm-nest/secrets.sh — copies the environment values the functions use from Netlify's production settings into Secret Manager, and makes the
# shared key (CHARM_NEST_CLOUD_KEY) the first time. Run again after changing a value on Netlify. See README.md.
# Each value comes from the Netlify CLI when it is installed and linked to the site (netlify link) and can read it; otherwise you are asked to paste it
# (hidden; Enter skips it). Paste a value on one line: in FIREBASE_PRIVATE_KEY write each line break as \n, as it is kept on Netlify.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

put() {   # put NAME VALUE: a new version of the secret (made if new), readable by the service account
  if gcloud secrets describe "$1" --project "$PROJECT" >/dev/null 2>&1; then
    printf '%s' "$2" | gcloud secrets versions add "$1" --project "$PROJECT" --data-file=- >/dev/null
  else
    printf '%s' "$2" | gcloud secrets create "$1" --project "$PROJECT" --replication-policy=automatic --data-file=- >/dev/null
  fi
  gcloud secrets add-iam-policy-binding "$1" --project "$PROJECT" --member "serviceAccount:${SA}" --role roles/secretmanager.secretAccessor >/dev/null
}
from_netlify() {   # from_netlify NAME: the production value, or nothing
  command -v netlify >/dev/null 2>&1 || return 0
  local v; v="$(netlify env:get "$1" --context production 2>/dev/null || true)"
  case "$v" in ""|"No value set"*|*"not found"*|*"Not logged in"*|*"not linked"*) return 0 ;; esac
  printf '%s' "$v"
}

for n in "${REQUIRED_SECRETS[@]}" "${OPTIONAL_SECRETS[@]}"; do
  [ "$n" = CHARM_NEST_CLOUD_KEY ] && continue
  v="$(from_netlify "$n")"; src="Netlify"
  if [ -z "$v" ]; then printf '%s (paste the value from Netlify, or Enter to skip): ' "$n"; IFS= read -rs v; echo; src="pasted"; fi
  if [ -z "$v" ]; then echo "  skipped $n"; continue; fi
  put "$n" "$v"; echo "  stored $n (${src}, ${#v} characters)"
done

if ! gcloud secrets describe CHARM_NEST_CLOUD_KEY --project "$PROJECT" >/dev/null 2>&1; then
  put CHARM_NEST_CLOUD_KEY "$(openssl rand -hex 32)"; echo "  made CHARM_NEST_CLOUD_KEY (a new random key)"
fi
for n in "${REQUIRED_SECRETS[@]}"; do
  gcloud secrets describe "$n" --project "$PROJECT" >/dev/null 2>&1 || { echo "Missing required secret $n: run this again and give it." >&2; exit 1; }
done
echo "Done. Next: bash cloud-run/charm-nest/deploy.sh"
