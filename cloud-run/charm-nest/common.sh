# cloud-run/charm-nest/common.sh — settings shared by setup.sh, secrets.sh and deploy.sh (sourced, not run). Override any of them in the environment.
PROJECT="${PROJECT:-gokudatabase}"                 # the Firebase project (Firestore nam7: us-central1 + us-east4)
REGION="${REGION:-us-central1}"                    # inside nam7: no Firestore egress charge
SERVICE="${SERVICE:-charm-nest-drive}"             # the Cloud Run service
FUNCTIONS="${FUNCTIONS:-charmNestDrive-background}" # the Netlify functions this service runs (comma-separated)
SITE_URL="${SITE_URL:-https://goldenspike.app}"    # Netlify's URL for the site: the functions not moved are still called there
WORKERS="${WORKERS:-3}"                            # processes per instance (one run each, as one Lambda each on Netlify)
SA_NAME="charm-nest-run"
SA="${SA_NAME}@${PROJECT}.iam.gserviceaccount.com"

# The environment values the served functions read (their require graphs; tests/charm-nest/cloud-run-adapter.cjs keeps this list complete), each kept as
# a Secret Manager secret of the same name. The first four are required; the others are copied when Netlify has them.
REQUIRED_SECRETS=(FIREBASE_PRIVATE_KEY FIREBASE_CLIENT_EMAIL FIREBASE_PROJECT_ID CHARM_NEST_CLOUD_KEY)
OPTIONAL_SECRETS=(FIREBASE_STORAGE_BUCKET ANTHROPIC_API_KEY EDIT_PASSCODE CHARM_NEST_DELETE_CODE ETSYMAIL_EXTENSION_SECRET
  CLIENT_ID CLIENT_SECRET ETSY_SHARED_SECRET ETSY_WEBHOOK_SECRET SHOP_ID ETSY_APP_DAILY_BUDGET ETSY_APP_QPS_CAP
  CHARM_NEST_CANVAS CHARM_NEST_CUSTOM_EFFORT CHARM_NEST_CUSTOM_MODEL CHARM_NEST_NAME_EFFORT CHARM_NEST_NAME_MODEL CHARM_NEST_REVIEW_EFFORT
  CHARM_NEST_HOLDERS_MS CHARM_NEST_PARTS_KEEP CHARM_NEST_DOCS_KEEP READ_METER CN_NIGHT CHARM_NEST_FEED WRITE_STAMP FIRESTORE_REST)
