# Charm-nest functions on Cloud Run

Moves the Firestore-heavy charm-nest background functions from Netlify to Google Cloud Run, next to the database, so the documents they read stop being billed as internet data transfer. Netlify stays the website and the browser's API. Nothing changes for the page.

## Why

- Firestore charges **US$0.12 per GiB** for data it sends to the internet. Netlify functions run on AWS, so every document they read counts. In early December that was over half the Firestore bill: about 63 GiB/day after the CHANGEDONLY fix, roughly CA$11/day.
- Firestore charges nothing for data sent within a region or within the database's multi-region (Firestore pricing page, "Data transfer"). The database is `nam7` (read-write copies in `us-central1`, Iowa, and `us-east4`, Northern Virginia; the Firebase console shows "Database location: nam7"). A Cloud Run service in `us-central1` reads the same documents with no data-transfer charge.
- Document reads are billed the same either way. This move removes the data-transfer charge, not the read charge.

## What moves, in phases

| Phase | Functions | What's needed |
|---|---|---|
| **1 (this folder, ready)** | `charmNestDrive-background`: the driver's passes plus its "now" paths (cmd, fill, engrave). It's the biggest single source: ~1,200 passes/day × ~23 MB. | Deploy the service, then set 3 Netlify variables. |
| 2 | `charmNestSheet-background`, `charmNestSolve-background`, `charmNestWorld-background`; the two crons via Cloud Scheduler | Code is already routed. Re-run `deploy.sh` with a longer `FUNCTIONS` list and update one Netlify variable. Moving the crons also means removing their Netlify schedules. |
| 3 | `charmNestLibrary` (the page's API; `laserStatus` alone sent 8.6 GB on 7 Dec) | A second service on request-based billing behind a Netlify proxy redirect. Not built yet; see below. |

## How it works

- **`server.cjs` stands in for Netlify.** It serves `/.netlify/functions/<name>` from the unchanged files in `netlify/functions`.
  - A `-background` function gets `202` straight away and then runs for up to 15 minutes. Any other function returns its answer within 26 seconds. Both limits match Netlify's.
  - Each run gets its own process (`worker.cjs`). A process handles one run at a time and stays warm for the next, the same way a Lambda container does, so module caches survive.
  - A run that passes its time limit has its process stopped. At most `CHARM_NEST_WORKERS` processes run per instance (default 3).
- **Every call needs the shared key.** It's sent in the `x-charm-nest-key` header (`CHARM_NEST_CLOUD_KEY`). The server refuses to start without it.
  - The driver's own protections still apply on top: single-use lease nonces and request keys.
- **`netlify/functions/_charmNestCloudRoute.js` decides where a call goes.** All 12 places that start the driver, sheet writer, solver or world build go through it.
  - By default it sends calls to Netlify, exactly as before.
  - A function is sent to Cloud Run only when all three of these are set and the function is on the list:
    - `CHARM_NEST_CLOUD_URL`
    - `CHARM_NEST_CLOUD_KEY`
    - `CHARM_NEST_CLOUD_FNS`
  - If Cloud Run doesn't take a call (no answer within 10 s, or 401/403/404/408/429/5xx), the call goes to Netlify instead. So a missing, paused or broken service never stops the line.
  - Sending a call twice this way is harmless, because the lease nonce is single-use.
- **The service calls itself for the functions it runs.** It has the same three variables. It calls Netlify (`URL`) for everything else.
- **It's billed per instance** (`--no-cpu-throttling`), so a background run keeps its CPU after the 202. One instance is always up (`--min-instances 1`), so there are no cold starts.
- **Reads show up under a new name in `Ops_Read_Meter`:** `gcp-<function>`. That lets you compare before and after.

## Cost (us-central1 list prices, checked 8 Dec 2026; CA$ at ~1.40)

| | per month |
|---|---|
| Firestore internet data transfer now (~63 GiB/day) | ~CA$320 |
| …of which the driver (~25–28 GiB/day) | ~CA$130–140 |
| Cloud Run, 1 vCPU + 2 GiB always on (instance-based: US$0.000018/vCPU-s, US$0.000002/GiB-s, after 240k vCPU-s + 450k GiB-s free) | ~US$52 ≈ CA$73 |
| Secret Manager, Cloud Build, image storage, logs | ~CA$2–5 |
| **Phase 1 net** | **~CA$55–65 saved** |
| Phases 2 and 3 on top (same instance plus a small Library service; data transfer almost all gone) | **~CA$150–220 saved in total** |

Phase 1 alone only modestly beats its fixed cost. The fixed cost is shared once phase 2 adds the world build, sheet writer and solver to the same instance.

## One-time setup (only you can do these)

1. Install the Google Cloud CLI (`gcloud`) and sign in as an owner of the Firebase project: `gcloud auth login`. The Netlify CLI (`netlify`, linked to the site with `netlify link`) is optional. It lets `secrets.sh` copy values for you.
2. Confirm the project `gokudatabase` is on the Blaze plan with billing attached. It already is if Firestore is billing you.
3. Recommended: create a budget alert in Billing → Budgets & alerts (for example, CA$500/month with emails at 50/90/100%).
4. From the repository root:
   ```bash
   bash cloud-run/charm-nest/setup.sh
   ```
   This turns on Cloud Run, Cloud Build, Artifact Registry and Secret Manager. It creates the `charm-nest-run` service account, which has no project roles. It also gives the default compute service account the Cloud Run Builder role so source deploys can build.
5. Run:
   ```bash
   bash cloud-run/charm-nest/secrets.sh
   ```
   This copies the values the functions read (the Firebase key, the Etsy and Anthropic keys and so on; the list is in `common.sh`) into Secret Manager. It also makes the shared key.

## Deploy

```bash
bash cloud-run/charm-nest/deploy.sh
```

This lays out a clean build directory (`stage.cjs`). Only files git tracks or would track are included, so no ignored secret can reach the image. It builds the image with Cloud Build, deploys the service `charm-nest-drive`, checks `/healthz`, and checks that a call without the key is refused. It prints the service URL.

Deploying changes nothing yet. No call reaches the service until the next step.

**Before switching over, the code in this change must be live on Netlify** (merged to `main`). On its own it changes nothing.

## Switching over

On Netlify (Site configuration → Environment variables, production context), set:

| Variable | Value |
|---|---|
| `CHARM_NEST_CLOUD_URL` | the URL `deploy.sh` printed |
| `CHARM_NEST_CLOUD_KEY` | `gcloud secrets versions access latest --secret CHARM_NEST_CLOUD_KEY --project gokudatabase` |
| `CHARM_NEST_CLOUD_FNS` | `charmNestDrive-background` |

Then **trigger a deploy** (Deploys → Trigger deploy). Functions only pick up variable changes on a new deploy.

## Watching it

- Live logs: `gcloud run services logs tail charm-nest-drive --project gokudatabase --region us-central1`. You should see `[drive] pass …` lines.
- Netlify function logs: a line `[cloud route] … sent to Netlify instead` means a call fell back. A few during a deploy are normal.
- `Ops_Read_Meter/<hour>`: `gcp-charmNestDrive-background` keys appear, and Netlify's `charmNestDrive-background` drops to nearly nothing.
- The next day, in Billing → Reports grouped by SKU: Firestore internet data transfer falls, and Cloud Run CPU and memory appear.
- `stopping; runs under way: …` in the Cloud Run logs means Cloud Run stopped the instance in the middle of a run. This happens on redeploys and occasionally on Google's own maintenance. The run's lease goes stale and the next pass is dispatched, within at most 5 minutes. If you see this often outside deploys, see "If runs are cut short" below.

## Rolling back

- **Pause (about 30 s):**
  ```bash
  gcloud run services update charm-nest-drive --project gokudatabase --region us-central1 --update-env-vars CHARM_NEST_CLOUD_PAUSE=1
  ```
  The service then answers every call 503, and every caller sends the call to Netlify. To resume:
  ```bash
  gcloud run services update charm-nest-drive --project gokudatabase --region us-central1 --remove-env-vars CHARM_NEST_CLOUD_PAUSE
  ```
- **Undo fully:** remove the three `CHARM_NEST_CLOUD_*` variables on Netlify and trigger a deploy. Then stop the charges:
  ```bash
  gcloud run services delete charm-nest-drive --project gokudatabase --region us-central1
  ```

## Phase 2

1. Move the background functions:
   ```bash
   FUNCTIONS=charmNestDrive-background,charmNestSheet-background,charmNestSolve-background,charmNestWorld-background WORKERS=4 bash cloud-run/charm-nest/deploy.sh
   ```
   Then set Netlify's `CHARM_NEST_CLOUD_FNS` to the same list and trigger a deploy. The solver nests sheets and is CPU-heavy. If passes slow down, raise `--cpu 2` and `--memory 4Gi` in `deploy.sh` (about US$+45/month).
2. Move the crons. Add `charmNestDriveCron,charmNestWorldCron` to `FUNCTIONS`. Then create two Cloud Scheduler jobs that send `POST <service URL>/.netlify/functions/charmNestDriveCron` (`* * * * *`) and `…/charmNestWorldCron` (`*/2 * * * *`), with header `x-charm-nest-key`. In the same release, remove their Netlify schedules: the `netlify.toml` entries and `exports.config` in the two cron files. Otherwise both run. That's harmless because of the leases, but it doubles the tick reads. Cloud Scheduler: 3 jobs free per billing account, then US$0.10/job/month.

## Phase 3: the Library (to be built)

Add a second service, `charm-nest-library`, built from the same image. Use request-based billing, `--min-instances 1` and `--concurrency` equal to `CHARM_NEST_WORKERS`. Cloud Run then adds instances as calls pile up, the way Netlify does.

- **How the page reaches it:** the page keeps calling its own site. A Netlify proxy redirect forwards a new path to the service, with `signed = "<variable>"` so that Netlify adds an `x-nf-sign` token. `server.cjs` would check that token on this route instead of `x-charm-nest-key`. The page's address for `charmNestLibrary` moves to the proxied path.
- **What still leaves Google:** the Library's answers to the browser, as Cloud Run internet data transfer (also US$0.12/GiB, 1 GiB free). Those are the small answers, not the large documents read to build them.

## Hardening, later

Have the `charm-nest-run` service account read Firestore under its own identity (`roles/datastore.user`, application default credentials) instead of the Firebase private key copied into Secret Manager.

- This needs a small change to `firebaseAdmin.js`: use `applicationDefault()` on Cloud Run when `FIREBASE_PRIVATE_KEY` is absent.
- Signed Storage URLs then need `roles/iam.serviceAccountTokenCreator` on itself.

## If runs are cut short

Cloud Run documents that instances "can be shut down at any time", even minimum instances, with 10 seconds' notice. The driver tolerates this because every write is checked against its lease. If it happens often, switch the background route to Cloud Tasks:

- The server queues a task on each call. The task's request runs the function inside the request, and Cloud Run doesn't stop an instance with a request in flight, up to 30 minutes.
- The service then uses request-based billing, which is cheaper when it's idle at night.

## Limits

- **CPU is shared:** one instance shares 1 vCPU among up to 3 runs. Netlify gave each run its own Lambda (~0.6 vCPU at 1 GB).
- **Node version:** the image runs Node 22. Match `FROM` in the `Dockerfile` to the Node version Netlify runs the functions on (Site configuration → Functions).
- **Who calls Firestore:** the page's only direct Firestore use is one tiny counter document it listens to for live updates (`charm-nest-push.js`). Everything else it gets through the functions, so moving them is what counts.

## Files

| File | What it is |
|---|---|
| `server.cjs`, `worker.cjs` | The Netlify stand-in |
| `stage.cjs`, `Dockerfile` | The image (only the 5 packages the functions use: firebase-admin, @google-cloud/firestore, @google-cloud/storage, @resvg/resvg-js, node-fetch) |
| `common.sh`, `setup.sh`, `secrets.sh`, `deploy.sh` | Commands you run |
| `../../netlify/functions/_charmNestCloudRoute.js` | The switch |
| `../../tests/charm-nest/cloud-run-adapter.cjs` | The test: route, server, the real driver entry from the repository and from the staged image directory, and the package and secret lists |
