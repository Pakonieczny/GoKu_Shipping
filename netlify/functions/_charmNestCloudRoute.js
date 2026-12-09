/*  netlify/functions/_charmNestCloudRoute.js — where a charm-nest background function is reached (CLOUDRUN, Paul, 8 Dec 2026: "this cannot go on").
 *  Firestore bills every byte it sends outside Google Cloud as internet egress, and every Netlify function runs outside it. A function moved to the Cloud Run
 *  service in cloud-run/charm-nest/ (us-central1, beside the nam7 database: Iowa and Virginia) reads the same documents for no egress at all.
 *
 *  Default, and whenever the switch below is incomplete: this Netlify site, exactly as before (URL, then DEPLOY_PRIME_URL, then goldenspike.app).
 *  The switch, all three in the calling environment (Netlify's, and the Cloud Run service's own for the calls it makes):
 *    CHARM_NEST_CLOUD_URL  the Cloud Run service's https URL
 *    CHARM_NEST_CLOUD_KEY  the shared key the service asks for (header x-charm-nest-key)
 *    CHARM_NEST_CLOUD_FNS  the functions sent there, comma-separated (e.g. charmNestDrive-background)
 *  A call the service does not take (no answer within 10 s, or a 401/403/404/408/429/5xx: a missing, paused or broken service) goes to the Netlify function
 *  instead, so the line never waits on Cloud Run. A call sent twice that way is safe: a pass's lease nonce and a request's key are single-use.                 */
"use strict";
const TRY_CLOUD_MS = 10000;
const site = () => String(process.env.URL || process.env.DEPLOY_PRIME_URL || "https://goldenspike.app").replace(/\/+$/, "");
const cloudBase = () => String(process.env.CHARM_NEST_CLOUD_URL || "").trim().replace(/\/+$/, "");
const cloudFns = () => new Set(String(process.env.CHARM_NEST_CLOUD_FNS || "").split(",").map(s => s.trim()).filter(Boolean));
/** True when this function is sent to the Cloud Run service. */
function inCloud(name) { return !!(cloudBase() && process.env.CHARM_NEST_CLOUD_KEY && cloudFns().has(name)); }
/** The Netlify URL of a function on this site (the default, and the fallback). */
function netlifyUrl(name) { return `${site()}/.netlify/functions/${name}`; }
const notTaken = s => s === 401 || s === 403 || s === 404 || s === 408 || s === 429 || s >= 500;
/** POST a JSON body to a charm-nest function wherever it runs: resolves to the fetch Response, rejects as fetch does (callers keep their own time limits). */
async function post(name, body, o = {}) {
  const fetch = require("node-fetch"), payload = JSON.stringify(body), headers = Object.assign({ "Content-Type": "application/json" }, o.headers || {});
  if (inCloud(name)) {
    try {
      const r = await fetch(`${cloudBase()}/.netlify/functions/${name}`, { method: "POST", headers: Object.assign({}, headers, { "x-charm-nest-key": String(process.env.CHARM_NEST_CLOUD_KEY) }), body: payload, timeout: TRY_CLOUD_MS });
      if (!notTaken(r.status)) return r;
      console.warn(`[cloud route] ${name}: Cloud Run answered ${r.status}; sent to Netlify instead`);
    } catch (e) { console.warn(`[cloud route] ${name}: Cloud Run not reached (${(e && e.message) || e}); sent to Netlify instead`); }
  }
  return fetch(netlifyUrl(name), { method: "POST", headers, body: payload });
}
module.exports = { post, inCloud, netlifyUrl, TRY_CLOUD_MS };
