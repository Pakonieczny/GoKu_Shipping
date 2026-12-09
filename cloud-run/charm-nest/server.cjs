/*  cloud-run/charm-nest/server.cjs — the charm-nest Netlify functions, unchanged, on Cloud Run beside the Firestore database (CLOUDRUN, 8 Dec 2026).
 *
 *  Why: Firestore bills every byte it sends outside Google Cloud as internet egress (US$0.12/GiB), and that was over half the bill. Reads from a Cloud Run
 *  service in us-central1 to the nam7 database (us-central1 and us-east4) are free of egress. The functions are the same files as on Netlify; this server only stands in for Netlify.
 *
 *  It behaves as Netlify does, so the functions need no change:
 *    POST|GET /.netlify/functions/<name>  — <name> must be listed in CHARM_NEST_FUNCTIONS, and the request must carry x-charm-nest-key = CHARM_NEST_CLOUD_KEY.
 *    A "-background" function is answered 202 at once and then run, up to 15 minutes; any other is run and its answer returned, up to 26 seconds.
 *    Each run has a process of its own, one run at a time, kept warm for the next as a Lambda container is (module caches survive); a run past its time
 *    has its process stopped, as Lambda does. CHARM_NEST_WORKERS processes at most per instance (default 3); further runs wait for one.
 *  GET /healthz — "ok", no key. CHARM_NEST_CLOUD_PAUSE=1 answers every function 503, so every caller sends it to Netlify instead (_charmNestCloudRoute.js).
 *
 *  Needs instance-based billing (gcloud run deploy --no-cpu-throttling): a background run keeps its CPU after the 202. See README.md beside this file.      */
"use strict";
const http = require("http"), path = require("path"), crypto = require("crypto"), { fork } = require("child_process");
const isUtf8 = require("buffer").isUtf8 || (b => { try { new TextDecoder("utf-8", { fatal: true }).decode(b); return true; } catch (_) { return false; } });

const env = process.env;
const PORT = Number(env.PORT) || 8080;
const FN_DIR = path.resolve(env.CHARM_NEST_FN_DIR || path.join(__dirname, "..", "..", "netlify", "functions"));
const ALLOW = new Set(String(env.CHARM_NEST_FUNCTIONS || "").split(",").map(s => s.trim()).filter(Boolean));
const KEY = String(env.CHARM_NEST_CLOUD_KEY || "");
const MAX_WORKERS = Math.max(1, Number(env.CHARM_NEST_WORKERS) || 3);
const BACKGROUND_MS = Number(env.CHARM_NEST_BACKGROUND_MS) || 15 * 60000;   // (Netlify's background limit)
const SYNC_MS = Number(env.CHARM_NEST_SYNC_MS) || 26000;                    // (Netlify's synchronous limit)
const IDLE_MS = Number(env.CHARM_NEST_IDLE_MS) || 10 * 60000;               // (a warm process nobody used for this long is let go)
const HEAP_MB = Number(env.CHARM_NEST_WORKER_HEAP_MB) || 1024;              // (Netlify gives a function 1024 MB)
const MAX_BODY = 6 * 1024 * 1024;                                           // (Lambda's request limit)
const NAME_RE = /^[A-Za-z0-9_-]{1,80}$/;
const log = (...a) => console.log("[cloud-run]", ...a), warn = (...a) => console.warn("[cloud-run]", ...a);

if (!KEY && env.CHARM_NEST_ALLOW_NO_KEY !== "1") { console.error("[cloud-run] CHARM_NEST_CLOUD_KEY is not set: refusing to start (every function would be open)"); process.exit(1); }
if (!ALLOW.size) warn("CHARM_NEST_FUNCTIONS is empty: every function call will be answered 404");

/* ── the processes: one run at a time each, kept warm per function, as Lambda keeps a container ── */
const workers = new Set(), waiting = [];
let seq = 0, draining = false;
function spawn(name) {
  const child = fork(path.join(__dirname, "worker.cjs"), [], {
    env: Object.assign({}, env, { CHARM_NEST_WORKER_FN: name, CHARM_NEST_FN_DIR: FN_DIR, FUNCTION_NAME: env.FUNCTION_NAME || "gcp-" + name }),
    execArgv: [`--max-old-space-size=${HEAP_MB}`], stdio: ["ignore", "inherit", "inherit", "ipc"]
  });
  const w = { name, child, busy: null, lastUsed: Date.now() };
  child.on("message", m => { if (m && m.type === "done" && w.busy && m.id === w.busy.id) finish(w, m.error ? { error: m.error } : { res: m.res }); });
  child.on("exit", (code, sig) => { workers.delete(w); if (w.busy) finish(w, { error: `the process ended (${sig || code}) during the run` }, true); pump(); });
  child.on("error", e => warn(name, "process error:", e && e.message));
  workers.add(w);
  return w;
}
function finish(w, out, gone) {
  const job = w.busy; if (!job) return;
  clearTimeout(job.timer); w.busy = null; w.lastUsed = Date.now();
  job.resolve(Object.assign({ ms: Date.now() - job.started }, out));
  if (!gone) pump();
}
function start(w, job) {
  w.busy = job; job.started = Date.now();
  job.timer = setTimeout(() => {   // (the process leaves the pool before it is stopped, so no other run is given to it meanwhile)
    warn(`${job.name} ran past ${Math.round(job.limit / 1000)} s: its process is stopped`);
    workers.delete(w); finish(w, { error: "timed out", timedOut: true }, true); w.child.kill("SIGKILL"); pump();
  }, job.limit);
  w.child.send({ type: "invoke", id: job.id, event: job.event, deadline: job.started + job.limit });
}
function pump() {
  while (waiting.length) {
    const job = waiting[0];
    let w = [...workers].find(x => !x.busy && x.name === job.name);
    if (!w && workers.size < MAX_WORKERS) w = spawn(job.name);
    if (!w) { const idle = [...workers].find(x => !x.busy); if (idle) { idle.child.kill("SIGTERM"); workers.delete(idle); w = spawn(job.name); } }   // (a warm process of another function gives way)
    if (!w) return;
    waiting.shift(); start(w, job);
  }
}
function run(name, event, limit) {
  return new Promise(resolve => { waiting.push({ id: ++seq, name, event, limit, resolve }); if (waiting.length > 1) log(`${name} waits for a free process (${waiting.length} waiting)`); pump(); });
}
setInterval(() => { const now = Date.now(); for (const w of workers) if (!w.busy && now - w.lastUsed > IDLE_MS) { w.child.kill("SIGTERM"); workers.delete(w); } }, 60000).unref();

/* ── the requests: Netlify's event in, Netlify's answer out ── */
const TEXT = /^(application\/(json|x-www-form-urlencoded|xml|javascript|graphql)|text\/)/i;
function keyOk(given) {
  if (!KEY) return true;
  const a = Buffer.from(String(given || "")), b = Buffer.from(KEY);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
function eventOf(req, url, buf) {
  const headers = {}, multiValueHeaders = {};
  for (const [k, v] of Object.entries(req.headers)) { if (k === "x-charm-nest-key") continue; const list = Array.isArray(v) ? v : [String(v)]; headers[k] = list.join(", "); multiValueHeaders[k] = list; }
  const qs = {}, mqs = {};
  for (const [k, v] of url.searchParams) { qs[k] = v; (mqs[k] = mqs[k] || []).push(v); }
  const type = String(req.headers["content-type"] || ""), text = !buf.length || TEXT.test(type) || (!type && isUtf8(buf));   // (no type: text when it reads as text)
  return { path: url.pathname, rawUrl: url.href, rawQuery: url.search.replace(/^\?/, ""), httpMethod: req.method, headers, multiValueHeaders, queryStringParameters: qs, multiValueQueryStringParameters: mqs,
    body: buf.length ? (text ? buf.toString("utf8") : buf.toString("base64")) : null, isBase64Encoded: !text };
}
function send(res, status, body, headers) { if (res.headersSent) return; res.writeHead(status, Object.assign({ "Content-Type": "text/plain; charset=utf-8" }, headers || {})); res.end(body == null ? "" : body); }
function answer(res, out) {
  if (out.error || !out.res) return send(res, 502, out.timedOut ? "the function ran past its time" : "the function failed");
  const r = out.res, headers = Object.assign({}, r.headers || {});
  for (const [k, list] of Object.entries(r.multiValueHeaders || {})) headers[k] = list;
  const body = r.body == null ? "" : r.isBase64Encoded ? Buffer.from(String(r.body), "base64") : typeof r.body === "string" ? r.body : JSON.stringify(r.body);
  if (!Object.keys(headers).some(k => k.toLowerCase() === "content-type")) headers["Content-Type"] = "text/plain; charset=utf-8";
  res.writeHead(Number(r.statusCode) || 200, headers); res.end(body);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://localhost");
  if (url.pathname === "/healthz" || url.pathname === "/") return send(res, 200, "ok");
  const m = url.pathname.match(/^\/\.netlify\/functions\/([^/]+)(\/.*)?$/);
  if (!m || !NAME_RE.test(m[1])) return send(res, 404, "not found");
  const name = m[1];
  if (!keyOk(req.headers["x-charm-nest-key"])) return send(res, 401, "no key");
  if (!ALLOW.has(name)) return send(res, 404, "not served here");
  if (env.CHARM_NEST_CLOUD_PAUSE === "1" || draining) return send(res, 503, "paused", { "Retry-After": "60" });
  const chunks = []; let size = 0, over = false;
  req.on("data", c => { size += c.length; if (size > MAX_BODY) { over = true; req.destroy(); } else chunks.push(c); });
  req.on("error", () => {});
  req.on("end", async () => {
    if (over) return send(res, 413, "too large");
    const event = eventOf(req, url, Buffer.concat(chunks));
    if (name.endsWith("-background")) {
      send(res, 202, "");
      const out = await run(name, event, BACKGROUND_MS);
      if (out.error) warn(`${name} ended badly after ${Math.round(out.ms / 1000)} s: ${out.error}`);
      return;
    }
    answer(res, await run(name, event, SYNC_MS));
  });
});
server.keepAliveTimeout = 65000;   // (longer than Google's front end keeps an idle connection)
server.listen(PORT, () => log(`listening on ${PORT}; functions: ${[...ALLOW].join(", ") || "none"}; at most ${MAX_WORKERS} processes`));

/* Cloud Run sends SIGTERM and stops the instance 10 s later: take no new runs, let the ones under way use the time, then go. A run cut short this way is
   left to the lease it holds (a pass's beat goes stale after 5 minutes and the next is dispatched), as when Netlify stops a function at its limit.        */
process.on("SIGTERM", () => {
  draining = true; server.close();
  const busy = [...workers].filter(w => w.busy).map(w => w.name);
  log(`stopping; ${busy.length ? "runs under way: " + busy.join(", ") : "no run under way"}`);
  const end = Date.now() + 9000;
  (function wait() { if (![...workers].some(w => w.busy) || Date.now() > end) { for (const w of workers) w.child.kill("SIGTERM"); process.exit(0); } setTimeout(wait, 250); })();
});
