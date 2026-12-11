/*  netlify/functions/_firestoreWire.js — GZIPWIRE (10 Dec 2026: "be more aggressive/creative on cutting this down … minimize any effect on speed … why are we moving around so
 *  much information so often").
 *
 *  The functions run on Netlify (AWS), so every byte Firestore sends them is billed as internet egress from Google (CA$0.171/GiB: 70 GiB, CA$11.98, of the CA$24.70 of 9 Dec).
 *  The Firestore library carries its answers over gRPC, uncompressed: a sheet record of ~70 KB of data is ~75 KB on the wire every time any reader asks for it, and every reader
 *  (the driver, each Library instance, the world build, the sheet writer) pays for it again. Firestore's REST endpoint gzips its answers whenever the client accepts gzip, and the
 *  library's own REST transport accepts it: the same sheet is ~15 KB there, 5-6x less (tests/charm-nest/firestore-wire.cjs, on the live sheet captured in
 *  tests/charm-nest/fixtures/rg-sheet1-window.json). Small records gain nothing and lose nothing; the bytes are in the big ones (sheets, runs, the run's live record).
 *
 *  Nothing the app reads or writes changes: the same library and version, the same requests, the same answers. Only how they travel: the library's own setting `preferRest`
 *  (@google-cloud/firestore 6.8: "HTTP/1.1 REST until a method needs gRPC"; a snapshot listener still switches to gRPC by itself). Three things REST needs in a serverless
 *  function are done here, on the one HTTP client that transport uses (the node-fetch module of the library's google-gax, found from the library's own folder):
 *   1. A connection that sat idle more than IDLE_MS is never used again. Lambda freezes an instance between calls, and a kept-alive connection can be dead when it wakes (the
 *      known ECONNRESET of preferRest in serverless functions). A connection in use is reused at once (a pass's reads share a few connections; TLS sessions are resumed).
 *   2. A read that fails on the connection itself (reset, hang-up, refused, DNS) is asked again, at most MAX_RETRY times: a read changes nothing. A write (commit, batchWrite) is
 *      never re-sent here; the library and the callers keep their own rules for those.
 *   3. The bytes that arrive are counted into the read meter (Ops_Read_Meter/<hour>: "<fn>|wire|firestore|wkb" = KB received, "<fn>|wire|firestore|rpc" = requests), so the
 *      saving is measured, not estimated. The meter's other keys (each document's JSON size) are unchanged, and its readers skip these two suffixes.
 *   4. WIREWHOLE (11 Dec 2026: the Nest and the Library came up empty, "Premature close"). node-fetch 2.7 guesses whether an answer sent in chunks (all of Google's) was cut short: when the
 *      answer closes, a listener still on its connection means it was. But this agent hands a connection straight to the next waiting request, whose listener is the one it sees, so
 *      every answer was called cut short once more reads were asked at once than there are connections (32; a run has 139 sheets). Firestore's requests are no longer sent by node-fetch:
 *      ask() sends them on the same agent, takes the answer whole, and lets Node itself say whether it is complete (res.complete). So a whole answer is never refused, and one really
 *      cut short is found before the library sees any of it: a read is then asked again (2, above, which covered only a connection lost before the answer began).
 *   5. WIREQUIET (11 Dec 2026: the driver's passes stood still until Netlify ended them at 15 minutes, and a sheet's writer with them, their leases alive all the while). A request whose
 *      answer never came was waited for without end: nothing here, nor in the library's REST transport, had a time limit. A request that hears nothing at all for QUIET_MS is closed
 *      now: a read is asked again (2, above); a write fails in words, as it does when its connection is lost. Said in the function's log, with the request's kind.
 *  On only in a function whose entry asks for it (global.__firestoreRest = true: the Charm Sorter functions), never elsewhere. FIRESTORE_REST=off in the environment turns it off
 *  everywhere at the next cold start. Anything unexpected while installing (another library layout, Firestore already in use) leaves gRPC exactly as it was.               */
"use strict";
const https = require("https");
const zlib = require("zlib");
const IDLE_MS = 4000;      // (a free connection older than this is closed, not reused: a frozen instance's connections may be dead)
const MAX_RETRY = 2;       // (a read that failed on its connection is asked again at most this many times)
const QUIET_MS = 60000;    // (WIREQUIET: a request that hears nothing this long is closed)
const READ_RPC = /:(batchGet|runQuery|runAggregationQuery|beginTransaction|rollback|listCollectionIds|partitionQuery)(\?|$)/;
const HOST = /^https:\/\/firestore\.googleapis\.com[:/]/i;
const G = global.__firestoreWire || (global.__firestoreWire = { on: false, why: "", tried: false, rpc: 0, retries: 0, fresh: 0, bytes: 0 });

/** A connection failure (nothing came back): safe to ask a read again. An abort or an HTTP error is not one. */
function transient(e) {
  if (!e || e.name === "AbortError" || e.type === "aborted") return false;
  return e.type === "system" || /ECONNRESET|EPIPE|ETIMEDOUT|ECONNREFUSED|EAI_AGAIN|ENOTFOUND|socket hang up/i.test(`${e.code || ""} ${e.message || ""}`);
}

/** The node-fetch module the library's REST transport calls (google-gax/build/src/fallbackServiceStub.js requires it at the client's first use). */
function gaxFetchModule(paths) {
  const { createRequire } = require("module");
  const fsEntry = paths ? require.resolve("@google-cloud/firestore", { paths }) : require.resolve("@google-cloud/firestore");
  const stub = createRequire(fsEntry).resolve("google-gax/build/src/fallbackServiceStub.js");
  return createRequire(stub)("node-fetch");
}

/** The keep-alive agent for Firestore: connections reused while busy, closed after IDLE_MS idle (checked again when a request asks, for a thawed instance), bytes counted. */
class WireAgent extends https.Agent {
  constructor(o = {}) {
    super(Object.assign({ keepAlive: true, keepAliveMsecs: 1000, maxSockets: 32, maxFreeSockets: 8, scheduling: "lifo", timeout: o.idleMs || IDLE_MS }, o.agentOptions || {}));
    this.idleMs = o.idleMs || IDLE_MS; this.now = o.now || Date.now; this.counted = o.count || (() => {});
    this.on("free", s => { s.__wireFreeAt = this.now(); this.tally(s); });
  }
  createConnection(...args) {
    const s = super.createConnection(...args);
    try { s.__wireRead = 0; s.once("close", () => this.tally(s)); } catch (_) { /* counting only */ }
    return s;
  }
  /* the bytes this connection received since the last count (HTTP headers and the gzipped bodies, as they arrived) */
  tally(s) { try { const n = Number(s.bytesRead) || 0, d = n - (s.__wireRead || 0); if (d > 0) { s.__wireRead = n; G.bytes += d; this.counted(d); } } catch (_) { /* counting only */ } }
  addRequest(req, options) {
    // (every free list: Node names a list from the request's options merged with the agent's and the TLS server name, which the request's own options do not show yet)
    try {
      const now = this.now();
      for (const name of Object.keys(this.freeSockets)) {
        const free = this.freeSockets[name]; if (!free) continue;
        for (let i = free.length - 1; i >= 0; i--) {
          const s = free[i];
          if (s.destroyed || now - (s.__wireFreeAt || 0) > this.idleMs) { free.splice(i, 1); this.tally(s); try { s.destroy(); } catch (_) { /* gone already */ } G.fresh++; }
        }
        if (!free.length) delete this.freeSockets[name];
      }
    } catch (_) { /* the agent's own choice then */ }
    return super.addRequest(req, options);
  }
}

/* ALREADYTHERE (11 Dec 2026: no round of the driver reached the sheets or the sets any more). Over REST, "that document is there already" (a create of one that exists) and "try again" are both
   HTTP 409, and the library reads every 409 as "try again": it sent the create again and again for TEN MINUTES, then gave up. A write sent twice (a press sent again, a step of the driver done again:
   _charmNestMutations.js begin) is found out by just that create, so each one held its round, or a person's press, until it was killed. Such an answer is told at once, as over gRPC: code 6. */
function alreadyThere(buf, gz) {
  try {
    const j = JSON.parse(String(gz ? zlib.gunzipSync(buf) : buf)), er = ((Array.isArray(j) ? j.find(x => x && x.error) : j) || {}).error;
    if (!er || er.status !== "ALREADY_EXISTS") return null;
    return Object.assign(new Error("6 ALREADY_EXISTS: " + (er.message || "the document is there already")), { code: 6, details: String(er.message || "") });
  } catch (_) { return null; }
}

/** One request to Firestore and its whole answer (WIREWHOLE, above), as a node-fetch Response. nf = node-fetch, for its Response, Headers and errors: the library sees what it always saw. */
function ask(nf, u, opts) {
  return new Promise((resolve, reject) => {
    const sig = opts.signal || null, headers = {};
    new nf.Headers(opts.headers || {}).forEach((v, k) => { headers[k] = v; });
    headers.accept = headers.accept || "*/*"; headers["user-agent"] = headers["user-agent"] || "node-fetch/1.0 (+https://github.com/bitinn/node-fetch)";   // (what node-fetch sent)
    headers["accept-encoding"] = "gzip";
    let req = null, answered = false, done = false, quiet = null;
    const end = (err, answer) => { if (done) return; done = true; clearTimeout(quiet); if (sig) sig.removeEventListener("abort", stop); if (err) reject(err); else resolve(answer); };
    const stop = () => { end(new nf.AbortError("The user aborted a request.")); if (req) req.destroy(); };
    const fail = e => end(new nf.FetchError(`request to ${u} failed, reason: ${e.message}`, "system", e));
    const heard = () => { clearTimeout(quiet); if (done) return; quiet = setTimeout(() => {   // (WIREQUIET)
      const ms = opts.quietMs || QUIET_MS; G.quiet = (G.quiet || 0) + 1;
      try { console.warn(`[wire] Firestore said nothing for ${Math.round(ms / 1000)} s: ${(/:(\w+)(\?|$)/.exec(u) || [])[1] || "request"} closed${answered ? " part-way" : ""}`); } catch (_) { /* a note only */ }
      fail(Object.assign(new Error("Firestore did not answer in time"), { code: "ETIMEDOUT" })); if (req) req.destroy();
    }, opts.quietMs || QUIET_MS); };
    const cut = () => fail(Object.assign(new Error("the connection closed before the whole answer came"), { code: "ECONNRESET" }));
    if (sig) { if (sig.aborted) { stop(); return; } sig.addEventListener("abort", stop); }
    heard();
    req = https.request(u, { method: opts.method || "GET", headers, agent: opts.agent });
    req.on("error", fail);
    req.on("finish", heard);   // (the request went out: its answer's time starts)
    req.on("close", () => { if (!answered) cut(); });
    req.on("response", res => {
      answered = true; heard();
      const parts = [];
      res.on("data", d => { parts.push(d); heard(); });
      res.on("error", fail);
      res.on("close", cut);   // (after "end", when the answer was whole: nothing left to do then)
      res.on("end", () => {
        if (!res.complete) { cut(); return; }
        const buf = Buffer.concat(parts), gz = buf.length > 0 && /gzip/i.test(res.headers["content-encoding"] || "");
        const there = res.statusCode === 409 ? alreadyThere(buf, gz) : null; if (there) { end(there); return; }   // (ALREADYTHERE)
        const body = gz ? zlib.createGunzip() : new (require("stream").PassThrough)();   // (unzipped as the library reads it: what is held is the small copy)
        body.end(buf);
        end(null, new nf.Response(body, { url: u, status: res.statusCode, statusText: res.statusMessage, headers: { "content-type": res.headers["content-type"] || "application/json" } }));
      });
    });
    req.end(opts.body === undefined || opts.body === null ? undefined : opts.body);
  });
}

/** fetch for the library's REST transport: Firestore's requests on the WireAgent (ask), a read asked again after a connection failure, every other request exactly as before. */
function wrapFetch(orig, agent, o = {}) {
  for (const k of ["Response", "Headers", "FetchError", "AbortError"]) if (typeof orig[k] !== "function") throw new Error("node-fetch has no " + k);   // (another node-fetch: gRPC then, install())
  const host = o.host || HOST, sleep = o.sleep || (ms => new Promise(r => setTimeout(r, ms))), rpc = o.rpc || (() => {});
  const fetchFs = function (url, init) {
    const u = typeof url === "string" ? url : (url && url.href) || String(url);
    if (!host.test(u)) return orig.apply(this, arguments);
    const opts = Object.assign({}, init || {}, { agent }, o.quietMs ? { quietMs: o.quietMs } : {});
    const again = READ_RPC.test(u) || String(opts.method || "GET").toUpperCase() === "GET";
    G.rpc++; rpc(1);
    const go = n => ask(orig, u, opts).catch(err => {
      if (n >= MAX_RETRY || !again || (opts.signal && opts.signal.aborted) || !transient(err)) throw err;
      G.retries++;
      return sleep(40 * (n + 1)).then(() => go(n + 1));
    });
    return go(0);
  };
  fetchFs.__wire = true; fetchFs.__orig = orig;
  return fetchFs;
}

/** Install for this process: once. admin = firebase-admin (initialized); o: { force, firestore, sdkPaths, host, agentOptions, idleMs, now } (the tests'). → G { on, why, ... } */
function install(admin, o = {}) {
  if (G.tried) return G;
  G.tried = true;
  const env = String(process.env.FIRESTORE_REST || "").trim().toLowerCase();
  if (/^(0|off|false|no)$/.test(env)) { G.why = "FIRESTORE_REST=off"; return G; }
  if (!(o.force || global.__firestoreRest === true)) { G.why = "this function does not ask for it"; return G; }
  let nf = null, orig = null;
  try {
    nf = gaxFetchModule(o.sdkPaths);
    if (!nf || typeof nf.default !== "function") throw new Error("google-gax's node-fetch was not found");
    orig = nf.default.__wire ? nf.default.__orig : nf.default;
    const meter = () => global.__readMeter && typeof global.__readMeter.wire === "function" ? global.__readMeter : null;
    let carry = 0;   // (bytes not yet counted as a whole KB)
    const agent = new WireAgent({ agentOptions: o.agentOptions, idleMs: o.idleMs, now: o.now, count: d => { carry += d; const kb = Math.floor(carry / 1024); if (kb > 0) { carry -= kb * 1024; const M = meter(); if (M) M.wire(kb, 0); } } });
    nf.default = wrapFetch(orig, agent, { host: o.host, quietMs: o.quietMs, rpc: n => { const M = meter(); if (M) M.wire(0, n); } });
    (o.firestore || admin.firestore()).settings({ preferRest: true });
    G.on = true; G.why = "REST + gzip"; G.agent = agent;
  } catch (e) {
    if (nf && orig) nf.default = orig;   // (gRPC exactly as before)
    G.on = false; G.why = "not installed: " + String((e && e.message) || e).slice(0, 200);
  }
  return G;
}

module.exports = { install, wrapFetch, ask, WireAgent, transient, gaxFetchModule, state: G, IDLE_MS, QUIET_MS, MAX_RETRY, READ_RPC, _reset: () => { G.on = false; G.why = ""; G.tried = false; G.rpc = 0; G.retries = 0; G.fresh = 0; G.bytes = 0; } };
