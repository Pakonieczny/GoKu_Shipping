/*  netlify/functions/_charmNestNest.js — THE CLOUD NEST LANE (cloud plan v2 §1.1 a, build step 6: nesting in the cloud). DORMANT: nothing here runs while
 *  Charm_Nest_Open/drive is absent or "off": a page's nestStart is refused in words and writes nothing, the driver never calls it (it does not pass), and a
 *  worker slot refuses at its lease.
 *
 *  What a nest in the cloud is (no computer runs a solver; a page only sends the Nest press and shows the job):
 *    nestStart { sheetId, fresh?, auto?, why }   one JOB per (sheet, layoutRev, contentRev, input): Charm_Nest_Jobs/<jobId>, jobId = "nest-" + sha24(sheetId|layoutRev|
 *                 contentRev|inputKey) (P2), made with create() in one transaction, so two presses (or a replayed unit) give ONE job. A job at that key that ended in
 *                 error or was stopped is tried again under the next attempt's id (<id>-a2, -a3 ... at most MAX_ATTEMPTS; m:P2): a person can retry without
 *                 changing the layout. The cloud's own ask (auto) retries an error AUTO_ERROR_ATTEMPTS times in all and never a job a PERSON stopped (that sheet
 *                 waits for its Nest press, as the page's holdSheet "This sheet was stopped; retry it when ready"). The sheet's record says which job is its
 *                 own (nestJob { id, status, at, attempt }): a sheet has one heavy task at a time.
 *    the lanes    one lane per run and metal (job.lane = runId~metal): the metals nest side by side, one metal's sheets one after another (the overflow and
 *                 feed-turn order). pumpLanes (the driver's nest step) starts the oldest queued job of a free lane and keeps a running job's slots alive.
 *    the slots    charmNestSolve-background { nonce, jobId, slot } (_charmNestNestSlot.js): each slot is an invocation of its own with its own lease
 *                 (Charm_Nest_Jobs/<jobId>/slots/<i>, _charmNestLease.js, heartbeat on), fenced on that nonce and on the run's carrier being the cloud.
 *                 Slot 0 prepares the job's input once (charmnest/jobs/<jobId>/input.json.gz: the solver job made by charm-nest-nest-plan.js buildJob from the
 *                 sheet's record, its pieces' silhouettes made in node), then the slots search (10K, 14K and Rose Gold: up to six, KEEPSEARCH restarts shared
 *                 through job.keep), each checkpointing its best layout; a slot cut off is taken up again from that checkpoint (NestPlan.resumeJob). The
 *                 last slot to finish picks the layout (NestPlan.finalPick), checks it (Solver.verify), keeps the orders whole (NestPlan.keepOrdersWhole)
 *                 and writes job.result. The sheet writer (build step 7a) applies it with layoutBase and contentBase.
 *    the switch   only while the drive is standby or on, and only for a run the cloud carries.
 *  It never calls Etsy and never builds the world (E1, E4): every read is of our own Firestore and Storage.                                                     */
"use strict";
const crypto = require("crypto");
const NestPlan = require("../../charm-nest-nest-plan.js");
const CutLine = require("../../charm-nest-rose.js");
const O = require("../../charm-nest-orders.js");
const Pair = require("../../charm-nest-pair.js");
const NoSpread = require("../../charm-nest-nospread.js");
const Solver = require("./_charmNestSolver");
const Lease = require("./_charmNestLease");

const JOBS = "Charm_Nest_Jobs", SHEETS = "Charm_Nest_Sheets", POOL = "Charm_Pool", SHARE = "Charm_Nest_Shared", STOCKS = "Charm_Nest_Rose_Stock", CARRIER = "Charm_Nest_Run_Carrier", OPEN = "Charm_Nest_Open";
const CLOUD_DEV = "cloud";
const MAX_ATTEMPTS = 5, AUTO_ERROR_ATTEMPTS = 3, MAX_SLOTS = 6, MAX_SLOT_TRIES = 3;
/** The processors the cloud's search is sized for (NestPlan.multiStartFor): six slots for a fresh 10K, 14K or Rose Gold nest, as the strongest computer ran. */
const CLOUD_CORES = 7;
const MANUAL_STALE_MS = 90000;   // (charmNestLibrary.js MANUAL_STALE_MS: a person's Manual Control claim on a sheet counts for 90 s after its last beat)
const ENDED = new Set(["done", "error", "stopped", "stale"]);
const sha = (s, n) => crypto.createHash("sha256").update(String(s)).digest("hex").slice(0, n || 24);
const num = v => (Number.isFinite(+v) ? +v : 0);
const str = (v, n) => String(v == null ? "" : v).slice(0, n || 200);
const isId = s => /^[\w\-]{4,80}$/.test(String(s || ""));

/* ── ids and paths ── */
/** The job's key (P2): the sheet, the revision of its layout and of its content, and what the nest is made of (inputKeyOf). */
const jobBase = (sheetId, layoutRev, contentRev, inputKey) => "nest-" + sha([sheetId, layoutRev, contentRev, inputKey].join("|"), 24);
/** The id of the a-th attempt at a key (m:P2): the first is the key itself. */
const attemptId = (base, a) => (a <= 1 ? base : base + "-a" + a);
/** The seed of a job's search: a hash of its id (never a random number), so a job run again searches the same way and a new attempt searches anew. */
const seedOf = jobId => (parseInt(sha("seed|" + jobId, 8), 16) & 0x7fffffff) || 1;
const inputPathOf = jobId => "charmnest/jobs/" + jobId + "/input.json.gz";
const jobRef = (db, jobId) => db.collection(JOBS).doc(jobId);
const slotRef = (db, jobId, i) => db.collection(JOBS).doc(jobId).collection("slots").doc(String(i));

/* ── the shared Settings (Charm_Nest_Shared/sorter-settings and sorter-stock, charm-nest-cloud-share.js) over the page's defaults (charm-nest-1.html DEFAULTS,
   STOCK_PRESETS, stockFor, cornerPtSetting, angleSet, usableArea, inflatedArea, topupRoom, the NOSPREAD helpers): the values a nest reads, read the way the page
   reads them. The settings that stay on each computer (SETTINGS_HERE) are not shared: the cloud is a computer of its own, with the standard flow and the solver. ── */
const IN = 25.4;
const DEFAULTS = { stock: { gold: [100 / IN, 50 / IN], silver: [100 / IN, 50 / IN], rose: [100 / IN, 50 / IN], gold10k: [100 / IN, 50 / IN], gold14k: [100 / IN, 50 / IN] },
  clearancePt: -0.5, insetPt: 1.5, cornerPt: 1.5 * 72 / 25.4, angleStep: 10, budgetS: 180, seed: 1, maxFill: 0.80, silhouetteRes: 6, minPt: 6, verifyRes: 6,
  engine: "solver", nestFlow: "standard", skuPattern: "^[A-Z0-9][A-Z0-9 _.,'&()+\\-]{1,60}$", labelGapMm: 6.4 };
const STOCK_PRESETS = [{ id: "A", w: 100 / IN, h: 50 / IN }, { id: "B", w: 100 / IN, h: 100 / IN }, { id: "custom", w: 0, h: 0 }];
const SETTINGS_HERE = new Set(["v", "sandbox", "sandboxSeed", "sandboxStream", "sandboxSpeed", "computePipeline", "parallel", "serverAbove", "masterServerAbove", "rail", "orderView", "notify", "sound", "dsOrigin",
  "heartbeatS", "heartbeatMiss", "runMode", "pollOrders", "pollMinutes", "autoEvery", "etsyHourlyCap", "nestFlow", "learnedBudgetS", "learnedStallS"]);
const SOLID = ["gold10k", "gold14k", "rose"], NO_CORNER = ["gold10k", "gold14k"];
const TOPUP = { orders: 35, target: .75 }, GAP_PACK = .5;
/** The Settings as every computer shares them, over the page's defaults. A read that fails throws (a nest is never made with settings it did not read). → S { settings, stockPreset, sig } */
async function readSettings(db) {
  const [s, k] = await db.getAll(db.collection(SHARE).doc("sorter-settings"), db.collection(SHARE).doc("sorter-stock"));
  const f = s.exists ? (s.data() || {}).f || {} : {}, settings = Object.assign({}, DEFAULTS, { stock: Object.assign({}, DEFAULTS.stock) });
  for (const [key, v] of Object.entries(f)) { if (!v || v.x || SETTINGS_HERE.has(key)) continue; try { settings[key] = JSON.parse(v.j); } catch (_) { /* a value that is not JSON is left at its default */ } }
  settings.stock = Object.assign({}, DEFAULTS.stock, settings.stock && typeof settings.stock === "object" && !Array.isArray(settings.stock) ? settings.stock : {});
  settings.engine = "solver"; settings.nestFlow = "standard";   // (the learned flow needs a laptop runner and the AI engine a person's page: the cloud nests with the solver, the standard way)
  let stockPreset = "A"; const kp = k.exists ? ((k.data() || {}).f || {}).preset : null;
  if (kp && !kp.x) { try { const v = JSON.parse(kp.j); if (typeof v === "string" && v) stockPreset = v; } catch (_) { /* default */ } }
  return { settings, stockPreset };
}
/** The Partial Sheet policy per cut-line metal (config/charmNestPartials, _charmNestRemnants.js): { rose|gold10k|gold14k: { mode: auto|new, wMm, hMm } }. */
async function readPolicy(db) {
  const s = await db.collection("config").doc("charmNestPartials").get(), d = s.exists ? s.data() || {} : {}, out = {};
  for (const m of ["rose", "gold10k", "gold14k"]) { const p = (d.policies && d.policies[m]) || {}, ok = v => Number.isFinite(+v) && +v >= 5 && +v <= 500; out[m] = { mode: p.mode === "new" ? "new" : "auto", wMm: ok(p.wMm) ? +p.wMm : 100, hMm: ok(p.hMm) ? +p.hMm : 50 }; }
  return out;
}
/** The plate of a metal for a sheet (the page's stockFor): the physical sheet it holds, the size it was cut at or the size its policy gave it, else the metal's. */
function stockFor(S, metal, sh) {
  const saved = sh && (sh.roseStock || sh.keptStock || sh.newStock);
  if (saved && +saved.wPt > 0 && +saved.hPt > 0) return { wPt: +saved.wPt, hPt: +saved.hPt, wIn: saved.wPt / 72, hIn: saved.hPt / 72 };
  const p = STOCK_PRESETS.find(x => x.id === S.stockPreset), inches = p && p.id !== "custom" && !SOLID.includes(metal) ? [p.w, p.h] : (S.settings.stock[metal] || DEFAULTS.stock[metal] || DEFAULTS.stock.gold);
  return { wIn: +inches[0], hIn: +inches[1], wPt: inches[0] * 72, hPt: inches[1] * 72 };
}
function cornerPt(S, sh) { const metal = typeof sh === "string" ? sh : sh && sh.metal; if (metal && NO_CORNER.includes(metal)) return 0; const v = S.settings.cornerPt; return v == null || v === "" || !Number.isFinite(+v) ? DEFAULTS.cornerPt : Math.max(0, +v); }
function angleSet(S) { const st = [2, 5, 10].includes(+S.settings.angleStep) ? +S.settings.angleStep : 10, a = []; for (let d = 0; d < 360; d += st) a.push(d); return a; }
function usableArea(S, sh) {
  const st = stockFor(S, sh.metal, sh), inset = +S.settings.insetPt || 0, clearance = +S.settings.clearancePt || 0, ins = inset + Math.max(0, clearance) / 2;
  if (sh.roseStock && sh.roseStock.profileJson) return Solver.makeSheetGrid({ ...st, insetPt: inset, cornerPt: cornerPt(S, sh), remnant: JSON.parse(sh.roseStock.profileJson) }, clearance, 2).usableCells / 4;
  return Math.max(0, st.wPt - 2 * ins) * Math.max(0, st.hPt - 2 * ins);
}
function inflatedArea(S, c) { const g = (+S.settings.clearancePt || 0) / 2; return (+c.areaPt2 || 0) + g * 2 * ((+c.widthPt || 0) + (+c.heightPt || 0)) + Math.PI * g * g; }
const activeCharms = sh => (sh.charms || []).filter(c => c && !c.excluded);
/** The tries a sheet filling its gaps has left (the page's topupRoom). */
function topupRoom(sh, waiting = true) {
  const t = sh.topup; if (!t || t.closedAt || !["gold", "silver"].includes(sh.metal)) return Infinity;
  const tried = new Set((t.tried || []).map(String)); let room = TOPUP.orders - tried.size;
  if (waiting) { const placed = new Set((sh.placements || []).map(p => p.id)); room -= new Set(activeCharms(sh).filter(c => !placed.has(c.id)).map(NestPlan.orderKey).filter(o => !tried.has(o))).size; }
  return room;
}
const nospreadOf = S => (S.settings.nospread !== "off" ? NoSpread : null);
const nospreadCfg = S => ({ target: TOPUP.target, fitAtTarget: GAP_PACK, ...(S.settings.nospreadMargin != null && S.settings.nospreadMargin !== "" && Number.isFinite(+S.settings.nospreadMargin) ? { nearMargin: +S.settings.nospreadMargin } : {}) });
function nospreadSheet(S, sh, skip, o = {}) {
  const placed = new Set((sh.placements || []).map(p => p.id)); let placedPt2 = 0, pendingPt2 = 0;
  for (const c of activeCharms(sh)) { if (skip && skip.has(c.id)) continue; const a = inflatedArea(S, c); if (placed.has(c.id)) placedPt2 += a; else if (!o.nestedOnly) pendingPt2 += a; }
  return { usablePt2: usableArea(S, sh), placedPt2, pendingPt2, maxFill: +S.settings.maxFill || .8, gapFilling: NestPlan.gapFilling(sh) };
}
/** The page's nospreadAdmitted: the orders a sheet filling its gaps may still try (a multi-piece order that does not fit whole goes on, whole, to the next sheet). */
function nospreadAdmitted(S, sh, byOrder) {
  const NS = nospreadOf(S), keys = [...byOrder.keys()]; if (!NS || !["gold", "silver"].includes(sh.metal)) return new Set(keys);
  const all = new Set(); for (const ps of byOrder.values()) for (const c of ps) all.add(c.id);
  const base = nospreadSheet(S, sh, all), cfg = nospreadCfg(S), out = new Set();
  for (const k of keys) { const o = NS.orderOf({ pieces: byOrder.get(k), placed: 0, more: 0 }, c => inflatedArea(S, c)); if (!o.multi || NS.admits(base, o, cfg).take) { out.add(k); base.pendingPt2 += o.footprint; } }
  return out;
}
/** The line a piece belongs to when it is in a group (an earring pair, a necklace of counted discs: the page's groupOf / lineKeyOf); null for a plain piece. */
function groupOf(c) {
  if (!c || !Pair.inGroup(c)) return null;
  let k = Pair.groupKey ? Pair.groupKey(c) : "";
  if (!k || /^:/.test(k)) { const oi = c.orderInfo, m = /^(\d{4,20})_([^_]*)_\d{1,3}$/.exec(String(c.poolId || "")); k = oi && oi.receiptId != null && oi.transactionId != null ? `${oi.receiptId}:${oi.transactionId}` : m ? `${m[1]}:${m[2]}` : ""; }
  return k && k.length > 1 && !/^:/.test(k) ? k : null;
}
/** What charm-nest-nest-plan.js reads of its host, for the cloud. */
function planEnv(S, o = {}) {
  return { settings: S.settings, stockFor: (m, sh) => stockFor(S, m, sh), cornerPt: sh => cornerPt(S, sh), angleSet: () => angleSet(S), cores: CLOUD_CORES,
    Solver, Rose: CutLine, Orders: O, groupOf, nospread: () => nospreadOf(S), nospreadAdmitted: (sh, by) => nospreadAdmitted(S, sh, by), topupRoom: (sh, w) => topupRoom(sh, w),
    usableArea: sh => usableArea(S, sh), inflatedArea: c => inflatedArea(S, c), agent: o.agent || (() => null) };
}
/** The sheet's own plate, as the page reads it after a reload (restoreRunSheets, keptStock), with its physical sheet (Rose Gold, 10K, 14K) and its Partial Sheet policy. */
function plateOf(rec, S, roseStock, policy) {
  const v = { metal: rec.metal };
  if (roseStock && +roseStock.wPt > 0 && +roseStock.hPt > 0) v.roseStock = { id: roseStock.id, revision: num(roseStock.revision), wPt: +roseStock.wPt, hPt: +roseStock.hPt, profileJson: roseStock.profileJson || null };
  if (["gold10k", "gold14k"].includes(rec.metal)) {
    const was = rec.stock || {}, now = stockFor(S, rec.metal, null), wPt = +was.wPt || +was.wIn * 72, hPt = +was.hPt || +was.hIn * 72;
    if (wPt > 0 && hPt > 0 && (Math.abs(wPt - now.wPt) > 0.01 || Math.abs(hPt - now.hPt) > 0.01)) v.keptStock = { wPt, hPt };
  }
  // (a cut-line sheet never nested, under its metal's Partial Sheet policy 'new': the size the owner set: charm-nest-partial-nest.js newSheet)
  const p = policy && policy[rec.metal];
  if (p && p.mode === "new" && CutLine.cuts(rec.metal) && !v.roseStock && !v.keptStock && !(rec.placements || []).length && !rec.roseStockId) v.newStock = { wPt: p.wMm * 72 / 25.4, hPt: p.hMm * 72 / 25.4 };
  return v;
}

/* ── reads ── */
async function getMany(db, refs, mask) { const out = []; for (let i = 0; i < refs.length; i += 100) out.push(...await db.getAll(...refs.slice(i, i + 100), ...(mask ? [{ fieldMask: mask }] : []))); return out; }
/** The pool rows of a sheet's pieces: Map poolId → row. */
async function poolRowsOf(db, rec, mask) {
  const ids = [...new Set([...(rec.poolIds || []), ...(rec.charms || []).map(c => c && c.poolId)].filter(Boolean).map(String))].slice(0, 600);
  const snaps = ids.length ? await getMany(db, ids.map(id => db.collection(POOL).doc(id)), mask) : [], out = new Map();
  snaps.forEach(s => { if (s.exists) out.set(s.id, s.data() || {}); });
  return out;
}
/** The physical sheet a sheet holds (Rose Gold, 10K, 14K), or null. */
async function roseStockOf(db, rec) {
  if (!rec || !CutLine.cuts(rec.metal) || !isId(rec.roseStockId)) return null;
  const s = await db.collection(STOCKS).doc(rec.roseStockId).get(); return s.exists ? Object.assign({ id: s.id }, s.data() || {}) : null;
}
async function sheetsOfRun(db, runId) { return (await require("./_charmNestRunSheets").recordsOfRun(db, runId)).filter(s => !s.archived); }   // (CHANGEDONLY)
/** The run's nest jobs, their bookkeeping only (a job's result is read by the writer, never by every pass of the driver). */
const JOB_FIELDS = ["kind", "status", "sheetId", "sheetName", "layoutBase", "contentBase", "lane", "createdMs", "stopRequested", "stopFor", "auto", "slots", "attempt", "inputPath", "error", "preparedMs", "endedBy", "roseStockId"];   // (LEFTOVERNOROOM: how a nest ended and on which plate)
/* READCUT (Paul, 25 Nov 2026: "this is costing me about $60 per day … cut down the usage several fold without affecting usability or real time"; Query Insights: this run's
   `jobs where runId` read ~9,900 documents at every call, 1,758 calls a day, 17.5M of the day's 23M reads). A run keeps every nest it ever asked (each attempt, each revision);
   a pass needs only the jobs still queued or running, and each sheet's latest job (its record's nestJob: the one nestStart writes in the same transaction that makes the job).
   So: those, by id, and the live ones by two equality queries (runId + status: single-field indexes, no composite index); about a hundred reads where there were ten thousand.
   Any failure of the narrow read falls back to the whole list, as before (never a wrong answer, only a dearer one). */
async function allJobsOfRun(db, runId) {
  const q = db.collection(JOBS).where("runId", "==", runId), s = await (typeof q.select === "function" ? q.select(...JOB_FIELDS) : q).get();
  return s.docs.map(d => Object.assign({ id: d.id }, d.data() || {})).filter(j => j.kind === "nest");
}
const LIVE_STATUS = ["queued", "running"];
/** The run's nest jobs that are queued or running. */
async function liveJobsOfRun(db, runId) {
  try {
    const one = st => { const q = db.collection(JOBS).where("runId", "==", runId).where("status", "==", st); return (typeof q.select === "function" ? q.select(...JOB_FIELDS) : q).get(); };
    const snaps = await Promise.all(LIVE_STATUS.map(one)), out = new Map();
    for (const s of snaps) for (const d of s.docs) out.set(d.id, Object.assign({ id: d.id }, d.data() || {}));
    return [...out.values()].filter(j => j.kind === "nest");
  } catch (e) {
    console.warn("[nest] READCUT: the live jobs could not be read narrowly, the whole list is read:", (e && e.message) || e);
    return (await allJobsOfRun(db, runId)).filter(j => LIVE_STATUS.includes(j.status));
  }
}
/** The run's nest jobs a pass decides from: every live one, and each sheet's latest (sheets: the run's sheet records, read already, or read here). */
async function jobsOfRun(db, runId, sheets, o) {
  try {
    const recs = Array.isArray(sheets) ? sheets : await sheetsOfRun(db, runId);
    const ids = [...new Set(recs.map(r => r && r.nestJob && r.nestJob.id).filter(isId).map(String))];
    // (o.sheetIds: sheets whose every job is wanted: an old hold, made before holds kept their revisions, is lifted by ANY person's nest of the sheet that ended done)
    const whole = [...new Set(((o && o.sheetIds) || []).filter(isId).map(String))].slice(0, 30);
    const bySheet = id => { const q = db.collection(JOBS).where("sheetId", "==", id); return (typeof q.select === "function" ? q.select(...JOB_FIELDS, "runId") : q).get(); };
    const [snaps, live, ...each] = await Promise.all([ids.length ? getMany(db, ids.map(id => jobRef(db, id)), JOB_FIELDS) : [], liveJobsOfRun(db, runId), ...whole.map(bySheet)]);
    const out = new Map();
    for (const d of snaps) if (d.exists) out.set(d.id, Object.assign({ id: d.id }, d.data() || {}));
    for (const s of each) for (const d of s.docs) { const j = d.data() || {}; if (j.runId === runId) out.set(d.id, Object.assign({ id: d.id }, j)); }
    for (const j of live) out.set(j.id, j);
    return [...out.values()].filter(j => j.kind === "nest");
  } catch (e) {
    console.warn("[nest] READCUT: the jobs could not be read narrowly, the whole list is read:", (e && e.message) || e);
    return allJobsOfRun(db, runId);
  }
}

/** What the nest of a sheet is made of, beyond its two revisions (P2): the plate, the physical sheet, the Settings it reads, the protected green-line layout, the gap fill,
    and each piece's rank and artwork (a pool row's release from hold moves its rank, an artwork edit its outline, and neither moves the sheet's revisions). */
function inputKeyOf(rec, rows, S, plate, mode) {
  const st = stockFor(S, rec.metal, plate), set = S.settings;
  const charms = (rec.charms || []).filter(c => c && !c.excluded).map(c => [String(c.id), String(c.hash || ""), String(c.poolId || ""), num(c.areaPt2), c.side || "", !!c.mirror, c.bodyIndex == null ? null : num(c.bodyIndex), c.manual ? [num(c.manual.size), c.manual.fit || ""] : null, !!c.frozen, c.chunk || null]).sort((a, b) => a[0].localeCompare(b[0]));
  const pieces = charms.map(c => { const r = rows.get(c[2]); return r ? [c[2], num(r.frontAt), num(r.orderDate), r.artEdit ? [num(r.artEdit.front), num(r.artEdit.back)] : null, String(r.charmHash || ""), String(r.sku || ""), String(r.size || "")] : [c[2]]; });
  return sha(JSON.stringify([1, mode || "auto", rec.metal, [+st.wPt.toFixed(3), +st.hPt.toFixed(3)], plate.roseStock ? [plate.roseStock.id, plate.roseStock.revision, sha(plate.roseStock.profileJson || "", 12)] : null,
    [set.clearancePt, set.insetPt, set.maxFill, cornerPt(S, rec), set.angleStep, set.budgetS, set.silhouetteRes, set.minPt, set.nospread || "on", set.nospreadMargin == null ? null : set.nospreadMargin],
    sha(String(rec.roseProtectedJson || "") + "|" + String(rec.rosePlanJson || ""), 12), rec.topup || null, charms, pieces].concat(Array.isArray(rec.feedLast) && rec.feedLast.length ? [["last", rec.feedLast.map(String).sort()]] : [])), 32);   // (NOBLOCK: the orders put last in line; a sheet with none has the key it had)
}

/** Why a sheet cannot be nested at all, in words, or "". */
function refusal(rec) {
  if (!rec) return "That sheet is not in the cloud";
  const name = rec.fileBase || rec.metalLabel || "This sheet";
  if (rec.archived) return `${name} is archived: it is not nested`;
  if (rec.roseCutAt) return `${name} has been cut: it is not nested again (start a new sheet to use its remainder)`;
  if (num(rec.laserDoneAt) > 0) return `${name} is laser cut: it is not nested again`;
  if (!activeCharms(rec).length) return `${name} has nothing to nest`;
  return "";
}
/** Whether the run's nest step owes a sheet a nest, from its record (the page's nestAll and onSheetDone: a sheet with pieces still to place, one placeOnSheet marked
    (nestOwed), or one that changed since it was nested and owes no files written as it stands). → { owed, why } | { owed: false, wait?, why? } */
function owedNest(rec, run, now) {
  if (refusal(rec)) return { owed: false };
  /* OWNNEST (Paul, 21 Nov 2026: "implement all of the updates including … those two small earrings"): a sheet released full takes no NEW order, but a piece of its own order the
     placement sent home to it (R16) is nested on it: its waiting pieces that its own piece list names, together, the placed ones held where they lie (_charmNestNestSlot.js
     OWNTOGETHER). A piece turned away, or an entry its piece list does not name, never asks a nest. Nothing else of a full sheet is nested again. */
  const released = !!rec.releaseFull, listed = new Set((Array.isArray(rec.poolIds) ? rec.poolIds : []).map(String));
  const holds = (run && run.sheetHolds) || {}; if (holds[rec.id]) return { owed: false, held: String(holds[rec.id]) };
  // (Gate.nestable: a 10K or 14K sheet in a set nests only when that solid metal is picked for the run, or the sheet's own Include tick; a draft of the run always nests)
  if (["gold10k", "gold14k"].includes(rec.metal) && rec.setId && !rec.draft && rec.solidIncluded !== true && !(run && run.solidIncluded && run.solidIncluded[rec.metal] === true)) return { owed: false };
  const name = rec.fileBase || rec.metalLabel || rec.id;
  if (rec.manualEdit && now - num(rec.manualEdit.at) < MANUAL_STALE_MS) return { owed: false, wait: true, why: `${name}: a person is moving its pieces by hand` };
  const placed = new Set((rec.placements || []).map(p => p && String(p.id))), rejected = new Set((rec.rejects || []).map(r => String(r && typeof r === "object" ? r.id : r)));
  const fresh = activeCharms(rec).filter(c => !placed.has(String(c.id)) && !rejected.has(String(c.id)) && (!released || (c.poolId && listed.has(String(c.poolId)))));
  if (released) return fresh.length && (rec.placements || []).length ? { owed: true, why: `${name}: ${fresh.length} piece(s) of its own orders wait to be nested` } : { owed: false };
  // (placeOnSheet's nestOwed mark is read as the reason only: what owes the nest is a piece not placed and not turned away, which no write of a layout leaves behind,
  //  and a change since the last nest (dirty), which nestStart clears as the page's startNestReady does: a mark nobody clears never nests a sheet over and over)
  if (fresh.length) return { owed: true, why: rec.nestOwed ? `${name}: pieces were placed on it` : `${name}: ${fresh.length} piece(s) wait to be nested` };
  if (rec.dirty === true && !rec.filesOwed) return { owed: true, why: `${name}: it changed since it was nested` };
  return { owed: false };
}

/* ── nestStart (an op of charmNestLibrary: OPS.nestStart; class PRESS, and one of the cloud's own writes). L: { db, FV, PREFIX, MARKED, fenceTx, driveMode, revTouch } ── */
async function start(L, b) {
  const db = L.db, FV = L.FV;
  if (L.PREFIX) return { error: "The cloud nests production runs only: a sandbox sheet nests on its page", status: 400, sandbox: true };
  const sheetId = str(b.sheetId, 80); if (!isId(sheetId)) return { error: "bad sheet id", status: 400 };
  // (DORMANT: a page's press is taken only while the drive is standby or on, and only for a run the cloud carries; the cloud's own call is fenced on both already)
  if (!L.MARKED && (await L.driveMode()) === "off") return { error: "The cloud does not nest sheets yet (the drive is off): this computer nests it. Nothing was changed", status: 409, driveOff: true };
  const fresh = b.fresh === true, auto = !!L.MARKED && b.auto === true, mode = fresh ? "fresh" : "auto";
  const sref = db.collection(SHEETS).doc(sheetId), snap = await sref.get();
  if (!snap.exists) return { error: "That sheet is not in the cloud", status: 404 };
  const rec = Object.assign({}, snap.data() || {}, { id: sheetId }), no = refusal(rec);
  if (no) return { error: no, status: 409, refused: true };
  if (!L.MARKED) {
    if (!isId(rec.runId)) return { error: `${rec.fileBase || "This sheet"} belongs to no run: it nests on a computer`, status: 409, notCarrier: true };
    const cs = await db.collection(CARRIER).doc(rec.runId).get(), c = cs.exists ? (cs.data() || {}).carrier : null;
    if (!c || c.dev !== CLOUD_DEV) return { error: `${(c && c.by) || "A computer"} carries this sheet's run: it nests there. Nothing was changed`, status: 409, notCarrier: true };
  }
  const [S, policy, rows, roseStock] = await Promise.all([readSettings(db), readPolicy(db), poolRowsOf(db, rec, ["frontAt", "orderDate", "artEdit", "charmHash", "sku", "size"]), roseStockOf(db, rec)]);
  const plate = plateOf(rec, S, roseStock, policy), layoutRev = num(rec.layoutRev), contentRev = num(rec.contentRev), inputKey = inputKeyOf(rec, rows, S, plate, mode);
  const base = jobBase(sheetId, layoutRev, contentRev, inputKey), now = Date.now();
  const out = await db.runTransaction(async tx => {
    if (L.fenceTx) await L.fenceTx(tx);
    const cur = await tx.get(sref), d = cur.exists ? cur.data() || {} : null;
    if (!d || num(d.layoutRev) !== layoutRev || num(d.contentRev) !== contentRev || String(d.roseStockId || "") !== String(rec.roseStockId || "")) return { error: "The sheet changed while its nest was asked: it is asked again", status: 409, conflict: true, retry: true };
    let pick = null, last = null, errors = 0;
    for (let a = 1; a <= MAX_ATTEMPTS && !pick; a++) {
      const id = attemptId(base, a), s = await tx.get(jobRef(db, id));
      if (!s.exists) { pick = { id, attempt: a }; break; }
      const j = s.data() || {}; last = { id, j, a };
      if (j.status === "error") errors++;
      if (!["error", "stopped", "stale"].includes(j.status)) return { ok: true, jobId: id, created: false, status: j.status || "queued", attempt: a };
      if (auto && j.status === "stopped" && j.stopFor !== "run") return { ok: true, jobId: id, created: false, status: "stopped", attempt: a, held: true, why: `${rec.fileBase || "This sheet"}: its nest was stopped by ${j.stopBy || "a person"}; it waits for its Nest press` };
      if (auto && j.status === "error" && errors >= AUTO_ERROR_ATTEMPTS) return { ok: true, jobId: id, created: false, status: "error", attempt: a, held: true, why: `${rec.fileBase || "This sheet"}: its nest failed ${errors} times (${str(j.error, 160) || "no reason given"}); press Nest when the cause is fixed` };
    }
    if (!pick) return { error: `${rec.fileBase || "This sheet"} was nested ${MAX_ATTEMPTS} times at this layout without a layout to keep (${str(last && last.j && last.j.error, 160) || "stopped"}): change the sheet, or ask for help`, status: 409, gaveUp: true, jobId: last && last.id };
    const metal = d.metal || rec.metal, runId = d.runId || null;
    const job = { id: pick.id, kind: "nest", cloud: true, status: "queued", state: "queued", sheetId, runId, metal, lane: (runId || "none") + "~" + metal, baseId: base, attempt: pick.attempt,
      layoutBase: layoutRev, contentBase: contentRev, roseStockId: d.roseStockId || null, inputKey, mode, why: str(b.why, 160), by: str(b.by, 80) || null, auto, seed: seedOf(pick.id),
      sheetName: d.fileBase || d.metalLabel || null, pieceCount: activeCharms(d).length, createdMs: now, createdAt: FV.serverTimestamp(), updatedAt: FV.serverTimestamp() };
    tx.create(jobRef(db, pick.id), job);
    // (the nest takes up whatever changed the sheet: its dirty mark is cleared here, as the page's startNestReady clears it; a change made during the nest marks it again)
    /* REFIT (Paul, 25 Nov 2026: "the user should be informed that the sheet is nesting again to fit the cheetah charm … anywhere they click onto this sheet"): a sheet already laid out and
       released, in a set or approved that is nested to fit a piece coming back to it (a corrected charm, its own order's piece) says so on its record: which pieces, of which orders, and
       when; every view of the sheet shows it (charm-nest-refit.js) until its new files are written (previewAt past refit.at) or the nest ends without a layout. */
    const keepsLayout = !!d.releaseFull || !!(d.setId && !d.draft) || num(d.committedAt) > 0 || !!d.approvedAt;
    const placedNow = new Set((d.placements || []).map(p => p && String(p.id))), waitingNow = keepsLayout && placedNow.size ? activeCharms(d).filter(c => !placedNow.has(String(c.id))) : [];
    const refit = waitingNow.length ? { at: now, jobId: pick.id, pieces: waitingNow.slice(0, 12).map(c => ({ poolId: String(c.poolId || ""), sku: str(c.sku || c.name, 60), order: String(c.order || c.poolId || "").split(/[\/_]/)[0] })) } : null;
    tx.set(sref, Object.assign({ nestJob: { id: pick.id, status: "queued", at: now, attempt: pick.attempt }, dirty: false }, refit ? { refit } : {}), { merge: true });
    return { ok: true, jobId: pick.id, created: true, status: "queued", attempt: pick.attempt };
  });
  if (out && out.ok && L.revTouch) L.revTouch(["s:" + sheetId]);
  // (a nest a person asked for, or their change left owing, starts here, beside an automatic one of its metal: it stood queued 2.5 minutes for 27 s of work, order 4245537582)
  // (OLDROUND, 11 Dec 2026: a press never starts a second nest of a sheet beside the one running: each would be written over the other. It stands queued, and starts when that one ends)
  const nesting = out && out.ok && !auto && !out.held && out.status === "queued" && rec.runId ? (await liveJobsOfRun(db, rec.runId).catch(() => [])).some(j => String(j.sheetId) === String(sheetId) && j.status === "running" && j.id !== out.jobId) : false;
  if (out && out.ok && !auto && !out.held && !nesting && out.status === "queued") await ensureSlot(db, { id: out.jobId }, 0, { by: "person", kick: L.kickSlot }, { dispatched: [] }).catch(e => console.warn("[nest] not started at once:", out.jobId, e && e.message));
  /* NEXTATONCE (11 Dec 2026: a long Gold Filled line; each nest's writer asked the next one within a second, and it stood queued until the driver's pass came round to the lanes, five to fifteen minutes):
     a nest the cloud asks for starts at once where its lane is free, by the lanes' own rule (pumpLanes: one nest at a time of a run and metal, the oldest queued first, each slot through its own lease, so
     the driver can never start it twice). Not at night while the driver sleeps (NIGHTSLEEP), as every other routine start. */
  if (out && out.ok && auto && out.created && rec.runId && L.atOnce) await startLane(db, rec.runId, (rec.runId || "none") + "~" + rec.metal, { kick: L.kickSlot }).catch(e => console.warn("[nest] its lane was not started:", out.jobId, e && e.message));
  return out;
}

/* ── the lanes and the slots: started by the driver (its nest step) and by a slot that fans the search out; each slot through its own lease ── */
/** POST charmNestSolve-background { nonce, jobId, slot } (best-effort: a slot not started is dispatched again by the driver once its lease goes stale). */
async function kickSlot(nonce, jobId, slot, o = {}) {
  if (typeof o.kick === "function") return o.kick({ nonce, jobId, slot, pick: !!o.pick });
  try { await Promise.race([require("./_charmNestCloudRoute").post("charmNestSolve-background", { nonce, jobId, slot, ...(o.pick ? { pick: true } : {}) }),   // (CLOUDRUN)
     new Promise(r => setTimeout(r, 4000))]); }
  catch (e) { console.warn("[nest] slot not started:", jobId, slot, e && e.message); }
}
/** Slot i of a job gets a holder unless it has a live one: a single-use nonce (_charmNestLease dispatch), then the kick. */
const SLOT_LEASE_FIELDS = ["nonce", "state", "at", "startedAt", "beatAt", "heartbeat", "final", "tries"];   // (what a slot's holder is judged by: never its checkpoint, which can be large)
async function ensureSlot(db, job, i, o, out, snap) {
  const s = snap || (await db.getAll(slotRef(db, job.id, i), { fieldMask: SLOT_LEASE_FIELDS }))[0], d = s.exists ? s.data() || {} : null;
  if (d && Lease.held(d, Date.now())) return false;
  const got = await Lease.dispatch(db, slotRef(db, job.id, i), (o.by || "drive") + (o.pick ? ":pick" : ""), { heartbeat: true });
  if (!got || !got.nonce) return false;
  out.dispatched.push(job.id + "/" + i);
  await kickSlot(got.nonce, job.id, i, o);
  return true;
}
/** A slot with no holder, of a job prepared longer ago than this, is taken as finished with its checkpoint (a slot whose invocation never started again): the pick goes on. */
const DEAD_MS = 20 * 60000;
/** Whether every slot of a job has finished (`final`), or, the job prepared more than DEAD_MS ago, has no live holder (`self`: the slot that asks, which holds its own lease). */
function slotsEnded(job, snaps, now, self) {
  const old = num(job.preparedMs) > 0 && now - num(job.preparedMs) > DEAD_MS;
  return snaps.every((s, k) => { const d = s.exists ? s.data() || {} : null; return !!(d && d.final) || (old && (k === self || !(d && Lease.held(d, now)))); });
}
/** A running job: each slot that has not finished keeps a live holder; once every slot has finished, slot 0 is asked to pick the layout. */
async function keepSlots(db, job, o, out) {
  const n = Math.max(1, Math.min(MAX_SLOTS, num(job.slots) || 1)), snaps = await db.getAll(...Array.from({ length: n }, (_, i) => slotRef(db, job.id, i)), { fieldMask: SLOT_LEASE_FIELDS });
  if (slotsEnded(job, snaps, Date.now(), -1)) return ensureSlot(db, job, 0, Object.assign({}, o, { pick: true }), out, snaps[0]);
  for (let i = 0; i < n; i++) { const d = snaps[i].exists ? snaps[i].data() || {} : null; if (!(d && d.final)) await ensureSlot(db, job, i, o, out, snaps[i]); }
  return true;
}
/* THREEATONCE (11 Dec 2026, Paul: "start nesting all the backlog immediately and quickly"): up to LANE_WIDTH Gold Filled (or Sterling Silver) sheets of a run nest side by side, each sheet one nest at a
   time, the oldest queued first; every other metal's sheets nest one after another, as before. A sheet that is nesting takes pieces all the same (NOBUSY): they go on with its next nest. */
const LANE_WIDTH = 3, widthOf = lane => (/~(gold|silver)$/.test(String(lane)) ? LANE_WIDTH : 1);
/* SAVEFIRST (11 Dec 2026: a Gold Filled nest seated 18 pieces; a piece that joined the sheet meanwhile had queued the next nest, which started the moment the first ended, before its writer saved it: the 18 were
   nested again): a queued nest of a sheet waits while the sheet's last nest is being written (five minutes at most, so nothing is ever held for good); what the writer saves, the next nest keeps. */
const SAVE_WAIT_MS = 5 * 60000;
async function unsaved(db, jobs, now) {
  const ids = [...new Set((jobs || []).filter(j => j && j.status === "queued" && j.sheetId).map(j => String(j.sheetId)))], out = new Map(); if (!ids.length) return out;
  try {
    const snaps = await db.getAll(...ids.map(id => db.collection("Charm_Nest_Finish").doc(id)), { fieldMask: ["want", "lastDone"] });
    snaps.forEach((s, i) => {
      const t = s.exists ? s.data() || {} : {}, w = t.want || {}, ld = t.lastDone || {}; if (!w.nestJobId || !(now - num(w.at) < SAVE_WAIT_MS)) return;
      if (String(ld.nestJobId || "") === String(w.nestJobId) || (num(ld.wantAt) >= num(w.at) && ld.outcome !== "waiting")) return;   // (that nest was taken, or its ask was answered)
      out.set(ids[i], String(w.nestJobId));
    });
  } catch (_) { /* not read: the lanes go on as before */ }
  return out;
}
/** One lane per run and metal: the oldest queued job of a free lane starts; a running job's slots are kept alive. A queued job asked to stop is let start, so it closes itself. */
async function pumpLanes(db, jobs, o = {}) {
  const out = { dispatched: [] }, lanes = new Map();
  for (const j of jobs || []) if (j && (j.status === "queued" || j.status === "running")) { const k = j.lane || j.id; if (!lanes.has(k)) lanes.set(k, []); lanes.get(k).push(j); }
  const saving = await unsaved(db, jobs, Date.now());   // (SAVEFIRST)
  for (const [lane, list] of lanes) {
    list.sort((a, b) => num(a.createdMs) - num(b.createdMs) || String(a.id).localeCompare(String(b.id)));
    for (const j of list) if (j.status === "queued" && j.stopRequested) await ensureSlot(db, j, 0, o, out);
    const running = list.filter(j => j.status === "running");
    for (const j of running) await keepSlots(db, j, o, out);
    const busy = new Set(running.map(j => String(j.sheetId))); let room = widthOf(lane) - running.length;
    for (const j of list) if (room > 0 && j.status === "queued" && !j.stopRequested && !busy.has(String(j.sheetId)) && !(saving.has(String(j.sheetId)) && saving.get(String(j.sheetId)) !== String(j.id))) { busy.add(String(j.sheetId)); room--; await ensureSlot(db, j, 0, o, out); }
  }
  return out;
}
/** NEXTATONCE: the lane's next queued nest starts now when nothing of it runs (nestStart); left to the driver at night. */
async function startLane(db, runId, lane, o = {}) {
  const ls = await db.collection("Charm_Nest_Drive").doc("lease").get();
  if (require("./_charmNestDrive").sleeping(ls.exists ? ls.data() || {} : {}, Date.now())) return { night: true };
  const live = (await liveJobsOfRun(db, runId)).filter(j => j.lane === lane);
  if (live.filter(j => j.status === "running").length >= widthOf(lane)) return { busy: true };
  return pumpLanes(db, live, Object.assign({ by: "feed" }, o));
}
/** The driver is told a task ended (charmNestLibrary driveSoon, for a worker): never while the drive is off; best-effort. */
async function kickDriver(db, by, o = {}) {
  try {
    const dv = await db.collection(OPEN).doc("drive").get(), d = dv.exists ? dv.data() || {} : null;
    if (!d || (d.mode !== "standby" && d.mode !== "on")) return { off: true };
    const got = await Lease.dispatch(db, db.collection("Charm_Nest_Drive").doc("lease"), "task:" + str(by, 40), { heartbeat: true, skipIf: require("./_charmNestDrive").sleeping });   // (NIGHTSLEEP: not while the driver sleeps)
    if (got && got.skipped) return { night: true };
    if (!got || !got.nonce) return { queued: true };
    if (typeof o.kick === "function") await o.kick(got.nonce); else await require("./_charmNestDrive").kick(got.nonce);
    return { dispatched: true };
  } catch (e) { console.warn("[nest] the driver was not told:", e && e.message); return { error: true }; }
}

/* ── G8 (Paul 21 Nov 2026: "a pin pressed while a cloud nest of that sheet is already running may be lost when that nest's result is written") ──
   A person's pin (sheetPinPatch, item 12) marks the record's charm (manual { by, at }, pinned at the record's pose) and moves no revision, so a nest prepared before it never saw it
   and its layout may put the charm elsewhere. The sheet writer (_charmNestFinish.js layoutOf) merges the record's CURRENT pins into the nest's layout as it applies it: a pinned charm
   is put back exactly where it is pinned (out of the rejects too), and a piece the nest put where the pin stands makes room (it leaves the layout, not the sheet: the sheet's next
   nest places it around the pin). The record's write carries pinsBase (pinKeyOf of the marks the layout was made with): a pin or unpin landing between the layout and the write
   refuses that write (putSheet, pinMoved) and the writer makes the layout again from the record as it is then. A pin is never lost. */
/** A person's pins on a record (a manual mark, never the run's own arrival pin): id -> the place it is pinned at { cxPt, cyPt, angle, scale?, wPt, hPt }. */
function personPins(recCharms, recPlacements) {
  const at = new Map((Array.isArray(recPlacements) ? recPlacements : []).filter(p => p && p.id != null).map(p => [String(p.id), p])), out = new Map();
  for (const c of Array.isArray(recCharms) ? recCharms : []) {
    if (!c || c.excluded || !c.manual || typeof c.manual !== "object" || c.arrivalPin) continue;
    const id = String(c.id), p0 = at.get(id) || null, pin = c.pinned && Number.isFinite(+c.pinned.cxPt) && Number.isFinite(+c.pinned.cyPt) ? c.pinned : p0;
    if (!pin || !Number.isFinite(+pin.cxPt) || !Number.isFinite(+pin.cyPt)) continue;
    out.set(id, { cxPt: +pin.cxPt, cyPt: +pin.cyPt, angle: +pin.angle || 0, scale: p0 && +p0.scale > 0 ? +p0.scale : null, wPt: num(p0 && p0.wPt), hPt: num(p0 && p0.hPt) });
  }
  return out;
}
/** The key of a record's person marks (who, when, size, where pinned): it changes with every Pin and Unpin, and with nothing else. */
function pinKeyOf(charms) {
  const list = (Array.isArray(charms) ? charms : []).filter(c => c && c.manual && typeof c.manual === "object")
    .map(c => [String(c.id), str(c.manual.by, 80), num(c.manual.at), num(c.manual.size), String(c.manual.fit || ""), c.pinned ? [num(c.pinned.cxPt), num(c.pinned.cyPt), num(c.pinned.angle), num(c.pinned.size)] : null, !!c.arrivalPin])
    .sort((a, b) => a[0].localeCompare(b[0]));
  return "pk" + sha(JSON.stringify(list), 16);
}
/** A layout made by a nest, with the record's person pins kept: o = { placements, rejects, recCharms, recPlacements, has(id), sizeOf(id) -> { w, h }, clearancePt }.
    -> { placements, rejects, held: [ids put back where they are pinned], lifted: [ids that made room] } (new arrays; nothing given is changed). */
function pinMerge(o) {
  const pins = personPins(o.recCharms, o.recPlacements), held = [], lifted = [];
  let placements = (o.placements || []).map(p => Object.assign({}, p)), rejects = (o.rejects || []).map(String);
  const near = (a, b) => Math.abs(+a.cxPt - b.cxPt) < 1e-3 && Math.abs(+a.cyPt - b.cyPt) < 1e-3 && Math.abs((+a.angle || 0) - b.angle) < 1e-6;
  for (const [id, pin] of pins) {
    if (typeof o.has === "function" && !o.has(id)) continue;
    const i = placements.findIndex(p => p && String(p.id) === id);
    if (i >= 0 && near(placements[i], pin)) continue;
    const p = Object.assign({}, i >= 0 ? placements[i] : { id }, { id, cxPt: pin.cxPt, cyPt: pin.cyPt, angle: pin.angle }, pin.scale ? { scale: pin.scale } : {}, pin.wPt > 0 ? { wPt: pin.wPt } : {}, pin.hPt > 0 ? { hPt: pin.hPt } : {});
    if (i >= 0) placements[i] = p; else placements.push(p);
    rejects = rejects.filter(x => x !== id); held.push(id);
  }
  if (!held.length) return { placements, rejects, held, lifted };
  // (the room a held pin needs: each piece's box, turned, with the clearance; a piece the nest put there makes room; a pinned piece never moves)
  const clr = Math.max(0, num(o.clearancePt)), box = p => {
    const z = typeof o.sizeOf === "function" ? o.sizeOf(String(p.id)) || {} : {}, w = num(p.wPt) > 0 ? num(p.wPt) : num(z.w), h = num(p.hPt) > 0 ? num(p.hPt) : num(z.h), a = (+p.angle || 0) * Math.PI / 180;
    return { x: +p.cxPt, y: +p.cyPt, w: Math.abs(w * Math.cos(a)) + Math.abs(h * Math.sin(a)), h: Math.abs(w * Math.sin(a)) + Math.abs(h * Math.cos(a)) };
  };
  const hit = (a, b) => Math.abs(a.x - b.x) < (a.w + b.w) / 2 + clr && Math.abs(a.y - b.y) < (a.h + b.h) / 2 + clr;
  const gone = new Set();
  for (const id of held) { const a = box(placements.find(p => String(p.id) === id)); for (const q of placements) { const qid = String(q.id); if (!pins.has(qid) && !gone.has(qid) && hit(a, box(q))) gone.add(qid); } }
  placements = placements.filter(p => !gone.has(String(p.id))); lifted.push(...gone);
  return { placements, rejects, held, lifted };
}

module.exports = { start, pumpLanes, startLane, keepSlots, ensureSlot, kickSlot, kickDriver, slotsEnded, DEAD_MS, readSettings, readPolicy, stockFor, cornerPt, angleSet, usableArea, inflatedArea, topupRoom, groupOf, planEnv, plateOf,
  poolRowsOf, roseStockOf, sheetsOfRun, jobsOfRun, liveJobsOfRun, allJobsOfRun, inputKeyOf, owedNest, refusal, activeCharms, personPins, pinKeyOf, pinMerge, jobBase, attemptId, seedOf, inputPathOf, jobRef, slotRef,
  JOBS, SHEETS, POOL, CARRIER, OPEN, CLOUD_DEV, MAX_ATTEMPTS, AUTO_ERROR_ATTEMPTS, MAX_SLOTS, MAX_SLOT_TRIES, CLOUD_CORES, ENDED, DEFAULTS, num, str, isId, sha };
