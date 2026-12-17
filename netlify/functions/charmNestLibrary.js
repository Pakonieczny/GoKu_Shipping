/*  netlify/functions/charmNestLibrary.js
 *  ═══════════════════════════════════════════════════════════════════════
 *  Firestore for the Charm Nesting Station: the charm library (geometry
 *  hash → confirmed name), the permanent sheet records (recovery mode), the
 *  calibration rows that feed the saturation estimate, and the job records
 *  the server-side solver fallback writes to.
 *
 *  NOT the Etsy charm-set data. charmSetsData.js / syncCharmSets.js are
 *  about listing relationships; this is vector artwork. Different data,
 *  different collections, different prefix.
 *
 *  COLLECTIONS
 *    Charm_Nest_Library/{hash}       charm geometry, name, metal hint, usage
 *    Charm_Nest_Sheets/{sheetId}     one finished (or partial) sheet: stock,
 *                                    params, placements, verification,
 *                                    output + source URLs
 *    Charm_Nest_Calibration/{auto}   shape-mix signature + achieved density
 *    Charm_Nest_Jobs/{jobId}         server solver progress / result
 *    Charm_Nest_Run_Lines/{run~hash} the lines of orders a run is done with, kept
 *                                    out of its record (op_runArchive)
 *
 *  NO COMPOSITE INDEXES. Every query is a single-field equality or range —
 *  matching designArchive.js — so this deploys without console setup. The
 *  metal + date filter is done as a single range on `day` with the metal
 *  applied in memory (a few hundred rows at most).
 *
 *  OPS (POST JSON {op, …}; X-Edit-Passcode when EDIT_PASSCODE is set)
 *    ping · lookupCharms · putCharms · renameCharm · listCharms
 *    putSheet · listSheets · getSheet · getMany · deleteSheet · sheetPdf   (LOCAL_READS: ifRev / since / several at once)
 *    laserDone · laserDoneList · findSheets   (the Library's Current | Completed tabs and its order / listing search)
 *    putCalibration · getCalibration
 *    startJob · getJob · stopJob
 *    + bridge (design doc §13): masterPutIndex · masterGet · masterGetMany · masterList · masterPatch · masterPutFile ·
 *      masterListFiles · masterRemoveFile · masterRemoveSkus · startMaster · poolPut · poolUpdate · poolList · poolGet · backPut · backList ·
 *      setAllocate · setUpdate · setGet · setList · runPut · runArchive · runGet · runList · bridgeLog · listingSkus · aliasGet · aliasPut · listingKindPut ·
 *      noDesignGet · noDesignPut · noDesignDelete · optionMapGet · optionMapPut · customSheetGet · customSheetPut · customGet · customPut · customReopen
 *      (customDelete: an older page's name for customReopen; nothing deletes a record)
 *    + designs (Paul, 28 Oct 2026): designPut · designList · designGet   (the design library: every version of every charm saved in the Charm Editor, charm-nest-designs.js)
 *    + traced pictures (TRACESRC, 28 Oct 2026): traceSrcPut · traceSrcGet   (the picture a Charm Editor image was traced from, by its own hash, charm-nest-ce-image.js)
 *  ═══════════════════════════════════════════════════════════════════════ */
"use strict";
global.__firestoreRest = true;   // (GZIPWIRE, _firestoreWire.js: this function reads Firestore over gzipped REST; set before anything loads firebaseAdmin.js)
const admin = require("./firebaseAdmin");
const { json, gate, parseBody, str, num } = require("./_charmNestAuth");
const db = admin.firestore();
const OrderRules = require("../../charm-nest-orders.js");
const Faces = require("../../charm-nest-engrave-faces.js");   // the FACE of an engraving (front | back; absent = back): a back is keyed by its poolId, a front by "<poolId>~front" (plans/front-back-1011)
const recKeyOf = x => Faces.recKey(x && x.poolId, Faces.faceOf(x));
const SheetName = require("../../charm-nest-sheet-name.js");   // the one rule for a sheet's number and name (a number is given when a sheet joins a set and is never reused; a name is read from the record)
const Readiness = require("../../charm-nest-readiness.js");
const CutLine = require("../../charm-nest-rose.js");   // which metals have a green line (Cut Sheet): Rose Gold, 10K and 14K solid gold

const Activity = require("../../charm-nest-activity.js");
const EngravingSeals = require("../../charm-nest-engraving-seals.js");
const PoolPieces = require("../../charm-nest-pool-pieces.js");   // the four fields a piece of a mismatched pair carries (side, bodyIndex, groupKey, groupSize) and how an old row is read
// the one cloud rule for "is this piece on a sheet" (what is authoritative, the take-off in one commit, the repair on read, placementRev)
const Placement = require("./_charmNestPlacement");
const EtsyStop = require("./_etsyStop");   // (ETSYSTOP: the shop's one Etsy switch; read and resumed from Settings)
const OpClass = require("./_charmNestOpClass");   // (CLOUDDRIVE, build step 1b: every op's class, and the cloud's one allowlist of ops)
const Mutations = require("./_charmNestMutations");   // OUTBOX (Paul, 28 Oct 2026): a press sent twice from the page's outbox is written once (its mutation id), and the same field written by two people: the later wins, both are told
const Push = require("./_charmNestPush");   // PUSH (Paul, 28 Oct 2026: "a change made on one computer to appear on the others at once"): after every bump of the feed the counter a computer listens to moves (Charm_Nest_Push/counter, Sandbox_ in the sandbox): see bumpRev
const MID_READ = /^(get|list|ping|lookup|history|check)|(Get|List|Check|Status|Preview|Read|Url|Info)$/;   // (the reads, by the names the page's api() knows them: a mid on one of them is ignored)
// A run's archived lines keep the readiness policy's decisions as they were when written (op_runArchive); a part written
// under another version of Readiness.decisions is decided again from its lines when read (decisionsOfRun).
const DECISIONS_VERSION = require("crypto").createHash("sha256").update(String(Readiness.decisions)).digest("hex").slice(0, 16);
/* ── sandbox: when a request says sandbox:true, the sorter's OWN records (sheets, pools, backs, sets, counters, runs,
   bridge log) go to Sandbox_-prefixed collections; the master index, the charm library and calibration stay shared and
   are only read. The learned maps (Charm_Sku_Aliases, Charm_Option_Map, Charm_Sku_NoDesign) are READ shared but WRITTEN
   to the sandbox's own copy (Sandbox_Charm_Sku_Aliases …): a person's answer in the sandbox ("Use this charm", a mapped
   option, a no-design SKU) is a relationship between a listing/SKU and a design, and it must reach neither production nor
   the next replay of the same real order (Paul, 3 Oct: the sandbox kept the relationships he had given). Reads merge the
   two, the sandbox's own answer first; Reset deletes the copy. Set per request; a function instance handles one request
   at a time.
   EXCEPTION (REVLINK, Paul 12 Oct 2026: "if I make choices, those choices should be saved moving forward whether I'm doing it in sandbox or in
   live mode"): a person's PICK OF A CHARM for a listing (aliasPut: "Use this charm", a saved pair; optionMapPut with field design: an option that
   picks the charm) is written to the SHARED store in the sandbox too, read back, and never reaches Reset or Purge. The sandbox and production
   read the same links. An answer the sandbox kept before that (its own copy) is still read, the later write of the two standing for a key. ── */
let PREFIX = "";
/* (CLOUDDRIVE, cloud plan v2 §1.3-1.4, build step 1b; DORMANT): MARKED says this request is the cloud's own in-process call (exports.call, a private Symbol on the event that
   no HTTP request can carry); FENCE, set only by such a call, is the lease nonce every write of that call is fenced on (fenceTx). Both are reset at every request, as PREFIX. */
let MARKED = false, FENCE = null, PACK = false;
const CLOUD_DEV = "cloud", CLOUD_FRESH_MS = 180000;   // (the cloud's reserved carrier name; alive for the cron's minute plus the drive's 2-minute dispatch window)
const SANDBOXED = new Set(["Charm_Nest_Engrave", "Charm_Nest_Rose_Stock", "Charm_Nest_Remnants", "Charm_Nest_Sheets", "Charm_Pool", "Charm_Pool_Back", "Charm_Pool_Art", "Charm_Pool_Art_Draft", "Charm_Nest_Sets", "Charm_Nest_Counters", "Charm_Nest_Runs", "Charm_Nest_Run_Lines", "Charm_Nest_Run_Live", "Charm_Nest_Release", "Charm_Nest_Arrivals", "Charm_Nest_Cancelled", "Charm_Nest_Cancelled_History", "Design_Bridge"]);
const col = name => db.collection(SANDBOXED.has(name) ? PREFIX + name : name);
const FV = admin.firestore.FieldValue;

const LIB = "Charm_Nest_Library", SHEETS = "Charm_Nest_Sheets", CAL = "Charm_Nest_Calibration", JOBS = "Charm_Nest_Jobs";
const MAX_PUT = 200;
// Reusable geometry-only guidance is shared across materials and workspaces.
// It contains no order/customer data. Sandbox tests use a separate cache.
const ShapeCache = (() => {
const crypto = require("crypto");
const { normalizePackingPlan } = require("../../charm-nest-solver.js");
const VERSION = 1;
function validKey(key) {
  if (typeof key !== "string" || key.length > 512) return false;
  try {
    const a = JSON.parse(key);
    return Array.isArray(a) && a.length === 5 && typeof a[0] === "string" && a[0].length > 0 && a.slice(1).every(n => Number.isFinite(n) && n > 0);
  } catch (_) { return false; }
}
const idFor = key => crypto.createHash("sha256").update(VERSION + ":" + key).digest("hex");
function cleanProfile(p) {
  if (!p || (p.cacheVersion != null && p.cacheVersion !== VERSION)) return null;
  const normalized = normalizePackingPlan({ profiles: [{ ...p, index: 0 }] }, 1).profiles[0];
  if (!normalized) return null;
  const { index, ...profile } = normalized;
  const partners = Object.fromEntries(Object.entries(p.partners || {}).filter(([k, v]) => validKey(k) && Number.isFinite(v)).slice(0,240).map(([k,v]) => [k, Math.max(0,Math.min(100,v))]));
  return { ...profile, partners, cacheVersion: VERSION, model: typeof p.model === "string" ? p.model.slice(0,100) : null };
}
return { VERSION, validKey, idFor, cleanProfile };
})();
const SHAPE_CACHE = "Charm_Nest_Shape_Guidance";
async function op_getShapeGuidance(b) {
  const keys = [...new Set((Array.isArray(b.keys) ? b.keys : []).filter(ShapeCache.validKey))].slice(0,100);
  const docs = keys.length ? await db.getAll(...keys.map(k => db.collection(PREFIX + SHAPE_CACHE).doc(ShapeCache.idFor(k)))) : [];
  const profiles = {};
  docs.forEach((doc,i) => {
    const d = doc.exists && doc.data(), p = d && d.key === keys[i] && d.version === ShapeCache.VERSION && ShapeCache.cleanProfile(d.profile);
    if (p) profiles[keys[i]] = p;
  });
  return { profiles, version: ShapeCache.VERSION };
}
async function op_putShapeGuidance(b) {
  const records = (Array.isArray(b.profiles) ? b.profiles : []).slice(0,50);
  let count = 0;
  for (let offset = 0; offset < records.length; offset += 10) await Promise.all(records.slice(offset,offset+10).map(async row => {
    const profile = ShapeCache.cleanProfile(row?.profile);
    if (!ShapeCache.validKey(row?.key) || !profile) return;
    const ref = db.collection(PREFIX + SHAPE_CACHE).doc(ShapeCache.idFor(row.key));
    await db.runTransaction(async tx => {
      const doc = await tx.get(ref), old = doc.exists && doc.data();
      const saved = old && old.key === row.key && old.version === ShapeCache.VERSION && ShapeCache.cleanProfile(old.profile);
      // Concurrent material sheets cannot erase one another's known neighbors.
      const merged = ShapeCache.cleanProfile({ ...(saved || profile), partners: { ...saved?.partners, ...profile.partners } });
      tx.set(ref, { key: row.key, version: ShapeCache.VERSION, profile: merged, updatedAt: FV.serverTimestamp() });
    });
    count++;
  }));
  return { ok:true, count };
}
const isHash = h => /^[0-9a-f]{8,64}$/i.test(String(h || ""));
const isId = s => /^[\w\-]{4,80}$/.test(String(s || ""));
const ms = v => (v && v.toMillis ? v.toMillis() : (typeof v === "number" ? v : null));
/* A function's answer is sent whole and may be at most 6 MB, and a sync function has seconds to give it. A list that grows
   with the shop (a year of sheets, a set list with its sheets, the SKU index, the learned maps) used to be read and sent
   whole, or cut at a count with the rest dropped without a word. Such a list now goes in parts: a part holds what fits in
   ANSWER_BYTES and was read within ANSWER_MS of the call (always at least one item, so every part moves the list on);
   `next` says where the rest starts, the page sends it back as `cursor` until there is none, and `truncated` says the
   answer was cut short. */
const ANSWER_BYTES = 4000000, ANSWER_MS = 5000, LIST_SHEETS_BYTES = 500000;
const bytesOf = v => Buffer.byteLength(JSON.stringify(v));
/** What one part of an answer may still take: fits(item) counts the item in, or says it is for the next part; late()
    says the part has had its time (never before it holds an item). */
function answerBudget(began = Date.now(), maxBytes = ANSWER_BYTES) {
  let used = 0, items = 0;
  return {
    fits(item) { const n = bytesOf(item); if (items && used + n > maxBytes) return false; used += n; items++; return true; },
    late: () => items > 0 && Date.now() - began > ANSWER_MS
  };
}
const docOrder = () => admin.firestore.FieldPath.documentId();

/* BUSYFLAGS (Paul, 27 Nov 2026: "I did not see any feedback to the user when a sheet is being altered"): what a sheet's list entry says of the cloud changing the sheet now, small and cleaned, from fields the
   list reads already (SLIM_SHEET; nestOwed added to its mask, the same documents read): no new read. owedMs: a mark kept as a time, a Timestamp or an object { at, … } → its time in ms, or null. */
const owedMs = v => { if (v == null || v === false) return null; if (typeof v === "number") return v > 0 ? v : null; if (v instanceof Date) return v.getTime() > 0 ? v.getTime() : null; if (typeof v === "object") { const t = typeof v.toMillis === "function" ? v.toMillis() : owedMs(v.at); return t > 0 ? t : null; } return null; };
/** The nest the sheet's record names, as { status, at } only (its id, attempt and the rest stay on the record). */
const busyJob = j => (j && typeof j === "object" && !Array.isArray(j) ? { status: str(j.status, 20) || null, at: owedMs(j.at) } : null);
/** Whether the sheet is being nested again to fit a piece coming back to it NOW (REFIT, _charmNestNest.js): the rule charm-nest-refit.js reads on the page (the nest it asked still runs, or its new
    files are not written yet; never past 45 minutes, never once that nest ended without a layout), so a refit long done is never said. */
function refitNow(d) {
  const r = d && d.refit; if (!r || typeof r !== "object" || !(num(r.at) > 0) || Date.now() - num(r.at) > 45 * 60000) return false;
  const nj = d.nestJob && typeof d.nestJob === "object" ? d.nestJob : null, same = !!nj && String(nj.id || "") === String(r.jobId || "");
  if (same && ["queued", "running", "starting"].includes(String(nj.status || "queued"))) return true;
  if (same && ["error", "stopped", "stale"].includes(String(nj.status || ""))) return false;
  return num(d.previewAt) < num(r.at);
}
function slim(d) {
  return {
    id: d.id, ...(d.roseLinkCut ? { roseLinkCut:d.roseLinkCut } : {}), ...(d.autoCutWhy ? { autoCutWhy:str(d.autoCutWhy,500) } : {}), ...(d.autoMatched ? { autoMatched:d.autoMatched } : {}), ...(d.metal==="rose"?{roseRevision:num(d.roseRevision),roseCutRevision:num(d.roseCutRevision),roseLineAt:num(d.roseLineAt),roseContinuation:d.roseContinuation||null,roseNext:d.roseNext||null}:{}), roseStockId:d.roseStockId || null, roseCutAt:d.roseCutAt || null, rosePlanHash:d.rosePlanHash || null, solidIncluded:d.solidIncluded == null ? null : !!d.solidIncluded, draft: !!d.draft, releaseFull: !!d.releaseFull, folder: d.folder || null, fileBase: d.fileBase || d.folder || null, saving: !!d.saving, dirty: !!d.dirty, metal: d.metal, metalLabel: d.metalLabel, day: d.day, status: d.status, endedBy: d.endedBy,
    charmCount: num(d.charmCount), placedCount: num(d.placedCount), rejectCount: num(d.rejectCount), density: num(d.density), freePt2: num(d.freePt2),
    verification: d.verification ? { ok: !!d.verification.ok } : null,
    preview: d.outputs && d.outputs.preview ? d.outputs.preview.url : d.roseContinuation && !d.charmCount ? d.roseRemainderPreview || null : null,
    // when the picture itself was last saved (op_putSheet): the page keeps a picture by it, so a seal or a step on the record no longer makes every open page load the picture again
    ...(d.previewAt ? { previewAt: num(d.previewAt) } : {}), ...(d.shippedOut ? { shippedOut: d.shippedOut } : {}),   // (SHIPPEDSTAYS)
    // (PICTUREREV, Paul 17 Nov 2026: "what I see in the previews is not what opens when I open the detailed view of the sheet"): the layout's revision the picture was drawn for, and the layout's revision now: a picture behind its layout is drawn again by the computer that carries the run
    ...(d.layoutRev != null ? { layoutRev: num(d.layoutRev) } : {}), ...(d.previewRev != null ? { previewRev: num(d.previewRev) } : {}),
    // (BUSYFLAGS, 27 Nov 2026: the cloud at work on the sheet, beside saving / status / layoutRev / previewRev / previewAt: its nest's state and time, when its files and a nest were asked, a refit under way)
    nestJob: busyJob(d.nestJob), filesOwed: owedMs(d.filesOwed), artOwed: owedMs(d.artOwed), filesJob: !!d.filesJob, nestOwed: owedMs(d.nestOwed), refit: refitNow(d),
    // the four files a recalled card offers, so recalling a set is one read of this list and nothing more
    outputs: d.outputs ? Object.fromEntries(["ai", "pdf", "labelled", "report"].filter(k => d.outputs[k] && d.outputs[k].url).map(k => [k, d.outputs[k].url])) : {},
    stock: d.stock || null, poolIds: d.poolIds || [], engraving:d.engraving || {}, orderReadiness:d.orderReadiness || {}, laser:d.laser || null,
    backs: (d.backPool || []).map(bk => ({ poolId: bk.poolId || null, ...(bk.face === "front" ? { face: "front" } : {}), previewWPt:bk.previewWPt || null, previewHPt:bk.previewHPt || null, pageWPt:bk.pageWPt || null, pageHPt:bk.pageHPt || null, sheetId:bk.sheetId || d.id, invalidated:!!bk.invalidated, copy:bk.copy || null, ...(bk.side === "L" || bk.side === "R" ? { side: bk.side } : {}), ...(bk.slot ? { slot: bk.slot } : {}), ...(typeof bk.mirror === "boolean" && bk.side ? { mirror: bk.mirror } : {}), approvedAt:bk.approvedAt || null, ...(bk.restoredAt ? { restoredAt:bk.restoredAt } : {}), ...(bk.artOnly ? { artOnly:true } : {}), engravingSeals:EngravingSeals.merge(bk), order: bk.order || null, sku: bk.sku || null, text: bk.text || null, lines: bk.lines || null, approvedBy: bk.approvedBy || null, verified:bk.verified || null, outputs:bk.outputs || null, capMm: bk.capMm || null, png: bk.outputs && bk.outputs.png ? bk.outputs.png.url : null, ai: bk.outputs && bk.outputs.ai ? bk.outputs.ai.url : null })),
    names: str(d.names, 2000), sources: (d.sourcesLite || d.sources || []).map(s => ({ name: s.name, hash: s.hash || null })), runId: d.runId || null, page: num(d.page) || 1, ...(d.draftOrder != null && Number.isFinite(+d.draftOrder) ? { draftOrder: +d.draftOrder } : {}),   /* (ORDERCLOUD, Paul 15 Nov 2026: the list a following computer reads left the draft order out, so its Draft 1 was another sheet) */
    setId: d.setId || null, setSeq: num(d.setSeq) || null, sheetIndex: num(d.sheetIndex) || null, orders: (d.orders || []).slice(0, 500), backCount: (d.backPool || []).length, label: d.label ? { files: (d.label.files || []).map((f,i) => ({ path: f.path, url: f.url, payload:f.payload || null, orders:f.orders || [], part:f.part ?? i+1, parts:f.parts ?? d.label.files.length })) } : null,
    // cut on the laser and marked so (op_laserDone), and the listings its pieces were bought from (the Library's search)
    laserDoneAt: num(d.laserDoneAt) || null, laserDoneBy: d.laserDoneBy || null, processSeals: Readiness.processStamps(d), processReady: !!d.processReady, stepStamps: Readiness.stepStamps(d), stepState: d.stepState && typeof d.stepState === "object" ? d.stepState : null, laserSetPending: !!d.laserSetPending, laserHold: d.laserHold && num(d.laserHold.at) > 0 ? { at: num(d.laserHold.at), by: str(d.laserHold.by, 80), note: str(d.laserHold.note, 200) } : null, ...(d.laserOverride && num(d.laserOverride.at) > 0 ? { laserOverride: { at: num(d.laserOverride.at), by: str(d.laserOverride.by, 80), setId: str(d.laserOverride.setId, 80) || null } } : {}), listings: (d.listings || []).slice(0, 500),
    cardStartedAt: ms(d.cardStartedAt) || ms(d.createdAt), updatedAt: ms(d.updatedAt), createdAt: ms(d.createdAt),
    // a cleanup made on the record (the pieces it took off, the green line it removed): a page whose own copy of the sheet
    // is older puts the same change on it (Cleanups, charm-nest-bridge.js). Only on a record that has one
    // Manual Control (Paul, 18 Oct 2026): the last layout a person saved by hand, and who is moving its charms by hand now (op_manualClaim), so a second screen
    // that follows the sheet reads it again when either changes. Only on a record that has them
    ...(d.manual && num(d.manual.at) > 0 ? { manual: { at: num(d.manual.at), by: str(d.manual.by, 80), n: num(d.manual.n) } } : {}),
    ...(d.manualEdit && num(d.manualEdit.at) > 0 && d.manualEdit.tab ? { manualEdit: { at: num(d.manualEdit.at), by: str(d.manualEdit.by, 80), tab: str(d.manualEdit.tab, 40) } } : {}),
    ...(d.cleanup && d.cleanup.id ? { cleanup: { id: str(d.cleanup.id, 80), mode: d.cleanup.mode || null, at: num(d.cleanup.at) || null, removedPoolIds: (d.cleanup.removedPoolIds || []).slice(0, 50), removedCharmIds: (d.cleanup.removedCharmIds || []).slice(0, 50), lineRemoved: num(d.cleanup.lineRemoved) || null, lineKept: num(d.cleanup.lineKept) || null } } : {})
  };
}
/* The fields of a sheet record that its list entry (slim) and its laser readiness (Readiness.sheet) read, and the lists
   filter on. A list reads only these: the rest of a record (its charms with their outlines, its placements) is most of
   its up to 900 KB, and a list of 500 sheets used to read all of it to send none of it. */
const SLIM_SHEET = ["id", "roseRemainderPreview", "roseRevision","roseCutRevision","roseLineAt","roseContinuation","roseNext", "roseLinkCut", "autoCutWhy", "autoMatched", "sheetId", "roseStockId", "roseCutAt", "rosePlanHash", "solidIncluded", "draft", "releaseFull", "folder", "fileBase", "saving", "dirty", "metal", "metalLabel", "day", "status", "endedBy", "charmCount", "placedCount", "rejectCount", "density", "freePt2", "verification", "preview", "previewAt", "outputs", "stock", "poolIds", "backPool", "backs", "names", "sources", "runId", "page", "setId", "setSeq", "sheetIndex", "orders", "label", "archived", "laserDoneAt", "laserDoneBy", "listings", "cardStartedAt", "cleanup", "createdAt", "updatedAt", "processSeals", "processReady", "stepStamps", "stepState", "archivedLaserDoneAt", "archivedLaserDoneBy", "activityAt", "laserHold", "manual", "manualEdit", "releasedChange", "filesOwed", "artOwed", "filesJob", "cutCheck", "draftOrder", "_w", "layoutRev", "previewRev", "laserOverride", "shippedOut", "refit", "nestJob", "nestOwed"];   // (REFIT: a sheet being nested again to fit a piece coming back to it, shown on its card; nestJob: whether that nest still runs; nestOwed: BUSYFLAGS, a nest asked of the cloud)   // (releasedChange: a set changed after it was released or approved for laser cutting, said on its Library card, Paul 27 Oct 2026)
/** What the Library's live read (op_laserStatus) reads of a sheet: SLIM_SHEET, and the sheet's own number (readiness labels a sheet that is in no set by it). */
const LASER_SHEET = SLIM_SHEET.filter(f => f !== "sources").concat(["seq", "sourcesLite"]);
/** What decides whether a sheet is on the Library's Current list (op_listSheets with excludeDone): archived, completed, its set (filingRecords), the filters and the order. */
const FILTER_SHEET = ["archived", "laserDoneAt", "setId", "draft", "solidIncluded", "metal", "runId", "updatedAt"];
/* COST (Oct 2026): THE CURRENT FLAG. The Library's Current lists (listSheets / setList with excludeDone) read the newest 500 sheets by
   day and the 600 most recently saved sets only to drop the ones the laser has cut, and the Completed count (countDone) read every sheet
   ever cut: reads that grew with the shop's history, at every Library load. A sheet or set that may be current carries `current: true`
   (one field, its own automatic index: no composite index), and those lists read `where("current", "==", true)` — the records still in
   progress, a few dozen, however long the history.
   The flag is a SUPERSET, never a subset: a record may carry it and not be current (the lists still filter exactly as before), but a
   current record always carries it. So every write that can make a record current sets it (putSheet, restoreSheet, setAllocate, a new set
   by setUpdate, laserDone taken back, a sheet moved between sets by flowApply), and the writes that end it clear it in the same commit when
   they are sure (laserDone, archiveEmptySheet, the laserDoneList repair; a deleted record is simply gone). A flagged record found not
   current by a read is cleared there, in a transaction that reads it again (clearStale). A sheet ARCHIVED WITH its laser mark (old records)
   keeps the flag too, so the Completed count can take it off without reading every completed sheet (countDone).
   The records saved before the flag existed are flagged once, by the first read that finds no Charm_Nest_Rev/currentFlag marker (one read
   of each collection, as the lists used to read every time); the marker is written after the flags. Production only: the sandbox reads as
   it always did (its records come and go with a reset). */
const CURRENT_MARK = "currentFlag", CURRENT_CAP = 1000, STALE_MAX = 40;
let currentReady = false;   // (the marker seen by this instance: it is never taken away)
const inCommittedSet = s => !!(s && s.setId && !s.draft && s.solidIncluded !== false);
// a sheet the flag may leave off (filingRecords' laserSetPending on it): cut and filed, and not archived — or archived without a laser mark
const sheetUnflagged = s => (s.archived ? !(num(s.laserDoneAt) > 0) : Readiness.filed(s));
const setUnflagged = s => num(s.laserDoneAt) > 0;
async function currentFlagReady() {
  if (PREFIX) return false;
  // (the marker is read every time, one small read: an instance that remembered it would trust it after the records were replaced under it,
  //  a restored backup or a test store reset, and list nothing; currentReady only says this instance has seen it)
  try {
    const ref = db.collection(REV_COLL).doc(CURRENT_MARK), mark = await ref.get();
    if (mark.exists && num((mark.data() || {}).v) >= 1) return (currentReady = true);
    // the one-time backfill: idempotent (it only ever sets the flag, and a flag set on a record that is not current is cleared by a read)
    const [sh, st] = await Promise.all([col(SHEETS).select(...FILTER_SHEET, "current").get(), col(SETS).select("laserDoneAt", "current").get()]);
    const rows = sh.docs.map(d => ({ ...d.data(), id: d.id })), cut = await filingRecords(rows.filter(s => !s.archived && num(s.laserDoneAt) > 0));
    const filed = new Set(cut.filter(s => Readiness.filed(s)).map(s => s.id));
    const refs = rows.filter(s => s.current !== true && !(s.archived ? !(num(s.laserDoneAt) > 0) : filed.has(s.id))).map(s => col(SHEETS).doc(s.id))
      .concat(st.docs.filter(d => d.data().current !== true && !setUnflagged(d.data())).map(d => d.ref));
    // (update, not set: a record deleted since it was read is not made again as a flag alone)
    for (let i = 0; i < refs.length; i += 100) await Promise.all(refs.slice(i, i + 100).map(r => r.update({ current: true }).catch(() => {})));
    await ref.set({ v: 1, at: Date.now(), flagged: refs.length, sheets: sh.size, sets: st.size }, { merge: true });
    return (currentReady = true);
  } catch (e) { console.warn("[charmNestLibrary] current flag not ready:", (e && e.message) || e); return false; }
}
/** The flagged sheets, with what decides them (FILTER_SHEET and filingRecords): { rows, stale } — stale: the ids flagged and not current.
    seen (LOCAL, a Map): each sheet's update time and its set's, as the read found them (listSheets with since). */
async function flaggedSheets(seen) {
  const snap = await keptQuery(SHEETS, "current|" + CURRENT_CAP, col(SHEETS).where("current", "==", true).limit(CURRENT_CAP).select(...FILTER_SHEET));   // (CHANGEFEED)
  if (seen) for (const d of snap.docs) seen.set(d.id, revOf(d));
  const rows = await filingRecords(snap.docs.map(d => ({ ...d.data(), id: d.id })), seen && new Map());
  return { rows, stale: rows.filter(sheetUnflagged).map(s => s.id) };
}
/** Clears the flag of records a read found flagged and not current: each read again in its own transaction (a record made current again
    since stays flagged), at most STALE_MAX a call. Never fails the read that found them. */
async function clearStale(kind, ids) {
  await Promise.all(ids.slice(0, STALE_MAX).map(id => db.runTransaction(async tx => {
    const ref = col(kind === "set" ? SETS : SHEETS).doc(id), [d] = await txGetAll(tx, [ref], kind === "set" ? ["laserDoneAt", "current"] : FILTER_SHEET.concat(["current"]));
    if (!d.exists || d.data().current !== true) return;
    let s = d.data();
    if (kind === "set") { if (!setUnflagged(s)) return; }
    else {
      if (!s.archived && num(s.laserDoneAt) > 0 && inCommittedSet(s)) {
        if (!isId(s.setId)) return;
        const [t] = await txGetAll(tx, [col(SETS).doc(s.setId)], ["laserDoneAt"]);
        s = { ...s, laserSetPending: !(t.exists && num(t.data().laserDoneAt) > 0) };
      }
      if (!sheetUnflagged(s)) return;
    }
    tx.update(ref, { current: false });
  }).catch(e => console.warn("[charmNestLibrary] current flag not cleared:", (e && e.message) || e))));
}
/** A sheet's sources are, with each one's download links, the largest field its entry reads (and its entry keeps a name and a hash of each): putSheet keeps that short
    list beside them (sourcesLite) and the live read takes it instead. A record saved before that has no short list, so its sources are read, as they always were. */
async function withSources(records) {
  const want = records.filter(r => !Array.isArray(r.sourcesLite)), byId = new Map(want.map(r => [r.id, r]));
  for (const s of await readDocs(want.map(r => col(SHEETS).doc(r.id)), ["sources"])) { const x = s.exists && s.data().sources; if (x && byId.has(s.id)) byId.get(s.id).sources = x; }
}
/** Readiness counts a record's placements where it has no placedCount (Readiness.sheet): read for those alone. */
async function withPlacements(rows) {
  const want = rows.filter(([, d]) => !(+d.placedCount)), byId = new Map(want);
  for (const s of await readDocs(want.map(([id]) => col(SHEETS).doc(id)), ["placements"])) { const p = s.exists && s.data().placements; if (p && byId.has(s.id)) byId.get(s.id).placements = p; }
}
/** The list entries (slim, laser readiness and all) of sheets, in the order given, a hundred at a time while the answer
    has room and time: a row is [id, its record read with SLIM_SHEET], or [id] for one read here. A sheet deleted or
    archived since it was listed is left out. Returns { sheets, rest }, rest being the ids left for the next part. */
async function sheetEntries(rows, budget) {
  const sheets = [];
  for (let i = 0; i < rows.length; i += 100) {
    if (budget.late()) return { sheets, rest: rows.slice(i).map(r => r[0]) };
    let chunk = rows.slice(i, i + 100);
    const unread = chunk.filter(r => r.length === 1);
    if (unread.length) {
      const read = new Map((await getAllKept(unread.map(r => col(SHEETS).doc(r[0])), SLIM_SHEET)).filter(s => s.exists).map(s => [s.id, { ...s.data(), id: s.id }]));   // (DOCSKEPT)
      chunk = chunk.map(r => (r.length === 1 ? [r[0], read.get(r[0])] : r)).filter(r => r[1] && !r[1].archived);
    }
    await withPlacements(chunk);
    const all = (await readinessRecords(chunk.map(r => r[1]))).map(slim);
    let n = 0; while (n < all.length && budget.fits(all[n])) n++;
    sheets.push(...all.slice(0, n));
    if (n < all.length) return { sheets, rest: chunk.slice(n).map(r => r[0]).concat(rows.slice(i + 100).map(r => r[0])) };
  }
  return { sheets, rest: [] };
}

// One run read per batch supplies the exact per-copy engraving decisions.
// Old/incomplete records remain pending until evidence is available.
// Set membership controls filing, independently of an individual sheet's completion badge.
// (setRevs, LOCAL: a Map that is given each set's update time as read here, for listSheets with since; the records carry it as _setRev)
async function filingRecords(records, setRevs) {
  const ids=[...new Set(records.filter(s=>s.setId && !s.draft && s.solidIncluded!==false).map(s=>s.setId))].filter(isId), sets=new Map();
  for(const d of await readDocs(ids.map(id=>col(SETS).doc(id)),["laserDoneAt"])) { sets.set(d.id,d.exists?d.data():null); if(setRevs) setRevs.set(d.id,revOf(d)); }
  return records.map(s=>({...s,laserSetPending:!!(s.setId && !s.draft && s.solidIncluded!==false && !(num(sets.get(s.setId)?.laserDoneAt)>0)),...(setRevs && setRevs.has(s.setId)?{_setRev:setRevs.get(s.setId)}:{})}));
}
async function readinessRecords(records,{revs=null}={}) {
  records=await filingRecords(records);
  await productionReadiness(records,{revs});
  return records.map(s=>({...s,laser:Readiness.laserSheet(s)}));
}
/* An order's pieces are not always all in the run of the sheet that carries one of them: a later pull can take a line the
   first run did not, and a piece pooled in an older run is placed by a newer one. The run record lists its orders, and an
   archive part lists its own, so the runs that hold an order are found by asking those lists (array-contains-any, 15
   orders to a query because each is asked in its two spellings, text and number; only the lists come back). Every order
   asked about is answered, the runs of the orders it was asked of last (a minute) kept in this instance, because the
   Library reads the same sheets every few seconds and a run starts holding an order rarely. A reader that needs the
   answer exact (a transaction, which writes a seal on it) never uses what was kept. */
const HOLDERS_MAX = 5000, holders = new Map(), holdersMs = () => (process.env.CHARM_NEST_HOLDERS_MS === undefined ? 60000 : Math.max(0, +process.env.CHARM_NEST_HOLDERS_MS || 0));   // (a test sets it to 0)
async function runsOfOrders(get, orders, fresh) {
  const out = new Map(), now = Date.now(), ttl = holdersMs(), ask = [];
  for (const o of orders) {
    const kept = fresh ? null : holders.get(PREFIX + o);
    if (kept && now - kept.at < ttl) out.set(o, new Set(kept.runs)); else { out.set(o, new Set()); ask.push(o); }
  }
  const forms = v => [String(v)].concat(Number.isSafeInteger(+v) ? [+v] : []), asked = new Set(ask);
  const kept = !fresh && Feed && ask.length && await Feed.on(db);   // (KEPTCHUNKS: each order in the group it joined first; else as before, the orders asked, 15 to a query)
  const batches = kept ? keptChunks("holders|" + PREFIX, ask, 15) : []; if (!kept) for (let i = 0; i < ask.length; i += 15) batches.push(ask.slice(i, i + 15));
  await Promise.all(batches.map(async batch => {   // (FASTOPEN: side by side: 600 orders were 40 rounds one after the other)
    const values = batch.flatMap(forms);
    const ask = (name, q, select) => (fresh ? get(q) : keptQuery(name, "holders|" + JSON.stringify(values), q, { field: "orders", any: values, select }));   // (CHANGEFEED: a transaction reads as before; KEPTPATCH)
    const [a, b] = await Promise.all([ask(RUNS, col(RUNS).where("orders", "array-contains-any", values).select("orders"), ["orders"]), ask(RUN_LINES, col(RUN_LINES).where("orders", "array-contains-any", values).select("runId", "orders"), ["runId", "orders"])]);
    for (const [docs, runOf] of [[a.docs, d => d.id], [b.docs, d => d.data().runId]]) for (const d of docs) {
      const id = runOf(d);
      if (isId(id)) for (const o of new Set((d.data().orders || []).map(String))) if (asked.has(o)) out.get(o).add(id);
    }
    if (!fresh && ttl) for (const o of batch) if (asked.has(o)) holders.set(PREFIX + o, { at: now, runs: [...out.get(o)] });
  }));
  if (holders.size > HOLDERS_MAX) { for (const [k, v] of holders) if (now - v.at >= ttl) holders.delete(k); if (holders.size > HOLDERS_MAX) holders.clear(); }
  return out;
}
// Verify whole orders from their current saved lines, including archived lines and copies on another sheet.
// The caller's transaction reads the live run and every dependent sheet before it writes a seal or completion.
// (the custom orders completed by hand that one reading looks up: at most HAND_MAX lines, one small read each; see below)
const HAND_MAX = 200, HAND_FIELDS = ["state", "how", "completedAt", "completedBy"];
/* Which of these orders a person sent to Review and has not resolved yet (Paul, 12 Oct 2026): Map rid -> "In Review: Order held by NAME". One batch get by key on the review
   records (Charm_Custom_Orders/{rid}_review, charm-nest-review-mark.js: the same read as its op reviewMarkOpen), asked only where the server WRITES (a transaction, the Approve gate) and only
   for the orders of the sheets being gated; the Library's list reads never ask. A read that fails answers nothing and says so (the page still holds the sheet), so the shop is never stopped by it. */
async function openReviews(rids,tx=null){
  const out=new Map(),ids=[...new Set([...(rids || [])].map(r=>String(r)).filter(r=>/^\d{1,30}$/.test(r)))],mask={fieldMask:["review","receiptId","kind"]};
  try{
    for(let i=0;i<ids.length;i+=100){
      const refs=ids.slice(i,i+100).map(r=>col("Charm_Custom_Orders").doc(r+"_review"));
      const docs=tx?(typeof tx.getAll==='function'?await tx.getAll(...refs,mask):await Promise.all(refs.map(r=>tx.get(r)))):await readDocs(refs,mask.fieldMask);
      for(const d of docs){
        const x=d && d.exists?d.data() || {}:null;
        if(!x || !x.review || x.review.state!=='open' || (x.kind && x.kind!=='reviewMark'))continue;
        const rid=String(x.receiptId || String(d.id).replace(/_review$/,'')).replace(/\D/g,''),by=str(x.review.markedBy,80);
        if(rid)out.set(rid,'In Review: Order held'+(by?' by '+by:''));   // (HOLDORDER, Paul 20 Oct 2026: the page's own words for a mark, charm-nest-review-mark.js reasonOf; was "Sent to Review")
      }
    }
  }catch(e){console.warn('[charmNestLibrary] the orders in Review could not be read (the page still holds them):',e && e.message);}
  return out;
}
/* CUSTOMPOOL: the pool ids op_customPiecePut gives (its serial is the day it was sent and a 4-digit count), and what this instance has read of them (custom or not never changes for a pool row) */
const CUSTOM_POOL_ID=/^(?:\d{5,20}|CUSTOM-\d{8}-\d{1,6})_20\d{6}\d{4}_\d{1,3}$/,CUSTOM_PIECES=new Set(),PLAIN_PIECES=new Set();
/* RUNMASK (Paul, 8 Dec 2026: "find out why it's costing me so much money"; READMETER 7 Dec: laserStatus read 117k run records, 4.5 GB, and listSheets / getSheet / setReadiness
   another 2.8 GB): a run record is mostly what readiness never looks at (its orders list, sheets, holds, errors: ~40-225 KB). Readiness takes from it only its lines (in the record
   for an older run, or the names of its live parts) and whether it has a line archive, so outside a transaction it is read for those three fields alone. The documents and their
   update times (revs) are the same; only the bytes sent change. A transaction (a seal written on the answer) still reads the whole record, exactly as before. */
const RUN_READY_FIELDS=["lines","liveLines","lineArchive"];
/* RUNREV (Paul, 10 Dec 2026: cut the Firestore bill further; READMETER 10 Dec: laserStatus is the Library's biggest reader, 1.9 GB in the 4 PM hour, its run records the
   largest share; 9 Dec: "the open run is rewritten by every pass, so it is always new"). The cloud driver saves the open run's own fields (status, step, note, errors,
   driveAt, control: _charmNestDrive.js recordOf, "never its lines") at every pass, and each save moved the run's update time, the revision a Library's live read holds
   for it ('r:' in revs). Every open Library then took a full answer (its sheets, sets, runs, archive and holders lookups) made of exactly what it already had: a run's part
   of an answer is RUN_READY_FIELDS (above) and the parts they name, nothing else of the record. A run's revision in an answer is now its update time and a short signature
   of those three fields ('<update time>~<sig>'). When the probe (laserUnchanged) finds a run's update time moved, it takes the signature at the new time from what this
   instance knows (its last answer or probe at that time), or from its copy kept at that time (DOCSKEPT), or else reads those three fields once (and keeps them, for
   the full answer that may follow), and the run counts as unchanged when the signature is the same: a write that changed what the answer is made of always changes them (its
   lines, the names of its live parts, which are their content, or its archive's count), so nothing that would change an answer is missed. A revision without a signature
   (a page that read before this) is probed exactly as before. Only laserStatus' own revisions carry it: the page sends them back to laserStatus alone. */
function canonJson(v) {
  if (v === undefined) return "null";
  if (v === null || typeof v !== "object") return JSON.stringify(v);
  if (Array.isArray(v)) return "[" + v.map(canonJson).join(",") + "]";
  return "{" + Object.keys(v).filter(k => v[k] !== undefined).sort().map(k => JSON.stringify(k) + ":" + canonJson(v[k])).join(",") + "}";
}
const runSigKept = new Map(), RUN_SIG_MAX = 4000;   // (path|update time -> signature: a run read again at the same update time is not hashed again)
function runSigOf(snap, at = null) {
  const path = at || (snap && snap.ref && typeof snap.ref.path === "string" ? snap.ref.path : ""), ut = revOf(snap), key = path && ut !== "0" ? path + "|" + ut : "";
  if (key && runSigKept.has(key)) return runSigKept.get(key);
  const d = (snap && snap.exists && snap.data()) || {};
  const sig = require("crypto").createHash("sha1").update(canonJson({ lines: d.lines, liveLines: d.liveLines, lineArchive: d.lineArchive })).digest("hex").slice(0, 16);
  if (key) { if (runSigKept.size >= RUN_SIG_MAX) runSigKept.clear(); runSigKept.set(key, sig); }
  return sig;
}
/** A run's revision in a laserStatus answer: '<update time>~<signature of RUN_READY_FIELDS>', "0" for a run that is not there. */
const runRevOf = snap => (snap && snap.exists ? revOf(snap) + "~" + runSigOf(snap) : revOf(snap));
const revSig = r => { const s = String(r == null ? "" : r), c = s.indexOf("~"); return c >= 0 ? s.slice(c + 1) : null; };
const revTime = r => { const s = String(r == null ? "" : r), c = s.indexOf("~"); return c >= 0 ? s.slice(0, c) : s; };
async function productionReadiness(records,{tx=null,revs=null}={}) {
  const get=ref=>tx?tx.get(ref):ref.get(),runs=new Map(),lines=new Map(),wanted=new Set(records.flatMap(Readiness.orderIds)),unverified=new Set();
  const getRun=id=>tx?tx.get(col(RUNS).doc(id)):getAllKept([col(RUNS).doc(id)],RUN_READY_FIELDS).then(([s])=>s);   // (RUNMASK; DOCSKEPT: sent again only when the run was written)
  for(const id of [...new Set(records.map(s=>s.runId).filter(isId))]){
    const snap=await getRun(id),run=snap.exists?await withLiveLines(id,snap.data()):null;
    if(revs)revs['r:'+id]=runRevOf(snap);
    runs.set(id,run || {});
    const archived=run?.lineArchive?await archivedLines(id,{orders:wanted}):{lines:{}};
    for(const [key,l] of Object.entries({...archived.lines,...run?.lines}))if(wanted.has(String(l.orderId || key.split('_')[0])))lines.set(key,{...l,key,orderId:String(l.orderId || key.split('_')[0])});
  }
  // The rest of an order can be in another run. Only a sheet that is still to be cut asks (a sheet cut once before is ready whatever its orders say), and only
  // the lines no run read already holds are added: the sheet's own run keeps its word for a line both hold. When the runs of the asked orders cannot be read,
  // those orders stay unverified rather than reading as whole.
  const seen=new Map([...runs.keys()].map(id=>[id,new Set(wanted)])),looked=new Set();
  const crossRuns=async asking=>{
    asking=asking.filter(o=>!looked.has(o));for(const o of asking)looked.add(o);
    if(!asking.length)return;
    const found=await runsOfOrders(get,asking,!!tx),extra=new Map();
    for(const [order,ids] of found)for(const id of ids){if(!extra.has(id))extra.set(id,new Set());extra.get(id).add(order);}
    for(const [id,asked] of extra){
      const had=seen.get(id) || new Set(),orders=new Set([...asked].filter(o=>!had.has(o)));
      if(!orders.size)continue;
      let run=runs.get(id);
      if(!run){const snap=await getRun(id);run=snap.exists?await withLiveLines(id,snap.data()):null;if(revs)revs['r:'+id]=runRevOf(snap);runs.set(id,run || {});}
      const archived=run?.lineArchive?await archivedLines(id,{orders}):{lines:{}};
      for(const [key,l] of Object.entries({...archived.lines,...run?.lines})){const order=String(l.orderId || key.split('_')[0]);if(orders.has(order) && !lines.has(key))lines.set(key,{...l,key,orderId:order});}
      seen.set(id,new Set([...had,...orders]));
    }
  };
  // (NOCUTSPLIT: an overridden sheet not yet cut is asked too: a piece of its order placed outside its set since the Override takes that approval back, Readiness.overrideSplit)
  const asking=[...new Set(records.filter(s=>!Readiness.cutBefore(s)).flatMap(Readiness.orderIds))];
  try{await crossRuns(asking);}catch(e){console.warn('[charmNestLibrary] the runs of these orders could not be read:',e && e.message);for(const o of asking)unverified.add(o);}
  const evidence=new Map(records.map(s=>[s.id || s.sheetId,s]));
  // an order whose pieces are not all on these sheets: the sheets that hold the rest are read too. A line that lost its pool ids is read by the ids the pool gives
  // its copies ("<line key>_<n>"), a committed or written one too: it may be a no-design candidate (below), but until that is known its copies may be on a sheet that is not asked.
  // (a line the run saved as completed by hand, handDone, was never pooled and is not looked for on another sheet: its own custom order record decides, below)
  const present=new Set(records.flatMap(Readiness.idsOf)),lostIds=l=>!(l.poolIds || []).length && l.state!=='gone' && !l.noDesign && !l.problems?.length && !l.handDone,
    missingOrders=[...new Set([...lines.values()].filter(l=>(l.poolIds || []).some(id=>!present.has(id)) || (lostIds(l) && Readiness.copyIds(l,l.key).some(id=>!present.has(id)))).map(l=>l.orderId))];
  const parts=[];for(let i=0;i<missingOrders.length;i+=30)parts.push(missingOrders.slice(i,i+30));
  for(const snap of await Promise.all(parts.map(x=>{const q=col(SHEETS).where('orders','array-contains-any',x).select(...SLIM_SHEET);return tx?get(q):keptQuery(SHEETS,'holding|'+JSON.stringify(x),q);}))){   // (CHANGEFEED)
    for(const d of snap.docs){if(revs)revs['s:'+d.id]=revOf(d);if(!d.data().archived && !evidence.has(d.id))evidence.set(d.id,{...d.data(),id:d.id});}
  }
  // A dependent sheet can also carry other orders. Read their engraving evidence too;
  // otherwise its plain pieces would incorrectly become "unknown" just because this view shows another set.
  const dependencies=[...evidence.values()].filter(s=>!records.includes(s));
  for(const id of [...new Set(dependencies.map(s=>s.runId).filter(isId))]){
    if(!runs.has(id)){const snap=await getRun(id);if(revs)revs['r:'+id]=runRevOf(snap);runs.set(id,snap.exists?await withLiveLines(id,snap.data()):{});}
    const run=runs.get(id),orders=new Set(dependencies.filter(s=>s.runId===id).flatMap(Readiness.orderIds));
    const archived=run?.lineArchive?await archivedLines(id,{orders}):{lines:{}};
    for(const [key,l] of Object.entries({...archived.lines,...run?.lines}))if(orders.has(String(l.orderId || key.split('_')[0])))lines.set(key,{...l,key,orderId:String(l.orderId || key.split('_')[0])});
    seen.set(id,new Set([...(seen.get(id) || []),...orders]));
  }
  // a sheet that carries one of these orders can carry pieces of other orders whose lines are in another run: its engraving evidence is read there too, or its plain
  // pieces would read as undecided and the sheet as not ready (a failed read leaves them undecided, which holds the order back)
  try{await crossRuns([...new Set(dependencies.filter(s=>!Readiness.cutBefore(s)).flatMap(Readiness.orderIds))]);}catch(e){console.warn('[charmNestLibrary] the runs of the other sheets\' orders could not be read:',e && e.message);}
  /* A piece a person completed by hand (Review → Complete Order, or its QR label printed from Custom Orders) needs no sheet, whatever the run's copy of its line
     says. A run saves its lines when it pools and nests, not when a card is completed: its record can still say 'unmatched', 'held' or 'waiting' (a SKU no
     master has) long after the completion, and used to hold every sheet of the order back for a piece nobody can place (Paul, 5 Oct). The custom order's own
     record (Charm_Custom_Orders, written by the press itself) is the truth: read here, one document each and in batches, for the lines that are on no sheet
     and have no other reason to be skipped (a line the run itself saved as completed by hand is read as well: a Reopen since then makes it a piece again, and
     only the record decides). A line completed by hand is read as such (handDone) by Readiness.orderReports; a reopened one blocks again. The documents read
     are watched by the cheap "unchanged?" read (revs 'c:'), so a completion or a reopen is seen at once. A read that fails leaves those orders unverified. */
  const placed=new Set([...evidence.values()].flatMap(Readiness.idsOf)),hands=new Map(),seenCustom=new Map(),
    unplaced=[...lines.values()].filter(l=>l.state!=='gone' && !(l.poolIds || []).length && !Readiness.copyIds(l,l.key).some(id=>placed.has(id)) && (l.handDone || !(l.noDesign || l.state==='noDesign')) && lineKeyOk(l.key)).slice(0,HAND_MAX);
  const handRead=new Set(unplaced.map(l=>l.key));
  if(unplaced.length){
    try{
      for(let i=0;i<unplaced.length;i+=100){
        const refs=unplaced.slice(i,i+100).map(l=>col(CUSTOM).doc(l.key));
        for(const d of await (tx?tx.getAll(...refs,{fieldMask:HAND_FIELDS}):readDocs(refs,HAND_FIELDS))){
          if(revs && d.id.length<=80)revs['c:'+d.id]=revOf(d);
          const c=d.exists?d.data():null;
          seenCustom.set(d.id,c?{state:c.state,how:c.how}:null);
          if(Readiness.isHand(c))hands.set(d.id,{at:num(c.completedAt),by:str(c.completedBy,80),how:c.how==='button'?'button':'print'});
        }
      }
    }catch(e){console.warn('[charmNestLibrary] the custom orders completed by hand could not be read:',e && e.message);for(const l of unplaced)unverified.add(l.orderId);}
  }
  // (what the page wrote as handDone is only a hint of which lines to read: the server's own record decides, and a line it did not read has none)
  for(const l of lines.values()){
    const h=hands.get(l.key);
    if(h)l.handDone=h;
    else if(l.handDone){delete l.handDone;if(handRead.has(l.key) && l.state==='noDesign')l.state='pulled';}   // (reopened since the run saved it: a piece again)
  }
  // No-design exemptions are explicit in new records; an older committed chain may only name its approved SKU.
  const candidates=[...lines.values()].filter(l=>!l.poolIds?.length && !l.noDesign && ['committed','written','labelled'].includes(l.state));
  if(candidates.length){
    const rules={skus:[],patterns:[]};
    for(const x of await noDesignRows(get)){if(x.sku)rules.skus.push(x.sku);if(x.pattern)rules.patterns.push(x.pattern);}
    await Promise.all(candidates.map(async l=>{
      const line={sku:l.sku,title:l.snap?.title || '',variations:(l.snap?.vars || []).map(v=>{const [name,value]=v.split('␟');return {name,value};})};
      if(OrderRules.isNoDesign(l.sku || line.title,rules) || OrderRules.specialOf(line)?.notCut){l.noDesign=true;return;}
      // A special item completed by hand has its own permanent seal, and is not a missing charm (its record was read above with the lines on no sheet: not read twice).
      const custom=seenCustom.has(l.key)?seenCustom.get(l.key):lineKeyOk(l.key)?await get(col(CUSTOM).doc(l.key)).then(d=>d.exists?d.data():null):null;
      if(custom && custom.state!=='open'){l.noDesign=true;return;}
      if(lineKeyOk(l.key)){
        const saved=await get(db.collection(require('./_charmNestCustomRead').COLL).doc(l.key)),x=saved.exists?saved.data():{};
        if(OrderRules.specialOf(line,{read:x.reads?.[x.latest],decided:x[PREFIX?'decidedSandbox':'decided']})?.notCut)l.noDesign=true;
      }
    }));
  }
  const decisions=Readiness.decisions([...lines.values()]);
  /* CUSTOMPOOL (Paul, 28 Oct 2026: a custom charm on GF Draft 10 read "The words need a decision · Nothing read yet" and its sheet "1 to approve"): a design sent to a sheet from the Charm Editor
     (op_customPiecePut) is no line of any run, so no line decided its engraving and it read as "unknown", holding its sheet back for good. Its engraving IS its design, drawn into its own file; its
     pool row says so (custom, engrave false). Only the pieces no line decides that are named as a custom piece is (op_customPiecePut: <order or CUSTOM-yyyymmdd-n>_<yyyymmdd><nnnn>_<copy>) are read,
     once each per instance: what a pool row says of being custom never changes. A read that fails leaves them unknown, as before. */
  const customAsk=[...new Set([...evidence.values()].flatMap(Readiness.idsOf))].filter(id=>!decisions[id] && CUSTOM_POOL_ID.test(id) && !CUSTOM_PIECES.has(id) && !PLAIN_PIECES.has(id)).slice(0,300);
  if(customAsk.length){
    try{
      for(let i=0;i<customAsk.length;i+=100){
        const refs=customAsk.slice(i,i+100).map(id=>col(POOL).doc(id)),mask={fieldMask:['custom','engrave']};
        for(const d of await (tx?tx.getAll(...refs,mask):db.getAll(...refs,mask)))if(d.exists)((d.get('custom')===true && d.get('engrave')!==true)?CUSTOM_PIECES:PLAIN_PIECES).add(d.id);
      }
    }catch(e){console.warn('[charmNestLibrary] the custom pieces of these sheets could not be read:',e && e.message);}
  }
  /* ENGLIVE (Paul, 17 Nov 2026: "this order had the back engraving approved ... but it still shows it needs fixing, but there's already a seal on it"): a piece's decision is read from the run's saved LINE, which lags the carrying computer's work (the run saves its lines at
     its checkpoints): gold-s5 pieces 4227697405_5286208312_1/_2/_3/_7 read {needed, state:'review', approved:false} for hours while their approved back records were saved on the sheet. The sheet's own back records are approval evidence too: a back record
     of the piece (not withdrawn, not still being saved) approved by a named person makes the piece approved, the line's word being older than it. */
  const backApproved=(s,id)=>{const b=(Array.isArray(s.backPool)?s.backPool:Array.isArray(s.backs)?s.backs:[]).find(r=>r && String(r.poolId)===String(id) && r.face!=='front' && !r.invalidated && !r.pending && r.approvedAt && r.approvedBy);return b||null;};
  for(const s of evidence.values())s.engraving=Object.fromEntries(Readiness.idsOf(s).map(id=>{
    let d=decisions[id] || (CUSTOM_PIECES.has(id)?{needed:false,state:'none',approved:true}:{needed:true,state:'unknown',approved:false});
    return [id,engApprovedByBack(d,backApproved(s,id))];
  }));
  /* An order a person sent to Review holds the sheet it sits on until it is resolved there. The page holds the sheet at once (charm-nest-review-hold.js); the server holds it too where it WRITES
     (a transaction: the laser seal, completing a set, the cut), so an older page or a second computer can never get past it. openReviews() above says which are open. */
  let review=null;
  if(tx && wanted.size){const open=await openReviews(wanted,tx);if(open.size)review=rid=>open.get(String(rid)) || '';}
  const orders=Readiness.orderReports([...lines.values()],[...evidence.values()],review?{review}:undefined);
  // each sheet's own reading of its orders: an order waits only for its OTHER pieces (Readiness.forSheet), never for a piece on this very sheet, and (round 7)
  // never for a not-ready sheet of the sheet's OWN set: a set advances as one, that wait is the set's (Readiness.setGate), not the order's. An order split across sets still waits.
  for(const s of records)s.orderReadiness=Object.fromEntries(Readiness.orderIds(s).map(id=>[id,(!unverified.has(id) && Readiness.forSheet(orders[id],s.id || s.sheetId,Readiness.setOf(s),s.metal)) || {ready:false,why:'Order readiness has not been verified'}]));
  return records;
}

/* A run's record is one document and used to fill up with every line the run ever took. The page now moves the lines of
   an order the run is done with to the run's line archive (op_runArchive) and leaves them out of the record, which then
   says so (lineArchive). Whoever still wants such a line reads the archive under the record: the record's lines are
   newer and win, and a later part wins over an earlier one for the same line. A record without lineArchive is read as
   it always was.
   An archive grows for as long as the run stays open, so no reader reads all of it to answer about a few orders: each
   part lists its lines (keys) and orders, and carries its copies' engraving decisions (decisions), and a reader reads
   the few parts that hold what it asks for, and only the fields it needs. */
/* ENGLABEL (Paul, 17 Nov 2026: "they are approved but the sheet says they are not"; checked on the live Silver Set-3 Sheet-1: 22 pieces whose approved back is saved still read {needed, state:'review', approved:true}): a run's saved line can say approved:true and still
   carry the state 'review' it was made in. ENGLIVE (above) only read the sheet's own approved back where the line said approved was NOT true, so those pieces kept the word "review" for good. A piece whose saved back record is approved by a named person (b, from
   backApproved: not withdrawn, not still being saved) is approved whatever state its line still names, unless the line says there is nothing to engrave. Pure: (decision, back record or null) -> decision. */
function engApprovedByBack(d, b) {
  if (!d || !b || (d.needed === false && d.state === 'none')) return d;
  if (d.approved === true && d.state !== 'review') return d;
  return { ...d, needed: true, state: 'approved', approved: true, approvedBy: str(b.approvedBy, 80), approvedAt: num(b.approvedAt), fromBack: true };
}
const partOrder = (a, b) => num(a.at) - num(b.at) || num(a.seq) - num(b.seq) || String(a.id).localeCompare(String(b.id));
const lineOfCopy = poolId => { const s = String(poolId), i = s.lastIndexOf("_"); return i > 0 ? s.slice(0, i) : s; };
const decisionsByLine = lines => Object.fromEntries(Object.keys(lines || {}).map(k => [k, Readiness.decisions([lines[k] || {}])]));
function mergeParts(parts, orders) {
  const lines = {};
  for (const p of parts.slice().sort(partOrder)) {
    let part = null; try { part = JSON.parse(p.json || "{}"); } catch (_) { continue; }
    for (const [k, l] of Object.entries(part || {})) if (!orders || orders.has(String(l && l.orderId))) lines[k] = l;
  }
  return lines;
}
/* A part of a run's lines (Charm_Nest_Run_Live, Charm_Nest_Run_Lines) is named by its content (…~sha256 of its JSON text): the text of a part
   of one name never changes, and it is most of a run's bytes (a part holds up to 900 KB). A function instance keeps the text it has read
   (48 MB at most, the least used first out), so the Library's full read of a run — made again whenever anything it watches changed, by every
   open page — reads a part once per instance and not once per call. What can change (an archive part's at and seq) is always read. */
const PART_KEEP_BYTES = process.env.CHARM_NEST_PARTS_KEEP === "0" ? 0 : 48e6, partKeep = new Map();
let partKeepBytes = 0;
const partKey = (coll, id) => PREFIX + coll + "|" + id;
function partKept(coll, id) { const k = partKey(coll, id), v = partKeep.get(k); if (v !== undefined) { partKeep.delete(k); partKeep.set(k, v); } return v; }
function keepPart(coll, id, json) {
  const k = partKey(coll, id); if (typeof json !== "string" || !json || json.length > PART_KEEP_BYTES / 4 || partKeep.has(k)) return;
  partKeep.set(k, json); partKeepBytes += json.length;
  while (partKeepBytes > PART_KEEP_BYTES && partKeep.size) { const [first, v] = partKeep.entries().next().value; partKeep.delete(first); partKeepBytes -= v.length; }
}
/* DOCSKEPT (Paul, 9 Dec 2026: "Investigate and fix all issues"; READMETER 9 Dec 14h: 4.6 GB in the hour, laserStatus ~1 GB of it and listSheets ~0.7 GB): a person's
   approval, a hand move or a nest writes ONE sheet, and every open Library then takes a full answer, whose sheets (~31 KB each with LASER_SHEET), sets and runs (~32 KB
   each with RUNMASK) were all sent again for the one that changed. The same two parts as CHANGEDONLY (_charmNestRunSheets.js) for the drive: the documents are read for
   their update times first (one tiny field each), and whole (with the caller's mask) only when the time is not the one this function instance already holds for that
   document and mask. The copy kept is what Firestore holds now (its update time says so), the documents counted are the same, the answer is the same; only the bytes of
   what nobody wrote are not sent again. A snapshot with no update time, or CHARM_NEST_DOCS_KEEP=0, reads exactly as before. 24 MB at most (as JSON), the least used first out. */
const DOC_KEEP_BYTES = process.env.CHARM_NEST_DOCS_KEEP === "0" ? 0 : 24e6, docKeep = new Map(), docKeepStats = { asked: 0, kept: 0, read: 0 };
let docKeepBytes = 0;
const docKeyOf = (ref, mk) => ref.path + "|" + mk;
function keepDoc(k, snap) {
  if (!DOC_KEEP_BYTES || !snap || !snap.exists || !snap.updateTime) return;
  let size = 0; try { size = JSON.stringify(snap.data() || {}).length + 64; } catch (_) { return; }
  if (size > DOC_KEEP_BYTES / 8) return;
  const was = docKeep.get(k); if (was) { docKeep.delete(k); docKeepBytes -= was.size; }
  docKeep.set(k, { t: revOf(snap), snap, size }); docKeepBytes += size;
  while (docKeepBytes > DOC_KEEP_BYTES && docKeep.size) { const [first, v] = docKeep.entries().next().value; docKeep.delete(first); docKeepBytes -= v.size; }
}
/* CHANGEFEED (Paul, 9 Dec 2026: "cut that bill in half … marginal effects on how it functions and how real time it is"): once the write stamps are trusted (_writeStamp.js,
   _charmNestFeed.js), the reads below ask Firestore only what was written or deleted since this instance's last look, instead of one read per document every time: a laserStatus
   answer and its probe, a list's sheets, sets and runs, the pool rows, readiness's lookups. The same snapshots in the same order, as fresh (every answer starts with its own look).
   Until the stamps are trusted, or with CHARM_NEST_FEED=0, every read is exactly as before. Outside a transaction only: a transaction reads as it always did. */
const Feed = typeof require === "function" ? require("./_charmNestFeed") : null;   // (null where this file's functions are run on their own, as some tests run them: every read below is then the plain one)
/** db.getAll(...refs, { fieldMask }) through the feed: the same snapshots in the same order, or null when the feed is not on (the caller reads as before). */
async function getAllFeed(refs, mask = null) {
  if (!Feed || !refs.length || !(await Feed.on(db))) return null;
  const by = new Map();
  for (let i = 0; i < refs.length; i++) { const c = refs[i] && refs[i].parent && refs[i].parent.path; if (!c || c.includes("/")) return null; if (!by.has(c)) by.set(c, []); by.get(c).push(i); }
  const out = new Array(refs.length);
  await Promise.all([...by].map(async ([c, idx]) => { const got = await Feed.docsByIds(db, c, idx.map(i => refs[i].id), mask ? { fieldMask: mask } : {}); idx.forEach((i, n) => { out[i] = got[n]; }); }));
  return out;
}
/** db.getAll(...refs, { fieldMask: mask }) outside a transaction, a hundred at a time: through the feed when it is on, as before when not. */
async function readDocs(refs, mask = null) {
  const fed = await getAllFeed(refs, mask); if (fed) return fed;
  const out = [];
  for (let i = 0; i < refs.length; i += 100) out.push(...(await db.getAll(...refs.slice(i, i + 100), ...(mask ? [{ fieldMask: mask }] : []))));
  return out;
}
/** q.get() outside a transaction, answered again from what this instance got for the same query (key) while nothing in its collection was written or deleted since (Feed.queryKept). */
const collName = name => (SANDBOXED.has(name) ? PREFIX + name : name);   // (the name col() opens, without opening it)
const keptQuery = (name, key, q, spec) => (Feed ? Feed.queryKept(db, collName(name), key, () => q.get(), spec) : q.get());
/* KEPTCHUNKS (Paul, 11 Dec 2026: "we already cut everything down"): an array-contains-any read asks 15 or 30 values a query, and a kept answer (CHANGEFEED, KEPTPATCH) is found
   again only by the very same values. Grouped by what each call asked, the groups were new at nearly every call (the Library's sheet list asks the orders of the rows that changed,
   a different handful each time), and 400,000 archive parts an hour were read again (11 Dec, 11 AM: 27% of every read). Each value now joins a group of this instance once, and
   keeps it: the groups only grow at their end, so a call asks the same queries as the last one that wanted those values, and the kept answers (each look brings them up to date)
   serve it. A value of another group asked with them costs nothing: its answer is in the same kept documents. */
const CHUNK_VALUES_MAX = 20000, chunkSets = new Map();
function keptChunks(name, values, size) {
  let r = chunkSets.get(name);
  if (!r || r.of.size > CHUNK_VALUES_MAX) chunkSets.set(name, r = { of: new Map(), list: [] });
  const want = new Set();
  for (const v of values) {
    const k = typeof v + ":" + v; let i = r.of.get(k);
    if (i === undefined) { if (!r.list.length || r.list[r.list.length - 1].length >= size) r.list.push([]); i = r.list.length - 1; r.list[i].push(v); r.of.set(k, i); }
    want.add(i);
  }
  return [...want].sort((a, b) => a - b).map(i => r.list[i].slice());
}
/** db.getAll(...refs, { fieldMask: mask }) (mask null: whole documents), the same snapshots in the same order, a hundred at a time; a document whose update time is the one
    this instance holds for it is not sent again. Outside a transaction only. */
async function getAllKept(refs, mask = null) {
  { const fed = await getAllFeed(refs, mask); if (fed) return fed; }   // (CHANGEFEED)
  const out = [], opt = mask ? [{ fieldMask: mask }] : [], mk = mask ? mask.join(",") : "*";
  for (let i = 0; i < refs.length; i += 100) {
    const part = refs.slice(i, i + 100);
    if (!DOC_KEEP_BYTES) { out.push(...(await db.getAll(...part, ...opt))); continue; }
    if (!part.some(r => docKeep.has(docKeyOf(r, mk)))) { const read = await db.getAll(...part, ...opt); read.forEach((s, n) => keepDoc(docKeyOf(part[n], mk), s)); out.push(...read); continue; }   // (none held: read as before, one call, and kept)
    const heads = await db.getAll(...part, { fieldMask: ["updatedAt"] });
    if (heads.length !== part.length || heads.some(h => h && h.exists && !h.updateTime)) { out.push(...(await db.getAll(...part, ...opt))); continue; }   // (no update time to compare: as before)
    const got = new Array(part.length), want = [];
    heads.forEach((h, j) => {
      if (!h || !h.exists) { got[j] = h; return; }   // (gone: the head says so, as the plain read would)
      const k = docKeyOf(part[j], mk), c = docKeep.get(k);
      if (c && c.t === revOf(h)) { docKeep.delete(k); docKeep.set(k, c); got[j] = c.snap; } else want.push(j);
    });
    docKeepStats.asked += part.length; docKeepStats.read += want.length; docKeepStats.kept += part.length - want.length;
    if (want.length) { const read = await db.getAll(...want.map(j => part[j]), ...opt); read.forEach((s, n) => { got[want[n]] = s; keepDoc(docKeyOf(part[want[n]], mk), s); }); }
    out.push(...got);
  }
  return out;
}
/** The archive parts at refs, as { id, …fields of mask }: a part whose text this instance holds is read without it. */
async function readRunParts(refs, mask) {
  const wantJson = mask.includes("json"), rest = mask.filter(f => f !== "json"), kept = new Map(), out = [];
  const cheap = [], whole = [];
  for (const r of refs) { const j = wantJson ? partKept(RUN_LINES, r.id) : undefined; if (j !== undefined) { kept.set(r.id, j); cheap.push(r); } else whole.push(r); }
  for (let i = 0; i < whole.length; i += 100) for (const d of await db.getAll(...whole.slice(i, i + 100), { fieldMask: mask })) if (d.exists) { const x = d.data(); if (wantJson) keepPart(RUN_LINES, d.id, x.json); out.push({ id: d.id, ...x }); }
  for (const d of await readDocs(cheap, rest)) if (d.exists) out.push({ id: d.id, ...d.data(), json: kept.get(d.id) });
  return out;
}
/** A run's archive parts with the fields named (and at, seq), oldest first: every part, or — given [field, values] —
    those whose list (keys or orders) names a value, found 30 values to a query (50 queries at a time) and each part
    then read once. */
async function partsOfRun(runId, fields, want = null) {
  const mask = [...new Set(["at", "seq", ...fields])];
  if (!want) return (Feed ? await Feed.docsWhere(db, collName(RUN_LINES), [["runId", runId]], { select: mask }) : (await col(RUN_LINES).where("runId", "==", runId).select(...mask).get()).docs).map(d => ({ id: d.id, ...d.data() })).sort(partOrder);   // (CHANGEFEED)
  const [field, values] = want, refs = new Map(), parts = [];
  const groups = Feed && values.length && await Feed.on(db) ? keptChunks("parts|" + field + "|" + PREFIX, values, 30) : [];   // (KEPTCHUNKS: the groups each value joined first)
  if (!groups.length) for (let i = 0; i < values.length; i += 30) groups.push(values.slice(i, i + 30));
  for (let i = 0; i < groups.length; i += 50) {
    const snaps = await Promise.all(groups.slice(i, i + 50).map(g => keptQuery(RUN_LINES, "parts|" + field + "|" + JSON.stringify(g), col(RUN_LINES).where(field, "array-contains-any", g).select("runId"), { field, any: g, select: ["runId"] })));   // (CHANGEFEED; KEPTPATCH)
    for (const s of snaps) for (const d of s.docs) if (d.data().runId === runId) refs.set(d.id, d.ref);
  }
  parts.push(...await readRunParts([...refs.values()], mask));
  return parts.sort(partOrder);
}
/** Archived lines for a reader that shows them: those of the orders named, or the newest maxBytes of them (always the
    newest part; a reply is at most 6 MB), then truncated says some were left out. */
async function archivedLines(runId, { orders = null, maxBytes = 1000000 } = {}) {
  if (orders) return { lines: mergeParts(await partsOfRun(runId, ["json"], ["orders", [...orders]]), orders), truncated: false };
  const all = await partsOfRun(runId, ["bytes"]);
  let total = 0, from = all.length;
  while (from > 0 && (from === all.length || total + num(all[from - 1].bytes) <= maxBytes)) total += num(all[--from].bytes);
  const parts = await readRunParts(all.slice(from).map(p => col(RUN_LINES).doc(p.id)), ["json", "at", "seq"]);
  return { lines: mergeParts(parts), truncated: from > 0 };
}
/* A run's orders still in progress were kept in its record as fields, some sixty index entries a line, and one document
   holds 40,000: a run that took every open order (541 lines, 24 Sep) was 76% full before it had placed a charm, and a
   run fills and stops at about 700. They are now kept beside the record as JSON text (two index entries a part), in
   parts of at most 900 KB named by their content (Charm_Nest_Run_Live), which the record lists (liveLines). op_runPut
   writes a save's new parts, the record and the removal of the parts it replaced in one transaction. A record written
   before holds its lines itself and is read as it always was. */
const LIVE_PART_BYTES = 900000;
function liveParts(runId, lines) {
  const parts = []; let cur = {}, n = 0, size = 2;
  // in key order, so a save that changes a few lines rewrites only the parts that hold them
  for (const k of Object.keys(lines).sort()) {
    if (lines[k] === undefined) continue;
    const add = Buffer.byteLength(JSON.stringify(k)) + Buffer.byteLength(JSON.stringify(lines[k])) + 2;
    if (n && size + add > LIVE_PART_BYTES) { parts.push(cur); cur = {}; n = 0; size = 2; }
    cur[k] = lines[k]; n++; size += add;
  }
  if (n) parts.push(cur);
  return parts.map((p, seq) => { const json = JSON.stringify(p); return { id: `${runId}~${require("crypto").createHash("sha256").update(json).digest("hex").slice(0, 40)}`, json, bytes: Buffer.byteLength(json), lines: Object.keys(p).length, seq }; });
}
/** A run's record with the lines of its orders still in progress in lines: its own (a record written before they moved
    out), or its live parts'. A part is missing only when a newer save replaced it after this record was read: the newer
    record is read then, with its parts. */
async function withLiveLines(runId, run) {
  for (let tries = 0; run && run.liveLines && Array.isArray(run.liveLines.ids) && isId(runId); tries++) {
    const ids = run.liveLines.ids, texts = new Map(), need = [];
    for (const x of ids) { const j = partKept(RUN_LIVE, x); if (j !== undefined) texts.set(x, j); else need.push(x); }   // (a part of one name never changes: see keepPart)
    const docs = need.length ? await db.getAll(...need.map(x => col(RUN_LIVE).doc(x))) : [];
    if (tries < 3 && docs.some(d => !d.exists)) { const s = await col(RUNS).doc(runId).get(); run = s.exists ? s.data() : null; continue; }
    for (const d of docs) if (d.exists) { const j = d.data().json; keepPart(RUN_LIVE, d.id, j); texts.set(d.id, j); }
    const lines = {};
    for (const x of ids) if (texts.has(x)) { try { Object.assign(lines, JSON.parse(texts.get(x) || "{}")); } catch (_) { /* unreadable: its lines are left out */ } }
    return Object.assign({}, run, { lines });
  }
  return run;
}
/** withLiveLines for many runs, a few at a time: only a run with lines in progress reads anything. */
async function eachWithLiveLines(runs) {
  const want = runs.filter(r => r && r.liveLines && Array.isArray(r.liveLines.ids) && r.liveLines.ids.length && !r.lines);
  for (let i = 0; i < want.length; i += 20) await Promise.all(want.slice(i, i + 20).map(async r => { r.lines = ((await withLiveLines(r.runId, r)) || {}).lines || {}; }));
}
/** The engraving decisions of a run's copies: its record's lines', and — for the copies asked for (poolIds) that those
    do not decide — the archive's, read from the parts holding those copies' lines, or from every part when the run has
    fewer parts than that takes queries. The record's lines are newer than any part and win; a later part wins over an
    earlier one. A part decided under another readiness policy (DECISIONS_VERSION) is decided again from its lines. */
async function decisionsOfRun(runId, run, poolIds = null) {
  if (run && run.liveLines && !run.lines) run = await withLiveLines(runId, run);
  const lines = (run && run.lines) || {}, live = Readiness.decisions(Object.values(lines));
  if (!run || !run.lineArchive || !isId(runId)) return live;
  let keys = null;
  if (poolIds) { keys = [...new Set(poolIds.filter(id => !live[id]).map(lineOfCopy))].filter(k => !lines[k]); if (!keys.length) return live; }
  const ask = keys && keys.length <= 30 * num(run.lineArchive.parts) ? ["keys", keys] : null, byLine = {}, out = {};
  const parts = await partsOfRun(runId, ["decisions", "decisionsVersion"], ask), stale = parts.filter(p => p.decisionsVersion !== DECISIONS_VERSION), again = new Map();
  for (let i = 0; i < stale.length; i += 100) for (const d of await db.getAll(...stale.slice(i, i + 100).map(p => col(RUN_LINES).doc(p.id)), { fieldMask: ["json"] })) { try { if (d.exists) again.set(d.id, decisionsByLine(JSON.parse(d.data().json || "{}"))); } catch (_) { /* unreadable: its copies stay undecided */ } }
  for (const p of parts) {
    let d = again.get(p.id) || null;
    if (!d && p.decisionsVersion === DECISIONS_VERSION) { try { d = JSON.parse(p.decisions || "{}"); } catch (_) { d = null; } }
    if (d) Object.assign(byLine, d);
  }
  for (const [k, d] of Object.entries(byLine)) if (!lines[k]) Object.assign(out, d);
  return Object.assign(out, live);
}
/* ── The Library's live read (Paul, 3 Oct 04:47: "real-time", and what is still remaining for a sheet or a set). laserStatus
   with recordSeals !== true is a pure read: it reads sheet, set, run, archive and rule documents and writes none (the only
   writes in this operation are recordProcessReadiness, behind recordSeals === true, which the Library's slow check asks
   for and its fast reads never do). A full answer is heavy, though (whole sheet records, the runs' lines, the archive), so
   a reader that wants to follow the cloud every few seconds asks for the answer's revisions (wantRevs) and sends them back
   (ifRevs) with its next read: the documents the answer was made from are then read for their update times alone, and
   when none is newer the answer is just { unchanged: true } and nothing is read or worked out again. A document's update
   time changes with every write to it, whoever made it, so this cannot miss a change in a document it watches. It watches
   the sheets and sets asked for, a set's other sheets, the runs of those sheets and the other sheets that carry their
   orders, and the custom order record of each line of those orders that is on no sheet (a Complete Order or a Reopen of a
   piece done by hand is seen at once: 'c:' keys, one small document each, at most HAND_MAX); the learned no-design rules and a
   hand-completed special item of a line that has a sheet are not watched (the Library's slow check reads them). ── */
const revOf = snap => (snap && snap.exists && snap.updateTime ? `${snap.updateTime.seconds}.${snap.updateTime.nanoseconds}` : "0");
const REV_KEY = /^[strc]:[\w\-]{4,80}$/, MAX_REVS = 900;   // (c: a custom order completed by hand that the answer was made from: HAND_MAX at most)
/** The number of documents read when nothing a laserStatus answer was made from (revs) is newer, 0 when something is. */
async function laserUnchanged(sheetIds, setIds, revs) {
  const keys = Object.keys(revs || {});
  if (!keys.length || keys.length > MAX_REVS || !keys.every(k => REV_KEY.test(k))) return 0;
  const asked = [...new Set((sheetIds || []).filter(isId))].map(id => "s:" + id).concat([...new Set([].concat(setIds || []).filter(isId))].map(id => "t:" + id));
  if (!asked.length || !asked.every(k => Object.prototype.hasOwnProperty.call(revs, k))) return 0;   // (a card not read before: read in full)
  const coll = { s: SHEETS, t: SETS, r: RUNS, c: CUSTOM }, refs = keys.map(k => col(coll[k[0]]).doc(k.slice(2)));
  let heads = await getAllFeed(refs, ["updatedAt"]);   // (CHANGEFEED: the documents' update times without a read each)
  if (!heads) {
    const parts = []; for (let i = 0; i < refs.length; i += 100) parts.push(refs.slice(i, i + 100));
    heads = [].concat(...(await Promise.all(parts.map(part => db.getAll(...part, { fieldMask: ["updatedAt"] })))));
  }
  // (RUNREV: a run whose update time moved counts as unchanged when what the answer takes of it has the same signature: known on this instance for that update time
  //  (its last full answer or probe), or held here (DOCSKEPT) at that time, or else read: RUN_READY_FIELDS, one read each, kept for the full answer that may follow)
  const again = [], mk = RUN_READY_FIELDS.join(",");
  for (let i = 0; i < keys.length; i++) {
    const was = String(revs[keys[i]]), sig = keys[i][0] === "r" ? revSig(was) : null, now = revOf(heads[i]);
    if (now === (sig !== null ? revTime(was) : was)) continue;
    if (sig === null || now === "0") return 0;
    const known = runSigKept.get(refs[i].path + "|" + now);
    if (known !== undefined) { if (known !== sig) return 0; continue; }
    again.push(i);
  }
  if (!again.length) return keys.length;
  const got = new Map(), want = [];
  for (const i of again) { const c = DOC_KEEP_BYTES ? docKeep.get(docKeyOf(refs[i], mk)) : null; if (c && c.t === revOf(heads[i])) got.set(i, c.snap); else want.push(i); }
  if (want.length) (await readDocs(want.map(i => refs[i]), RUN_READY_FIELDS)).forEach((s, n) => { got.set(want[n], s); keepDoc(docKeyOf(refs[want[n]], mk), s); });
  for (const i of again) { const s = got.get(i); if (!s || !s.exists || runSigOf(s, refs[i].path) !== revSig(String(revs[keys[i]]))) return 0; }
  return keys.length + want.length;
}
/* ── The Library's revision (Paul, 7 Oct: the Google Cloud bill, and "real time" for a Complete Order or a Print QR Label). What a
   reader costs must follow what CHANGES, not the clock. One tiny document, Charm_Nest_Rev/library, is written (n + 1) after every
   write that changes what laserStatus is made from (REV_OPS: the Library's sheet, set, run and custom-order writes, the page's own nudge list less the pool rows, which no
   laserStatus answer reads and which a nesting run writes by the hundred; and a seal
   pass that wrote); its update time is the revision. A reader that sends the revision of its last answer (ifRev) is answered
   { unchanged: true } from ONE document read when the revision has not moved. When it moved, the documents the answer was made
   from are probed as before (ifRevs: their update times) and only a change in THOSE costs a full answer; the probe says so
   (via: 'docs') so a reader in a shop where the revision always moves for someone else's work can stop asking it (the page's guard).
   The revision is read BEFORE anything it stands for: a write that lands during the answer moves it past the answer's, and the
   next read finds out (never stale, at worst one read too many). A reader sets `verify` now and then to skip the shortcut and probe
   the documents themselves: the safety net for a write that did not move the revision. The slow check that records seals asks the
   same way (ifRev of its own last pass, for the same cards), because a pass that finds nothing new reads and writes nothing. ── */
const REV = "Charm_Nest_Rev", REV_DOC = "library";   // (beside the placement counter, Charm_Nest_Rev/placement; the sandbox's own two are in Sandbox_Order_Rev, see SB_REV_COLL)
// (the sandbox-only ops are not here: they write Sandbox_ records only, whatever the request says, so not even a sandbox request without its flag moves the production counter)
const REV_OPS = new Set(["sheetKeepInSet", "backPut", "backInvalidate", "setAllocate", "setUpdate", "runPut", "runArchive", "laserDone", "putSheet", "deleteSheet", "restoreSheet", "archiveEmptySheet", "roseRecordCut", "roseTakeOff", "roseReopen", "roseClaim", "roseRelease", "partialClaim", "partialRelease", "flowApply", "customDecide", "customPut", "customReopen", "customDelete", "customSheetPut", "cancelPut", "cancelRestore", "noDesignPut", "noDesignDelete", "sheetPdf", "cancelSweep", "purgeHistory", "manualClaim"]);
/* COST (Oct 2026): WHAT moved, beside THAT something moved. The revision moved for every write in REV_OPS, and a nesting run writes runPut every few
   seconds: every Library on screen then probed every document of its answer (one read each, ~59 for a screen of cards) at each beat, for a write to some
   other run. The revision document now also keeps which documents the recent writes touched: changed {'s:<sheet>' | 't:<set>' | 'r:<run>' | 'c:<custom
   order>': n}, n being the count of the write that touched it last, at most REV_CAP of them (the oldest dropped; floor is the highest n dropped). The
   revision a reader holds names its count ('<update time>-<n>'), so a reader whose revision moved asks the list (one more read) whether any document ITS
   answer was made of (its ifRevs' keys) was touched since: none, and the answer is { unchanged } for two reads. A write that does not say what it
   touched (revTouch: the ops that do) is '*'; a '*' since the reader's count, a reader older than floor, or a count that moved without its list (mapN:
   an older instance's plain +1, or a list that could not be written) sends the reader to the documents themselves, as before. */
const REV_CAP = 1000, REV_TOUCHED = Symbol("revTouched");   // (FEED, 28 Oct 2026: 200 → 1,000 names, about 40 KB: the changes feed below names pool rows, cancels, timelines, designs and the learned maps too)
/* FEED (Paul, 28 Oct 2026: "every press and every window to feel like a native app, and fewer cloud calls"; plan: the local-first design, phase 2, one
   changes feed per computer). The same list now names what the page's other surfaces are made of, so ONE question, op changes below, tells a computer
   everything that moved since its last answer and each surface reads only what concerns it (charm-nest-sync-worker.js):
     p:<order>   its pool rows, or where its pieces are (poolPut, poolUpdate, putSheet: the orders of the sheet saved)
     x:<order>   its cancel record (cancelPut, cancelRestore, sandboxCancel, cancelFates; cancelSweep is x:*)
     o:<order>   its timeline (timelineAdd, and every event an op records: stamp)
     m:index     the master designs' index (the master ops)
     a:aliases · a:options · a:nodesign   the learned maps
   '<kind>:*' says "some of this kind, not known which" (an op that may move placements and names no order is p:*, as the placement counter moves for it);
   '*' stays "not known at all". The Library's readers ask about their own kinds only (revQuiet, localAsk): a pool row moving costs them one read more, never
   a full answer. One bumpRev per op, with every name it touched. */
const FEED_KEY = /^(?:[strcpxomadgw]:(?:[\w\-]{4,80}|\*)|\*)$/;   // (CLOUDWORLD, Paul 20 Nov 2026: w:world, the cloud world was built again: _charmNestWorld.js)
   // (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud" / "Make Firebase and Etsy cheaper without losing any real-time function"): g:<name> a shared store (op_sharePut) or the Nest tray (g:tray)
let FEED_TOUCHED = new Set(), PLACE_QUIET = false;   // (PLACE_QUIET, OUTBOX: this request wrote nothing a placement answer reads: a sheet's own field patch, op_putSheet)   // (names touched by code that has no request body at hand, stamp's events: emptied at every request, as DONE_TOUCH)
const feedTouch = keys => { for (const k of keys || []) if (FEED_KEY.test(String(k))) FEED_TOUCHED.add(String(k)); };
/** The orders of pool ids ("rid_tid_copy") and receipt ids, named p:<order> (at most 300; more is p:*). */
function feedOrders(b, lists, kind) {
  const ids = new Set();
  for (const l of lists) for (const x of Array.isArray(l) ? l : []) { const m = /^(\d{4,30})(?:_|$)/.exec(String(x == null ? "" : x)); if (m) ids.add(m[1]); }
  revTouch(b, ids.size > 300 ? [(kind || "p") + ":*"] : [...ids].map(id => (kind || "p") + ":" + id));
}
const revName = s => (s && s.exists ? `${revOf(s)}-${num((s.data() || {}).n)}` : "0");
/* COST (Oct 2026): the sandbox keeps the same two counters (this revision and the placement gen below) in Sandbox_Order_Rev, a family its reset wipes (charm-nest-sandbox-families.js),
   under names no order id can have. Without them every beat of a sandbox page read one document per card of its Library (~60) and every tick of its placement feed all the pieces and
   sheets of the orders on screen (~175 reads, ~115 KB), whether anything had changed or not. After a reset the documents are gone and every reader asks in full once. */
const SB_REV_COLL = "Order_Rev", SB_REV_LIB = "_library", SB_REV_PLACE = "_placement";
const revRef = () => (PREFIX ? db.collection(PREFIX + SB_REV_COLL).doc(SB_REV_LIB) : db.collection(REV).doc(REV_DOC));
/** The Library's revision now ('<update time>-<n>'), "0" before the first write, null when it cannot be read (the reader then asks in full). */
async function readRev() {
  try { const [s] = await db.getAll(revRef(), { fieldMask: ["n"] }); return revName(s); } catch (e) { console.warn("[charmNestLibrary] revision not read:", e && e.message); return null; }
}
/** The revision with its list of what the recent writes touched (the second read: only for a reader whose revision moved). */
async function readRevList() {
  try { const [s] = await db.getAll(revRef(), { fieldMask: ["n", "mapN", "floor", "changed"] }); return { rev: revName(s), doc: s.exists ? s.data() || {} : null }; } catch (e) { console.warn("[charmNestLibrary] revision list not read:", e && e.message); return null; }
}
/** True when the list says that no document named in keys was written after the revision `since` (one this reader holds); false when it cannot say. */
function revQuiet(doc, since, keys) {
  const m = /-(\d+)$/.exec(String(since || "")), n = m ? +m[1] : 0;
  if (!doc || !(n > 0) || n > num(doc.n) || num(doc.mapN) !== num(doc.n) || n < num(doc.floor) || !doc.changed || typeof doc.changed !== "object") return false;
  if (num(doc.changed["*"]) > n) return false;
  for (const k of keys) if (num(doc.changed[k]) > n || num(doc.changed[String(k)[0] + ":*"]) > n) return false;   // (FEED: 'c:*', some custom record, is any of them)
  return true;
}
/** FEED: true when nothing of these kinds (and nothing unknown) was written after the revision `since`: a list the Library reads, whose rows are not
    known before it is read, asks it this way (localAsk). */
function revQuietKinds(doc, since, kinds) {
  if (!revQuiet(doc, since, [])) return false;
  const m = /-(\d+)$/.exec(String(since || "")), n = m ? +m[1] : 0;
  for (const [k, v] of Object.entries(doc.changed)) if (num(v) > n && kinds.includes(k[0])) return false;
  return true;
}
/** An op says which documents the Library reads it wrote (keys as laserStatus' revs name them; none: it wrote none). An op in REV_OPS that says nothing is '*'. */
function revTouch(b, keys) { if (!b || typeof b !== "object") return; const t = b[REV_TOUCHED] || (b[REV_TOUCHED] = new Set()); for (const k of keys || []) t.add(FEED_KEY.test(String(k)) ? String(k) : "*"); }   // (a key no reader's revs can name is "not known")
/** Something the Library reads was written: move the revision, and note what (keys; null: not known, '*'; an empty list moves nothing). One read and one
    write (a transaction: the list is the count's); a failure falls back to the plain +1, which readers take as "not known" (mapN), and their probe of the documents is the net. */
/* FEED shards (28 Oct 2026: Firestore keeps about one sustained write a second on ONE document, and a busy shop hour (nesting runs, scans, Hold / Release,
   label prints) writes more than that). The names are kept in four documents by kind, each with its own count and list, so each takes only its own share:
     lib   s: t: r: c: and '*'   the Library's revision itself (revRef: what laserStatus and the Library's lists read, exactly as before)
     p     p:                    where pieces are (pool rows, sheets saved: the busiest)
     o     o:                    the order timelines (timelineAdd, the events an op records)
     x     x: m: a:              cancels, the master index, the learned maps (rare)
   An op's one bumpRev writes the shards its names fall in, side by side; op changes reads all four in one getAll. A shard that could not be written is
   best-effort, never the person's write (feedBump): its readers are sent to their own question for that kind (<kind>:*), as a count that moved without
   its list says, or, lost altogether, at the ten-minute check. */
const FEED_SHARDS = [{ id: "lib", kinds: ["*"] }, { id: "p", kinds: ["p"] }, { id: "o", kinds: ["o"] }, { id: "x", kinds: ["x", "m", "a", "g", "w"] }];
const SHARD_CAP = { lib: REV_CAP, p: 1000, o: 1000, x: 300 };
const shardOf = k => (k === "*" || "strc".includes(k[0]) ? "lib" : k[0] === "p" ? "p" : k[0] === "o" ? "o" : "x");
const shardRef = id => (id === "lib" ? revRef() : PREFIX ? db.collection(PREFIX + SB_REV_COLL).doc("_feed_" + id) : db.collection(REV).doc("feed-" + id));   // (the sandbox's in Sandbox_Order_Rev, a family its reset wipes)
const feedStats = { bumps: 0, retried: 0, fallbacks: 0, lost: 0, slow: 0, shards: {} };   // (FEED: the contention test reads them, tests/perf/server-scale.cjs)
async function bumpRev(keys) {
  const list = keys == null ? ["*"] : [...keys];
  if (!list.length) return;
  const by = new Map();
  for (const k of list) { const id = shardOf(String(k)); if (!by.has(id)) by.set(id, []); by.get(id).push(k); }
  feedStats.bumps++;
  const prefix = PREFIX;   // (PUSH: this request's world, taken before any wait)
  const counts = await Promise.all([...by].map(([id, names]) => bumpShard(id, names, 0)));
  // PUSH (Paul, 28 Oct 2026: "a change made on one computer to appear on the others at once, with no idle polling"): the counter the other computers listen to moves AFTER the shards
  // (what they then ask the feed finds the names there): one write for every nudge waiting, awaited here (an instance freezes after its answer), best-effort and bounded like this bump (_charmNestPush.js)
  await Push.nudge(db, FV, prefix);
  return Object.fromEntries([...by.keys()].map((id, i) => [id, counts[i]]).filter(([, n]) => n > 0));   // (each shard's count after this op's names, where its list was written)
}
const FEED_LOST = new Set();   // (shards whose names this instance could not write at all: its next write there says so, floor = its count, so no reader takes the gap for quiet)
async function bumpShard(id, list, tries) {
  const ref = shardRef(id), cap = SHARD_CAP[id] || REV_CAP, lostKey = PREFIX + id;
  feedStats.shards[id] = (feedStats.shards[id] || 0) + (tries ? 0 : 1);
  try {
    return await db.runTransaction(async tx => {
      const s = await tx.get(ref), d = s.exists ? s.data() || {} : {}, was = num(d.n), kept = num(d.mapN) === was && !!d.changed && typeof d.changed === "object";
      const n = was + 1, changed = kept ? Object.assign({}, d.changed) : {};
      let floor = kept ? num(d.floor) : was;   // (a count that moved without its list: everything up to it is unknown)
      for (const k of list) changed[k] = n;
      const names = Object.keys(changed);
      if (names.length > cap) { names.sort((a, c) => num(changed[c]) - num(changed[a])); for (const k of names.slice(cap)) { floor = Math.max(floor, num(changed[k])); delete changed[k]; } }
      if (FEED_LOST.has(lostKey)) floor = n;   // (names were lost before this one: a reader from before it asks its own question, <kind>:*)
      tx.set(ref, { n, mapN: n, floor, changed, at: Date.now() });
      return n;
    }).then(n => { FEED_LOST.delete(lostKey); return n; });
  } catch (e) {
    // (FEED: a transaction that lost to another (contention) is tried once more after a short, random wait before it falls back to the plain +1, which sends
    //  that shard's readers to their own question (a count that moved without its list))
    if (!tries) { feedStats.retried++; await new Promise(r => setTimeout(r, 40 + Math.random() * 160)); return bumpShard(id, list, 1); }
    feedStats.fallbacks++;
    console.warn("[charmNestLibrary] revision list not written (" + id + "):", e && e.message);
    try { await ref.set({ n: FV.increment(1), at: Date.now() }, { merge: true }); } catch (e2) { feedStats.lost++; FEED_LOST.add(lostKey); console.warn("[charmNestLibrary] revision not written (" + id + "):", e2 && e2.message); }
    return 0;
  }
}
/** The feed's bump after a person's write: best-effort, never the write's failure, and never a long wait for its answer (FEED_WAIT_MS; a bump still on its
    way then lands by itself or is lost, and the ten-minute check covers it). */
const FEED_WAIT_MS = 2500;
async function feedBump(keys) {
  try {
    let late = false, timer = 0; const t = new Promise(r => { timer = setTimeout(() => { late = true; r(null); }, FEED_WAIT_MS); });
    const counts = await Promise.race([bumpRev(keys).catch(e => { feedStats.lost++; console.warn("[charmNestLibrary] feed not raised:", e && e.message); return null; }), t]);
    clearTimeout(timer);
    if (late) feedStats.slow++;
    return counts || null;
  } catch (_) { return null; }   // (never the person's write)
}
const REV_FORM = /^[\w.\-]{1,40}$/;
/* ── LOCAL_READS (Paul, 28 Oct 2026: "as responsive as Photoshop … leverage local storage … keep the API calls to the bare minimum"). A page keeps the
   records it has read on its own computer (charm-nest-store.js), each under the revision it was read at, and asks the cloud only whether they moved:
     getSheet { id, ifRev }        ifRev: the sheet's revision (`rev`, its record's update time as revOf names it, now in every full answer). One read of
                                   one field, and { unchanged: true, rev } when nothing was written to the record since: no link refresh, no readiness, the
                                   page keeps its copy (its readiness follows by laserStatus, as before).
     listSheets / setList { ifRev, wantRev, since }   ifRev: the Library's revision (laserStatus' rev; wantRev asks for it): nothing the Library reads was
                                   written since → { unchanged: true, rev } for one read. since (the `upTo` of the page's last answer of the same list): the
                                   rows are chosen and ordered as before and all named in `ids`, but only those written after since are sent whole (a sheet:
                                   its record, its set or its run; a set: its record), each with its revision in `revs`; upTo is the newest update time the
                                   answer saw. A row gone from `ids` is gone from the list (deleted, cut, archived). since '0.0' sends every row.
     getMany { keys, ifRevs, full }   several records in one call ('s:' sheets, whole as getSheet with full, else their list entries; 't:' sets; 'r:' runs;
                                   'c:' custom orders): only those whose revision is not the ifRevs' one, under recs { key: { rev, rec } }, and gone (the keys
                                   with no record).
   An update time is Firestore's own and moves with EVERY write to the document, whoever made it, so none of this can miss a write to the documents it
   watches. Every answer keeps its shape; a page that sends none of these is answered as before; verify:true skips every shortcut. ── */
const SINCE_FORM = /^\d{1,12}\.\d{1,9}$/;
const revParts = r => { const m = /^(\d{1,12})\.(\d{1,9})$/.exec(String(r == null ? "" : r)); return m ? [+m[1], +m[2]] : null; };
/** Whether the revision a (an update time, revOf) is later than b; what is not a revision ("0", nothing) is earlier than any. */
function revAfter(a, b) { const x = revParts(a), y = revParts(b); if (!x) return false; if (!y) return true; return x[0] > y[0] || (x[0] === y[0] && x[1] > y[1]); }
const revMax = (a, c) => (revAfter(c, a) ? c : a);
/** What a list read asks (localAsk): { rev: the Library's revision, read first, or null; since; unchanged }. A later part (cursor) asks nothing. */
async function localAsk(b, cursor) {
  const ifRev = !cursor && typeof b.ifRev === "string" && REV_FORM.test(b.ifRev) ? b.ifRev : null;
  const since = !cursor && b.verify !== true && typeof b.since === "string" && SINCE_FORM.test(b.since) ? b.since : null;
  const rev = !cursor && (ifRev !== null || b.wantRev === true) ? await readRev() : null;
  if (rev !== null && ifRev !== null && rev !== ifRev && b.verify !== true) {
    // FEED (28 Oct 2026): the revision moves for pool rows, cancels and timelines too; when only those moved, the list is as the page holds it (one read more)
    const list = await readRevList();
    if (list && list.rev && revQuietKinds(list.doc, ifRev, LIST_KINDS)) return { rev: list.rev, since, unchanged: true };
  }
  return { rev, since, unchanged: rev !== null && ifRev !== null && rev === ifRev && b.verify !== true };
}
const LIST_KINDS = ["s", "t", "r", "c"];   // (what the Library's lists are made of: sheets, sets, runs, custom orders completed by hand)
/** LOCAL: a listed sheet's revision is the newest of its record's, its set's (filingRecords' _setRev) and its run's update times, so its row is sent
    again when any of them moved since. One read of one field per run. */
async function foldRevs(records, seen, own) {
  for (const r of records) if (r && seen.has(r.id)) own.set(r.id, seen.get(r.id));   // (each record's own revision, as getSheet and laserStatus name it: what the page keeps a row under)
  const runIds = [...new Set(records.map(r => r && r.runId).filter(isId))], runs = new Map();
  for (const s of await readDocs(runIds.map(id => col(RUNS).doc(id)), ["updatedAt"])) runs.set(s.id, revOf(s));
  for (const r of records) if (r) seen.set(r.id, [r._setRev, runs.get(r.runId)].reduce(revMax, seen.get(r.id) || "0"));
}
async function op_laserStatus(b) {
  const ids=[...new Set((b.sheetIds || []).filter(isId))].slice(0,500), records=[], sealing=b.recordSeals===true;
  // the revision, read first (only for a reader that knows revisions: one that sends ifRev, or asks for the answer's: wantRevs / wantRev)
  const ifRev=typeof b.ifRev==='string' && REV_FORM.test(b.ifRev)?b.ifRev:null;
  let rev=ifRev!==null?await readRev():null;
  if(rev!==null && ifRev!==null && rev===ifRev && b.verify!==true){
    // (a fast read must hold the revisions of the documents its answer was made from; the slow check, only the cards it ran for: the page sends the revision of its own last pass)
    const known=sealing || (b.ifRevs && typeof b.ifRevs==='object' && [...ids.map(id=>'s:'+id),...[].concat(b.setIds || []).filter(isId).map(id=>'t:'+id)].every(k=>Object.prototype.hasOwnProperty.call(b.ifRevs,k)));
    if(known && (sealing || ids.length))return {unchanged:true,probed:1,rev,checkedAt:Date.now(),...(sealing?{added:[]}:{})};
  }
  /* COST (Oct 2026): the revision moved, for somebody's write. Which documents it touched is in the revision's list (readRevList): when none of those this
     answer was made of (the ifRevs' keys, which must name every card asked for) was touched since ifRev, the answer is { unchanged } for two reads, not one
     per document. The slow check that records seals asks the same way, with the live read's revisions for the same cards (the documents its pass reads). */
  let reads=rev!==null?1:0;
  if(rev!==null && ifRev!==null && rev!==ifRev && b.verify!==true && ids.length && b.ifRevs && typeof b.ifRevs==='object'){
    const keys=Object.keys(b.ifRevs),asked=[...ids.map(id=>'s:'+id),...[].concat(b.setIds || []).filter(isId).map(id=>'t:'+id)];
    if(keys.length<=MAX_REVS && keys.every(k=>REV_KEY.test(k)) && asked.every(k=>Object.prototype.hasOwnProperty.call(b.ifRevs,k))){
      const list=await readRevList();
      if(list){reads++;rev=list.rev;if(revQuiet(list.doc,ifRev,keys))return {unchanged:true,probed:reads,rev,via:'list',checkedAt:Date.now(),...(sealing?{added:[]}:{})};}
    }
  }
  if(!sealing && b.ifRevs && typeof b.ifRevs==='object'){const probed=await laserUnchanged(ids,b.setIds,b.ifRevs);if(probed)return {unchanged:true,probed:probed+reads,...(rev!==null?{rev,...(rev!==ifRev?{via:'docs'}:{})}:{}),checkedAt:Date.now()};}
  if(rev===null && (b.wantRevs===true || b.wantRev===true))rev=await readRev();   // (a full answer carries the revision it was read after: read before any document it is made of)
  const revs=b.wantRevs===true && !sealing?{}:null;
  // a sheet is read for the fields its entry and its readiness are made of (LASER_SHEET: SLIM_SHEET as the list reads it, and seq), not whole: the rest of a record
  // (its charms with their links, its placements) is most of its bytes and none of the answer; the placements only for a record with no placedCount
  for(let i=0;i<ids.length;i+=100){const docs=await getAllKept(ids.slice(i,i+100).map(id=>col(SHEETS).doc(id)),LASER_SHEET);for(const d of docs){if(revs)revs['s:'+d.id]=revOf(d);if(d.exists&&!d.data().archived)records.push({...d.data(),id:d.id});}}
  const setIds=[...new Set(records.map(s=>s.setId).concat(b.setIds || []).filter(isId))].slice(0,500),sets=[];
  for(let i=0;i<setIds.length;i+=100){const docs=await getAllKept(setIds.slice(i,i+100).map(id=>col(SETS).doc(id)));for(const d of docs){if(revs)revs['t:'+d.id]=revOf(d);const s=d.exists?d.data():{};sets.push({setId:d.id,sheetIds:s.sheetIds || [],laserDoneAt:num(s.laserDoneAt) || null,laserDoneBy:s.laserDoneBy || null,processSeals:Readiness.processStamps(s),processReady:!!s.processReady,laserOverride:overrideOf(s)});}}
  // The Sheets view may show only one metal or one member in the viewport. Read its
  // siblings too, so it follows the same complete-set gate as the Sets view.
  const have=new Set(records.map(s=>s.id)),missing=[...new Set(sets.flatMap(s=>s.sheetIds))].filter(id=>isId(id)&&!have.has(id)).slice(0,Math.max(0,500-records.length));
  for(let i=0;i<missing.length;i+=100){const docs=await getAllKept(missing.slice(i,i+100).map(id=>col(SHEETS).doc(id)),LASER_SHEET);for(const d of docs){if(revs)revs['s:'+d.id]=revOf(d);if(d.exists&&!d.data().archived)records.push({...d.data(),id:d.id});}}
  await withPlacements(records.map(r=>[r.id,r]));await withSources(records);
  const added=[];
  let wrote=false;const touched=new Set();
  // Only the active production view asks to record transitions. Ordinary status reads stay read-only.
  if(b.recordSeals===true){
    const groups=new Map(records.map(s=>s.setId && !s.draft && s.solidIncluded!==false?['set:'+s.setId,{kind:'set',id:s.setId}]:['sheet:'+s.id,{kind:'sheet',id:s.id}]));
    for(const g of groups.values()){
      const result=await recordProcessReadiness(g.kind,g.id,str(b.by,80).trim() || 'System');
      for(const p of result.records){const target=p.kind==='set'?sets.find(s=>s.setId===p.id):records.find(s=>s.id===p.id);if(target)Object.assign(target,p.patch);}
      added.push(...result.added);
      if(result.wrote){wrote=true;for(const k of result.keys || [])touched.add(k);}
    }
  }
  // a pass that wrote a seal or a step stamp changed documents the Library reads: the revision moves, naming them (a pass that found nothing new moves nothing)
  if(wrote)await bumpRev(touched.size?touched:null);
  return {sheets:(await readinessRecords(records,{revs})).map(slim),sets,added,checkedAt:Date.now(),...(revs?{revs}:{}),...(rev!==null?{rev}:{})};
}

/** A set's or a sheet's override (OVERRIDE, _charmNestSetOverride.js) as an answer carries it, or null. */
const overrideOf = d => (d && d.laserOverride && num(d.laserOverride.at) > 0 ? { at: num(d.laserOverride.at), by: str(d.laserOverride.by, 80), setId: str(d.laserOverride.setId, 80) || null } : null);
// All process seals are append-only. No trimming, replacement on re-completion, or client-written history.
function processEvent(how,at,by,n){return {id:how+'-'+at+'-'+n,how,at,by};}
function processRecord(kind,id,d){return {kind,id,patch:{processSeals:Readiness.processStamps(d),processReady:!!d.processReady,laserDoneAt:num(d.laserDoneAt) || null,laserDoneBy:d.laserDoneBy || null,...(kind==='sheet' && d.stepState && typeof d.stepState==='object'?{stepStamps:Readiness.stepStamps(d),stepState:d.stepState}:{})}};}
async function processHistory(kind,id,d){
  if(Array.isArray(d.processSeals))return d.processSeals;
  // Recover earlier completions even when the old Undo removed laserDoneAt. Each order on a sheet
  // carried the same recorded event; one press becomes one seal, with its original signer and time.
  const seals=Readiness.processStamps(d);let after=null;
  for(;;){
    let q=db.collection(PREFIX+'Order_Timeline').where(kind==='set'?'setId':'sheetId','==',id).orderBy('__name__').limit(500);
    if(after)q=q.startAfter(after);
    const snap=await q.get();
    for(const doc of snap.docs){const e=doc.data();if(e.type!=='laserDone' || !num(e.at) || (kind==='set' && e.data?.marked!=='set'))continue;
      if(!seals.some(s=>s.how==='laserDone' && s.at===num(e.at)))seals.push({id:'legacy-done-'+num(e.at),how:'laserDone',at:num(e.at),by:e.by || '',legacy:true});
    }
    if(snap.size<500)break;after=snap.docs.at(-1).id;
  }
  // Preserve the blue badges that predate timestamped seals, even when the stricter whole-order
  // gate now returns their sheets to In progress. Their missing time and signer stay explicit.
  const oldReady=kind==='sheet' && ms(d.createdAt)>0 && ms(d.createdAt)<Date.UTC(2026,8,30,18,21) && Readiness.sheet(d,{physicalOnly:true}).ready;
  if((oldReady || seals.some(s=>s.how==='laserDone')) && !seals.some(s=>s.how==='laserReady'))seals.push({id:'legacy-ready',how:'laserReady',at:0,by:'',legacy:true});
  return seals.sort((a,b)=>a.at-b.at);
}
async function processDecisions(tx,records){await productionReadiness(records,{tx});}

async function recordProcessReadiness(kind,id,by){
  const at=Date.now();
  return db.runTransaction(async tx=>{
    let wrote=false;   // (whether this pass wrote a document: the Library's revision moves only then)
    const ref=col(kind==='set'?SETS:SHEETS).doc(id),own=await tx.get(ref);
    if(!own.exists)return {records:[],added:[]};
    const d=own.data(),ids=kind==='set'?[...new Set(d.sheetIds || [])].filter(isId):[id];
    if(ids.length>300)return {records:[],added:[]};
    const docs=kind==='set' && ids.length?await tx.getAll(...ids.map(sid=>col(SHEETS).doc(sid)),{fieldMask:SLIM_SHEET.concat(['placements'])}):kind==='sheet'?[own]:[];
    const sheets=docs.filter(x=>x.exists && !x.data().archived).map(x=>({...x.data(),id:x.id}));
    await processDecisions(tx,sheets);
    const recovered=new Map();for(const s of sheets)recovered.set('sheet:'+s.id,await processHistory('sheet',s.id,s));
    if(kind==='set')recovered.set('set:'+id,await processHistory('set',id,d));
    const records=[],added=[],keys=[];   // (keys: the documents this pass wrote, as the Library's revision names them)
    const save=(k,key,old,ready)=>{
      const processSeals=recovered.get(k+':'+key).slice();
      const oldBadge=!Array.isArray(old.processSeals) && processSeals.some(s=>s.id==='legacy-ready') && !processSeals.some(s=>s.how==='laserDone');
      if(ready && !old.processReady && !oldBadge){const event=processEvent('laserReady',at,by,processSeals.length);processSeals.push(event);added.push({kind:k,id:key,eventId:event.id});}
      const patch={processSeals,processReady:ready};
      /* When each step was completed (Readiness.stepsRecord: nesting, engraving, order check), in this same pass and the same write: no new read, no new
         call. Append-only like the seals: a stamp already on the sheet is never removed or rewritten, a step that goes back and completes again adds
         a new one. A sheet is only written when a step changed (or an older sheet is seen for the first time, to take its steps as they stand). */
      const steps=k==='sheet'?Readiness.stepsRecord(approved.find(x=>x.id===key) || old,at):null;
      if(steps){patch.stepStamps=steps.stamps;patch.stepState=steps.state;}
      const sealed=!Array.isArray(old.processSeals) || !!old.processReady!==ready || JSON.stringify(old.processSeals)!==JSON.stringify(processSeals);
      // (a write that only notes the steps leaves updatedAt alone: the Library orders its lists by it, and seeing a sheet again is no activity of the sheet's)
      if(sealed || steps){wrote=true;keys.push((k==='set'?'t:':'s:')+key);tx.set(col(k==='set'?SETS:SHEETS).doc(key),sealed?{...patch,updatedAt:FV.serverTimestamp()}:patch,{merge:true});}
      records.push(processRecord(k,key,{...old,...patch}));
    };
    const approved=sheets.map(s=>({...s,processSeals:recovered.get('sheet:'+s.id)}));
    for(const s of sheets)save('sheet',s.id,s,!num(s.laserDoneAt) && Readiness.laserSheet(approved.find(x=>x.id===s.id)).ready);
    if(kind==='set')save('set',id,d,!num(d.laserDoneAt) && sheets.every(s=>s.setId===id) && Readiness.laserGroup(d,approved).ready);
    return {records,added,wrote,keys};
  });
}

// Photo preparation is explicit and budgeted. Ordinary thumbnail reads are cache-only,
// including in production. Public image metadata is shared across workspaces.
async function op_listingPhotos(b) {
  const ids=[...new Set((b.listingIds || []).map(String).filter(id=>/^\d{3,20}$/.test(id)))].slice(0,100);
  const cache=require('./_etsyImageCache'),images={},states={},retryAts={};let etsyCalls=0,retryAt=0;
  const results=await cache.readMany(ids,{cacheOnly:b.prepare!==true});
  for(const id of ids){
    const r=results[id];
    const first=r.images?.[0];images[id]=b.fullFirst===true?(first?.url_fullxfull||first?.url_570xN||first?.url||null):(first?.url_570xN||first?.url_fullxfull||first?.url||null);   // (fullFirst: the full-size picture first, as the station's archive record reads it: CLOUDDRIVE step 12)
    states[id]=r.source;retryAts[id]=r.retryAt||0;etsyCalls+=r.etsyCalls||0;if(['paused','budget-paused'].includes(r.source))retryAt=Math.max(retryAt,r.retryAt||0);
  }
  // PHOTOPAUSE (Paul, 20 Nov 2026, "Yes, lift it"): every answer carries the cloud's photo pause as it stands (0: lookups may run), a cache-only
  // answer too, so the page shows exactly what the cloud says and keeps nothing of its own (a pause set before the last Resume Etsy is not one)
  if(ids.length){try{retryAt=Math.max(retryAt,await cache.pausedUntil());}catch(_){}}
  return {images,states,retryAts,etsyCalls,retryAt};
}

/* The newest 200 calibration rows, as the Sorter reads them once when it opens (and again at each cloud-probe retry): 200 reads and
   the rows' bytes each time. A row is written as a sheet is nested (op_putCalibration) and only steers the saturation estimate of the
   next sheet, so an instance keeps what it read for CAL_KEEP_MS (and drops it when it writes one itself). Production's own copy:
   the calibration collection is shared by the sandbox, which does not write it. */
const CAL_KEEP_MS = 10 * 60000;
let calKept = null;
async function calibrationRows() {
  if (calKept && Date.now() - calKept.at >= 0 && Date.now() - calKept.at < CAL_KEEP_MS) return calKept.rows;
  const cal=await db.collection(CAL).orderBy("createdAt","desc").limit(200).get();
  const rows=cal.docs.map(d=>{const r=d.data();return {sheetId:r.sheetId,metal:r.metal,count:num(r.count),cv:num(r.cv),largestFrac:num(r.largestFrac),density:num(r.density),placedAll:!!r.placedAll};});
  calKept = { at: Date.now(), rows };
  return rows;
}
async function op_ping(b={}) {
  // Count index entries instead of downloading whole collections on every save.
  const [s,c]=await Promise.all([col(SHEETS).where("archived","==",false).count().get(),db.collection(LIB).count().get()]);
  const calibration=b.calibration!==false?await calibrationRows():undefined;
  return {ok:true,sheets:s.data().count,charms:c.data().count,...(calibration?{calibration}:{})};
}
async function op_lookupCharms(b) {
  const hashes = [...new Set((b.hashes || []).filter(isHash))].slice(0, 300);
  const out = {};
  for (let i = 0; i < hashes.length; i += 30) {
    const refs = hashes.slice(i, i + 30).map(h => db.collection(LIB).doc(h));
    const snaps = await db.getAll(...refs);
    for (const s of snaps) if (s.exists) { const d = s.data(); out[s.id] = { name: d.name || null, slug: d.slug || null, label: d.label || null, confidence: d.confidence || null, namedBy: d.namedBy || null, metalHint: d.metalHint || null, thumbUrl: d.thumbUrl || null, aiUrl: d.aiUrl || null, timesUsed: num(d.timesUsed) }; }
  }
  return { charms: out };
}
async function op_putCharms(b) {
  // the charm library is shared with production and only read by the sandbox: a rehearsal must not rename or count
  if (PREFIX) return { ok: true, count: 0, skipped: "the sandbox reads the shared charm library and does not write to it" };
  const rows = (b.charms || []).filter(c => c && isHash(c.hash)).slice(0, MAX_PUT);
  let batch = db.batch(), n = 0, count = 0;
  // (the charms' rank of name read together and with that one field, where each was read whole, one after another)
  const known = new Map();
  for (let i = 0; i < rows.length; i += 100) for (const sn of await db.getAll(...rows.slice(i, i + 100).map(c => db.collection(LIB).doc(c.hash)), { fieldMask: ["namedBy"] })) known.set(sn.id, sn.exists ? sn.data() : null);
  for (const c of rows) {
    const ref = db.collection(LIB).doc(c.hash);
    const doc = { hash: c.hash, updatedAt: FV.serverTimestamp(), lastUsed: FV.serverTimestamp(), timesUsed: FV.increment(1) };
    // never overwrite an operator's name with a model's or a fallback's
    const ex = known.get(c.hash) || null;
    const incomingRank = { operator: 3, claude: 2, library: 1, fallback: 0 }[c.namedBy] ?? 0;
    const existingRank = ex ? ({ operator: 3, claude: 2, library: 1, fallback: 0 }[ex.namedBy] ?? 0) : -1;
    if (c.name && incomingRank >= existingRank) { doc.name = str(c.name, 80); doc.slug = str(c.slug || c.name, 80); doc.label = str(c.label, 200); doc.confidence = num(c.confidence) || null; doc.namedBy = str(c.namedBy, 20); }
    for (const k of ["areaPt2", "widthPt", "heightPt"]) if (c[k] != null) doc[k] = num(c[k]);
    for (const k of ["thumbUrl", "aiUrl", "aiPath", "sourceName", "sourcePath", "metalHint"]) if (c[k]) doc[k] = str(c[k], 600);
    if (c.open != null) doc.open = !!c.open;
    if (!ex) doc.firstSeen = FV.serverTimestamp();
    batch.set(ref, doc, { merge: true }); n++; count++;
    if (n >= 400) { await batch.commit(); batch = db.batch(); n = 0; }
  }
  if (n) await batch.commit();
  return { ok: true, count };
}
async function op_renameCharm(b) {
  // (as putCharms: a name given in the sandbox must not rename the shared library production reads)
  if (PREFIX) return { ok: true, skipped: "the sandbox reads the shared charm library and does not write to it" };
  if (!isHash(b.hash)) return { error: "bad hash" };
  const name = str(b.name, 80).trim(); if (!name) return { error: "empty name" };
  await db.collection(LIB).doc(b.hash).set({ hash: b.hash, name, slug: name, namedBy: "operator", updatedAt: FV.serverTimestamp() }, { merge: true });
  return { ok: true };
}
async function op_listCharms(b) {
  const q = str(b.q, 80).toLowerCase(); const limit = Math.min(1000, Math.max(1, num(b.limit) || 400));
  const snap = await db.collection(LIB).orderBy(b.sort==="activity"?"updatedAt":"lastUsed", b.direction==="asc"?"asc":"desc").limit(limit).get();
  let rows = snap.docs.map(d => { const r = d.data(); return { hash: d.id, name: r.name || null, label: r.label || null, namedBy: r.namedBy || null, metalHint: r.metalHint || null, thumbUrl: r.thumbUrl || null, aiUrl: r.aiUrl || null, widthPt: num(r.widthPt), heightPt: num(r.heightPt), areaPt2: num(r.areaPt2), timesUsed: num(r.timesUsed), sourceName: r.sourceName || null, updatedAt:ms(r.updatedAt), createdAt:ms(r.createdAt), lastUsed: ms(r.lastUsed) }; });
  // Firestore cannot match a substring, so the limit has to come first and the filter second — which means a search
  // only ever sees the most recently used `limit` charms. A charm that genuinely exists but was last used 401 charms
  // ago used to come back as "no charms yet": a false negative on correct input. The caller is told how far it looked.
  const scanned = rows.length;
  if (q) rows = rows.filter(r => `${r.name || ""} ${r.label || ""} ${r.sourceName || ""}`.toLowerCase().includes(q));
  return { charms: rows, scanned, truncated: scanned >= limit };
}
/* A sheet document keeps a short copy of each approved back: what the Library, laser readiness, the back previews, the set
   manifest and a recalled Decided list read. The whole record (fit metrics, flip checks, the review, the reference
   picture) stays in Charm_Pool_Back, and getSheet puts it back for the readers that edit or report a back. A whole copy
   per back used to count toward the sheet document's 1 MiB. */
const SHEET_BACK_FIELDS = ["poolId", "sheetId", "setId", "runId", "order", "transactionId", "sku", "copy", "text", "lines", "lineGap", "lineMode", "font", "weight", "sizePt", "capMm", "box", "centre", "angle", "upAngle", "solidBack", "small", "thin", "name", "approvedAt", "approvedBy", "engravingSeals", "invalidated", "previewWPt", "previewHPt", "pageWPt", "pageHPt", "materialVersion", "side", "mirror", "bodyIndex", "groupKey", "slot", "face", "artOnly", "restoredAt"];   // (face: "front" on the record of a FRONT engraving, absent on every back; side: the ear of an earring pair this back is for, "L" or "R", and mirror: that piece is the mirror image of the drawn design; absent on every other back)
function sheetBack(bk) {
  if (!bk || typeof bk !== "object") return bk;
  const out = {};
  for (const k of SHEET_BACK_FIELDS) if (bk[k] !== undefined) out[k] = bk[k];
  Placement.cleanPiece(out);   // (the pair fields it carries are kept only when sound: side L or R, mirror true or false, bodyIndex, groupKey from the pool id)
  if (bk.verified) out.verified = { geometry: { ok: !!(bk.verified.geometry && bk.verified.geometry.ok) }, file: { ok: !!(bk.verified.file && bk.verified.file.ok) } };
  if (bk.outputs) out.outputs = Object.fromEntries(["ai", "png"].filter(k => bk.outputs[k]).map(k => [k, { path: bk.outputs[k].path || null, url: bk.outputs[k].url || null }]));
  return out;
}
/** The whole record of each back a sheet lists, from Charm_Pool_Back, when it is still the approval the sheet holds. */
async function withFullBacks(d) {
  const pool = d.backPool || [], ids = [...new Set(pool.filter(bk => bk && isPoolId(bk.poolId)).map(recKeyOf))], full = new Map();
  for (let i = 0; i < ids.length; i += 100) for (const s of await db.getAll(...ids.slice(i, i + 100).map(id => col(BACK).doc(id)))) if (s.exists) full.set(s.id, s.data());
  d.backPool = pool.map(bk => {
    const r = bk && full.get(recKeyOf(bk)); if (!r || r.invalidated || +r.approvedAt !== +bk.approvedAt) return bk;
    const { updatedAt, invalidatedAt, superseded, ...rest } = r; void updatedAt; void invalidatedAt; void superseded;
    return Object.assign(rest, bk, { verified: rest.verified || bk.verified, outputs: bk.outputs || rest.outputs });
  });
  return d;
}
// Firestore refuses a document over 1 MiB; a sheet record is refused here first, in words, before it gets there.
const SHEET_DOC_BYTES = 900000;
/** Documents read inside a transaction, with only the fields asked for (tx.getAll); one tx.get each where a transaction has no getAll (a test's stand-in). */
const txGetAll = (tx, refs, fieldMask) => (typeof tx.getAll === "function" ? tx.getAll(...refs, ...(fieldMask ? [{ fieldMask }] : [])) : Promise.all(refs.map(r => tx.get(r))));
/* CHANGEFEED (9 Dec 2026; READMETER: cloud:runLinesPatch read the run's live parts whole, ~1 MB each, in every transaction): a live part's name is its content (liveParts, keepPart),
   so inside a transaction a part whose text this instance holds is read for one small field (still read, so the transaction still holds it and still finds it gone), and its text
   is taken from what is held; a part not held is read whole, as before. → { texts: Map name → JSON text, missing: a part named is gone } */
async function livePartsTx(tx, had) {
  const held = new Map(); for (const x of had) { const j = partKept(RUN_LIVE, x); if (j !== undefined) held.set(x, j); }
  const cheap = had.filter(x => held.has(x)), whole = had.filter(x => !held.has(x));
  const [heads, docs] = await Promise.all([cheap.length ? txGetAll(tx, cheap.map(x => col(RUN_LIVE).doc(x)), ["seq"]) : [], Promise.all(whole.map(x => tx.get(col(RUN_LIVE).doc(x))))]);
  const texts = new Map(); let missing = false;
  for (const h of heads) { if (h && h.exists) texts.set(h.id, held.get(h.id)); else missing = true; }
  for (const d of docs) { if (d.exists) { const j = d.data().json; keepPart(RUN_LIVE, d.id, j); texts.set(d.id, j); } else missing = true; }
  return { texts, missing };
}
/* ── CARRIERONLY (Paul, 15 Nov 2026: "Computers are only fed the truth and whatever changes they make that goes to the cloud to be updating, the truth, never duplicating the truth in their own way").
   ONE computer carries the run (Charm_Nest_Run_Carrier/<run>, renewed every 20 s), and the cloud is what holds a page to it: a save of the run's record, or of a sheet's layout made without the revision it was
   read at, is refused (409, notCarrier) when it comes from a computer that is not the one carrying the run while that one is alive. Every other computer follows; what it changes on purpose goes through the
   doors made for it (a line: runLinesPatch / runLinesAdd; a sheet opened to be changed: putSheet with layoutBase; moves by hand: sheetLayoutPatch), each checked against what the cloud holds. A request that
   names no computer (a page loaded before this) is taken as before. One small read of the carrier's own document. */
async function carriedElsewhere(runId, dev) {
  if (!dev || !isId(runId)) return null;
  // (CLOUDDRIVE §1.3, dormant: the cloud's carrier, dev "cloud", which only the cloud driver writes, counts as alive for CLOUD_FRESH_MS; a computer's for 90 s, as before)
  try { const d = await col(CARRIER).doc(runId).get(), c = d.exists ? d.data().carrier : null; if (c && c.dev && c.dev !== dev && Date.now() - (num(c.at) || 0) < (c.dev === CLOUD_DEV ? CLOUD_FRESH_MS : 90000)) return { by: str(c.by, 80) || "another computer", at: num(c.at) || 0 }; } catch (_) { /* not known: the save is taken as before */ }
  return null;
}
/** RELEASEMARK: the sheet's run follows today's set rules (its record says releasePolicy 2). A run that is not found (a manual sheet, an old record) is not read as one: its saves go as before. */
async function modernRunOf(tx, runId) {
  if (!isId(runId)) return false;
  try { const [r] = await txGetAll(tx, [col(RUNS).doc(String(runId))], ["releasePolicy"]); return !!r && r.exists && (r.data() || {}).releasePolicy === 2; } catch (_) { return false; }
}
/** The same pieces in the same places. */
function sameLayout(a, b) {
  if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
  const at = new Map(a.filter(p => p && p.id != null).map(p => [String(p.id), p]));
  return b.every(p => { const q = p && at.get(String(p.id)); return !!q && Math.abs(num(p.cxPt) - num(q.cxPt)) < 0.01 && Math.abs(num(p.cyPt) - num(q.cyPt)) < 0.01 && Math.abs(num(p.angle) - num(q.angle)) < 0.01; });
}
const DONE_LOCKED = ["placements", "charms", "poolIds", "orders", "pieceSides", "rejects", "feedWait", "names", "sources", "sourcesLite", "stock", "listings", "charmCount", "placedCount", "rejectCount", "density", "freePt2", "usablePt2", "backPool", "shippedOut", "layoutRev", "contentRev"];   // (DONELOCKED)
// Membership is written sheet-first, then on the set. During that interval
// an arriving sheet must see the first join even before it is listed.
async function roseJoinCheck(tx, set, ids, incoming) {
  const fields=["metal","runId","draft","setId","archived","laserDoneAt","shippedOut","roseDestination"];
  const current=new Map(), added=new Map(incoming.map(q=>[q.id,q]));
  const actual=await tx.get(col(SHEETS).where("setId","==",set.setId).select(...fields));
  for(const doc of actual.docs){
    const q={...doc.data(),id:doc.id};
    if(added.has(q.id))added.set(q.id,{...q,...added.get(q.id)});
    else if(!q.draft || ids.includes(q.id))current.set(q.id,q);
  }
  const missing=[...new Set([...ids,...added.keys()])].filter(id=>!current.has(id)&&!added.get(id)?.metal);
  if(missing.length)for(const doc of await txGetAll(tx,missing.map(id=>col(SHEETS).doc(id)),fields)){
    if(!doc.exists)continue;
    (added.has(doc.id)?added:current).set(doc.id,{...doc.data(),id:doc.id});
  }
  const reason=require("../../charm-nest-place").roseJoinWait(set,[...current.values()],[...added.values()]);
  return reason ? {error:reason,status:409,refused:"roseMembership"} : null;
}
async function op_putSheet(b) {
  { const s0 = b.sheet || {}, dev0 = str(b.dev, 60);
    if (dev0 && Array.isArray(s0.placements) && !(typeof b.layoutBase === "number" && Number.isFinite(b.layoutBase)) && isId(s0.runId)) {
      const c = await carriedElsewhere(s0.runId, dev0);
      if (c) return { error: `This sheet belongs to the run ${c.by} is carrying on another computer: this computer's copy was not saved over the cloud's; it is read again`, status: 409, conflict: true, notCarrier: true, carrier: c };
    } }
  const s = b.sheet || {}; if (!isId(s.id)) return { error: "bad sheet id" };
  /* WHOLESHEET (Paul, 16 Nov 2026: "This sheet is not working correctly on all computers ... This keeps on happening a lot on different sheets"). GF Nov 12 Set-2 Sheet-1 was saved with its layout
     (62 placements) and an EMPTY list of pieces: its record then read "0 charms, 0 orders" on every computer, its pieces drawn as blank boxes. A page whose own copy of a sheet has lost its pieces
     must never write that over the cloud's: a save that places pieces names every one of them, or it is refused whole and the record stays as it was. (An emptied sheet is saved with no placement
     and no piece, as before; a save that carries neither list is not looked at.) */
  if (Array.isArray(s.placements) && Array.isArray(s.charms) && s.placements.length) {
    const have = new Set(s.charms.map(c => c && c.id)), lost = s.placements.filter(p => !p || !have.has(p.id)).length;
    if (lost) return { error: `This save of ${str(s.fileBase, 80) || s.id} places ${s.placements.length} piece(s) but names only ${s.charms.length}: it was not kept, and the sheet in the cloud is as it was. Reload this page.`, status: 409, conflict: true, incomplete: true };
  }
  if (Array.isArray(s.charms) && !s.charms.length && !Array.isArray(s.placements)) {
    const cur = await col(SHEETS).doc(s.id).get(), had = cur.exists ? cur.data() || {} : {};
    if ((had.placements || []).length) return { error: `This save would leave ${str(had.fileBase, 80) || s.id} with ${(had.placements || []).length} placed piece(s) and no list of them: it was not kept. Reload this page.`, status: 409, conflict: true, incomplete: true };
  }
  revTouch(b, ["s:" + s.id]);   // COST (Oct 2026): it writes this sheet record alone (the Library's revision names it: bumpRev)
  const doc = Object.assign({}, s, { id: s.id, archived: false, updatedAt: FV.serverTimestamp() });
  delete doc.log;
  // the pair fields of its pieces (side, mirror, bodyIndex, groupKey, groupSize on each charm; pieceSides) are kept only when sound, and a record without them is saved as it was
  if (Array.isArray(s.charms)) doc.charms = Placement.cleanCharms(s.charms);
  if (Object.prototype.hasOwnProperty.call(s, "pieceSides")) { const m = Placement.cleanPieceSides(s.pieceSides); if (m) doc.pieceSides = m; else delete doc.pieceSides; }
  // a sheet is marked cut only by op_laserDone: a save of the open run's copy of it keeps the mark it has
  delete doc.laserDoneAt; delete doc.laserDoneBy; delete doc.processSeals; delete doc.processReady;
  // the step completions (stepStamps, stepState) are the server's record of when each step was done: a page can neither write nor clear them
  delete doc.stepStamps; delete doc.stepState;
  // a hold back from Laser cutting and the Library's move history are server-owned too (op_flowApply): a stale page cannot clear them
  delete doc.laserHold; delete doc.flowHistory; delete doc.laserOverride;
  // the time the picture was saved is the server's: a record that carries a picture (the save after its upload) stamps it, nothing else does
  delete doc.previewAt; delete doc.previewRev;
  const publishesPreview = s.saving !== true && !!s.outputs?.preview?.url;
  // the short list of the sheet's sources that its Library entry reads (see withSources); the sources themselves stay as they were
  delete doc.sourcesLite; if (Array.isArray(s.sources)) doc.sourcesLite = s.sources.slice(0, 500).filter(x => x && typeof x === "object").map(x => ({ ...(x.name == null ? {} : { name: String(x.name).slice(0, 300) }), hash: x.hash ? String(x.hash).slice(0, 80) : null }));
  // the listings its pieces were bought from, as the Library's listing search reads them (array-contains)
  if (Object.prototype.hasOwnProperty.call(s, "listings")) doc.listings = [...new Set((Array.isArray(s.listings) ? s.listings : []).map(v => String(v)).filter(v => /^\d{1,24}$/.test(v)))].slice(0, 500);
  // Physical stock and immutable cuts are only changed through transactional stock operations.
  for(const key of ['roseRemainderPreview','roseAutoPlan','roseLineAt','roseDestination','roseNext','roseContinuation','roseExhausted','roseProtectedJson','roseStockId','roseRevision','rosePlanJson','rosePlanHash','roseFingerprint','roseCutAt','roseCutRevision'])delete doc[key];
  if (["gold10k","gold14k"].includes(s.metal) && s.solidIncluded === false) Object.assign(doc, {draft:true,setId:null,setSeq:null,sheetIndex:null,label:null});
  // (CLOUDDRIVE §1.3 P2/P4, build steps 1c-1d; DORMANT while Charm_Nest_Open/drive is absent or "off"): the sheet's content revision is the server's alone; it moves (and the cloud's
  //  SETSHUT is checked here) only for the cloud's own calls or while the drive is on. With the drive off nothing below is read or written: the save is today's.
  delete doc.contentRev;
  const driveNow = await cloudMode(), contentOn = driveNow !== "off", shutOn = MARKED || driveNow === "on";
  const ref = col(SHEETS).doc(s.id);
  let overwrote = null, layoutRevOut = null, filesOwedKept = false, keptFull = false, membershipKept = null;
  const refused = await db.runTransaction(async tx => {
    if (FENCE) await fenceTx(tx);
    const ex = await tx.get(ref), old = ex.exists ? ex.data() : {};
    if (doc.setId && !doc.draft && (old.draft || doc.setId!==old.setId) &&
        ["rose","gold","silver"].includes(old.metal||doc.metal)) {
      const target=(await tx.get(col(SETS).doc(doc.setId))).data();
      if(!target && (old.metal||doc.metal)==="rose")return {error:"This Rose Gold set is no longer available",status:409};
      if(target){
        const deny=await roseJoinCheck(tx,{...target,setId:doc.setId},target.sheetIds||[],[{...old,...doc,id:s.id}]);
        if(deny)return deny;
      }
    }
    if (b.waitPlanBase != null && (!ex.exists || old.archived || old.roseCutAt || old.laserDoneAt || old.draft || old.autoCutOff || old.leftSet ||
        old.rosePlanHash !== b.waitPlanBase || old.setId !== b.waitSetBase || old.autoMatched !== old.setId))
      return { error: "The green line or set has changed. Check its current wait", status:409 };
    if (b.linkBase != null && (!ex.exists || old.archived || num(old.roseLinkCut?.at) !== b.linkBase || (s.roseLinkCut && (old.roseCutAt || old.laserDoneAt || old.metal !== "rose" || (old.setId && !old.draft))))) return { error: "The green line request changed. Refresh this sheet", status: 409, conflict: true };
    // (G8, Paul 21 Nov 2026: the cloud's sheet writer says which person pins its layout holds (pinsBase, _charmNestNest.js pinKeyOf): a Pin / Unpin pressed since (sheetPinPatch moves no
    //  revision) refuses the write, nothing written, and the writer makes the layout again holding it: a pin is never written over)
    if (typeof b.pinsBase === "string" && b.pinsBase && NestLane.pinKeyOf(old.charms) !== b.pinsBase) return { error: `${Placement.labelOf(old) || "Sheet " + s.id}: a charm was pinned or unpinned on it since this layout was made: nothing was overwritten, the layout is made again holding it`, status: 409, conflict: true, pinMoved: true };
    // (CLOUDDRIVE P1/P2: the bases the cloud's sheet writer sends, each checked only when present; no page sends them)
    if (typeof b.contentBase === "number" && Number.isFinite(b.contentBase) && b.contentBase !== (num(old.contentRev) || 0)) return { error: `${Placement.labelOf(old) || "Sheet " + s.id} was changed (by hand or its artwork) since this save was made: nothing was overwritten`, status: 409, conflict: true, contentRev: num(old.contentRev) || 0 };
    if (Object.prototype.hasOwnProperty.call(b, "filesJobBase") && str(b.filesJobBase, 120) !== str(old.filesJob && old.filesJob.jobId, 120)) return { error: `${Placement.labelOf(old) || "Sheet " + s.id}: another job writes its files now: nothing was overwritten`, status: 409, conflict: true, filesJob: old.filesJob || null };
    if (Object.prototype.hasOwnProperty.call(b, "filesOwedBase") && Object.prototype.hasOwnProperty.call(doc, "filesOwed") && doc.filesOwed == null && num(old.filesOwed) !== num(b.filesOwedBase)) { delete doc.filesOwed; delete doc.artOwed; filesOwedKept = true; }   // (compare-and-clear: a newer owed mark stays)
    if (contentOn && (Object.prototype.hasOwnProperty.call(s, "placements") || Object.prototype.hasOwnProperty.call(s, "charms"))) doc.contentRev = (num(old.contentRev) || 0) + 1;
    // (SETSHUT on the server, P4: a sheet in a set takes no new order; a piece of an order already on it may still join it. For the cloud's calls, and for every caller in mode "on")
    //  The cloud never changes a sheet's membership while a set that is not committed lists it (NOPARTIALSET; KEEPINSET stays the owner's: sheetKeepInSet)
    const membershipSent = MARKED && ["setId", "setSeq", "draft", "solidIncluded", "sheetIndex"].some(k => Object.prototype.hasOwnProperty.call(doc, k));
    if (shutOn && (Array.isArray(s.poolIds) || membershipSent)) {
      const had = new Set((old.poolIds || []).map(String)), added = Array.isArray(s.poolIds) ? [...new Set(s.poolIds.map(String))].filter(id => !had.has(id)) : [];
      const listed = added.length || membershipSent ? (await tx.get(col(SETS).where("sheetIds", "array-contains", s.id))).docs : [];
      if (added.length && ((old.setId && !old.draft) || listed.length)) {
        const own = new Set([...had].map(orderOfKey).filter(Boolean).map(String)), shut = added.filter(id => !own.has(String(orderOfKey(id))));
        if (shut.length) return { error: `${Placement.labelOf(old) || "Sheet " + s.id} is in a set: it takes no new order (${shut.slice(0, 3).join(", ")}${shut.length > 3 ? "…" : ""})`, status: 409, refused: "setShut", pieces: shut.slice(0, 20) };
      }
      if (membershipSent && listed.some(d => !SetEdit.committedSet(d.data()))) return { error: `${Placement.labelOf(old) || "Sheet " + s.id} is listed by a set: the cloud never changes its membership`, status: 409, refused: "setShut" };
    }
    // (CLOUDALL S1, Paul 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer": any computer may change a sheet; a save made from an older copy of its layout must never overwrite a newer one): the layout's own revision, layoutRev, goes up by one with every save that carries the placements. A save that says which revision it started from (layoutBase)
    //  and finds another is refused (409, conflict) and nothing is written: that computer reads the sheet again and makes its change on what is there now. A save without layoutBase is taken as before.
    { const carries = Object.prototype.hasOwnProperty.call(s, "placements"), lr = num(old.layoutRev) || 0;
      if ((carries || b.filesOwedBase != null) && typeof b.layoutBase === "number" && Number.isFinite(b.layoutBase) && b.layoutBase !== lr) return { error: `${Placement.labelOf(old) || "Sheet " + s.id} was changed on another computer since this one read it: it is read again, nothing was overwritten`, status: 409, conflict: true, layoutRev: lr };
      if (carries) doc.layoutRev = lr + 1; layoutRevOut = carries ? lr + 1 : lr; }
    if (publishesPreview) {
      doc.previewAt = Math.max(Date.now(), num(old.previewAt) + 1);
      doc.previewRev = layoutRevOut;
    }
    // (OUTBOX: a patch of the sheet's own fields that no placement answer reads (PIECE_SHEET_FIELDS), its release mark or its label, moves no piece: it names no order, and
    //  the placement counter stays: only a save that carries what an order's pieces are read from names their orders)
    if (ex.exists && !old.archived && Object.keys(s).every(k => k === "id" || !PIECE_SHEET_FIELDS.includes(k) || ["refit", "nestJob", "previewAt"].includes(k))) PLACE_QUIET = true;   // (REFIT: the three fields the order window shows, not where a piece is)
    else feedOrders(b, [old.poolIds, old.orders, s.poolIds, s.orders]);   // (FEED: where their pieces are moved with this save, a new sheet's too)
    // an order line goes on a sheet once (Paul, 29 Sep: a design went on its sheet twice): a record that would place one
    // piece twice is refused, in words; one saved so before this check saves as it was, to be put right by hand
    const twice = ids => { const seen = new Set(), dup = new Set(); for (const id of Array.isArray(ids) ? ids : []) if (id) { if (seen.has(id)) dup.add(id); seen.add(id); } return dup; };
    if (Array.isArray(s.poolIds)) { const was = twice(old.poolIds), extra = [...twice(s.poolIds)].filter(id => !was.has(id)); if (extra.length) return { error: `Sheet ${s.id} was not saved: it would put ${extra.length === 1 ? "piece " + extra[0] : `${extra.length} pieces (${extra.slice(0, 3).join(", ")})`} on it twice — a piece goes on a sheet once`, status: 409 }; }
    // a piece a cleanup took off this sheet on purpose (its record's `cleanup`, rg-cleanup-2026-09-29) is not put back by
    // a page that still shows the sheet as it was before: that page reloads first
    const cleared = new Set(old.cleanup ? [].concat(old.cleanup.removedPoolIds || [], old.cleanup.removedCharmIds || []) : []);
    if (cleared.size) {
      const back = [...new Set([...(Array.isArray(s.poolIds) ? s.poolIds : []), ...(Array.isArray(s.charms) ? s.charms.flatMap(c => [c && c.id, c && c.poolId]) : []), ...(Array.isArray(s.placements) ? s.placements.map(p => p && p.id) : [])].filter(id => cleared.has(id)))];
      if (back.length) return { error: `Sheet ${s.id} was not saved: it would put back ${back[0]}, which was taken off this sheet on purpose (${old.cleanup.id || "cleanup"}). Reload the page to see the sheet as it is now`, status: 409 };
    }
    // a piece taken off on purpose (held, cancelled: its pool row says so) is not put back by a page that still shows it on the
    // sheet — a second tab, or a save that was under way when the hold was pressed. The take-off already left this record
    // (poolTakeOff), so the piece is a NEW name here; Release re-pools the row first, which is the only way back. A piece the
    // record already lists is never in question, so a save of a sheet as it stands is never refused by this.
    // (CLOUDTAKEOFF, build step 9; DORMANT while the drive is off: contentOn): a piece the cloud took off is not put back by a charm whose pool id the save names outside its poolIds either
    if (Array.isArray(s.poolIds) || (contentOn && Array.isArray(s.charms))) {
      const had = new Set((old.poolIds || []).map(String)), added = [...new Set((Array.isArray(s.poolIds) ? s.poolIds : []).map(String).concat(contentOn && Array.isArray(s.charms) ? s.charms.map(c => c && c.poolId).filter(Boolean).map(String) : []))].filter(id => !had.has(id) && isPoolId(id)), off = [], sideOf = new Map(), rowOf = new Map();
      for (let i = 0; i < added.length && i < 400; i += 100) for (const r of await txGetAll(tx, added.slice(i, Math.min(added.length, i + 100)).map(id => col(POOL).doc(id)), ["state", "sheetId", "heldAt", "removedAt", "heldBy", "removedBy", "side", "mirror", Placement.REPOOLED])) if (r.exists && Placement.takenOff(r.data())) { off.push(r.id); sideOf.set(r.id, r.data().side); } else if (r.exists) rowOf.set(r.id, r.data());
      // (a person reads the sheet as the Library names it and an earring as left or right, not a document id: ADVLIFE 8, 9 Oct 2026)
      const what = id => (sideOf.get(id) === "L" ? "the left earring " : sideOf.get(id) === "R" ? "the right earring " : "piece ") + id, name = Placement.labelOf(Object.assign({}, old, s)) || `Sheet ${s.id}`;
      /* A piece added to the sheet faces the way its piece record says: the Right is the Left's mirror image, and a charm that says the other way (a page that
         rebuilt it from the design as drawn) is never saved on a sheet, where it would be cut as the Left. Only a charm and a record that both say (side and a
         true or false mirror) are compared; no extra read (the rows are the ones read above). (ADVLIFE 14, 9 Oct 2026) */
      if (!off.length && Array.isArray(doc.charms)) {
        const way = []; for (const c of doc.charms) { const r = c && c.poolId ? rowOf.get(String(c.poolId)) : null; if (r && (r.side === "L" || r.side === "R") && (c.side === "L" || c.side === "R") && typeof c.mirror === "boolean" && typeof r.mirror === "boolean" && (c.side !== r.side || c.mirror !== r.mirror)) way.push([String(c.poolId), r]); }
        if (way.length) return { error: `${name} was not saved: ${way.length === 1 ? "the " + (way[0][1].side === "L" ? "left" : "right") + " earring " + way[0][0] : way.length + " earrings (" + way.slice(0, 3).map(w => w[0]).join(", ") + ")"} would be put on it facing the other way from its piece record (${way.length === 1 ? (way[0][1].mirror ? "the mirror image" : "as drawn") : "mirror image or as drawn"}). Reload the page to see the sheet as it is now`, status: 409, wrongWay: way.map(w => w[0]).slice(0, 20) };
      }
      if (off.length) return { error: `${name} was not saved: it would put back ${off.length === 1 ? what(off[0]) : `${off.length} pieces (${off.slice(0, 3).map(what).join(", ")})`}, which ${off.length === 1 ? "was" : "were"} taken off on purpose (on hold or cancelled). Reload the page to see the sheet as it is now`, status: 409, taken: off.slice(0, 20), conflict: true };   // (TAKENRELOAD, Paul 15 Nov 2026: the page that still shows the piece reads the sheet again from the cloud, as for any save made from an older copy; it was left with a sheet that "could not be saved" and its run stopped)
    }
    /* A sheet whose cut line is recorded: its layout is the record's own (a piece taken off it, or made again in its place, is written there by those acts alone). The cloud's own writer writes its files with every piece
       exactly where the record has it; its line, its physical sheet and its leftover are not touched. Any other layout over a recorded cut is refused. */
    if(old.roseCutAt && (s.placements || s.stock || s.sources) && !(FENCE&&!(num(old.laserDoneAt)>0)&&!s.sources&&sameLayout(old.placements,s.placements)&&(!s.stock||(Math.abs(num(s.stock.wPt)-num((old.stock||{}).wPt))<0.01&&Math.abs(num(s.stock.hPt)-num((old.stock||{}).hPt))<0.01))))throw require('./_charmNestRoseStock').protectedConflict('This layout was already cut. Start a new sheet to use its remnant');
    const protection=require('./_charmNestRoseStock'),guard=old.roseCutAt?null:protection.protectedLayout(old);
    if(Object.prototype.hasOwnProperty.call(s,'placements'))protection.assertProtected(guard,s.placements,old.metal||s.metal);
    if(guard&&Object.prototype.hasOwnProperty.call(s,'charms')&&(!Array.isArray(s.charms)||guard.placements.some(p=>!s.charms.some(c=>c?.id===p.id))))throw require('./_charmNestRoseStock').protectedConflict('The protected '+CutLine.cutWord(old.metal||s.metal)+' charms cannot be removed');
    // (CESAVE: pieces whose artwork alone changed, each where it lay: the drawn green line stays. A changed outline is put inside it where it is seated: finishSeat)
    if(!old.roseCutAt && old.rosePlanJson && s.placements && protection.fingerprint(s)!==old.roseFingerprint)Object.assign(doc,protection.drawnAlike(s,old)?{roseFingerprint:protection.fingerprint(s)}:{rosePlanJson:null,rosePlanHash:null,roseFingerprint:null});
    /* (Paul, 7 Oct) the sheets of a committed set are added and taken out by flowApply's set edit alone (charm-nest-set-edit.js): a page
       that still holds an older membership (a second screen, a save that was under way) saves the rest of its sheet and leaves
       the sheet's set, number and draft state as the edit made them. Read only when the save would change them. */
    const mine = k => Object.prototype.hasOwnProperty.call(doc, k);
    if (["setId", "setSeq", "draft", "solidIncluded", "sheetIndex"].some(mine)) {
      const was = SetEdit.inSetOf(old), want = SetEdit.inSetOf({ setId: mine("setId") ? doc.setId : old.setId, draft: mine("draft") ? doc.draft : old.draft, solidIncluded: mine("solidIncluded") ? doc.solidIncluded : old.solidIncluded });
      const differs = was !== want || (!!was && ((mine("sheetIndex") && num(doc.sheetIndex) !== num(old.sheetIndex)) || (mine("setSeq") && num(doc.setSeq) !== num(old.setSeq))));
      // (KEEPINSET, Paul 20 Nov 2026: "Back in the set"): a sheet the owner put back in its set stays there whatever a page's save says (a page on older code wrote it as a draft, half out of its set)
      if (differs && ((old.keepInSet && old.keepInSet.setId && old.keepInSet.setId === was) || (old.ownerSet && (old.ownerSet.setId || null) === (was || null)))) for (const k of ["setId", "setSeq", "draft", "solidIncluded", "sheetIndex"]) delete doc[k];   // (OWNEROVERRIDE: the owner's set change stands too)
      if (differs) {
        const ids = [...new Set([was, want].filter(Boolean))].filter(isId), sets = ids.length ? await txGetAll(tx, ids.map(id => col(SETS).doc(id))) : [];
        if (sets.some(d => d.exists && SetEdit.committedSet(d.data()))) for (const k of ["setId", "setSeq", "draft", "solidIncluded", "sheetIndex"]) delete doc[k];
        // (SETFIX B, Paul 17 Oct 2026) a save that puts this sheet into a FORMED set it is not in yet: refused, and nothing written, when the set would then break the owner's rules
        // (bigger than the minimum, a partial sheet in it), whichever screen sends it. Read from the records outside this transaction; the run's own assembly never adds such a sheet.
        // (RELEASEMARK, Paul 20 Nov 2026: GF Draft 1 and 2 were never in Set 5, yet a computer that does not hold the run numbered them into it on its own copy, nextSheetSeq): a save that carries the
        //  sheet's layout is a save of the sheet, not a join. A join is its own patch (the run's assembly, a person's set edit) and comes before its set lists the sheet; a layout save that names a
        //  set whose record does not list the sheet, in a run of today's rules, keeps the membership the record has and the rest of it is saved: the release mark, the files and the pieces are never
        //  refused for a set that copy made up (it used to refuse the whole save, setRules, and the full mark with it)
        else if (want && want !== was && isId(want) && (Array.isArray(s.placements) || Array.isArray(s.charms)) && !(sets.find(d => d.id === want && d.exists) && (sets.find(d => d.id === want).data().sheetIds || []).includes(s.id)) && await modernRunOf(tx, s.runId || old.runId)) {
          for (const k of ["setId", "setSeq", "draft", "solidIncluded", "sheetIndex"]) delete doc[k];
          if (!old.draft && !old.setId) doc.draft = true;   // (a record that never said either way is a draft: it is in no set)
          membershipKept = { asked: want, kept: was || null };
        }
        else if (want && want !== was && isId(want)) {
          // (audit S1, 25 Oct 2026, R12 (a): a Rose Gold / 10K / 14K sheet goes into a set only cut, full (it takes no line) or with the person's own yes (its Include tick, solidIncluded, or the Cut Sheet
          //  yes, cutApproved). The run's own assembly saves only such sheets into a set; a save of an uncut, unticked one was taken, and the set then broke R12)
          const eff = { ...old, ...s }, yes = (mine("solidIncluded") ? doc.solidIncluded : old.solidIncluded) === true || eff.cutApproved === true;
          if (CutLine.cuts(eff.metal) && !eff.roseCutAt && !(num(eff.laserDoneAt) > 0) && !eff.releaseFull && !yes) return { error: `${eff.fileBase || eff.metalLabel || "This sheet"} cannot join a set before its green line is cut: press Cut Sheet (or Include) first`, status: 409, refused: "setRules", reasons: ["notCut"] };
          const r = await joinRulesFor(want, [s.id], { rules: JOIN_RULES_AT_WRITE, overlay: { [s.id]: s } });
          if (!r.ok) return joinRefusal(r);
        }
      }
    }
    /* RELEASEMARK (Paul, 20 Nov 2026: "Figure out why none of these sheets have been made into a set ... three full Gold Filled sheets"). GF Draft 1 and 2 of the Nov 12 run were drafts whose
       records named Set 5 (setId, setSeq, sheetIndex, its day and folder), a set that never listed them, and held no release mark.
       · A draft names no set: a save that writes the sheet as a draft writes no set, number or index, except while a person's take-out of that very set is under way (leftSet names it).
       · KEEPFULL on the server: a sheet released full stays released whatever a page's save says. Only a person reopening it (reopen: true: the sheet window's undo of its own Make QR label,
         a Merge into it), or a save that leaves it with nothing placed, takes the mark off. The answer says keptFull, and the page keeps the mark too. */
    if (doc.draft === true) {
      const named = mine("setId") ? doc.setId : old.setId, leaving = mine("leftSet") ? doc.leftSet : old.leftSet;
      if (named && String(leaving || "") !== String(named)) { doc.setId = null; doc.setSeq = null; doc.sheetIndex = null; }
    }
    if (mine("releaseFull") && !doc.releaseFull && old.releaseFull === true && b.reopen !== true && !(Array.isArray(s.placements) && !s.placements.length)) {
      delete doc.releaseFull; if (mine("topup")) delete doc.topup; keptFull = true;
    }
    if (!ex.exists) doc.createdAt = FV.serverTimestamp();
    if(CutLine.cuts(s.metal) && !old.roseStockId){const reservation=await tx.get(col('Charm_Nest_Rose_Stock').where('owner','==',s.id).limit(1));if(reservation.docs.length){doc.roseStockId=reservation.docs[0].id;doc.roseRevision=reservation.docs[0].data().revision;}}
    const ids = new Set(s.poolIds || old.poolIds || []), backs = new Map();
    for (const bk of [...(s.backPool || []), ...(old.backPool || [])]) if (ids.has(bk.poolId)) {
      const key = recKeyOf(bk), prev = backs.get(key);   // (a piece's front and back are two records: each the newest of its own face)
      if (!prev || (+bk.approvedAt || 0) >= (+prev.approvedAt || 0)) backs.set(key, bk);
    }
    /* An approval this record already holds as it stands needs no look: a back is invalidated, and its sheet's record changed, in
       one commit (op_backInvalidate, putBacks, poolTakeOff), so the record that lists it says it is live. Only a back the
       record does not hold (a page's newer approval, or one a stale page would put back) is read, all together and with the
       three fields that decide it, where each was read whole, one after another, at every save of the sheet. */
    const held = new Map((Array.isArray(old.backPool) ? old.backPool : []).map(bk => [bk && recKeyOf(bk), +(bk && bk.approvedAt) || 0]));
    const look = [...backs].filter(([id, bk]) => !(held.has(id) && held.get(id) === (+bk.approvedAt || 0)));
    for (let i = 0; i < look.length; i += 100) {
      const part = look.slice(i, i + 100), saved = await txGetAll(tx, part.map(([id]) => col(BACK).doc(id)), ["invalidated", "approvedAt", "invalidatedAt"]);
      saved.forEach((sv, j) => { const [id, bk] = part[j]; if (sv.exists && ((sv.data().invalidated && (+sv.data().approvedAt || 0) >= (+bk.approvedAt || 0)) || (+sv.data().invalidatedAt || 0) >= (+bk.approvedAt || 0))) backs.delete(id); });
    }
    doc.backPool = [...backs.values()].map(sheetBack);
    const bytes = Buffer.byteLength(JSON.stringify(Object.assign({}, old, doc)));
    if (bytes > SHEET_DOC_BYTES) return { error: `Sheet ${s.id} was not saved: its record would be ${Math.round(bytes / 1024).toLocaleString("en-US")} KB, over the ${SHEET_DOC_BYTES / 1000} KB one sheet record may hold (Firestore keeps at most 1 MiB in one document). Move some of its charms to another sheet and save again.`, status: 413 };
    // a completed sheet whose set, draft or archive state this save changes changes the Completed count (doneCounts)
    const decides = d => [d.setId || "", !!d.draft, d.solidIncluded === false, !!d.archived].join("|");
    if (num(old.laserDoneAt) > 0 && decides(Object.assign({}, old, doc)) !== decides(old)) DONE_TOUCH = true;
    // COST (Oct 2026): a saved sheet is current (CURRENT_MARK) unless it was cut and is in no set it waits for (the save never marks or unmarks it)
    doc.current = !(num(old.laserDoneAt) > 0 && !inCommittedSet(Object.assign({}, old, doc)));
    // OUTBOX (Paul, 28 Oct 2026, decision 4: "the later change wins and the person whose change lost is told"): a patch that says what it saw in the fields it writes (base) is written
    // all the same when another person wrote one of them since, and its answer names who (overwrote); _w keeps who wrote each such field last
    if (b.base && typeof b.base === "object" && !Array.isArray(b.base)) {
      const fields = Object.keys(b.base).filter(f => /^[a-zA-Z]\w{0,40}$/.test(f) && Object.prototype.hasOwnProperty.call(s, f)), cur = {}, want = {};
      for (const f of fields) { cur[f] = old[f]; want[f] = s[f]; }
      overwrote = Mutations.overlap(cur, want, b.base, old._w);
      if (fields.length) doc._w = Mutations.stampFields(old._w, fields, b.by, b.mid, Date.now());
    }
    /* DONELOCKED (Paul, 24 Nov 2026: "once a set of sheet is completed and then nothing changes on any of the parts or sheets"): a sheet marked cut keeps its pieces, their places, its orders and its engravings exactly as they
       were when it was marked, whatever a save of it carries; it owes nothing either. Taking the mark off (Library) opens it again. */
    if (ex.exists && num(old.laserDoneAt) > 0) { for (const k of DONE_LOCKED) delete doc[k]; for (const k of ["filesOwed", "artOwed", "pictureOwed", "nestOwed"]) if (doc[k]) delete doc[k]; layoutRevOut = num(old.layoutRev) || 0; }
    tx.set(ref, doc, {merge:true});
    return null;
  });
  if (refused) return refused;
  const ans = { ok: true, id: s.id };
  if (layoutRevOut !== null) ans.layoutRev = layoutRevOut;   // (CLOUDALL S1, Paul 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer": any computer may change a sheet; a save made from an older copy of its layout must never overwrite a newer one)
  if (overwrote && overwrote.length) ans.overwrote = overwrote;
  if (filesOwedKept) ans.filesOwedKept = true;   // (CLOUDDRIVE P2: the files are owed again since the claim; nothing a page sends sets this)
  if (keptFull) ans.keptFull = true;   // (RELEASEMARK: the sheet stays released full; the page keeps the mark)
  if (membershipKept) ans.membershipKept = membershipKept;   // (RELEASEMARK: the record's own set (or none) was kept: the save named a set that does not list the sheet)
  // (OUTBOX: an answer to the outbox carries the record's revision as written, so the page's next question by revision is answered "unchanged")
  if (typeof b.mid === "string") { try { const [p] = await db.getAll(ref, { fieldMask: ["updatedAt"] }); ans.rev = revOf(p); } catch (_) {} }
  return ans;
}
/* The newest sheets, or a run's or a set's, in parts (ANSWER_BYTES): the first part reads the records the list is made of
   (their SLIM_SHEET fields) and sends as many as fit; `next` names the rest in order, and a later part reads those by id.
   LOCAL (see LOCAL_READS): ifRev (the Library's revision) unchanged is { unchanged: true, rev } for one read; since sends whole only the rows
   written after it, with ids (every row, in order) and upTo. */
async function op_listSheets(b) {
  const cursor = !!(b.cursor && Array.isArray(b.cursor.sheets)), ask = await localAsk(b, cursor);
  if (ask.unchanged) return { sheets: [], next: null, truncated: false, unchanged: true, rev: ask.rev, checkedAt: Date.now() };
  const seen = ask.since ? new Map() : null, own = new Map();   // (LOCAL: id → the newest update time of what its entry is made of: its record, its set, its run; own: the record's)
  let rows;
  if (cursor) rows = b.cursor.sheets.filter(isId).slice(0, 500).map(id => [id]);
  else if (b.excludeDone && !b.runId && !b.setId && !b.from && !b.to && await currentFlagReady()) {
    /* COST (Oct 2026): the Current tab is the FLAGGED sheets (see CURRENT_MARK), not the newest `limit` by day of which most were cut:
       a few dozen reads however long the history (727 at 1,500 completed sheets), and a current sheet older than that window is no longer
       left out. The same filter decides, the newest `limit` by day are kept, and the list is in the same order. */
    const limit = Math.min(500, Math.max(1, num(b.limit) || 300)), { rows: flagged, stale } = await flaggedSheets(seen);
    if (stale.length) await clearStale("sheet", stale);
    rows = flagged.filter(d => !d.archived && !Readiness.filed(d)).sort((x, y) => String(y.day || "").localeCompare(String(x.day || ""))).slice(0, limit).map(d => [d.id, d]);
    if (b.metal && /^(gold|silver|rose|gold10k|gold14k)$/.test(b.metal)) rows = rows.filter(([, d]) => d.metal === b.metal);
    rows = rows.sort(([, x], [, y]) => (ms(y.updatedAt) || 0) - (ms(x.updatedAt) || 0));
    if (seen) await foldRevs(rows.map(([, d]) => d), seen, own);
    rows = rows.map(([id]) => [id]);
  } else {
    const limit = Math.min(500, Math.max(1, num(b.limit) || 300));
    let q = b.runId ? col(SHEETS).where("runId", "==", b.runId) : b.setId ? col(SHEETS).where("setId", "==", b.setId) : col(SHEETS).orderBy("day", "desc");
    if (b.from && /^\d{4}-\d{2}-\d{2}$/.test(b.from)) q = q.where("day", ">=", b.from);
    if (b.to && /^\d{4}-\d{2}-\d{2}$/.test(b.to)) q = q.where("day", "<=", b.to);
    // The Current tab (excludeDone) reads the newest `limit` sheets by day to leave out the ones the laser has cut, which are most of them:
    // those are read for the few fields that decide it (FILTER_SHEET), and only the sheets that are listed are read for their entries
    // (sheetEntries reads a row given as [id] itself), not all `limit` of them whole to throw most away (Firebase cost, FC2).
    const slimOnly = !!b.excludeDone;
    const listKey = "list|" + JSON.stringify([b.runId || null, b.runId ? null : b.setId || null, b.from && /^\d{4}-\d{2}-\d{2}$/.test(b.from) ? b.from : null, b.to && /^\d{4}-\d{2}-\d{2}$/.test(b.to) ? b.to : null, limit, slimOnly]);
    const snap = await keptQuery(SHEETS, listKey, q.limit(limit).select(...(slimOnly ? FILTER_SHEET : SLIM_SHEET)));   // (CHANGEFEED)
    if (seen) for (const d of snap.docs) seen.set(d.id, revOf(d));
    // (excludeDone: the Library's Current tab, which leaves out what the laser has cut, and its readiness is not worked out)
    const records=await filingRecords(snap.docs.map(d=>({...d.data(),id:d.id})), seen && new Map());
    rows = records.filter(d=>!d.archived && !(b.excludeDone && Readiness.filed(d))).map(d=>[d.id,d]);
    if (b.metal && /^(gold|silver|rose|gold10k|gold14k)$/.test(b.metal)) rows = rows.filter(([, d]) => d.metal === b.metal);
    if (b.setId) rows = rows.filter(([, d]) => d.setId === b.setId);
    if (b.runId) rows = rows.filter(([, d]) => d.runId === b.runId);
    rows.sort(([, x], [, y]) => (ms(y.updatedAt) || 0) - (ms(x.updatedAt) || 0));
    if (seen) await foldRevs(rows.map(([, d]) => d), seen, own);
    if (slimOnly) rows = rows.map(([id]) => [id]);
  }
  // LOCAL: every row is named, in order; only those written after since are read for their entries and sent
  const ids = seen ? rows.map(r => r[0]) : null, upTo = seen ? [...seen.values()].reduce(revMax, ask.since) : null;
  if (seen) rows = rows.filter(r => !seen.has(r[0]) || revAfter(seen.get(r[0]), ask.since));
  /* PERF (Paul, 26 Oct 2026: "the performance of the overall platform once it's being used at scale with tens of thousands of orders"): a part of
     the sheet list is at most LIST_SHEETS_BYTES, half a megabyte, not ANSWER_BYTES: 300 sheets of a 30,000-order history answered ~0.9 MB in one
     part. The rest comes with `next` as before (every page reading a run, a day or the Library follows it: `all: "sheets"`); one set's own
     sheets (setId, read by the set editor and the rose flow without following `next`) keep the whole budget, a set being a few sheets. */
  const { sheets, rest } = await sheetEntries(rows, answerBudget(Date.now(), b.whole === true && PACK ? Infinity : b.setId ? ANSWER_BYTES : LIST_SHEETS_BYTES));
  return { sheets, next: rest.length ? { sheets: rest } : null, truncated: rest.length > 0, ...(ids ? { ids, upTo, revs: Object.fromEntries(rows.map(r => [r[0], own.get(r[0]) || "0"])) } : {}), ...(ask.rev !== null ? { rev: ask.rev } : {}) };
}
/* Manual Control (Paul, 18 Oct 2026): one person at a time moves, turns and resizes the charms of a 10K / 14K sheet by hand in the sheet window. The claim is the
   sheet record's manualEdit { by, tab, at }: taken in a transaction when nobody else holds it (a claim not kept alive for MANUAL_STALE_MS is a closed tab's
   and lapses), kept alive by its holder (the same call, every 30 s), and given back by its holder alone (release). A cut sheet is never claimed.
   Answers { ok: true, held } with the claim now held (null once released), or { ok: false, held } with the other person's claim. */
const MANUAL_STALE_MS = 90000;
async function op_manualClaim(b) {
  if (!isId(b.id)) return { error: "bad sheet id" };
  const tab = str(b.tab, 40).trim(), by = str(b.by, 80).trim();
  if (!/^[\w-]{4,40}$/.test(tab)) return { error: "bad tab" };
  revTouch(b, ["s:" + b.id]);
  const ref = col(SHEETS).doc(b.id);
  return db.runTransaction(async tx => {
    // (COST, Oct 2026: the claim is kept alive every 30 s; it reads the three fields it decides on, not the sheet record whole, which can be hundreds of KB)
    const [snap] = await txGetAll(tx, [ref], ["manualEdit", "laserDoneAt"]); if (!snap.exists) return { error: "This sheet is no longer in the Library.", status: 404 };
    const d = snap.data(), cur = d.manualEdit && typeof d.manualEdit === "object" && d.manualEdit.tab ? d.manualEdit : null, now = Date.now();
    if (b.release === true) { if (cur && cur.tab === tab) tx.set(ref, { manualEdit: null }, { merge: true }); return { ok: true, held: null }; }
    if (cur && cur.tab !== tab && now - num(cur.at) < MANUAL_STALE_MS) return { ok: false, held: { by: str(cur.by, 80), at: num(cur.at) } };
    // (Paul, 27 Oct 2026: a 10K / 14K sheet changes "until such time a sheet has been cut on a laser and marked as cut": its recorded green line cut is no lock, the page sets it aside
    //  first (roseReopen); the laser's mark alone refuses. RGHAND, Paul 27 Nov 2026: "There should be nothing preventing the user from moving the pieces around on a given RG sheets even if the
    //  green cut line has already been marked": a Rose Gold sheet's recorded cut is no lock either; its charms stay on its side of the line, sheetLayoutPatch)
    if (num(d.laserDoneAt) > 0) return { ok: false, held: null, refused: "cut" };
    const held = { by, tab, at: now };
    tx.set(ref, { manualEdit: held }, { merge: true });
    return { ok: true, held };
  });
}
/* OUTBOX (Paul, 28 Oct 2026: "every press to feel like a native app ... nothing he presses may wait for the cloud"; plan: phase 3, Manual Control's save as ONE
   patch and one file job). Manual Control off used to be seven calls in a row (the sheet read again, the layout written with the nest's files, the label,
   the sheet read back, the manual mark written, the claim given back). The poses moved by hand are now ONE write, sent from the page's outbox, in one
   transaction here; the sheet's files (.ai, proof, preview, QR label) are made by the page after it, as a job of its own that tries again by itself.
     sheetLayoutPatch { id, tab, by, poses: { <placement id>: { cxPt, cyPt, angle, scale, wPt?, hPt? } }, pins: { <id>: { pinned, manual } },
                        base: { <id>: { cxPt, cyPt, angle, scale } } (where each stood when Manual Control was turned on), mark: { at, by, n }, release }
     → { ok, id, rev, moved, overwrote: [{ field, by, at }], filesOwed } | 409 { refused: 'held' | 'cut' | 'gone' | 'line', held?, error }
   Refused, in words, as the old save refused: the laser cut it (its ONE lock), another screen holds the sheet (manualEdit, not lapsed), a charm moved by hand
   left the sheet meanwhile, or a green line still protects the layout (the page sets a line aside first, RoseStock.reopen, as the old save did). A pose another
   person changed since this one began is written all the same (the later change wins) and named in overwrote, so the page says so; _w keeps who wrote each pose.
   The record says filesOwed (the time, as a move between sheets says it) until the page's file job has written them and clears it. */
async function op_sheetLayoutPatch(b) {
  if (!isId(b.id)) return { error: "bad sheet id" };
  const tab = str(b.tab, 40).trim(), by = str(b.by, 80).trim() || "operator", now = Date.now();
  const poses = b.poses && typeof b.poses === "object" ? b.poses : {}, ids = Object.keys(poses).filter(id => /^[\w\-:.~]{1,120}$/.test(id)).slice(0, 400);   // (a placement's id, as the nest names its charms)
  if (!ids.length && !Object.keys(poses).length && b.pins && typeof b.pins === "object") return sheetPinPatch(b, tab, by, now);   // (Paul 21 Nov 2026, item 12: a Pin / Unpin alone)
  if (!ids.length && !Object.keys(poses).length && !b.pins && b.charms && typeof b.charms === "object" && !Array.isArray(b.charms)) return sheetCharmPatch(b, tab, by, now);   // (S3: Exclude / Include / Move to <metal> of a piece of no order)
  if (!ids.length) return { error: "no pose to write" };
  for (const id of ids) { const q = poses[id]; if (!q || !["cxPt", "cyPt", "angle"].every(k => Number.isFinite(+q[k]))) return { error: `bad pose for ${id}` }; }
  revTouch(b, ["s:" + b.id]);
  const ref = col(SHEETS).doc(b.id), pins = b.pins && typeof b.pins === "object" ? b.pins : {}, base = b.base && typeof b.base === "object" ? b.base : null;
  const contentOn = (await cloudMode()) !== "off";   // (CLOUDDRIVE P2, dormant: a move by hand raises the sheet's contentRev, never its layoutRev, only while the drive is on)
  /* (CLOUD STEP 10b, hard-parts §4.8; mode "on" only, so DORMANT): a person's move by hand on a 10K / 14K sheet whose green line is drawn or cut sets the line aside first, on the server
     (roseReopen: refused for a laser-cut sheet or a leftover another sheet holds), as the page's RoseStock.reopen did before its save; the cloud draws the line again once the sheet is
     written and verified (roseRedraw, _charmNestGreenLine.js askUnit); a recorded cut is approved again only by the sheet's own press. */
  let roseRedraw = null;
  if (!MARKED && !PREFIX && (await cloudMode()) === "on") {
    const cs = await ref.get(), od = cs.exists ? cs.data() || {} : {};
    if (["gold10k", "gold14k"].includes(od.metal) && (od.roseCutAt || od.rosePlanJson || od.rosePlanHash) && !(num(od.laserDoneAt) > 0)) {
      try { await OPS.roseReopen({ sheetId: b.id, by }); } catch (e) { return { error: String((e && e.message) || e), status: 409, refused: "line" }; }
      roseRedraw = { at: now, by, line: true, cut: !!od.roseCutAt };
    }
  }
  const out = await db.runTransaction(async tx => {
    const snap = await tx.get(ref); if (!snap.exists) return { error: "This sheet is no longer in the Library.", status: 409, refused: "gone" };
    const old = snap.data() || {}, name = Placement.labelOf(old) || `Sheet ${b.id}`;
    if (num(old.laserDoneAt) > 0) return { error: "This sheet has been cut on the laser: its charms can no longer change.", status: 409, refused: "cut" };
    const cur = old.manualEdit && typeof old.manualEdit === "object" && old.manualEdit.tab ? old.manualEdit : null;
    if (cur && cur.tab !== tab && now - num(cur.at) < MANUAL_STALE_MS) return { error: `${str(cur.by, 80) || "Someone"} took this sheet on another screen: your moves were not saved there.`, status: 409, refused: "held", held: { by: str(cur.by, 80), at: num(cur.at) } };
    if (old.roseCutAt && old.metal !== "rose") return { error: `${name}'s green line cut is recorded: it is set aside before its charms change. Try again.`, status: 409, refused: "line" };
    // (RGHAND, Paul 27 Nov 2026: "the pieces must use the green cut line as a boundary a barrier of the sheet so that pieces must stay to the left of the green cut line for that particular RG
    //  sheet"): a Rose Gold sheet's green line, drawn or its cut recorded, stays where it was drawn and nothing is set aside; a charm moved past it is refused, read here in this transaction)
    const protection = require("./_charmNestRoseStock");
    const band = old.metal === "rose" && (old.roseCutAt || old.rosePlanJson) ? await protection.keptBand(tx, col("Charm_Nest_Rose_Stock"), old) : null;
    if (band && band.error) return { error: `${band.error}: the moves were not saved.`, status: 409, refused: "line" };
    const placements = (Array.isArray(old.placements) ? old.placements : []).map(p => Object.assign({}, p)), charms = (Array.isArray(old.charms) ? old.charms : []).map(c => Object.assign({}, c));
    const missing = ids.filter(id => !placements.some(p => p && p.id === id) || !charms.some(c => c && c.id === id));
    if (missing.length) return { error: `${missing.length === 1 ? "A charm" : missing.length + " charms"} moved by hand left ${name} meanwhile: the moves were not saved.`, status: 409, refused: "gone", missing: missing.slice(0, 20) };
    const pose = p => (p ? { cxPt: +p.cxPt, cyPt: +p.cyPt, angle: +p.angle || 0, scale: +p.scale || 1 } : null), curOf = {}, wantOf = {}, baseOf = {};
    let moved = 0;
    for (const id of ids) {
      const p = placements.find(z => z && z.id === id), q = poses[id], f = "pose:" + id;
      curOf[f] = pose(p); wantOf[f] = pose({ cxPt: q.cxPt, cyPt: q.cyPt, angle: q.angle, scale: q.scale != null ? q.scale : p.scale });
      if (base && base[id]) baseOf[f] = pose(Object.assign({ scale: p.scale }, base[id]));
      if (!Mutations.same(curOf[f], wantOf[f])) moved++;
      Object.assign(p, { cxPt: +q.cxPt, cyPt: +q.cyPt, angle: +q.angle || 0 }, q.scale != null ? { scale: +q.scale } : {}, Number.isFinite(+q.wPt) && +q.wPt > 0 ? { wPt: +q.wPt } : {}, Number.isFinite(+q.hPt) && +q.hPt > 0 ? { hPt: +q.hPt } : {});
      const c = charms.find(z => z && z.id === id), pin = pins[id] && typeof pins[id] === "object" ? pins[id] : null;
      if (pin && pin.pinned && typeof pin.pinned === "object") { c.pinned = { cxPt: +pin.pinned.cxPt, cyPt: +pin.pinned.cyPt, angle: +pin.pinned.angle || 0, ...(Number.isFinite(+pin.pinned.size) && +pin.pinned.size !== 1 ? { size: +pin.pinned.size } : {}) }; delete c.arrivalPin; }
      if (pin && pin.manual && typeof pin.manual === "object") c.manual = { by: str(pin.manual.by, 80) || by, at: num(pin.manual.at) || now, ...(Number.isFinite(+pin.manual.size) && +pin.manual.size !== 1 ? { size: +pin.manual.size } : {}),
        ...(c.manual && c.manual.fit === "inplace" && +c.manual.size === +pin.manual.size ? { fit: "inplace" } : {}) };
    }
    if (band) {
      const past = protection.pastLine(band, placements, ids);
      if (past.length) return { error: `${name}: ${past.length === 1 ? "a charm" : past.length + " charms"} would cross its green line, which stays where it was drawn, so its charms stay ${band.cut.axis === "y" ? "above" : "to the left of"} it: the moves were not saved.`, status: 409, refused: "line", past: past.slice(0, 20) };
    } else {
      const guard = protection.protectedLayout(old);
      try { protection.assertProtected(guard, placements, old.metal); } catch (e) { return { error: `${name}: ${e.message}. Its green line is set aside first; try again.`, status: 409, refused: "line" }; }
    }
    const overwrote = Mutations.overlap(curOf, wantOf, base ? baseOf : null, old._w);
    const doc = { placements, charms, updatedAt: FV.serverTimestamp(), _w: Mutations.stampFields(old._w, ids.map(id => "pose:" + id), by, b.mid, now) };
    if (b.mark && typeof b.mark === "object") doc.manual = { at: num(b.mark.at) || now, by: str(b.mark.by, 80) || by, n: num(b.mark.n) || ids.length };
    if (b.release === true && (!cur || cur.tab === tab)) doc.manualEdit = null;
    if (moved) doc.filesOwed = now;   // (as a move between sheets marks it: the page's file job clears it once the files are written, putSheet { filesOwed: null })
    if (moved && contentOn) doc.contentRev = (num(old.contentRev) || 0) + 1;
    if (!band && old.rosePlanJson && protection.fingerprint && protection.fingerprint({ placements, charms }) !== old.roseFingerprint) Object.assign(doc, { rosePlanJson: null, rosePlanHash: null, roseFingerprint: null });   // (RGHAND: a Rose Gold line stays, with the fingerprint its shapes were drawn for)
    tx.set(ref, doc, { merge: true });
    return { ok: true, id: b.id, moved, overwrote, filesOwed: moved ? doc.filesOwed : (old.filesOwed || null) };
  });
  if (out && out.ok && roseRedraw) { try { await ref.set({ roseRedraw }, { merge: true }); } catch (_) { /* the line is drawn at its next Cut Sheet press */ } }   // (CLOUD STEP 10b, mode "on" only)
  if (out && out.ok) { try { const [p] = await db.getAll(ref, { fieldMask: ["updatedAt"] }); out.rev = revOf(p); } catch (_) {} }   // (the record's revision as written: the page keeps it, and its next question by revision answers "unchanged")
  return out;
}
/* (Paul 21 Nov 2026, item 12: "Pin" in a sheet card's piece dialog, on a staff computer while the cloud carries every run): the pin lived in that page's memory only (a viewer
   writes no workspace and saves no sheet), so it was gone after a reload and the cloud's nest never held the charm. A Pin / Unpin is a person's press now, the narrowest one:
     sheetLayoutPatch { id, by, tab?, pins: { <placement id>: { pinned: true | false } } }   (no poses)
   Pinned: the charm stays EXACTLY where the record has it (its pose is the record's, never the page's), with the record's own mark of a person's pin, `manual` { by, at }
   (the cloud's nest holds such a charm where it is and places the rest around it, _charmNestNestSlot.js prepare; every computer's card reads it from the record), and
   `pinned` at that pose. Unpinned: both taken off; a charm resized by hand (its mark carries a size) keeps its mark: refused in words, as its size is what holds it.
   Nothing moves, so no file is owed and no revision of the layout or contents moves. Refused in words as a move is: the laser cut it, another screen holds the sheet in
   Manual Control, the charm left the sheet. → { ok, id, pinned: [ids], unpinned: [ids], rev } | 409 { refused, error } */
async function sheetPinPatch(b, tab, by, now) {
  const pins = b.pins, ids = Object.keys(pins).filter(id => /^[\w\-:.~]{1,120}$/.test(id) && pins[id] && typeof pins[id] === "object" && typeof pins[id].pinned === "boolean").slice(0, 400);
  if (!ids.length) return { error: "no pin to write" };
  revTouch(b, ["s:" + b.id]);
  const ref = col(SHEETS).doc(b.id);
  const out = await db.runTransaction(async tx => {
    const snap = await tx.get(ref); if (!snap.exists) return { error: "This sheet is no longer in the Library.", status: 409, refused: "gone" };
    const old = snap.data() || {}, name = Placement.labelOf(old) || `Sheet ${b.id}`;
    if (num(old.laserDoneAt) > 0) return { error: `${name} has been cut on the laser: its charms can no longer change.`, status: 409, refused: "cut" };
    const cur = old.manualEdit && typeof old.manualEdit === "object" && old.manualEdit.tab ? old.manualEdit : null;
    if (cur && cur.tab !== tab && now - num(cur.at) < MANUAL_STALE_MS) return { error: `${str(cur.by, 80) || "Someone"} is moving ${name}'s charms by hand on another screen: the pin was not saved.`, status: 409, refused: "held", held: { by: str(cur.by, 80), at: num(cur.at) } };
    const placements = Array.isArray(old.placements) ? old.placements : [], charms = (Array.isArray(old.charms) ? old.charms : []).map(c => (c && typeof c === "object" ? Object.assign({}, c) : c));
    const missing = ids.filter(id => !placements.some(p => p && p.id === id) || !charms.some(c => c && c.id === id));
    if (missing.length) return { error: `${missing.length === 1 ? "That charm" : missing.length + " of those charms"} is no longer placed on ${name}: nothing was pinned or unpinned.`, status: 409, refused: "gone", missing: missing.slice(0, 20) };
    const pinned = [], unpinned = [];
    for (const id of ids) {
      const p = placements.find(z => z && z.id === id), c = charms.find(z => z && z.id === id), m = c.manual && typeof c.manual === "object" ? c.manual : null;
      if (pins[id].pinned === true) {
        c.manual = m ? Object.assign({}, m, { by: str(m.by, 80) || by, at: num(m.at) || now }) : { by, at: now };
        c.pinned = Object.assign({ cxPt: +p.cxPt, cyPt: +p.cyPt, angle: +p.angle || 0 }, m && Number.isFinite(+m.size) && +m.size > 0 && +m.size !== 1 ? { size: +m.size } : {});
        delete c.arrivalPin; pinned.push(id);
      } else {
        if (m && ((Number.isFinite(+m.size) && +m.size > 0 && +m.size !== 1) || m.fit === "inplace")) return { error: `${c.name || "That charm"} was resized by hand: its size is what holds it in place on ${name}. Open the sheet and change it in Manual Control. Nothing was unpinned.`, status: 409, refused: "sized" };
        delete c.manual; delete c.pinned; delete c.arrivalPin; unpinned.push(id);
      }
    }
    tx.set(ref, { charms, updatedAt: FV.serverTimestamp(), _w: Mutations.stampFields(old._w, ids.map(id => "pin:" + id), by, b.mid, now) }, { merge: true });
    return { ok: true, id: b.id, pinned, unpinned };
  });
  if (out && out.ok) { try { const [p] = await db.getAll(ref, { fieldMask: ["updatedAt"] }); out.rev = revOf(p); } catch (_) {} }
  return out;
}
/* S3 (21 Nov 2026: the charm window of a sheet card on a staff computer in mode "on": "Exclude from nest", "Include in nest" and "Move to <metal>" of a piece that belongs to no order
   changed only that page's memory: a viewer saves no sheet, so nothing reached the cloud, its nest never honoured it, and no other computer saw it). Each is a person's press now,
   saved on the sheet's record, which the cloud's nest reads and every computer's card shows:
     sheetLayoutPatch { id, by, tab?, dev?, charms: { <pool id or charm id>: { excluded: true | false } | { metal: <key> } } }   (no poses, no pins)
   · excluded true: the charm stays on the record, marked excluded (the cloud's nest leaves it out: _charmNestNestPieces.js rebuild, _charmNestNest.js activeCharms), its place is
     taken off the layout, and the sheet is marked changed (dirty: the nest step nests it again as it stands, its files written without it);
   · excluded false: the mark is taken off and a nest is owed (nestOwed): the cloud places it in the room the sheet has;
   · metal: a piece of no order the cloud cuts from its own file (a custom row: artwork added by hand, or a custom design of no order) leaves this sheet's record (its charm, its pool id,
     its place) and its row takes the new metal, on no sheet, for the cloud to place (cloudPlace, the record's run); a request is queued in the same press (runCmdPut placewaiting
     { ids: [the pool id] }), so the cloud places it on a sheet of that metal and says where in words (the page follows that request: cmdId).
   Refused in words, nothing changed: an order's piece (Hold or Take off acts on an order), the laser cut the sheet, its green line cut is recorded, another screen moves its pieces by
   hand, the piece left the sheet, a piece dropped on a computer before the cloud carried the run (no pool row: the cloud cannot cut it; Exclude is still taken) asked back in or moved.
   → { ok, id, excluded: [ids], included: [ids], moved: [{ poolId, metal, name }], cmdId?, cmdError?, rev } | 409 { refused, error } */
const S3_METALS = new Set(["gold", "silver", "rose", "gold10k", "gold14k"]);
const S3_LABEL = { gold: "Gold Filled", silver: "Sterling Silver", rose: "Rose Gold", gold10k: "10K Gold", gold14k: "14K Gold" };
async function sheetCharmPatch(b, tab, by, now) {
  const want = b.charms, keys = Object.keys(want).filter(k => /^[\w\-:.~]{1,160}$/.test(k) && want[k] && typeof want[k] === "object").slice(0, 20);
  if (!keys.length) return { error: "no piece to change" };
  for (const k of keys) { const w = want[k]; if (typeof w.excluded !== "boolean" && !(typeof w.metal === "string" && S3_METALS.has(w.metal))) return { error: `nothing to change on ${k}: say excluded (true or false) or a metal` }; }
  revTouch(b, ["s:" + b.id]);
  const ref = col(SHEETS).doc(b.id);
  /* (as a move by hand does, CLOUD STEP 10b, mode "on" only): a 10K / 14K sheet whose green line is drawn has it set aside first; the cloud draws it again once the sheet is written */
  let roseRedraw = null;
  if (!MARKED && !PREFIX && (await cloudMode()) === "on") {
    const cs = await ref.get(), od = cs.exists ? cs.data() || {} : {};
    if (["gold10k", "gold14k"].includes(od.metal) && !od.roseCutAt && (od.rosePlanJson || od.rosePlanHash) && !(num(od.laserDoneAt) > 0)) {
      try { await OPS.roseReopen({ sheetId: b.id, by }); } catch (e) { return { error: String((e && e.message) || e), status: 409, refused: "line" }; }
      roseRedraw = { at: now, by, line: true, cut: false };
    }
  }
  const out = await db.runTransaction(async tx => {
    const snap = await tx.get(ref); if (!snap.exists) return { error: "This sheet is no longer in the Library: nothing was changed.", status: 409, refused: "gone" };
    const old = snap.data() || {}, name = Placement.labelOf(old) || `Sheet ${b.id}`;
    if (num(old.laserDoneAt) > 0) return { error: `${name} has been cut on the laser: its charms can no longer change.`, status: 409, refused: "cut" };
    if (old.roseCutAt) return { error: `${name}'s green line cut is recorded: its charms can no longer change. Nothing was changed.`, status: 409, refused: "line" };
    const cur = old.manualEdit && typeof old.manualEdit === "object" && old.manualEdit.tab ? old.manualEdit : null;
    if (cur && cur.tab !== tab && now - num(cur.at) < MANUAL_STALE_MS) return { error: `${str(cur.by, 80) || "Someone"} is moving ${name}'s charms by hand on another screen: nothing was changed.`, status: 409, refused: "held", held: { by: str(cur.by, 80), at: num(cur.at) } };
    let charms = (Array.isArray(old.charms) ? old.charms : []).map(c => (c && typeof c === "object" ? Object.assign({}, c) : c)), placements = (Array.isArray(old.placements) ? old.placements : []).slice();
    let poolIds = (Array.isArray(old.poolIds) ? old.poolIds : []).map(String);
    const found = keys.map(k => ({ k, c: charms.find(c => c && (String(c.poolId || "") === k || String(c.id) === k)) }));
    const gone = found.filter(x => !x.c); if (gone.length) return { error: `That piece is no longer on ${name}: nothing was changed.`, status: 409, refused: "gone", missing: gone.map(x => x.k) };
    const rowRefs = found.filter(x => x.c.poolId).map(x => col(POOL).doc(String(x.c.poolId))), rowSnaps = rowRefs.length ? await txGetAll(tx, rowRefs) : [], rows = new Map(rowSnaps.filter(s => s.exists).map(s => [s.id, s.data() || {}]));
    const excluded = [], included = [], moved = [], rowWrites = [];
    for (const { k, c } of found) {
      const w = want[k], nm = c.name || "That piece", row = c.poolId ? rows.get(String(c.poolId)) : null;
      if (c.poolId && !(row && row.custom === true && (row.orderless === true || row.hand === true))) return { error: `${nm} is a piece of an order: an order's piece is held or taken off from its order, not left out by hand. Nothing was changed.`, status: 409, refused: "line" };
      const legacy = !c.poolId;
      const why = `${nm} was dropped on a computer before the cloud carried the run: the cloud cannot cut it from this sheet. Drop its file again (it then goes to the cloud), or leave it out. Nothing was changed.`;
      if (typeof w.metal === "string") {
        if (w.metal === old.metal) continue;
        if (legacy) return { error: why, status: 409, refused: "legacy" };
        if (!row.aiPath) return { error: `${nm} has no file of its own in the cloud: it cannot be moved to another metal. Nothing was changed.`, status: 409, refused: "nofile" };
        charms = charms.filter(x => x !== c); placements = placements.filter(p => !(p && String(p.id) === String(c.id))); poolIds = poolIds.filter(id => id !== String(c.poolId));
        rowWrites.push([col(POOL).doc(String(c.poolId)), { sheetId: null, material: w.metal, state: "ready", cloudPlace: true, runId: old.runId || row.runId || null, movedBy: by, movedAt: now, movedFrom: b.id, updatedAt: FV.serverTimestamp() }]);
        moved.push({ poolId: String(c.poolId), metal: w.metal, name: nm });
      } else if (w.excluded === true) {
        if (c.excluded === true) continue;
        c.excluded = true; c.excludedBy = by; c.excludedAt = now; delete c.pinned; delete c.manual; delete c.arrivalPin;
        placements = placements.filter(p => !(p && String(p.id) === String(c.id))); excluded.push(String(c.poolId || c.id));
      } else {
        if (c.excluded !== true) continue;
        if (legacy) return { error: why, status: 409, refused: "legacy" };
        c.excluded = false; delete c.excludedBy; delete c.excludedAt; included.push(String(c.poolId || c.id));
      }
    }
    if (!excluded.length && !included.length && !moved.length) return { ok: true, id: b.id, excluded, included, moved, same: true };
    const doc = { charms, placements, poolIds, charmCount: charms.length, dirty: true, layoutRev: num(old.layoutRev) + 1, contentRev: num(old.contentRev) + 1, updatedAt: FV.serverTimestamp(),
      _w: Mutations.stampFields(old._w, keys.map(k => "charm:" + k), by, b.mid, now) };
    if (included.length) doc.nestOwed = { at: now, n: included.length, by, why: "included by hand" };
    if (old.filesOwed) doc.filesOwed = null;   // (the nest owed now writes the files: owedNest nests a changed sheet that owes no files)
    if (old.rosePlanJson || old.rosePlanHash) Object.assign(doc, { rosePlanJson: null, rosePlanHash: null, roseFingerprint: null });
    tx.set(ref, doc, { merge: true });
    for (const [r, patch] of rowWrites) tx.set(r, patch, { merge: true });
    return { ok: true, id: b.id, runId: old.runId || null, name, excluded, included, moved };
  });
  if (out && out.ok && roseRedraw && !out.same) { try { await ref.set({ roseRedraw }, { merge: true }); } catch (_) { /* the line is drawn at its next Cut Sheet press */ } }
  if (out && out.ok && (out.moved || []).length) {
    // (the move's own request: the cloud places the piece on a sheet of its new metal and answers in words; a request lane that is not on says so there, in words)
    const runId = out.runId, ids = out.moved.map(m => m.poolId), to = S3_LABEL[out.moved[0].metal] || out.moved[0].metal;
    let q = null; try { q = runId ? await op_runCmdPut({ runId, dev: str(b.dev, 60) || "dviewer", by, cmd: { type: "placewaiting", ids, label: `Move ${out.moved[0].name} to ${to}`.slice(0, 150) } }) : { error: "the sheet belongs to no run" }; } catch (e) { q = { error: (e && e.message) || String(e) }; }
    if (q && q.ok) out.cmdId = q.id; else out.cmdError = String((q && q.error) || "no answer");
  }
  if (out && out.ok) { try { const [p] = await db.getAll(ref, { fieldMask: ["updatedAt"] }); out.rev = revOf(p); } catch (_) {} }
  return out;
}
async function op_getSheet(b) {
  if (!isId(b.id)) return { error: "bad id" };
  // LOCAL (see LOCAL_READS): the page holds this record at ifRev: one read of one field says whether it moved
  const ifRev = typeof b.ifRev === "string" && REV_FORM.test(b.ifRev) && b.verify !== true ? b.ifRev : null;
  if (ifRev !== null) {
    const [p] = await db.getAll(col(SHEETS).doc(b.id), { fieldMask: ["updatedAt"] });
    if (!p.exists) return { sheet: null };
    if (revOf(p) === ifRev) return { unchanged: true, rev: ifRev };
  }
  const s = await col(SHEETS).doc(b.id).get();
  if (!s.exists) return { sheet: null };
  const d = s.data(); d.updatedAt = ms(d.updatedAt); d.createdAt = ms(d.createdAt);
  await withFullBacks(d);
  await refreshLinks(d);
  return { sheet: (await readinessRecords([d]))[0], rev: revOf(s), ...(b.pieces === true ? { pools: (await op_poolGet({ poolIds: d.poolIds || [] })).pools } : {}) };   // (NOSTORE, Paul 23 Nov 2026: "no information on the computer": the sheet's pieces' rows with the sheet, in one answer)
}
/** LOCAL (see LOCAL_READS): several records in one call. keys 's:<sheet>' 't:<set>' 'r:<run>' 'c:<custom order key>' (at most MANY_MAX); ifRevs { key: rev }
    the revisions the page holds; full: a sheet whole, as getSheet answers it (its links as saved: a link that fails is recovered where it fails,
    charm-nest-assets.js), else its list entry. → { recs: { key: { rev, rec } }, gone: [keys], same: n (held at their revision, not sent), checkedAt } */
const MANY_MAX = 300, manyColl = kind => ({ s: SHEETS, t: SETS, r: RUNS, c: CUSTOM })[kind];   // (a function: the collections' names are declared further down)
async function op_getMany(b) {
  const keys = [...new Set((Array.isArray(b.keys) ? b.keys : []).map(String))].filter(k => REV_KEY.test(k) && (k[0] !== "c" || lineKeyOk(k.slice(2)))).slice(0, MANY_MAX);
  const held = b.ifRevs && typeof b.ifRevs === "object" ? b.ifRevs : {}, recs = {}, gone = [], want = [];
  const refOf = k => col(manyColl(k[0])).doc(k.slice(2)), heldRev = k => (typeof held[k] === "string" && REV_FORM.test(held[k]) && b.verify !== true ? held[k] : null);
  // the records held at a revision are asked for their update times alone (one read each); only those that moved are read whole
  const probe = keys.filter(k => heldRev(k) !== null);
  for (let i = 0; i < probe.length; i += 100) {
    const part = probe.slice(i, i + 100), snaps = await db.getAll(...part.map(refOf), { fieldMask: ["updatedAt"] });
    snaps.forEach((p, j) => { if (!p.exists) gone.push(part[j]); else if (revOf(p) !== heldRev(part[j])) want.push(part[j]); });
  }
  for (const k of keys) if (heldRev(k) === null) want.push(k);
  for (const kind of ["s", "t", "r", "c"]) {
    const ks = want.filter(k => k[0] === kind), rows = [];
    for (let i = 0; i < ks.length; i += 100) {
      const part = ks.slice(i, i + 100), snaps = await db.getAll(...part.map(refOf), ...(kind === "s" && b.full !== true ? [{ fieldMask: SLIM_SHEET }] : []));
      snaps.forEach((d, j) => { if (!d.exists) gone.push(part[j]); else rows.push([part[j], revOf(d), d.data()]); });
    }
    if (kind === "s") {
      const recordsOf = rows.map(([, , d], j) => Object.assign(d, { id: rows[j][0].slice(2) }));
      if (b.full === true) for (const d of recordsOf) { d.updatedAt = ms(d.updatedAt); d.createdAt = ms(d.createdAt); await withFullBacks(d); }
      else await withPlacements(recordsOf.map(d => [d.id, d]));
      const ready = await readinessRecords(recordsOf);
      rows.forEach(([k, rev], j) => { recs[k] = { rev, rec: b.full === true ? ready[j] : slim(ready[j]) }; });
    } else if (kind === "t") rows.forEach(([k, rev, d]) => { d.setId ||= k.slice(2); for (const f of ["updatedAt", "createdAt", "completedAt"]) d[f] = ms(d[f]); d.committedAt = ms(d.committedAt) || d.committedAt || null; recs[k] = { rev, rec: d }; });
    else if (kind === "r") for (const [k, rev, d0] of rows) { const d = await withLiveLines(k.slice(2), d0); if (!d) { gone.push(k); continue; } delete d.liveLines; d.updatedAt = ms(d.updatedAt); d.createdAt = ms(d.createdAt); recs[k] = { rev, rec: d }; }
    else rows.forEach(([k, rev, d]) => { recs[k] = { rev, rec: customRow(d, true) }; });
  }
  return { recs, gone, same: keys.length - want.length - gone.filter(k => !want.includes(k)).length, checkedAt: Date.now() };
}
/* ── FEED (Paul, 28 Oct 2026: "every press and every window to feel like a native app, and fewer cloud calls"; plan: phase 2, one changes feed per computer).
   ONE question for everything the page shows: what moved since the count `since`, the Library's revision count (bumpRev, the list of names above FEED_KEY).
   A computer asks it from one tab (charm-nest-sync-worker.js, the leader of its world) every 3 s while somebody works there, 15 s, 60 s; its tabs hear
   the answer and each surface reads only what it shows that moved: no surface keeps a timer of its own.
     changes { since, cg, watch } → { n, keys | reset, cg, orders, at }
       since   the count of the last answer (none: the count now, nothing else: the first ask)
       keys    the names written after since (FEED_KEY); reset: the page asked from before the list's memory (floor), from a count the list was not
               written with (mapN), or from a count larger than now (a sandbox reset began it again): every surface asks its own question again, once
       cg      the cancel counter (Charm_Nest_Rev/cancel, production): every writer of a cancel record raises it, the receipts mirror too, so a cg that moved
               is x:* whatever wrote it
       watch   { 'o:<order>': rev } the open order windows' Order_Rev (raised by every writer of a timeline, the stations' and the Team's too): orders
               gives each one's rev now, and a moved one is o:<order>. An order asked of for the first time is { 'o:<order>': '@<age>' }: the window
               read its timeline <age> ms ago (on the page's clock: a duration, so no two clocks are compared), and an Order_Rev written since
               (WATCH_SLACK before, for the question's way here) is o:<order> at once. Without it a station's event landing between the window's
               own read and the feed's first look at its order was the window's baseline, never news to it (until its ten-minute read).
   Cost: one read, one more for the cancel counter, one per watched order (at most WATCH_MAX). Reads only; the sandbox reads its own (revRef, PREFIX). ── */
const WATCH_MAX = 12, KEYS_MAX = 1200, WATCH_SLACK = 5000, WATCH_AGE_MAX = 24 * 3600000;
/** When an order's Order_Rev was last raised (ms): its `at` (every raise writes it, _orderTimeline touch) or its update time, the later. */
const raisedAt = snap => (snap && snap.exists ? Math.max(num((snap.data() || {}).at), snap.updateTime ? num(snap.updateTime.seconds) * 1000 + Math.floor(num(snap.updateTime.nanoseconds) / 1e6) : 0) : 0);
/* (the count is the four shards' counts, "lib.p.o.x" (FEED_SHARDS): a page holds it as it is given; a shard asked from before its list's memory, or whose count
   moved without its list, names its kinds' wildcards (p:*, o:*, x:* m:* a:*): those surfaces ask their own question; the Library's shard is a reset, as before) */
async function op_changes(b) {
  const parts = String(b.since == null ? "" : b.since).split("."), since = parts.length === FEED_SHARDS.length && parts.every(x => /^\d{1,15}$/.test(x)) ? parts.map(Number) : null;
  const watch = [...new Set((b.watch && typeof b.watch === "object" ? Object.keys(b.watch) : []).map(k => orderIdOf(String(k).replace(/^o:/, ""))).filter(Boolean))].slice(0, WATCH_MAX);
  const S = FEED_SHARDS.length, refs = FEED_SHARDS.map(x => shardRef(x.id)).concat(PREFIX ? [] : [db.collection(OrderCancel.REV_COL).doc(OrderCancel.REV_DOC)], watch.map(id => db.collection(PREFIX + Timeline.REV_COL).doc(id)));
  const snaps = await db.getAll(...refs), docs = snaps.slice(0, S).map(x => (x.exists ? x.data() || {} : {})), ns = docs.map(d => num(d.n));
  const out = { n: ns.join("."), at: Date.now() }, keys = new Set(), kn = {};
  if (since !== null) FEED_SHARDS.forEach((sh, i) => {
    const d = docs[i], n = ns[i], from = since[i];
    if (from === n) return;
    const kept = num(d.mapN) === n && !!d.changed && typeof d.changed === "object";
    if (from > n || !kept || from < num(d.floor)) { if (sh.id === "lib") out.reset = true; else for (const k of sh.kinds) keys.add(k + ":*"); }
    else for (const [k, v] of Object.entries(d.changed)) if (num(v) > from) { keys.add(k); kn[k] = num(v); }
  });
  if (!PREFIX) { const c = snaps[S], cg = c && c.exists ? num((c.data() || {}).n) : 0; out.cg = cg; if (b.cg != null && Number(b.cg) !== cg) keys.add("x:*"); }
  if (watch.length) {
    out.orders = {};
    const at = S + (PREFIX ? 0 : 1);
    watch.forEach((id, i) => {
      const snap = snaps[at + i], r = revOf(snap), had = b.watch["o:" + id] != null ? b.watch["o:" + id] : b.watch[id]; out.orders[id] = r;
      if (typeof had !== "string" || !had) return;
      if (had[0] === "@") { const age = Math.min(WATCH_AGE_MAX, Math.max(0, num(had.slice(1)))), t = raisedAt(snap); if (t && t >= Date.now() - age - WATCH_SLACK) keys.add("o:" + id); return; }   // (the first look: written since the window's read)
      if (had !== r) keys.add("o:" + id);
    });
  }
  if (keys.size && !out.reset) { out.keys = [...keys].slice(0, KEYS_MAX); out.kn = {}; for (const k of out.keys) if (kn[k]) out.kn[k] = kn[k]; }   // (kn: the count each name was written at, in its shard)
  return out;
}
/** Same-origin recovery of a saved PNG; never accepts an arbitrary caller URL. */
async function op_backPreview(b) {
  if (!isId(b.sheetId) || !isId(b.poolId)) return { error: "bad back identity" };
  const snap = await col(SHEETS).doc(b.sheetId).get();
  const sheet = snap.exists ? snap.data() : null;
  const face = b.face === "front" ? "front" : "back";   // (absent = the back, as every caller before the front engraving)
  const back = (sheet?.backPool || []).find(x => x.poolId === b.poolId && Faces.faceOf(x) === face);
  if (!back || !(sheet.poolIds || []).includes(b.poolId)) return { error: face === "front" ? "This front engraving no longer belongs to the sheet" : "This back no longer belongs to the sheet" };
  if (b.approvedAt && +b.approvedAt !== +back.approvedAt) return { error: "This engraving changed; refresh the sheet" };
  const bucket = admin.storage().bucket();
  let path = back.outputs?.png?.path;
  if (!path && back.outputs?.png?.url) {
    try {
      const url = new URL(back.outputs.png.url), match = url.pathname.match(/^\/v0\/b\/([^/]+)\/o\/(.+)$/);
      if (url.hostname === "firebasestorage.googleapis.com" && match && decodeURIComponent(match[1]) === bucket.name) path = decodeURIComponent(match[2]);
    } catch (_) {}
  }
  if (!path) return { error: "The saved back preview is unavailable" };
  const file = bucket.file(path), [meta] = await file.getMetadata();
  if (+meta.size > 2 * 1024 * 1024) return { error: "Back preview is too large" };
  const [bytes] = await file.download();
  if (bytes.length > 2 * 1024 * 1024 || bytes.subarray(0, 8).toString("hex") !== "89504e470d0a1a0a") return { error: "The saved preview is not a PNG" };
  return { dataUrl: "data:image/png;base64," + bytes.toString("base64"), approvedAt: back.approvedAt || null };
}
/** Links in a sheet record are rebuilt from the objects' current download tokens (older records may carry a token
 *  that a later re-upload replaced). Charm links missing at save time are filled from the charm library.
 *  This is optional enrichment, not a prerequisite for reading a saved layout: a slow Storage metadata lookup must
 *  never keep getSheet waiting indefinitely. Existing URLs survive failures and the bounded refresh below. */
const LINK_REFRESH_MS = 1500, LINK_REFRESH_CONCURRENCY = 12;
async function refreshLinks(d) {
  const bucket = admin.storage().bucket();
  const urlFor = async (path) => {
    if (!path) return null;
    try { const file = bucket.file(path); const [meta] = await file.getMetadata(); let t = meta.metadata && meta.metadata.firebaseStorageDownloadTokens; if (!t) return null; t = String(t).split(",")[0];
      return "https://firebasestorage.googleapis.com/v0/b/" + encodeURIComponent(bucket.name) + "/o/" + encodeURIComponent(path) + "?alt=media&token=" + encodeURIComponent(t); } catch (_) { return null; }
  };
  const paths = new Map();
  const link = (path, apply) => { if (!path) return; if (!paths.has(path)) paths.set(path, []); paths.get(path).push(apply); };
  for (const k of ["ai", "pdf", "labelled", "report", "preview"]) { const o = d.outputs && d.outputs[k]; if (o && o.path) link(o.path, u => { o.url = u; }); }
  for (const f of (d.label && d.label.files) || []) if (f.path) link(f.path, u => { f.url = u; });
  for (const k of ["index", "report"]) { const o = d.backOutputs && d.backOutputs[k]; if (o && o.path) link(o.path, u => { o.url = u; }); }
  for (const k of ["index", "report"]) { const o = d.frontOutputs && d.frontOutputs[k]; if (o && o.path) link(o.path, u => { o.url = u; }); }   // (the front records' own index and report, when the sheet has fronts)
  for (const bk of d.backPool || []) for (const k of ["ai", "png"]) { const o = bk.outputs && bk.outputs[k]; if (o && o.path) link(o.path, u => { o.url = u; }); }
  for (const c of d.charms || []) {
    const pngPath = c.pngPath || (c.hash ? "charmnest/charms/" + c.hash + ".png" : null), aiPath = c.aiPath || (c.hash ? "charmnest/charms/" + c.hash + ".ai" : null);
    link(pngPath, u => { c.thumbUrl = u; });
    link(aiPath, u => { c.aiUrl = u; });
  }
  const entries = [...paths]; if (!entries.length) return;
  let cursor = 0, closed = false, timer;
  const worker = async () => {
    while (!closed && cursor < entries.length) {
      const [path, targets] = entries[cursor++], url = await urlFor(path);
      // A late lookup neither mutates the answer after its deadline nor starts another optional request.
      if (!closed && url) for (const apply of targets) apply(url);
    }
  };
  try {
    await Promise.race([
      Promise.all(Array.from({ length: Math.min(LINK_REFRESH_CONCURRENCY, entries.length) }, worker)),
      new Promise(resolve => { timer = setTimeout(() => { closed = true; resolve(); }, LINK_REFRESH_MS); })
    ]);
  } finally { closed = true; clearTimeout(timer); }
}
/** Permanent delete of a sheet record and its output files, behind a passcode. Charm library copies are shared and stay. */
const DELETE_CODE = process.env.CHARM_NEST_DELETE_CODE || "975311";
async function op_deleteSheet(b) {
  if (!isId(b.id)) return { error: "bad id" };
  if (String(b.code || "") !== DELETE_CODE) return { error: "wrong passcode", status: 403 };
  const ref = col(SHEETS).doc(b.id);
  let cleared = [], splits = [];
  const d = await db.runTransaction(async tx => {
    splits = [];
    const snap = await tx.get(ref); if (!snap.exists) return null;
    const sheet = snap.data();
    if (!sheet.roseCutAt && (sheet.rosePlanJson || sheet.roseProtectedJson)) throw require('./_charmNestRoseStock').protectedConflict('A planned or protected ' + CutLine.cutWord(sheet.metal) + ' contour cannot be deleted');
    // the record goes in the SAME commit as every pointer to it: the pieces whose rows name this sheet become "on no sheet" (their
    // state and take-off marks are theirs and stay), and an open set stops listing it. A sheet gone with its pointers left behind
    // read "on sheet X" from the pool row and from the set, for a sheet nobody could open (the sheet-gone drift).
    const [pools, sets] = await Promise.all([
      tx.get(col(POOL).where("sheetId", "==", b.id).select("state", "setId", "orderId", "groupSize").limit(400)),
      tx.get(col(SETS).where("sheetIds", "array-contains", b.id).select("sheetIds", "committedAt", "laserDoneAt", "status").limit(20))]);
    const at = FV.serverTimestamp();
    tx.delete(ref);
    cleared = [];
    const here = new Map();   // group -> { pieces here, pieces the group has }: a pair whose other piece is elsewhere is told to the page (the rows already read; none are read for it)
    for (const p of pools.docs) {
      const r = p.data(); tx.set(p.ref, Object.assign({ sheetId: null, sheetName: null, sheetIdWas: b.id, updatedAt: at }, r.setId && r.setId === sheet.setId ? { setId: null } : {}), { merge: true }); cleared.push(p.id);
      const g = Placement.groupOfPool(p.id); if (g && num(r.groupSize) > 1 && !Placement.TAKE_OFF_STATES.has(r.state)) { const x = here.get(g) || here.set(g, { groupKey: g, here: 0, of: num(r.groupSize) }).get(g); x.here++; }
    }
    splits = [...here.values()].filter(x => x.here < x.of);
    // a set that was committed or cut keeps its record of what went to the laser; only an open one is edited
    for (const s of sets.docs) { const r = s.data(); if (r.committedAt || num(r.laserDoneAt) > 0) continue; tx.update(s.ref, { sheetIds: (r.sheetIds || []).filter(x => x !== b.id), updatedAt: at }); }
    return sheet;
  });
  if (d) {
    const bucket = admin.storage().bucket();
    await Promise.all(outputPaths(d).map(p => bucket.file(p).delete().catch(() => {})));
    // Approved back files are never deleted: those a Charm_Pool_Back record still names stay where they are, and the
    // rest go to the archive path, as a superseded approval's do.
    const backs = (d.backPool || []).filter(bk => bk && isPoolId(bk.poolId)), named = new Set();
    for (let i = 0; i < backs.length; i += 100) for (const s of await db.getAll(...backs.slice(i, i + 100).map(bk => col(BACK).doc(recKeyOf(bk))))) if (s.exists) for (const k of ["ai", "png"]) { const p = s.data().outputs && s.data().outputs[k] && s.data().outputs[k].path; if (p) named.add(p); }
    await archiveFiles(backs.flatMap(bk => ["ai", "png"].map(k => bk.outputs && bk.outputs[k] && bk.outputs[k].path)).filter(p => p && !named.has(p)).map(from => ({ from, to: archivePath(from) })));
  }
  return { ok: true, deleted: !!d, unlinked: cleared.length, ...(splits.length ? { splits } : {}) };
}
/** A sheet's own five files, and the .pdf beside its .ai, which is written only when the sheet is final (op_sheetPdf). */
const outputPaths = d => { const o = d.outputs || {}, ai = o.ai && o.ai.path; return [...new Set(["ai", "pdf", "labelled", "report", "preview"].map(k => o[k] && o[k].path).concat(ai && /\.ai$/.test(ai) ? [ai.replace(/\.ai$/, ".pdf")] : []).filter(Boolean))]; };
/* The archive path of a superseded approved file: charmnest/superseded/<the rest of its path> (the sandbox's stay under
   charmnest/sandbox/superseded/). Nothing there is read by the app; a bucket lifecycle rule can move it to cold storage. */
const archivePath = p => /^charmnest\/sandbox\//.test(p) ? p.replace(/^charmnest\/sandbox\//, "charmnest/sandbox/superseded/") : p.replace(/^charmnest\//, "charmnest/superseded/");
async function archiveFiles(list) {
  const bucket = list.length ? admin.storage().bucket() : null;
  await Promise.all(list.filter(f => /^charmnest\//.test(f.from) && !/^charmnest\/(sandbox\/)?superseded\//.test(f.from)).map(async ({ from, to }) => {
    try { await bucket.file(from).move(to); } catch (e) { if (!(e && (e.code === 404 || e.code === "404"))) console.warn(`[charmNestLibrary] ${from} could not be moved to ${to}: ${e && e.message}`); }
  }));
}
/* A sheet's .pdf is its .ai under a second name (an Illustrator file is a PDF), for whoever opens files by type. It was
   uploaded again, from the browser, with every save of every sheet; now it is made when the sheet is final (released
   full, its intake finished) and when its set is released for labels: a copy inside the bucket, made again only when
   the .ai changed. The record's outputs.pdf says where it is. */
async function op_sheetPdf(b) {
  const ids = [...new Set([].concat(b.ids || [], b.id || []).map(x => str(x, 80)).filter(isId))].slice(0, 60);
  if (!ids.length) return { error: "bad sheet id" };
  const bucket = admin.storage().bucket(), urls = {};
  for (const id of ids) {
    const ref = col(SHEETS).doc(id), snap = await ref.get(); if (!snap.exists) continue;
    const d = snap.data(), ai = d.outputs && d.outputs.ai && d.outputs.ai.path;
    if (d.archived || !ai || !/^charmnest\/.+\.ai$/.test(ai)) continue;
    const path = ai.replace(/\.ai$/, ".pdf"), src = bucket.file(ai), dst = bucket.file(path);
    try {
      if (FENCE) await fenceCheck();   // (CLOUDDRIVE C7: the cloud's call reads its fence again before a Storage write)
      const [[am], [pm]] = await Promise.all([src.getMetadata(), dst.getMetadata().catch(() => [null])]);
      const kept = pm && pm.metadata && String(pm.metadata.firebaseStorageDownloadTokens || "").split(",")[0], same = !!(kept && am.md5Hash && pm.md5Hash === am.md5Hash);
      if (!same) await src.copy(dst);
      const token = kept || crypto.randomUUID();
      if (!same) await dst.setMetadata({ contentType: "application/pdf", metadata: { firebaseStorageDownloadTokens: token } });
      urls[id] = "https://firebasestorage.googleapis.com/v0/b/" + encodeURIComponent(bucket.name) + "/o/" + encodeURIComponent(path) + "?alt=media&token=" + encodeURIComponent(token);
      // (CLOUDDRIVE P7: the cloud's call writes the record in one transaction fenced on its lease; a page's write is as before)
      if (FENCE) await db.runTransaction(async tx => { await fenceTx(tx); tx.update(ref, { "outputs.pdf": { path, url: urls[id] } }); });
      else await ref.update({ "outputs.pdf": { path, url: urls[id] } });
    } catch (e) { if (e && e.fenced) throw e; console.warn(`[charmNestLibrary] sheet ${id}: .pdf not made: ${e && e.message}`); }
  }
  return { ok: true, urls };
}
/* A calibration row is a statistic the fill estimate learns from — never part of the sheet record. A sheet that placed
   nothing has nothing to teach, so it is skipped, not refused: an error here used to travel all the way up and stop a run
   whose sheets were already written, verified and saved. */
async function op_putCalibration(b) {
  // calibration steers production nesting; a rehearsal's sheets are not evidence for it
  if (PREFIX) return { ok: true, skipped: "sandbox sheets are not calibration evidence" };
  const r = b.row || {};
  if (!(num(r.density) > 0) || !(num(r.count) > 0)) return { ok: true, skipped: "nothing to learn from this sheet" };
  // one row per sheet, the newest saving it: a sheet saved again as it fills replaces its row instead of adding one, so
  // the collection grows with the sheets made, not with every save (the station runs for days)
  const row = { sheetId: str(r.sheetId, 80), metal: str(r.metal, 12), count: num(r.count), cv: num(r.cv), largestFrac: num(r.largestFrac), density: num(r.density), placedAll: !!r.placedAll, clearancePt: num(r.clearancePt), createdAt: FV.serverTimestamp() };
  // (CLOUDDRIVE P7: the cloud's call writes its row in one transaction fenced on its lease; a page's write is as before)
  if (FENCE) { const cref = /^[\w.\-]{1,80}$/.test(row.sheetId) ? db.collection(CAL).doc(row.sheetId) : db.collection(CAL).doc(); await db.runTransaction(async tx => { await fenceTx(tx); tx.set(cref, row); }); }
  else if (/^[\w.\-]{1,80}$/.test(row.sheetId)) await db.collection(CAL).doc(row.sheetId).set(row);
  else await db.collection(CAL).add(row);
  calKept = null;
  return { ok: true };
}
async function op_getCalibration(b) {
  const snap = await db.collection(CAL).orderBy("createdAt", "desc").limit(Math.min(1000, num(b.limit) || 300)).get();
  return { rows: snap.docs.map(d => d.data()) };
}
/* server solver fallback: create the job, fire the background function, poll by id */
async function op_startJob(b) {
  const job = b.job; if (!job || !Array.isArray(job.pieces) || !job.pieces.length) return { error: "no job" };
  if (job.pieces.length > 400) return { error: "too many pieces" };
  const id = "job-" + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  await db.collection(JOBS).doc(id).set(Object.assign({ id, sheetId: str(b.sheetId, 80), status: "pending", trials: 0, createdAt: FV.serverTimestamp(), updatedAt: FV.serverTimestamp(), pieceCount: job.pieces.length }, PREFIX ? { sandbox: true } : {}));   // (the jobs collection is shared: a sandbox job says so, and the sandbox wipe deletes only those)
  require("./_charmNestCloudRoute").post("charmNestSolve-background", { id, job }, { headers: { "X-Charm-Nest-Job": id } }).catch(err => console.warn("[charmNestLibrary] background kick failed", err.message));
  return { ok: true, id };
}
/** Recent jobs (solver, master indexing, agent kicks) with their stage and age, so a stalled one can be seen for what it is. */
async function op_jobList(b) {
  const lim = Math.min(50, Math.max(1, num(b.limit) || 20));
  const s = await db.collection(JOBS).orderBy("createdAt", "desc").limit(lim).get();
  const now = Date.now();
  return { jobs: s.docs.map(d => { const j = d.data(); const up = ms(j.updatedAt), cr = ms(j.createdAt); return { id: d.id, kind: j.kind || "solver", status: j.status, stage: j.stage || null, done: j.done || 0, total: j.total || 0, name: j.name || null, path: j.path || null, error: j.error || null, createdAt: cr, updatedAt: up, silentForMs: up ? now - up : null, result: j.result ? { charms: j.result.charms, labelled: j.result.labelled, blocked: (j.result.blocked || []).length } : null }; }) };
}
/* NESTDEBUG (Paul, 21 Nov 2026: "unlock it, I want to test on the cloud"): READ ONLY. A nest job's own record, each of its slots' records (tries, state, how it ended, the size of the
   layout it kept) and its prepared input (gzip, base64, when under 4.5 MB): what a failed cloud nest did, read from the cloud. Writes nothing. */
async function op_nestDebugGet(b) {
  if (!isId(b.id)) return { error: "bad id" };
  const jref = db.collection(JOBS).doc(b.id), js = await jref.get(); if (!js.exists) return { job: null };
  const j = js.data() || {}; j.updatedAt = ms(j.updatedAt); j.createdAt = ms(j.createdAt); if (j.result && j.result.layoutJson) j.result = Object.assign({}, j.result, { layoutJson: String(j.result.layoutJson).length });
  const ss = await jref.collection("slots").get(), slots = {};
  for (const d of ss.docs) { const x = Object.assign({}, d.data() || {}); if (x.bestJson) x.bestJson = String(x.bestJson).length; for (const k of Object.keys(x)) if (x[k] && typeof x[k].toMillis === "function") x[k] = x[k].toMillis(); slots[d.id] = x; }
  let input = null, inputBytes = 0;
  if (b.input === true && j.inputPath && /^charmnest\/jobs\/[\w\-~]+\/input\.json\.gz$/.test(String(j.inputPath))) {
    try { const [buf] = await admin.storage().bucket().file(String(j.inputPath)).download(); inputBytes = buf.length; if (buf.length <= 4.5e6) input = buf.toString("base64"); } catch (e) { input = null; inputBytes = -1; }
  }
  return { job: j, slots, inputBytes, input };
}
async function op_getJob(b) {
  if (!isId(b.id)) return { error: "bad id" };
  const s = await db.collection(JOBS).doc(b.id).get();
  if (!s.exists) return { job: null };
  const d = s.data(); d.updatedAt = ms(d.updatedAt); d.createdAt = ms(d.createdAt);
  return { job: d };
}
async function op_stopJob(b) {
  if (!isId(b.id)) return { error: "bad id" };
  // (CLOUDDRIVE build step 6: who asked and why, so the cloud's nest of a sheet a PERSON stopped waits for its Nest press, and one the run's Stop stopped is asked again on Resume)
  await db.collection(JOBS).doc(b.id).set({ stopRequested: true, stopFor: b.for === "run" ? "run" : "person", stopBy: str(b.by, 80) || null, stopWhy: str(b.why, 160) || null, stopAt: Date.now(), updatedAt: FV.serverTimestamp() }, { merge: true });
  return { ok: true };
}

/* Claude jobs (review / naming) run in charmNestAgent-background; the payload
   (images) is passed straight through to the kick so Firestore never stores it.
   In the sandbox the jobs and their parked payloads are the sandbox's own (Sandbox_Charm_Nest_Agent, marked sandbox:true,
   and charmnest/sandbox/agent/), which its reset clears. And since the sandbox replays copies of the snapshot's orders,
   the same words come to Claude again and again: an engraving reading is looked up by what Claude would be asked, less
   the order number, and one paid for once answers every copy (AGENT_CACHE: written once by charmEngrave-background,
   never overwritten, and kept by the reset). A hit starts no job at all; its id names the cached reading. Production
   asks Claude every time, as before. */
const AGENT = "Charm_Nest_Agent", AGENT_CACHE = "Sandbox_Charm_Nest_Agent_Cache";
/** The cache key of an engraving reading: a hash of the request Claude would get (instructions, schema, model, effort
    and the words), built with the order number left out. */
function agentCacheKey(mode, payload) {
  const Agent = require("./_charmNestAgent"), req = Agent.buildRequest(mode, Object.assign({}, payload, { order: "" }));
  if (req.error) return null;
  return require("crypto").createHash("sha256").update(JSON.stringify([1, mode, Agent.MODEL, req.effort, req.system, req.schema, req.content])).digest("hex").slice(0, 40);
}
/** A cached reading told for this order: the order it was first read for is named as this one (its reasoning may say it). */
const forOrder = (result, from, to) => (result && from && to && from !== to && /^\d{5,20}$/.test(from) ? JSON.parse(JSON.stringify(result).split(from).join(to)) : result);
async function op_startAgent(b) {
  const mode = ["grouping", "layout", "name", "place", "packing", "labelRead", "engraveIntent", "engraveReview", "customRead", "monoAssist"].includes(b.mode) ? b.mode : null;
  if (!mode || !b.payload) return { error: "mode and payload required" };
  const fnName = /^engrave/.test(mode) ? "charmEngrave-background" : mode === "monoAssist" ? "charmNestMonogramAssist-background" : "charmNestAgent-background";   // (monoAssist: the AI assembler of a monogram, charmNestMonogramAssist-background)
  const order = String(b.payload.order || "").replace(/\D/g, "").slice(0, 20);
  const cacheKey = PREFIX && mode === "engraveIntent" ? agentCacheKey(mode, b.payload) : null;
  if (cacheKey) { const hit = await db.collection(AGENT_CACHE).doc(cacheKey).get(); if (hit.exists && hit.data().result) return { ok: true, id: `agentc-${cacheKey}${order ? "-" + order : ""}`, cached: true }; }
  const id = "agent-" + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  // Background functions accept only a small request body (the images made the
  // kick 413), so the payload is parked in Storage and the job reads it back.
  const payloadPath = `charmnest/${PREFIX ? "sandbox/" : ""}agent/${id}.json`;
  await admin.storage().bucket().file(payloadPath).save(Buffer.from(JSON.stringify(b.payload)), { resumable: false, contentType: "application/json", metadata: { cacheControl: "no-store" } });
  await db.collection(PREFIX + AGENT).doc(id).set(Object.assign({ id, mode, status: "pending", payloadPath, sheetId: str(b.sheetId, 80), sourceName: str(b.sourceName, 120), createdAt: FV.serverTimestamp(), updatedAt: FV.serverTimestamp() }, PREFIX ? { sandbox: true, cacheKey, order: order || null } : {}));
  const fetch = require("node-fetch");
  const base = process.env.URL || process.env.DEPLOY_PRIME_URL || "https://goldenspike.app";
  const kick = await fetch(`${base}/.netlify/functions/${fnName}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(PREFIX ? { id, mode, sandbox: true } : { id, mode }) }).catch(err => ({ ok: false, status: 0, statusText: err.message }));
  if (!kick.ok && kick.status !== 202) {
    // nothing will read the parked payload now (a retry parks its own); the job record keeps the error
    await admin.storage().bucket().file(payloadPath).delete().catch(() => {});
    await db.collection(PREFIX + AGENT).doc(id).set({ status: "error", error: `kick failed: ${kick.status} ${kick.statusText || ""}`, updatedAt: FV.serverTimestamp() }, { merge: true }); return { error: `could not start the background job (${kick.status})` };
  }
  return { ok: true, id };
}
async function op_getAgent(b) {
  if (!isId(b.id)) return { error: "bad id" };
  const cached = PREFIX && /^agentc-([0-9a-f]{40})(?:-(\d{1,20}))?$/.exec(b.id);
  if (cached) {
    const s = await db.collection(AGENT_CACHE).doc(cached[1]).get(); if (!s.exists) return { job: null };
    const d = s.data(); return { job: { id: b.id, mode: d.mode, status: "done", error: null, result: forOrder(d.result, d.order, cached[2]) || null, startedAt: null, createdAt: ms(d.createdAt), cached: true } };
  }
  let s = await db.collection(PREFIX + AGENT).doc(b.id).get();
  if (!s.exists && PREFIX) s = await db.collection(AGENT).doc(b.id).get();   // a sandbox job started before they had their own collection
  if (!s.exists) return { job: null };
  const d = s.data(); return { job: { id: d.id, mode: d.mode, status: d.status, error: d.error || null, result: d.result || null, startedAt: ms(d.startedAt), createdAt: ms(d.createdAt) } };
}


/* ═══ Charm Sorter ⇄ Design Station bridge — master index, pool, backs, sets, runs, maps (design §12, §13) ═══
   Every query below is a single-field equality or range, like the rest of this file: no composite indexes. */
const Master = require("./_charmNestMaster");
const OPS_LATE = {};   // (ops defined above the OPS table that are added to it once it exists)
const POOL = "Charm_Pool", BACK = "Charm_Pool_Back", SETS = "Charm_Nest_Sets", COUNTERS = "Charm_Nest_Counters", RUNS = "Charm_Nest_Runs", RUN_LINES = "Charm_Nest_Run_Lines", RUN_LIVE = "Charm_Nest_Run_Live", RELEASE = "Charm_Nest_Release", BRIDGE = "Design_Bridge", ALIASES = "Charm_Sku_Aliases", NODESIGN = "Charm_Sku_NoDesign", OPTMAP = "Charm_Option_Map";
// the learned maps: shared and read by both sides, but a sandbox answer is written to Sandbox_<name> only (see the top of this file)
const SANDBOX_MAPS = [ALIASES, NODESIGN, OPTMAP];
const isDay = d => /^\d{4}-\d{2}-\d{2}$/.test(String(d || ""));
const isPoolId = s => /^(?:\d{5,20}|CUSTOM-\d{8}-\d{1,6})_\d{5,20}_\d{1,3}$/.test(String(s || ""));   // (CUSTOMPOOL, 28 Oct 2026: a piece that belongs to no order is named CUSTOM-<yyyymmdd>-<n>, op_customPiecePut)
/* The fields of a pool row that the writes below look at before they change it (what a row says of its run, its state, its sheet and its
   take-off marks; and what the order's timeline names of the sheet a piece leaves): read with only these, never the whole row. */
const POOL_PUT_FIELDS = ["runId", "state", "sheetId", "setId", "sheetName", "updatedAt", "repooledAt", "heldAt", "removedAt", "heldBy", "removedBy", "side", "groupSize", "quantity"];
const POOL_EVENT_FIELDS = ["state", "sheetId", "sheetName", "setId", "material", "metal", "orderId", "lineKey", "transactionId", "removedAt", "movedAt", "committedAt", "side", "groupSize"];
const tokenUrl = async (path) => { if (!path) return null; try { const bucket = admin.storage().bucket(); const [meta] = await bucket.file(path).getMetadata(); let t = meta.metadata && meta.metadata.firebaseStorageDownloadTokens; if (!t) return null; t = String(t).split(",")[0]; return "https://firebasestorage.googleapis.com/v0/b/" + encodeURIComponent(bucket.name) + "/o/" + encodeURIComponent(path) + "?alt=media&token=" + encodeURIComponent(t); } catch (_) { return null; } };
async function withLinks(e) { if (!e) return e; const jobs = []; if (e.aiPath) jobs.push(tokenUrl(e.aiPath).then(u => { if (u) e.aiUrl = u; })); if (e.thumbPath) jobs.push(tokenUrl(e.thumbPath).then(u => { if (u) e.thumbUrl = u; })); for (const s of Object.values(e.sizes || {})) { if (s.aiPath) jobs.push(tokenUrl(s.aiPath).then(u => { if (u) s.aiUrl = u; })); if (s.thumbPath) jobs.push(tokenUrl(s.thumbPath).then(u => { if (u) s.thumbUrl = u; })); } await Promise.all(jobs); return e; }

// ── master index ──
async function op_masterPutIndex(b) { const r = await Master.putIndex(db, FV, b); return Object.assign({ ok: true }, r); }
async function op_masterEditorPut(b) { const r = await Master.editorPut({ db, FV, tokenUrl, bucket: admin.storage().bucket() }, b); if (r && r.entry) r.entry = await withLinks(r.entry); if (r && Array.isArray(r.siblingEntries)) r.siblingEntries = await Promise.all(r.siblingEntries.map(e => withLinks(e))); return r; }   // REPOEDIT: the Charm Editor's "Update repository charm" (repo upload token; one entry, one transaction)
async function op_masterGet(b) {
  const sku = String(b.sku || "").trim().toUpperCase(); if (!Master.isSku(sku)) return { entry: null, error: "bad sku" };
  const s = await db.collection(Master.INDEX).doc(sku).get();
  return { entry: s.exists ? await withLinks(Master.slimEntry(s.data())) : null };
}
async function op_masterGetMany(b) {
  const skus = [...new Set((b.skus || []).map(s => String(s).trim().toUpperCase()).filter(Master.isSku))].slice(0, 300); const out = {};
  for (let i = 0; i < skus.length; i += 30) { const snaps = await db.getAll(...skus.slice(i, i + 30).map(s => db.collection(Master.INDEX).doc(s))); for (const s of snaps) if (s.exists) out[s.id] = b.bare ? Master.slimEntry(s.data()) : await withLinks(Master.slimEntry(s.data())); }   // (bare: the record alone, no Storage link: a run that only asks whether its SKUs landed)
  return { entries: out };
}
/* A custom design saved to the repository (plans/save-to-repo-1011, _charmNestCustomSave.js): customSaveGet reads the order's save record; customSaveCommit (behind the repo upload
   token, refused in the sandbox) writes the SKU's index entry (create-only), its file record, the listing's alias and the save record in one transaction. No Etsy call here. */
const CustomSave = require("./_charmNestCustomSave");
async function op_customSaveGet(b) { return CustomSave.get({ db }, b); }
async function op_customSavePending(b) { return CustomSave.pending({ db }, b); }   // KEEP B6: the saved designs whose Etsy step is not done (read only)
async function op_customSaveIntent(b) { return CustomSave.intent({ db, FV }, b); }   // KEEP B7: the server's copy of "this order wants this file saved" (writes only Charm_Custom_Intents)
async function op_customSaveCommit(b) { return CustomSave.commit({ db, FV, tokenUrl, bucket: admin.storage().bucket() }, b); }
/** What changes whenever the index does: how many entries it holds, and when one was last indexed (masterPutIndex: every write of an
    entry stamps indexedAt) and last edited (masterPatch: pair, facing, angle, engravable ... all stamp updatedAt; a removal changes the
    count), and the shape the entries are sent in (Master.SHAPE: the code that makes them). A background reload of the library, or a page
    that kept a copy of it (charm-nest-master-cache.js), that finds these as they were reads nothing more (Master.load). */
async function masterIndexSig() {
  const ix = db.collection(Master.INDEX);
  const [n, indexed, edited] = await Promise.all([ix.count().get(), ix.orderBy("indexedAt", "desc").limit(1).select("indexedAt").get(), ix.orderBy("updatedAt", "desc").limit(1).select("updatedAt").get()]);
  return { count: n.data().count, indexedAt: indexed.size ? ms(indexed.docs[0].data().indexedAt) : null, updatedAt: edited.size ? ms(edited.docs[0].data().updatedAt) : null, shape: Master.SHAPE };
}
/* The index in parts, in SKU (document id) order: a part holds up to `limit` entries, what fits in ANSWER_BYTES and what
   was read within ANSWER_MS, and `next` is the SKU after which the next part starts (null at the end of the index). It
   used to be the first 3,000 documents Firestore handed out, in no set order, and a library past that lost the rest
   without a word. The first part says the index's signature (index), read before any entry is: a change made while the
   parts are read shows as a change the next time. */
/** The whole index in one answer (FASTOPEN: `whole`): read in SKU order by many queries side by side, and kept by this instance while its signature stands. */
const MASTER_CUTS = ["", ..."BCDEFGHIKLMNOPRSTUW", null]; let masterKept = null;
/* READCUT (Paul, 25 Nov 2026: Firestore cost; the read meter: one page opened at night read the whole library, ~9,900 documents, because pages land on whichever instance is free and
   few of them held it): the library as last read is kept ONCE in Storage, under its signature (the count and the newest change of its records), and any instance whose own copy is
   older takes that file when the signature is the same (no database read); a file of another signature is never used, and the first instance that finds it older reads the library
   and writes the file again. Never on a computer: in the cloud's own bucket. */
const MASTER_WHOLE_FILE = "charmnest/cache/master-whole.json.gz";
async function masterFileGet(sig) { try { if (PREFIX) return null; const [buf] = await admin.storage().bucket().file(MASTER_WHOLE_FILE).download(), d = JSON.parse(require("zlib").gunzipSync(buf).toString("utf8")); return d && d.v === 1 && d.sig === sig && Array.isArray(d.entries) && Array.isArray(d.shells) ? d : null; } catch (_) { return null; } }
function masterFilePut(sig, entries, shells) { try { if (PREFIX) return; admin.storage().bucket().file(MASTER_WHOLE_FILE).save(require("zlib").gzipSync(Buffer.from(JSON.stringify({ v: 1, sig, entries, shells }), "utf8")), { contentType: "application/gzip", resumable: false }).catch(() => null); } catch (_) { /* the next reader writes it */ } }
async function masterWhole() {
  const index = await masterIndexSig(), sig = JSON.stringify(index);
  if (!masterKept || masterKept.sig !== sig) {
    const kept = await masterFileGet(sig);
    if (kept) masterKept = { sig, entries: kept.entries, shells: kept.shells };
    else {
      const snaps = await Promise.all(MASTER_CUTS.slice(0, -1).map((lo, i) => { let q = db.collection(Master.INDEX); if (lo) q = q.where(docOrder(), ">=", lo); if (MASTER_CUTS[i + 1]) q = q.where(docOrder(), "<", MASTER_CUTS[i + 1]); return q.get(); }));
      const entries = [], shells = []; for (const x of snaps) for (const d of x.docs) { const e = d.data(); if (e.sku) entries.push(Master.slimEntry(e)); else shells.push(d.id); }
      masterKept = { sig, entries: entries.sort((x, y) => x.sku.localeCompare(y.sku)), shells };
      masterFilePut(sig, masterKept.entries, masterKept.shells);
    }
  }
  return { entries: masterKept.entries, shells: masterKept.shells, index, next: null, truncated: false };
}
async function op_masterList(b) {
  if (b.since && typeof b.since === "object" && !b.cursor && !b.q && !b.masterHash) return masterListSince(b);
  if (b.whole === true && PACK && !b.cursor && !b.q && !b.masterHash && !b.links) return masterWhole();
  const began = Date.now(), q = str(b.q, 80).toUpperCase(), limit = Math.min(3000, Math.max(1, num(b.limit) || 1500));
  const index = b.cursor ? null : await masterIndexSig(), rows = [], size = q || b.masterHash ? 500 : Math.min(500, limit);   // a few entries (the connections check) read a few
  let after = b.cursor ? str(b.cursor, 80) : null, used = 0, next = null, truncated = false;
  const shells = [];   // COST (Oct 2026): the documents read that are no entry, so the page knows how many documents its copy stands for (masterListSince)
  read: for (;;) {
    let page = db.collection(Master.INDEX).orderBy(docOrder()).limit(size); if (after) page = page.startAfter(after);
    const snap = await page.get();
    for (const d of snap.docs) {
      const e = d.data(), r = e.sku ? Master.slimEntry(e) : null;   // a shell without a SKU (a patch on an unindexed SKU) is not an entry
      if (!r && !q && !b.masterHash) shells.push(d.id);
      if (r && (!b.masterHash || r.masterHash === b.masterHash) && (!q || String(r.sku || "").includes(q))) {
        const n = bytesOf(r);
        if (rows.length && used + n > ANSWER_BYTES) { next = after; truncated = true; break read; }
        rows.push(r); used += n;
      }
      after = d.id;
      if (rows.length >= limit) { next = after; break read; }
    }
    if (snap.size < size) break;
    if (Date.now() - began > ANSWER_MS) { next = after; truncated = true; break; }
  }
  rows.sort((x, y) => x.sku.localeCompare(y.sku));
  if (b.links) for (const r of rows) await withLinks(r);
  return Object.assign({ entries: rows, next, truncated }, index ? { index } : {}, !q && !b.masterHash ? { shells } : {});
}
/* COST (Oct 2026): a page that holds the whole index and sees its signature move (a re-index, a patch, a custom save, a removal: checked every
   2 to 10 minutes on every sorter tab) read all of it again, about 7,000 documents. It now sends what its copy was read with (since: the
   signature's indexedAt and updatedAt, and `docs`, how many documents the copy stands for: its entries and shells) and is answered with the
   entries written at or after those stamps (every write of an entry stamps one of them: putIndex and a custom save indexedAt, masterPatch
   updatedAt), each a single-field range query, no composite index. A removal is never in such a read, so the count says it: the signature
   (read FIRST) must hold exactly the copy's documents plus those created since (a document's createTime later than both stamps); anything
   else (a removal, a create that landed during the read, a store that gives no createTime, more than MASTER_SINCE_MAX changed) answers
   { full: true } and the page reads the whole index as before. `since` is the stamp floored to the millisecond and asked with >=, so a write
   in the same millisecond is read again rather than missed. */
const MASTER_SINCE_MAX = 2500;
/* A document created after a copy was read has a createTime later than every stamp that copy's signature held (a creating write stamps the
   commit time it is created at). Counting one too MANY as created only costs a whole read (the count no longer matches); one too few could hide
   a removal behind it, which is why a store that gives no createTime is read whole. (The stamps are compared in milliseconds: a create in the very
   millisecond of the last write before the signature was read is the one case this cannot tell.) */
const createdMs = d => (d && d.createTime && typeof d.createTime.toMillis === "function" ? d.createTime.toMillis() : null);
async function masterListSince(b) {
  const index = await masterIndexSig(), s = b.since, docs = Math.round(num(s.docs)), full = { entries: [], next: null, truncated: false, full: true, index };
  const sI = num(s.indexedAt), sU = num(s.updatedAt);
  if (!(sI > 0) || !(docs >= 0) || s.shape !== index.shape) return full;
  const ix = db.collection(Master.INDEX), at = v => admin.firestore.Timestamp.fromMillis(Math.floor(v));
  const asks = [ix.where("indexedAt", ">=", at(sI)).limit(MASTER_SINCE_MAX + 1).get()];
  if (index.updatedAt != null) asks.push(ix.where("updatedAt", ">=", at(sU > 0 ? sU : 0)).limit(MASTER_SINCE_MAX + 1).get());   // (no stamp yet when the copy was read: every patched entry)
  const snaps = await Promise.all(asks);
  if (snaps.some(x => x.size > MASTER_SINCE_MAX)) return full;
  const changed = new Map(); for (const x of snaps) for (const d of x.docs) changed.set(d.id, d);
  const newest = Math.max(sI, sU > 0 ? sU : 0); let created = 0;
  for (const d of changed.values()) { const c = createdMs(d); if (c == null) return full; if (c > newest) created++; }
  if (index.count !== docs + created) return full;
  const entries = [], shells = []; let used = 0;
  for (const d of changed.values()) {
    const e = d.data(), r = e.sku ? Master.slimEntry(e) : null;
    if (!r) { shells.push(d.id); continue; }
    used += bytesOf(r); if (used > ANSWER_BYTES) return full;
    entries.push(r);
  }
  return { entries, shells, next: null, truncated: false, since: true, index };
}
async function op_masterPatch(b) {
  const sku = String(b.sku || "").trim().toUpperCase(); if (!Master.isSku(sku)) return { error: "bad sku" };
  const p = b.patch || {}; const doc = { updatedAt: FV.serverTimestamp() };
  if (typeof p.engravable === "boolean") { doc.engravable = p.engravable; doc.engravableBy = "operator"; }
  if (p.upAngle != null) { doc.upAngle = num(p.upAngle); doc.upSource = "operator"; }
  if (Array.isArray(p.backKeepOut)) doc.backKeepOut = p.backKeepOut.slice(0, 50);
  if (p.blocked === null) { doc.blocked = FV.delete(); doc.conflict = FV.delete(); }
  if (p.labelSource) doc.labelSource = str(p.labelSource, 20);
  // a person's decision on a doubtful design (charm-nest-pair.js): `pair` {bodies 2 to 8, mismatched}, or null for "one charm"; a re-index keeps it (putIndex)
  if (p.pair !== undefined) { const x = Master.cleanPair(p.pair); if (x !== undefined) { doc.pair = x === null ? FV.delete() : x; doc.pairBy = "operator"; } }
  // the way the drawing faces, "L" or "R", as a person says it (amendment 2); null gives the decision back to the indexer; a re-index keeps it (putIndex)
  if (p.facing !== undefined) { const x = Master.cleanFacing(p.facing); if (x !== undefined) { if (x === null) { doc.facing = FV.delete(); doc.facingBy = FV.delete(); } else { doc.facing = x; doc.facingBy = "operator"; } } }
  // the same for each body of a MISMATCHED design (a flat list of L, R or null, body 0 first); the person's word, kept through a re-index
  if (p.facings !== undefined) { const x = Master.cleanFacings(p.facings); if (x !== undefined) { if (x === null) doc.facings = FV.delete(); else { doc.facings = x; doc.facingBy = "operator"; } } }
  if (p.confirmedBy) { doc.confirmedBy = str(p.confirmedBy, 80); doc.confirmedAt = FV.serverTimestamp(); }
  const ref = db.collection(Master.INDEX).doc(sku); if (!(await ref.get()).exists) return { error: "not indexed: " + sku };   // a patch never creates a shell entry
  await ref.set(doc, { merge: true });
  return { ok: true };
}
async function op_masterPutFile(b) { return Master.putFile(db, FV, b); }
/** The 200 master files indexed last, newest first (it took the first 200 Firestore handed out and sorted those), as many
    as fit in one answer (a file's record keeps lists of up to 2,000 SKUs); and the index's signature (masterIndexSig). */
async function op_masterListFiles(b = {}) {
  /* A page that holds the files sends the signature they came with (ifFilesSig: how many records, the newest one's stamp;
     every write of a file record stamps indexedAt, a removal changes the count): unchanged, they are not read or sent again
     (the background reload asked for every file record, with the lists of up to 2,000 SKUs each, at every orders check). */
  const filesSig = await collSig(Master.FILES, "indexedAt");
  if (filesSig && b.ifFilesSig === filesSig) return { unchanged: true, filesSig, index: await masterIndexSig() };
  const [snap, index] = await Promise.all([db.collection(Master.FILES).orderBy("indexedAt", "desc").limit(200).get(), masterIndexSig()]);
  const rows = snap.docs.map(d => { const r = d.data(); r.indexedAt = ms(r.indexedAt); return r; }), budget = answerBudget();
  let n = 0; while (n < rows.length && budget.fits(rows[n])) n++;
  return Object.assign({ files: rows.slice(0, n), index, truncated: n < rows.length }, filesSig ? { filesSig } : {});
}
/** Remove SEVERAL SKUs from the index in one call: the Master tab's Delete on a charm (one design carries several SKUs, all removed with it) and "delete these N" for a search (the 26 old HEARTKEY keys left
    from an earlier master, 15 Oct 2026). It sits behind the SAME single-use delete token as masterRemoveSku (_charmNestRepoAuth.js LIBRARY: delete-sku), so it is the password, every time. Only the index
    entries go; the design files stay in Storage (as masterRemoveSku leaves them), so a master indexed again makes the charm whole. Nothing is half done: a name that is no SKU, an empty list or more than
    MASTER_REMOVE_MAX names refuses the whole call. Answers { ok, removed: [SKU], missing: [SKU] }: a SKU that was not indexed is said, never counted as removed. */
const MASTER_REMOVE_MAX = 200;
async function op_masterRemoveSkus(b) {
  const list = [...new Set((Array.isArray(b.skus) ? b.skus : []).map(x => String(x || "").trim().toUpperCase()).filter(Boolean))];
  if (!list.length) return { error: "no SKU named" };
  if (list.length > MASTER_REMOVE_MAX) return { error: `at most ${MASTER_REMOVE_MAX} SKUs can be removed at once: ${list.length} were named` };
  const bad = list.filter(x => !Master.isSku(x)); if (bad.length) return { error: "bad sku: " + bad.slice(0, 5).join(", ") };
  const refs = list.map(x => db.collection(Master.INDEX).doc(x)), snaps = await db.getAll(...refs), removed = [], missing = [];
  snaps.forEach((sn, i) => (sn.exists ? removed : missing).push(list[i]));
  for (let i = 0; i < removed.length; i += 400) { const batch = db.batch(); removed.slice(i, i + 400).forEach(x => batch.delete(db.collection(Master.INDEX).doc(x))); await batch.commit(); }
  return { ok: true, removed, missing };
}
/** Remove one SKU from the index (a stray record, a SKU that should never have been read). */
async function op_masterRemoveSku(b) {
  const sku = String(b.sku || "").trim().toUpperCase(); if (!Master.isSku(sku)) return { error: "bad sku" };
  const ref = db.collection(Master.INDEX).doc(sku); if (!(await ref.get()).exists) return { error: "not indexed: " + sku };
  await ref.delete(); return { ok: true, sku };
}
async function op_masterRemoveFile(b) {
  const hash = str(b.masterHash, 80); if (!/^[0-9a-f]{8,64}$/i.test(hash)) return { error: "bad master hash" };
  // the file record first, then the SKUs in batches of 400: one delete at a time ran past the function's time limit on
  // a real master (1,800 SKUs) and left the index half removed
  await db.collection(Master.FILES).doc(hash).delete().catch(() => {});
  let removed = 0;
  for (;;) {
    const snap = await db.collection(Master.INDEX).where("masterHash", "==", hash).limit(400).get();
    if (snap.empty) break;
    const batch = db.batch(); snap.docs.forEach(d => batch.delete(d.ref)); await batch.commit(); removed += snap.size;
    if (snap.size < 400) break;
  }
  return { ok: true, removed };
}
/** Server-side indexing of a large master already uploaded to Storage: parks a job, kicks charmMaster-background. */
async function op_startMaster(b) {
  const path = str(b.path, 600); if (!path.startsWith("charmnest/")) return { error: "bad path" };
  const id = "master-" + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  await db.collection(JOBS).doc(id).set({ id, kind: "master", status: "pending", path, name: str(b.name, 200), opts: b.opts || {}, createdAt: FV.serverTimestamp(), updatedAt: FV.serverTimestamp() });
  const fetch = require("node-fetch");
  const base = process.env.URL || process.env.DEPLOY_PRIME_URL || "https://goldenspike.app";
  const kick = await fetch(`${base}/.netlify/functions/charmMaster-background`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ id }) }).catch(err => ({ ok: false, status: 0, statusText: err.message }));
  if (!kick.ok && kick.status !== 202) { await db.collection(JOBS).doc(id).set({ status: "error", error: `kick failed: ${kick.status} ${kick.statusText || ""}`, updatedAt: FV.serverTimestamp() }, { merge: true }); return { error: `could not start the background job (${kick.status})` }; }
  return { ok: true, id };
}

/* ── order timeline stamps (Paul, 28 Sep, D1-D3: every change is recorded, every step passed is a milestone). The ops that
   already know who did what record it on each order's timeline (_orderTimeline.js): customPut, laserDone, backPut,
   poolUpdate, customDecide, roseRecordCut, arrivalRecord, cancelRestore. A stamp never fails its op: a failed write is
   logged and the op answers as before. One batched write per op call (another only past 100 events). Each event's id is
   made from what the op itself recorded (a time it stored, a sheet, a revision), so an op sent twice writes it once. ── */
async function stamp(events, what) {
  try {
    // (events may be a function that builds them: whatever it throws is caught here too)
    const made = typeof events === "function" ? events() : events, list = (Array.isArray(made) ? made : [made]).filter(Boolean);
    if (!list.length) return 0;
    const TL = require("./_orderTimeline");
    { const ids = [...new Set(list.map(e => e && orderIdOf(e.orderId)).filter(Boolean))]; feedTouch(ids.length > 300 ? ["o:*"] : ids.map(id => "o:" + id)); }   // (FEED: the order windows of these orders hear of it)
    for (let i = 0; i < list.length; i += 100) await TL.add(db, FV, list.slice(i, i + 100), { prefix: PREFIX, source: "sorter" });
    return list.length;
  } catch (e) { console.warn(`[charmNestLibrary] timeline not recorded (${what}):`, (e && e.message) || e); return 0; }
}
/** The order (receipt) of a line key or pool id ("rid_tid" / "rid_tid_copy"); lineOfCopy gives a pool id's line. */
const orderOfKey = k => (/^(\d{1,30})_/.exec(String(k || "")) || [])[1] || "";
/** "GF Sheet 2": a sheet record's metal and number, or those in its file name (GF_Sep.16.26_Set-3_Sheet-1). */
function sheetLabel(d, name) {
  const f = String(name || (d && (d.fileBase || d.folder)) || ""), m = /^([A-Za-z0-9]+)_.*_Sheet-(\d+)/.exec(f);
  // a record is named by charm-nest-sheet-name.js ("GF Sheet 3" in a set, "GF Draft 5" outside every set); a bare file name is read as it says
  if (d && !name && METAL_CODE[d.metal]) return SheetName.name(d);
  const code = (d && METAL_CODE[d.metal]) || (m && m[1]) || "", no = (d && (num(d.sheetIndex) || num(d.page))) || (m && +m[2]) || 0;
  return code && no ? `${code} Sheet ${no}` : f.slice(0, 80);
}
const setLabel = id => { const m = /-(\d+)$/.exec(String(id || "")); return m ? `Set ${+m[1]}` : ""; };
/** One event per order for a poolUpdate that says a charm left a sheet (removedBy/At), moved (movedBy/At), was committed
    with its set (committedAt) or was written on a sheet (state "written" with a sheetId). `before` is each row as it was
    (null when it could not be read): a row that already says so (a retry) records nothing again. */
function poolEvents(ids, p, before, b) {
  const kind = p.removedBy || p.removedAt ? "removed" : p.movedBy || p.movedAt ? "moved" : p.committedAt ? "setCommitted" : p.state === "written" && p.sheetId ? "placed" : null;
  if (!kind) return [];
  const at = (kind === "removed" ? num(p.removedAt) : kind === "moved" ? num(p.movedAt) : kind === "setCommitted" ? num(p.committedAt) : 0) || (kind === "placed" ? 0 : Date.now());
  const groups = new Map();
  for (const id of ids) {
    const prev = before ? before.get(id) || null : null;
    if (prev && (kind === "placed" ? prev.sheetId === p.sheetId : kind === "removed" ? num(prev.removedAt) === at : kind === "moved" ? num(prev.movedAt) === at : num(prev.committedAt) === at)) continue;
    const orderId = String((prev && prev.orderId) || orderOfKey(id)); if (!orderId) continue;
    if (!groups.has(orderId)) groups.set(orderId, []);
    groups.get(orderId).push({ id, prev: prev || {} });
  }
  // (station tracking, 28 Sep: the sorter says who is on duty, b.by, or that nobody is, b.signedIn false: then the stamp
  //  names no one, by "" with data.signedIn false, and its seal says "not signed in", never "System". A page that says
  //  neither, an older one, keeps the old default)
  const nobody = b.signedIn === false;
  const by = nobody ? "" : str(b.by || (kind === "removed" ? p.removedBy : kind === "moved" ? p.movedBy : kind === "setCommitted" ? p.committedBy : "") || (kind === "placed" ? "System" : ""), 80);
  const out = [];
  for (const [orderId, rows] of groups) {
    const lines = [...new Set(rows.map(r => r.prev.lineKey || lineOfCopy(r.id)))], tids = [...new Set(rows.map(r => String(r.prev.transactionId || r.id.split("_")[1])))];
    const was = [...new Set(rows.map(r => r.prev.sheetId).filter(Boolean))], wasNames = [...new Set(rows.map(r => sheetLabel(null, r.prev.sheetName) || r.prev.sheetId).filter(Boolean))];
    const sides = [...new Set(rows.map(r => r.prev.side).filter(s => s === "L" || s === "R"))];   // (a mismatched pair's ears, when the rows say them)
    const e = { orderId, type: kind, by, station: "sorter", device: str(b.device, 40), lineKey: lines.length === 1 ? lines[0] : "", transactionId: tids.length === 1 ? tids[0] : "", data: Object.assign({ copies: rows.length, poolIds: rows.slice(0, 40).map(r => r.id), lines: lines.slice(0, 20) }, sides.length ? { sides } : {}, nobody ? { signedIn: false } : {}, b.employeeId ? { employeeId: str(b.employeeId, 60) } : {}) };
    // a cancel's removal (Paul, 29 Sep 00:26): each sheet (or the pool, for pieces not placed yet) its own step, "Removed
    // from GF Sheet 1 (Set 2)", with the outcome; id: the removal time and the place, which AutoCancel's own event uses too
    if (kind === "removed" && /^cancel/i.test(String(p.removedReason || ""))) {
      const bySheet = new Map(); for (const r of rows) { const k = r.prev.sheetId || ""; if (!bySheet.has(k)) bySheet.set(k, []); bySheet.get(k).push(r); }
      for (const [sid, rs] of bySheet) {
        const r0 = rs[0].prev, name = sid ? sheetLabel(null, r0.sheetName) || str(sid, 80) : "", set = setLabel(r0.setId), metal = METAL_CODE[r0.material] || METAL_CODE[r0.metal] || "";
        out.push(Object.assign({}, e, { at, sheetId: str(sid, 100), sheet: name || (metal ? metal + " pool" : "the pool"), setId: r0.setId || "", id: `${at}-${sid || "pool"}`,
          text: sid ? `Removed from ${name}${set ? " (" + set + ")" : ""}` : `Removed from the ${metal ? metal + " " : ""}pool`,
          data: Object.assign({}, e.data, { copies: rs.length, poolIds: rs.slice(0, 40).map(r => r.id), reason: str(p.removedReason, 300), sheets: sid ? [sid] : [], cancel: true, outcome: "removed" }) }));
      }
      continue;
    }
    if (kind === "removed") Object.assign(e, { at, sheetId: was[0] || "", sheet: wasNames.join(", "), setId: rows[0].prev.setId || "", text: [wasNames.join(", "), p.removedReason].filter(Boolean).join(" · "), id: String(at) }, { data: Object.assign(e.data, { reason: str(p.removedReason, 300), sheets: was }) });
    else if (kind === "moved") {
      const from = wasNames.length ? wasNames : String(p.movedFrom || "").split(",").filter(Boolean), to = sheetLabel(null, p.sheetName) || str(p.movedTo, 100);
      Object.assign(e, { at, sheetId: str(p.movedTo || p.sheetId, 100), sheet: to, setId: rows[0].prev.setId || "", text: `${from.join(", ") || "another sheet"} → ${to}`, id: String(at) }, { data: Object.assign(e.data, { from: String(p.movedFrom || was.join(",")), fromSheets: from, to: str(p.movedTo, 100) }) });
    } else if (kind === "setCommitted") { const setId = rows[0].prev.setId || ""; Object.assign(e, { at, setId, sheetId: was[0] || "", sheet: wasNames.join(", "), text: setLabel(setId), id: String(at) }); }
    else { const sheet = sheetLabel(null, p.sheetName) || str(p.sheetId, 80); Object.assign(e, { sheetId: str(p.sheetId, 100), sheet, setId: str(p.setId, 100), text: sheet, id: str(p.sheetId, 100) }); }
    out.push(e);
  }
  return out;
}

// ── pool ──
/** An old piece row of a line made as ONE glued piece (no side, no group size) that is still in play: on a saved sheet, or committed, written, engraved or labelled
    (taken off or made up again is free to become two pieces). The test poolPut and poolUpdate share before they write left and right rows over it. */
/** What a piece IS, as a row may carry it: an ear piece's four fields (side, bodyIndex, groupKey, groupSize, and mirror), or, for a piece of a necklace group with no ear, its group key and size. {} for a plain piece. */
const pieceFieldsOf = o => { const sided = PoolPieces.cleanFields(o); return sided.side ? sided : PoolPieces.cleanGroupFields(o); };
const legacyLive = cur => !!cur && !cur.side && !(+cur.groupSize > 0) && !["abandoned", "superseded"].includes(cur.state) && !!(cur.sheetId || ["committed", "written", "engraved", "labelled"].includes(cur.state));
async function op_poolPut(b) {
  const rows = (Array.isArray(b.pools) ? b.pools : [b.pool]).filter(p => p && isPoolId(p.poolId)).slice(0, 400);
  if (!rows.length) return { error: "no pool rows" };
  /* Two runs contending for one line: a row claimed by a LIVE run (fresh within 24 h, not finished) belongs to that run.
     A run that was stopped or given up is not live, whatever its rows say: yesterday's stopped run kept 152 lines
     out of today's on the strength of rows it never finished, so the run itself is asked, once per run. */
  const runLive = new Map();
  const liveRun = async runId => { if (runLive.has(runId)) return runLive.get(runId); let live = true; try { const s = await col(RUNS).doc(runId).get(); const r = s.exists ? s.data() : null; live = !r ? true : (!["stopped", "complete", "abandoned"].includes(r.status) && (r.step !== "complete" || r.status === "processed")); /* no record at all: assume live */ /* (RESTLIVE, Paul 15 Nov 2026: "all the nesting on the nest tab start nesting everything"): a run that has done its pass and rests with work waiting on a person (status processed; its step stays at complete) is OPEN, not finished: its waiting pieces were handed to a second run started on another computer, which nested them again */ } catch (_) {} runLive.set(runId, live); return live; };
  /* The rows are read together and written in batches. Read and written one after another, two round trips each, the
     four hundred rows of a run that took every open order ran past the edge's patience, and its HTML "Inactivity
     Timeout" page came back as the reason the orders were held (25 Sep). A row sent twice is written once, merged. */
  const byId = new Map(); for (const p of rows) byId.set(p.poolId, Object.assign(byId.get(p.poolId) || {}, p));
  const list = [...byId.values()];
  feedOrders(b, [list.map(p => p.poolId)]);   // (FEED: the orders of the rows written)
  // the four fields of a piece of a mismatched pair are all there and valid, or none are stored (a plain piece never has them)
  // (groupKey alone is what the pool id says, as Placement.cleanPiece writes it; the other three come with it or not at all)
  // (BODYID, cloud plan v2 step 3: a row the cloud makes also says which body it is cut from, oneBody and bodyIndex (PoolPieces.cleanBody); kept when sound, never sent by a page, so a page's row is written as before)
  for (const p of list) { const keep = pieceFieldsOf(p), body = PoolPieces.cleanBody(p), gk = Object.prototype.hasOwnProperty.call(p, "groupKey") ? Placement.groupOfPool(p.poolId) : ""; for (const k of PoolPieces.FIELDS) delete p[k]; delete p.oneBody; Object.assign(p, keep, body); if (gk && !keep.groupKey) p.groupKey = gk; }
  /* The rows are read and written in ONE transaction (ADVSERVER, 15 Oct 2026, Paul: "unexpected user behaviour", two benches at once): two runs that pool the same new lines at the same moment
     both read "no row yet" and both wrote, so each run owned every line and the pieces went onto two sheets. A row created or changed between this read and
     the commit makes Firestore run this again, and the second run then finds the first one's rows and is told `contended`. */
  return db.runTransaction(async tx => {
  if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7: the cloud's call, fenced on its lease and the run's carrier; a page's call never reads it)
  const out = { written: 0, contended: [], placed: [] }, found = [];
  for (let i = 0; i < list.length; i += 100) found.push(...await txGetAll(tx, list.slice(i, i + 100).map(p => col(POOL).doc(p.poolId)), POOL_PUT_FIELDS));
  // (ARTPRE: a piece pooled for the first time takes the stamps of the artwork edits saved for it before it was pooled, so every page reads them)
  const fresh = list.filter((p, i) => !(found[i] && found[i].exists)), preArt = new Map();
  for (let i = 0; i < fresh.length; i += 50) { const part = fresh.slice(i, i + 50), keys = part.flatMap(p => ["front", "back"].map(f => Faces.recKey(p.poolId, f))), got = await txGetAll(tx, keys.map(k => col(ART).doc(k)), ["poolId", "face", "at"]);
    got.forEach(d => { if (!d.exists) return; const x = d.data() || {}, id = String(x.poolId || ""), f = x.face === "front" ? "front" : "back"; if (id && num(x.at) > 0) preArt.set(id, Object.assign(preArt.get(id) || {}, { [f]: num(x.at) })); }); }
  /* A line already on a saved sheet is never placed again (Paul, 29 Sep: an order's design went on its sheet twice): a
     row whose record puts it on a sheet (not taken off since: abandoned or superseded), and whose sheet's saved record
     still lists it, is not written over by a fresh placement (no sheet id). It is answered as placed, with where it is. */
  const onSheet = new Map(), want = new Map();
  list.forEach((p, i) => { const cur = found[i] && found[i].exists ? found[i].data() : null; if (cur && cur.sheetId && !p.sheetId && !["abandoned", "superseded"].includes(cur.state)) want.set(p.poolId, cur); });
  const sheetIds = [...new Set([...want.values()].map(c => String(c.sheetId)).filter(isId))], sheetsRead = new Map();
  for (let i = 0; i < sheetIds.length; i += 100) for (const s of await txGetAll(tx, sheetIds.slice(i, i + 100).map(id => col(SHEETS).doc(id)), ["poolIds", "archived", "fileBase"])) if (s.exists) sheetsRead.set(s.id, s.data());
  for (const [id, cur] of want) { const sh = sheetsRead.get(String(cur.sheetId)); if (sh && !sh.archived && (sh.poolIds || []).includes(id)) onSheet.set(id, { poolId: id, sheetId: cur.sheetId, sheetName: cur.sheetName || sh.fileBase || null, state: cur.state || null, setId: cur.setId || null }); }
  /* A line an older run made as ONE glued piece (a mismatched design, before its two bodies were told apart) that is still on a saved sheet or
     committed is not half-migrated: its new left and right rows are not written, and the page is told (`legacy`) to make the line as it was. */
  const legacyLines = new Set();
  list.forEach((p, i) => { const cur = found[i] && found[i].exists ? found[i].data() : null; if (p.side && legacyLive(cur)) legacyLines.add(Placement.groupOfPool(p.poolId)); });
  /* A line already pooled with FEWER pieces than it is sent with (the pair and count rule of 9 Oct 2026 came after it was pooled: a pair is
     two pieces, a necklace with 3 discs is three) keeps the pieces it has. None of its rows is written, so a piece is never added to a line
     that is on a sheet or in the pool; the answer says which rows are short and what each holds, and the page notes it on the line.
     (A row taken off, or superseded by an Etsy change, is not live: the line is then made up new, at the new count.) */
  const lineOfId = id => String(id).replace(/_\d+$/, ""), shortLines = new Set(), short = [];
  list.forEach((p, i) => {
    const cur = found[i] && found[i].exists ? found[i].data() : null; if (!cur || p.custom || Placement.TAKE_OFF_STATES.has(cur.state)) return;
    const had = Math.floor(+cur.quantity) || 0, wants = Math.floor(+p.quantity) || 0;
    if (had && wants && had < wants && !legacyLines.has(Placement.groupOfPool(p.poolId))) { shortLines.add(lineOfId(p.poolId)); short.push({ poolId: p.poolId, had, wants }); }
  });
  if (short.length) out.short = short;
  for (const [i, p] of list.entries()) {
    if (shortLines.has(lineOfId(p.poolId))) continue;
    const ex = found[i], cur = ex && ex.exists ? ex.data() : null;
    if (p.side && legacyLines.has(Placement.groupOfPool(p.poolId))) { (out.legacy || (out.legacy = [])).push(p.poolId); continue; }
    if (cur && cur.runId && p.runId && cur.runId !== p.runId && !["complete", "abandoned", "committed"].includes(cur.state) && (Date.now() - (ms(cur.updatedAt) || 0)) < 24 * 3600 * 1000 && await liveRun(cur.runId)) { out.contended.push({ poolId: p.poolId, runId: cur.runId }); continue; }
    if (onSheet.has(p.poolId)) { out.placed.push(onSheet.get(p.poolId)); continue; }
    // (a piece of a pair carries side / bodyIndex / groupKey / groupSize: kept when they are sound, left out when not; a row without them is written as it always was)
    const doc = Placement.cleanPiece(Object.assign({}, p, { poolId: p.poolId, updatedAt: FV.serverTimestamp() })); if (!cur) { doc.createdAt = FV.serverTimestamp(); if (preArt.has(p.poolId)) doc.artEdit = Object.assign({}, doc.artEdit && typeof doc.artEdit === "object" ? doc.artEdit : {}, preArt.get(p.poolId)); }
    // a row taken off on purpose (held, cancelled) that is made up again is live again: its take-off marks stay (the order's history
    // reads them), so the row says when it was made live, and no reader takes the old marks for a take-off still in force
    if (cur && p.state && !Placement.TAKE_OFF_STATES.has(p.state) && Placement.takenOff(cur)) doc[Placement.REPOOLED] = FV.serverTimestamp();
    tx.set(col(POOL).doc(p.poolId), doc, { merge: true }); out.written++;
  }
  return Object.assign({ ok: true }, out);
  });
}
/* A take-off is ONE commit: the pieces' rows say they are off ("abandoned", no sheet, and the take-off's own mark) and the sheet
   records that listed them stop listing them (their piece list, the orders they still name, their backs and counts, and dirty: true,
   Readiness's flag that the layout must be written again). Written as two requests, the row said "on hold" for as long as the
   page took to rewrite its sheet (a nest, then a save: minutes, and for ever when the page was closed) while the sheet still said
   "on SS Sheet 1": the hold card, the piece rows, the Library and the timeline's "where" each read a different one of them
   (Paul, 5 Oct 2026, order 4174601819). A sheet that is cut or archived is a record of what was made and is not edited; the
   page's own rewrite of the sheet (its files, charms, labels) follows as before and replaces dirty with what the page knows.
   The pieces' rows are read first only when the order's timeline is told of the change: the sheet each piece leaves goes into
   `before` even when its row never named one (a piece on a sheet still filling), so "taken off GF Sheet 1" names the sheet. */
const TAKE_OFF_SHEET_FIELDS = ["poolIds", "orders", "backPool", "placedCount", "charmCount", "archived", "laserDoneAt", "roseCutAt", "setId", "metal", "fileBase", "folder", "sheetIndex", "page"];
async function poolTakeOff(ids, patch, told) {
  let before = told ? new Map() : null; const edited = [], extended = [], kept = [];
  for (let i = 0; i < ids.length; i += 200) {
    const part = ids.slice(i, i + 200);
    const made = await db.runTransaction(async tx => {
      if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
      const want = new Set(part), more = [];
      // (every read first: a transaction writes after it has read)
      let rows = told ? await txGetAll(tx, part.map(id => col(POOL).doc(id)), POOL_EVENT_FIELDS) : [];
      const sheets = new Map();
      for (let j = 0; j < part.length; j += 30) for (const d of (await tx.get(col(SHEETS).where("poolIds", "array-contains-any", part.slice(j, j + 30)).select(...TAKE_OFF_SHEET_FIELDS))).docs) sheets.set(d.id, Object.assign(d.data(), { id: d.id }));
      /* Only a GROUP comes off whole (an earring pair, counted discs or charms of one necklace, a line the intake marks multi): its pieces' rows say so (groupSize 2 or more).
         The copies of a plain quantity-N line each stand alone, so naming one takes one (Paul 9 Oct, ADVCOMPAT 1). The rows are asked only when a sheet lists a piece of
         a line that the take-off names only part of (a stale tab, a half list), and then for ONE named piece of each such line; the rows already read for the timeline are used first. */
      const groupedKeys = new Set();
      {
        const cand = new Set(); for (const s of sheets.values()) if (Placement.editable(s)) for (const id of Placement.groupMates(s, want, true)) cand.add(Placement.groupOfPool(id));
        if (cand.size) {
          const sizeOf = new Map(rows.filter(r => r.exists).map(r => [r.id, +(r.data() || {}).groupSize || 0])), ask = new Map();
          for (const id of part) { const g = Placement.groupOfPool(id); if (g && cand.has(g) && !ask.has(g) && !(told && sizeOf.has(id))) ask.set(g, id); }
          if (ask.size) for (const r of await txGetAll(tx, [...ask.values()].map(id => col(POOL).doc(id)), ["groupSize"])) if (r.exists) sizeOf.set(r.id, +(r.data() || {}).groupSize || 0);
          for (const id of part) { const g = Placement.groupOfPool(id); if (g && cand.has(g) && (sizeOf.get(id) || 0) >= 2) groupedKeys.add(g); }
        }
      }
      /* A LINE comes off whole (R4: a pair, a mismatched pair and an order of discs are one group, receiptId:transactionId; the page's own plan
         keeps a line's copies together, and a stale tab or a half list must not take half of one off): the rest of a line that one of the
         pieces named is listed on, and that this take-off may edit, comes off with it, in this same commit. Only the sheets already read
         above are looked at (no extra read), and a sheet that was cut or archived is a record of what was made: its pieces stay. */
      for (const s of sheets.values()) if (Placement.editable(s)) for (const id of Placement.groupMates(s, want, groupedKeys)) if (!want.has(id)) { want.add(id); more.push(id); }
      if (told && more.length) rows = rows.concat(await txGetAll(tx, more.map(id => col(POOL).doc(id)), POOL_EVENT_FIELDS));
      const at = FV.serverTimestamp(), where = new Map(), seen = new Map(), touched = [];
      for (const s of sheets.values()) for (const id of s.poolIds || []) if (want.has(String(id)) && !where.has(String(id))) where.set(String(id), s);
      for (const r of rows) { const prev = r.exists ? r.data() : null, s = where.get(r.id); seen.set(r.id, prev && !prev.sheetId && s ? Object.assign({}, prev, { sheetId: s.id, sheetName: s.fileBase || s.folder || null, setId: prev.setId || s.setId || null, material: prev.material || s.metal || null }) : prev); }
      /* A piece that ONLY a cut sheet lists was made: a hold or a cancel that names it (a page that did not know the sheet was cut, a stale tab)
         leaves its row as it is, like a sibling on a cut sheet (3c). Marked held while its sheet still lists it, it would be made up again when the
         order is released (a second Left earring). Only "abandoned" (hold, cancel, gone from Etsy); a line made up again (superseded) is unchanged.
         It is answered as `kept`. No extra read: the sheets above are the ones that list the named pieces. (ADVLIFE 4, 9 Oct 2026) */
      const kept = new Set();
      if (patch.state === "abandoned") {
        const live = new Set(); for (const s of sheets.values()) if (Placement.editable(s)) for (const id of s.poolIds || []) live.add(String(id));
        for (const s of sheets.values()) if (num(s.laserDoneAt) > 0) for (const id of s.poolIds || []) if (want.has(String(id)) && !live.has(String(id))) kept.add(String(id));
        for (const id of kept) seen.delete(id);
      }
      /* TAKEOFFSOLID G4 (Paul, 15 Nov 2026: "make sure it's absolutely rock solid"): the engraving BACK (and front) record of a piece that leaves a sheet kept that sheet's id,
         so a reader of the sheet's backs (backList by sheetId) still found it. Its sheet link is cleared here, in the same commit; the approval (words, files, approvedAt) stays,
         so a piece put back keeps its approved words (a later backPut names the new sheet). Read first: a transaction writes after it has read. */
      const edits = []; for (const s of sheets.values()) { const t = Placement.takeOffUpdate(s, want, at); if (t) edits.push({ s, t }); }
      const backRefs = [], backOf = new Map();
      for (const { s, t } of edits) for (const id of t.removed) for (const f of ["back", "front"]) { const k = Faces.recKey(id, f); if (!backOf.has(k)) { backOf.set(k, s.id); backRefs.push(col(BACK).doc(k)); } }
      const backRows = backRefs.length ? await txGetAll(tx, backRefs, ["sheetId"]) : [];
      for (const id of part.concat(more)) if (!kept.has(id)) tx.set(col(POOL).doc(id), Object.assign({}, patch, { updatedAt: at, [Placement.REPOOLED]: null }), { merge: true });
      for (const { s, t } of edits) { tx.update(col(SHEETS).doc(s.id), t.update); touched.push({ sheetId: s.id, pieces: t.removed.length }); }
      for (const r of backRows) if (r.exists && (r.data() || {}).sheetId && (r.data() || {}).sheetId === backOf.get(r.id)) tx.set(col(BACK).doc(r.id), { sheetId: null, updatedAt: at }, { merge: true });
      return { seen, touched, more, kept: [...kept] };   // (a retried attempt answers afresh: only the committed one is used)
    });
    if (before) for (const [k, v] of made.seen) before.set(k, v);
    edited.push(...made.touched); extended.push(...made.more); kept.push(...made.kept);
  }
  return { before, edited, extended, kept };
}
async function op_poolUpdate(b) {
  const ids = (Array.isArray(b.poolIds) ? b.poolIds : [b.poolId]).filter(isPoolId).slice(0, 400); if (!ids.length) return { error: "bad pool id" };
  feedOrders(b, [ids]);   // (FEED: the orders of the rows named; a take-off names the sheets it edited too, below)
  // a change the order's timeline records (poolEvents) reads the rows first: the sheet a charm leaves, its set, and
  // whether the row already says so (a retry)
  let p = b.patch && typeof b.patch === "object" ? b.patch : {};
  // what a piece IS (side, mirror, bodyIndex, groupKey, groupSize) is written by poolPut, whole or not at all: a patch that carries any of it is
  // checked the same way (all valid, the group key from the pool id) and a take-off never changes it; what a row already says stays as it is
  const sent = PoolPieces.FIELDS.filter(k => Object.prototype.hasOwnProperty.call(p, k));
  if (sent.length && Placement.isTakeOff(p)) { p = Object.assign({}, p); for (const k of sent) delete p[k]; }
  const told = !!(p.removedBy || p.removedAt || p.movedBy || p.movedAt || p.committedAt || (p.state === "written" && p.sheetId));
  // a take-off (hold, cancel, an order gone from Etsy) is one commit across the pieces' rows AND the sheets that list them
  if (Placement.isTakeOff(p)) {
    const done = await poolTakeOff(ids, p, told), keptSet = new Set(done.kept), all = ids.concat(done.extended).filter(id => !keptSet.has(id));
    feedOrders(b, [done.extended]); revTouch(b, (done.edited || []).map(x => "s:" + (x && typeof x === "object" ? x.id || x.sheetId : x)).filter(k => FEED_KEY.test(k)));
    if (told) await stamp(() => poolEvents(all, p, done.before, b), "pool");
    if (told && /^cancel/i.test(String(p.removedReason || ""))) await noteCancelRemovals(all, p, done.before, b);
    // extended: the other pieces of the same lines that came off with the ones named (a line comes off whole); absent when there were none
    // kept: the named pieces that only a cut sheet lists (made; their rows are left as they are)
    return { ok: true, count: ids.length - keptSet.size, sheets: done.edited, ...(done.extended.length ? { extended: done.extended } : {}), ...(done.kept.length ? { kept: done.kept } : {}) };
  }
  // left and right rows named over a line an older run made as one glued piece, still in play, are not written (poolPut's rule): the page is told (`legacy`)
  let wrote = ids; const legacy = [], wrongWay = new Set();
  const wantPair = sent.length ? PoolPieces.cleanFields(Object.assign({ poolId: ids[0] }, p)) : null;
  if (wantPair && wantPair.side) {
    const rowsRead = [];
    for (let i = 0; i < ids.length; i += 100) rowsRead.push(...await db.getAll(...ids.slice(i, i + 100).map(id => col(POOL).doc(id)), { fieldMask: ["side", "mirror", "groupSize", "state", "sheetId"] }));
    const lines = new Set(); ids.forEach((id, i) => { if (legacyLive(rowsRead[i] && rowsRead[i].exists ? rowsRead[i].data() : null)) lines.add(Placement.groupOfPool(id)); });
    if (lines.size) { wrote = ids.filter(id => !lines.has(Placement.groupOfPool(id))); legacy.push(...ids.filter(id => lines.has(Placement.groupOfPool(id)))); }
    /* A piece that is already made up and on a sheet (or past it) never changes ear or direction: the Right is the Left's mirror image and was nested as one.
       A patch that names the other ear, or the other way round, for such a piece is not written for it (the rest of the patch is), and the answer says
       which ids (`wrongWay`). Naming the same ear and direction again is a plain re-write. (ADVLIFE 13, 9 Oct 2026) */
    ids.forEach((id, i) => { const cur = rowsRead[i] && rowsRead[i].exists ? rowsRead[i].data() : null;
      if (cur && (cur.side === "L" || cur.side === "R") && !Placement.TAKE_OFF_STATES.has(cur.state) && (cur.sheetId || ["committed", "written", "engraved", "labelled"].includes(cur.state)) && (cur.side !== wantPair.side || (typeof wantPair.mirror === "boolean" && typeof cur.mirror === "boolean" && cur.mirror !== wantPair.mirror))) wrongWay.add(id); });
  }
  let before = null;
  if (told && wrote.length) try { before = new Map(); for (let i = 0; i < wrote.length; i += 100) (await db.getAll(...wrote.slice(i, i + 100).map(id => col(POOL).doc(id)), { fieldMask: POOL_EVENT_FIELDS })).forEach((s, j) => before.set(wrote[i + j], s.exists ? s.data() : null)); }
  catch (e) { before = null; console.warn("[charmNestLibrary] pool rows not read for the timeline:", e.message || e); }
  let batch = FENCE ? fencedBatch() : db.batch(), n = 0;   // (CLOUDDRIVE P7: the cloud's call commits each part in a transaction fenced on its lease; a page's as before)
  for (const id of wrote) {
    const doc = Object.assign({}, p, { updatedAt: FV.serverTimestamp() });
    if (sent.length) { for (const k of sent) delete doc[k]; if (!wrongWay.has(id)) { Object.assign(doc, pieceFieldsOf(Object.assign({ poolId: id }, p))); Placement.cleanPiece(Object.assign(doc, { poolId: id })); } delete doc.poolId; }
    batch.set(col(POOL).doc(id), doc, { merge: true }); if (++n >= 400) { await batch.commit(); batch = FENCE ? fencedBatch() : db.batch(); n = 0; }
  }
  if (n) await batch.commit();
  if (told && wrote.length) await stamp(() => poolEvents(wrote, p, before, b), "pool");
  if (told && wrote.length && /^cancel/i.test(String(p.removedReason || ""))) await noteCancelRemovals(wrote, p, before, b);
  return { ok: true, count: wrote.length, ...(legacy.length ? { legacy } : {}), ...(wrongWay.size ? { wrongWay: [...wrongWay] } : {}) };
}
/* A cancelled order's pieces taken off (removedReason "cancelled...", the sheet window's Cancel and AutoCancel): each sheet
   they left is a removal on its cancel record too, with when and who (_orderCancel.noteRemovals; kept for good, 29 Sep).
   Only a record already there: a person's cancel writes its record after the take-off, and adds its sheets then
   (cancelFates). Never fails the op. */
async function noteCancelRemovals(ids, p, before, b) {
  try {
    // (Paul, 26 Oct 2026, production readiness: a cancelled draft's removal was noted twice, "GF Sheet 1" from the piece's file name here and "GF Draft 1" from the sheet
    //  window's fate: the sheet is named from its own record when there is one (charm-nest-sheet-name.js, the name every surface reads), so both say it the same way, once)
    const named = new Map();
    const nameOf = async e => { if (!e.sheetId) return e.sheet; if (!named.has(e.sheetId)) named.set(e.sheetId, await col(SHEETS).doc(e.sheetId).get().then(s => s.exists ? sheetLabel(s.data()) : "", () => "")); return named.get(e.sheetId) || e.sheet; };
    for (const e of poolEvents(ids, p, before, b).filter(e => e.type === "removed").slice(0, 20)) {
      const where = str(await nameOf(e), 100);
      await OrderCancel.noteRemovals(db, e.orderId, [where ? { id: `sheet~${where}`, at: e.at, where, kind: "sheet", outcome: "removed", by: e.by, lineKey: e.lineKey, text: `taken off ${where}` }
        : { id: `pool~${e.at}`, at: e.at, where: "the pool", kind: "pool", outcome: "removed", by: e.by, lineKey: e.lineKey, text: "taken out of the pool" }], { prefix: PREFIX });
    }
  } catch (e) { console.warn("[charmNestLibrary] cancel record: removal not noted:", (e && e.message) || e); }
}
async function op_poolList(b) {
  let q = col(POOL);
  if (b.runId) q = q.where("runId", "==", str(b.runId, 80)); else if (b.setId) q = q.where("setId", "==", str(b.setId, 80)); else if (b.sheetId) q = q.where("sheetId", "==", str(b.sheetId, 80)); else if (b.orderId) q = q.where("orderId", "==", str(b.orderId, 40)); else return { error: "runId, setId, sheetId or orderId required" };
  const snap = await q.limit(Math.min(2000, num(b.limit) || 1000)).get();
  const rows = snap.docs.map(d => msRow(d.data()));
  // an order's rows that name a sheet that is deleted or archived say they are on none (the reader's repair; nothing is written)
  return { pools: b.orderId ? await withoutGoneSheets(rows) : rows };
}
async function withoutGoneSheets(rows) {
  const ids = [...new Set(rows.filter(r => r.sheetId && !Placement.TAKE_OFF_STATES.has(r.state)).map(r => String(r.sheetId)).filter(isId))].slice(0, 40), gone = new Set();
  if (!ids.length) return rows;
  try { for (let i = 0; i < ids.length; i += 30) for (const d of await db.getAll(...ids.slice(i, i + 30).map(id => col(SHEETS).doc(id)), { fieldMask: ["archived"] })) if (!d.exists || d.data().archived) gone.add(d.id); }
  catch (e) { console.warn("[charmNestLibrary] poolList: sheets not checked:", (e && e.message) || e); return rows; }
  return gone.size ? Placement.repairPoolRows(rows, gone) : rows;
}
async function op_poolGet(b) {
  const ids = (b.poolIds || []).filter(isPoolId).slice(0, 300); const out = {};
  { const snaps = await readDocs(ids.map(id => col(POOL).doc(id))); for (const s of snaps) if (s && s.exists) { const r = s.data(); r.updatedAt = ms(r.updatedAt); if (r[Placement.REPOOLED]) r[Placement.REPOOLED] = ms(r[Placement.REPOOLED]) || 1; out[s.id] = r; } }
  return { pools: out };
}
/* CUSTOMPOOL (Paul, 28 Oct 2026: "sometimes the user just needs to add a charm onto a sheet and that custom order can be named by the user so the user can easily identify that
   extra piece that was added, and not linked to an official order"; "You need to ensure the sanctity of the designed charm. It's exact dimensions and user designed features, and
   that has to be linked to that specific Custom order"; items 27 and 28, the lead's D4 and D6). A design of the design library sent to a sheet becomes its pool rows here, one per
   piece: {piece: {designId, version, designHash, geomHash, customName, metal, quantity, orderId?, widthMm, heightMm, aiPath, charmHash, runId?, setId?, day?, fixes?}, requestId, by}
   → {ok, customId, orderId, orderless, serial, poolIds, pools, again?}.
   Every send is numbered CUSTOM-<yyyymmdd>-<n> (the day's own counter, Charm_Nest_Counters/custom-<yyyymmdd>); a piece that belongs to no order takes that number as its order
   id, so it is named everywhere by it and by the person's name for it. Its pool ids are <order>_<yyyymmdd><nnnn>_<copy>: an order's piece keeps the order's number in front, as every
   pool id does, and never takes the id of one of the order's own lines. The same requestId (a retry, a reply lost on the way) is given the same number and the same rows. */
const CUSTOM_PIECE_METALS = new Set(["gold", "silver", "rose", "gold10k", "gold14k"]);
const CUSTOM_ORDER_ID = /^CUSTOM-\d{8}-\d{1,6}$/;
/* CUSTOMORDERS (Paul, 28 Oct 2026: "Custom made charm, even though it's not attached to an existing order must still have all the same abilities and features that a regular order has. This
   means that I need to be able to see it in the orders tab in the list view. It needs to be searchable and the detailed order view needs to work for it just like any other order"): the
   custom pieces sent from the Charm Editor (op_customPiecePut's pool rows, custom true), newest first, so every computer lists them. One single-field query; read only. b.since (ms) keeps
   only the rows sent since then; b.limit, at most 1000. */
async function op_customPieceList(b) {
  const since = num(b && b.since) || 0, lim = Math.max(1, Math.min(1000, num(b && b.limit) || 500));
  const snap = await col(POOL).where("custom", "==", true).limit(1000).get();
  const rows = snap.docs.map(d => msRow(d.data())).filter(r => !since || (+r.orderDate || +r.createdAt || 0) >= since).sort((x, y) => (+y.orderDate || +y.createdAt || 0) - (+x.orderDate || +x.createdAt || 0)).slice(0, lim);
  return { ok: true, pools: rows };
}
async function op_customPiecePut(b) {
  const p = b && b.piece && typeof b.piece === "object" && !Array.isArray(b.piece) ? b.piece : null; if (!p) return { error: "no piece", status: 400 };
  const by = str(b.by || p.by, 80).trim(), req = str(b.requestId, 80), metal = str(p.metal, 12), qty = Math.floor(+p.quantity);
  if (!by) return { error: "who sent the piece is needed (by)", status: 400 };
  if (!isId(req)) return { error: "bad request id", status: 400 };
  if (!CUSTOM_PIECE_METALS.has(metal)) return { error: "bad metal", status: 400 };
  if (!(qty >= 1 && qty <= 99)) return { error: "a custom piece is sent 1 to 99 at a time", status: 400 };
  const designId = str(p.designId, 120), geomHash = str(p.geomHash, 64), name = str(p.customName, 80).trim(), rid = p.orderId == null || p.orderId === "" ? "" : str(p.orderId, 30);
  if (!designId || !/^[\w-]{6,64}$/.test(geomHash)) return { error: "the design and the hash of its geometry are needed", status: 400 };
  if (rid && !/^\d{5,20}$/.test(rid)) return { error: "bad order id", status: 400 };
  if (!rid && !name) return { error: "a piece that belongs to no order needs a name", status: 400 };
  // (the day of the page that sent it, as a set's day is; a day more than a day away from the server's is not taken)
  const near = d => isDay(d) && Math.abs(Date.parse(d + "T12:00:00Z") - Date.now()) < 36 * 3600e3, day = near(p.day) ? p.day : OrderRules.localDay(new Date()), ymd = day.replace(/-/g, "");
  const n2 = v => (Number.isFinite(+v) ? Math.round(+v * 1000) / 1000 : null), fx = p.fixes && typeof p.fixes === "object" && !Array.isArray(p.fixes) ? p.fixes : null;
  const piece = { designId, version: Math.max(0, Math.floor(+p.version) || 0), designHash: str(p.designHash, 80) || null, geomHash, widthMm: n2(p.widthMm), heightMm: n2(p.heightMm), name: name || null, by,
    ...(fx ? { fixes: { orderId: str(fx.orderId, 30) || null, poolId: str(fx.poolId, 80) || null, causedBy: str(fx.causedBy, 80) || null } } : {}) };
  /* CESEND (21 Nov 2026: Send to sheet from a staff computer in mode "on"): a viewer cannot put the piece on a sheet itself, so its rows say the cloud places them (cloudPlace, on the run
     the cloud carries, runId given) and carry the piece's size in points (the cloud's sheet choice reads it, _charmNestPlaceUnit.js geometryOf) and its pen hash (the frozen check) */
  const cloudPlace = p.cloudPlace === true && !!str(p.runId, 80), pt = v => (Number.isFinite(+v) && +v > 0 ? Math.round(+v * 1000) / 1000 : null);
  if (cloudPlace && !(pt(p.widthPt) && pt(p.heightPt) && pt(p.areaPt2))) return { error: "a piece the cloud places needs its size (widthPt, heightPt, areaPt2)", status: 400 };
  if (cloudPlace && p.penHash) piece.penHash = str(p.penHash, 64);
  /* S3 (21 Nov 2026: artwork added by hand, a dropped or chosen .ai / .pdf / .zip, on a staff computer in mode "on"): each design of the file is its own one-charm file
     (charmnest/charms/<hash>.ai) and goes as a piece of no order the cloud places and nests (cloudPlace). hand: it is a person's artwork, not a design of the design library:
     it is never frozen at a size (the cloud nests it as a hand-dropped charm is nested on a page), and its sheet's card offers Exclude / Include and Move to <metal> */
  const hand = p.hand === true;
  if (hand && (!cloudPlace || rid)) return { error: "artwork added by hand goes to the cloud as a piece of no order (cloudPlace, no order id)", status: 400 };
  if (hand) piece.hand = true;
  return db.runTransaction(async tx => {
    const cref = col(COUNTERS).doc("custom-" + ymd), cs = await tx.get(cref), c = cs.exists ? cs.data() : {}, reqs = c.reqs && typeof c.reqs === "object" ? c.reqs : {};
    const had = Math.floor(+reqs[req]) || 0, n = had || (num(c.n) || 0) + 1, customId = `CUSTOM-${ymd}-${n}`, serial = ymd + String(n).padStart(4, "0"), orderId = rid || customId;
    const poolIds = Array.from({ length: qty }, (_, i) => `${orderId}_${serial}_${i + 1}`);
    if (had) { const got = await txGetAll(tx, poolIds.map(id => col(POOL).doc(id))); if (got.every(s => s.exists)) return { ok: true, again: true, customId, orderId, orderless: !rid, serial, poolIds, pools: got.map(s => msRow(s.data())) }; }
    const keep = Object.entries(reqs).slice(-400).concat([[req, n]]);   // (a retry within the day finds its number; the map stays small)
    tx.set(cref, { day, n: Math.max(n, num(c.n) || 0), reqs: Object.fromEntries(keep), updatedAt: FV.serverTimestamp() }, { merge: true });
    const at = Date.now(), pools = poolIds.map((poolId, i) => ({ poolId, orderId, transactionId: serial, lineKey: `${orderId}_${serial}`, copy: i + 1, quantity: qty, sku: "CUSTOM", material: metal, size: null, form: null, chain: null,
      runId: str(p.runId, 80) || null, setId: str(p.setId, 80) || null, sheetId: null, charmHash: str(p.charmHash, 120) || null, masterHash: null, aiPath: str(p.aiPath, 300) || null, engrave: false, state: "ready",
      custom: true, customId, customName: name || null, orderless: !rid, customPiece: piece, orderDate: at, arrivedAt: at, by,
      ...(cloudPlace ? { cloudPlace: true, widthPt: pt(p.widthPt), heightPt: pt(p.heightPt), areaPt2: pt(p.areaPt2) } : {}), ...(hand ? { hand: true } : {}) }));   // (CESEND; S3: hand)
    for (const r of pools) tx.set(col(POOL).doc(r.poolId), Object.assign({}, r, { createdAt: FV.serverTimestamp(), updatedAt: FV.serverTimestamp() }));
    return { ok: true, customId, orderId, orderless: !rid, serial, poolIds, pools };
  });
}
/* Where each piece of an order is, from the records that can say so (Paul, 5 Oct: a Silver piece on SS Sheet 1 read "not on a
   sheet yet" from its order's Gold Filled sheet). The pool row's sheetId is only a hint (a re-nest, a restart or an older run
   clears it while the sheet still holds the piece); the SAVED SHEETS that list the piece in poolIds are the truth. One light
   read per order (no readiness work): the order's pool rows (every state, the page decides what an abandoned one means) and the
   saved sheets that name the order or any of its pool ids, each with only the fields placing a piece needs and only the poolIds
   of this order. The page (charm-nest-order-pieces.js, OrderPieces) decides from these. Read only. */
const PIECE_SHEET_FIELDS = ["id", "sheetId", "metal", "metalLabel", "fileBase", "folder", "sheetIndex", "page", "setId", "setSeq", "poolIds", "orders", "archived", "laserDoneAt", "roseCutAt", "draft", "solidIncluded", "status", "runId", "updatedAt", "createdAt", "laserHold", "refit", "nestJob", "previewAt"];   // (REFIT: the order window says a sheet is being nested again to fit a piece)
/* The answer is made from ONE snapshot (a read-only transaction: every document as it was at one moment), so that a take-off, a
   delete or a move, each of which is now one commit, is seen whole or not at all: a reader that read the pool rows before
   such a commit and the sheets after it used to be handed a piece on a sheet that no longer listed it. Then the documents are
   reconciled by _charmNestPlacement.reconcile (the sheet record's listing is the truth; a take-off wins over a stale listing; a
   pool row naming a sheet that is gone or does not list it is out of date), and the answer says where each piece is
   (`placement`), what was out of date (`repaired`, never written back: a reader never rewrites a record), and `rev`, a
   digest of the update times of the documents it was made from, per order and for the whole answer. `ifRev` (a rev the page
   holds) answers `unchanged` without the payload when nothing moved. */
async function op_getOrderPieces(b) {
  const sheetIds = (Array.isArray(b.sheetIds) ? b.sheetIds : []).filter(isId).slice(0, 40);
  // (CUSTOMORDERS, Paul 28 Oct 2026: a custom piece that belongs to no order is an order of its own, CUSTOM-<yyyymmdd>-<n>: its pieces are read like any order's)
  const ids = [...new Set((Array.isArray(b.orderIds) ? b.orderIds : [b.orderId]).map(x => { const v = String(x == null ? "" : x).trim(); return CUSTOM_ORDER_ID.test(v) ? v : v.replace(/\D/g, ""); }).filter(x => /^\d{4,20}$/.test(x) || CUSTOM_ORDER_ID.test(x)))].slice(0, 40);
  if (!ids.length && !sheetIds.length) return { error: "orderId required" };
  const ifRev = /^[0-9a-f]{12}$/.test(String(b.ifRev || "")) ? String(b.ifRev) : "";
  /* FC3 (cost): the page asks every 2.5 s, and the answer used to be made from every pool row and sheet of up to 30 orders (about
     150 documents, 70 KB) only to find it was the same: `unchanged` saved the answer's size on the wire, not one read. The cloud now
     keeps ONE small counter (placementGen) that every op that may write a pool row or a sheet raises when it is done; the page sends
     back the gen of its last answer (ifGen) with that answer's rev (ifRev), and a gen that has not moved is `unchanged` for the price
     of one read of that counter. The gen is read BEFORE the documents, so a write landing in between only makes the next ask read
     again, never the reverse. No gen (the sandbox, a failed read) is the old full read, and the page still asks in full once a minute. */
  const gen = sheetIds.length ? null : await placementGen();
  if (gen != null && ifRev && b.ifGen != null && Number(b.ifGen) === gen) return { ok: true, unchanged: true, rev: ifRev, gen };
  /* COST (Oct 2026): every sorter tab on every computer asks about the same orders on screen. An answer made at placement gen G is still the
     answer while the gen is G (every write a placement answer is made from raises it, after it lands), so a warm instance hands it to the next
     asker of the same orders at the same gen instead of reading every pool row and sheet again. (The sandbox's gen is its own, see SB_REV_PLACE; its key carries the prefix.) */
  // (only for a page that sent its last gen and the gen has moved: a first read, and the page's periodic full read without ifGen, always read the documents)
  const memoKey = gen != null && b.ifGen != null ? PREFIX + gen + "|" + ids.slice().sort().join(",") : null, memo = memoKey && PIECES_MEMO.get(memoKey);
  if (memo && Date.now() - memo.at < PIECES_MEMO_MS) { const out = ifRev && memo.answer.rev === ifRev ? { ok: true, unchanged: true, rev: ifRev } : memo.answer; return Object.assign({}, out, { gen }); }
  let answer;
  try { answer = await db.runTransaction(tx => readOrderPieces({ get: q => tx.get(q), getAll: (...a) => (typeof a[a.length - 1].get === "function" ? txGetAll(tx, a) : txGetAll(tx, a.slice(0, -1), a[a.length - 1].fieldMask)) }, ids, sheetIds), { readOnly: true }); }
  catch (e) { console.warn("[charmNestLibrary] getOrderPieces: snapshot read failed, reading without one:", (e && e.message) || e); answer = await readOrderPieces({ get: q => q.get(), getAll: (...a) => db.getAll(...a) }, ids, sheetIds); }
  if (memoKey) { PIECES_MEMO.set(memoKey, { answer, at: Date.now() }); if (PIECES_MEMO.size > 60) PIECES_MEMO.delete(PIECES_MEMO.keys().next().value); }
  const out = ifRev && answer.rev === ifRev ? { ok: true, unchanged: true, rev: answer.rev } : Object.assign({}, answer);
  if (gen != null) out.gen = gen;
  return out;
}
const PIECES_MEMO = new Map(), PIECES_MEMO_MS = 30000;
/* The placement gen (FC3): Charm_Nest_Rev/placement { n }, raised by the handler after any op that may have written a pool row or a
   sheet (everything except the ops listed below, which only read, or write records no placement answer is made from). Production
   only: the sandbox keeps no counter (it would be a leftover of every reset) and answers in full, as before. A read or a raise that
   fails is never an error of the op: the reader then has no gen and reads in full. */
const REV_COLL = "Charm_Nest_Rev";
const NO_GEN_BUMP = new Set(["nestDebugGet", "ping", "laserStatus", "flowState", "getOrderPieces", "getSheet", "listSheets", "getCalibration", "getJob", "jobList", "getAgent", "customReadGet", "masterGet", "masterGetMany", "masterList", "masterListFiles",
  "poolList", "poolGet", "backList", "sandboxStatus", "setGet", "setList", "runGet", "runList", "history", "releaseGet", "bridgeLog", "cancelList", "cancelCheck", "timelineAdd", "timelineGet", "listingSkus", "aliasGet", "noDesignGet", "optionMapGet",
  "customSheetGet", "customGet", "sessionsList", "laserSheetLast", "sharedOrders", "laserDoneList", "findSheets", "listingPhotos", "getShapeGuidance", "roseGet", "roseList", "remnantList", "remnantMark", "remnantBackfill", "partialList", "partialPolicyGet", "partialPolicySet", "partialPlan", "partialUse", "partialStocks", "sheetHistory", "partialSearchList", "sheetMake", "sheetDelete", "partialBackfill", "lookupCharms", "listCharms", "backPreview", "sheetPdf",
  "runPut", "runArchive", "releasePut", "arrivalRecord", "putCharms", "renameCharm", "putShapeGuidance", "putCalibration", "aliasPut", "listingKindPut", "noDesignPut", "noDesignDelete", "optionMapPut",
  "sandboxCancel", "sandboxPut", "sandboxPullOrders", "sandboxPullLimitSet", "sandboxReset", "sandboxStream"]);   // (FC3b: the four sandbox ops write only Sandbox_ records and the sandbox's own meta, whatever the request says, so they never touch what a production placement answer is made from)
["customSaveGet", "customSaveCommit", "customSavePending", "customSaveIntent"].forEach(op => NO_GEN_BUMP.add(op));   // (the save writes a master entry, an alias and its own record: nothing a placement answer is made from)
NO_GEN_BUMP.add("getMany");
NO_GEN_BUMP.add("getOrderDays");   // (SAL1: the Orders head's day counts; read only)   // (LOCAL: several records read in one call, see LOCAL_READS; read only)
["changes", "getChanges"].forEach(op => NO_GEN_BUMP.add(op));   // (FEED: what moved since a count, see op_changes; read only. getChanges is the name the page sends: a read by every read rule the page and its checks know, get…)
NO_GEN_BUMP.add("manualClaim");
NO_GEN_BUMP.add("sheetLayoutPatch");   // (OUTBOX: Manual Control's poses on one sheet: where a piece is (its sheet) never changes with it, so no placement answer moves)   // (Manual Control's claim writes the sheet record's manualEdit alone: nothing a placement answer is made from)
["customPut", "customReopen", "customDelete", "customDecide", "customSheetPut", "reviewMarkPut"].forEach(op => NO_GEN_BUMP.add(op));   // (COST, Oct 2026: a Complete Order, a QR print, a Review mark, a decision and a custom design sent to a sheet write Charm_Custom_Orders / Charm_Custom_Sheet / Charm_Nest_CustomRead and the order's timeline, never a pool row or a sheet; a placement answer is made from those two alone, and the page that pressed learns of its own press without a read. Each press used to send every watching tab to a full read of the orders on screen)
async function placementGen() {
  // (the sandbox's gen is a number drawn at random at each raise, g: it never repeats one a page holds, even after a reset deleted the document and the counting began again)
  if (PREFIX) { try { const s = await db.collection(PREFIX + SB_REV_COLL).doc(SB_REV_PLACE).get(); return s.exists ? Number((s.data() || {}).g) || 0 : 0; } catch (e) { console.warn("[charmNestLibrary] sandbox placement gen not read:", (e && e.message) || e); return null; } }
  try { const s = await db.collection(REV_COLL).doc("placement").get(); return s.exists ? Number((s.data() || {}).n) || 0 : 0; }
  catch (e) { console.warn("[charmNestLibrary] placement gen not read:", (e && e.message) || e); return null; }
}
/** Does the sandbox raise its counters after this op? Not after its purge (it wipes the counters with everything else: a purged sandbox is empty) and not after an answer that refuses
    the call (a 4xx: the sweep that exists only for production, a wrong passcode, an open run: nothing was written). A throw, and every answer in production, still raise them. */
const sbQuiet = (op, out) => !!PREFIX && (op === "purgeHistory" || (!!out && !!out.error && (out.status == null || (out.status >= 400 && out.status < 500))));
async function bumpPlacementGen(op) {
  if (NO_GEN_BUMP.has(op)) return;
  // (a second try after a short wait: a counter that is not raised leaves readers on `unchanged` until their once-a-minute full read)
  for (let tries = 0; tries < 2; tries++) {
    try {
      if (PREFIX) await db.collection(PREFIX + SB_REV_COLL).doc(SB_REV_PLACE).set({ g: 1 + Math.floor(Math.random() * (2 ** 50)), at: Date.now(), op: String(op || "").slice(0, 40) });
      else await db.collection(REV_COLL).doc("placement").set({ n: FV.increment(1), at: FV.serverTimestamp(), op: String(op || "").slice(0, 40) }, { merge: true });
      return;
    }
    catch (e) { console.warn("[charmNestLibrary] placement gen not raised:", (e && e.message) || e); if (!tries) await new Promise(r => setTimeout(r, 120)); }
  }
}
const msRow = r => { r.updatedAt = ms(r.updatedAt); r.createdAt = ms(r.createdAt); if (r[Placement.REPOOLED]) r[Placement.REPOOLED] = ms(r[Placement.REPOOLED]) || 1; return r; };
async function readOrderPieces(rd, ids, sheetIds) {
  const parts = [], revs = new Map(ids.map(id => [id, []]));
  // sheetIds: the same fields of those sheets with ALL their poolIds (who shares a sheet with whom), read by id
  const bySheet = {};
  for (let i = 0; i < sheetIds.length; i += 30) for (const d of await rd.getAll(...sheetIds.slice(i, i + 30).map(id => col(SHEETS).doc(id)), { fieldMask: PIECE_SHEET_FIELDS })) {
    parts.push(`s:${d.id}:${Placement.revOf(d)}`);
    if (!d.exists) continue; const s = d.data(); if (s.archived) continue;
    bySheet[d.id] = { id: d.id, metal: s.metal || null, fileBase: s.fileBase || s.folder || null, folder: s.folder || null, sheetIndex: num(s.sheetIndex) || null, page: num(s.page) || null, setId: s.setId || null, setSeq: num(s.setSeq) || null, poolIds: (s.poolIds || []).map(String), orders: (s.orders || []).map(String).slice(0, 500),
      laserDoneAt: num(s.laserDoneAt) || null, roseCutAt: num(s.roseCutAt) || null, draft: !!s.draft, solidIncluded: s.solidIncluded == null ? null : !!s.solidIncluded, status: s.status || null, runId: s.runId || null, updatedAt: ms(s.updatedAt), createdAt: ms(s.createdAt) };
  }
  if (!ids.length) return { ok: true, orders: {}, sheets: bySheet, rev: Placement.digest(parts) };
  const both = id => [id].concat(Number.isSafeInteger(+id) ? [+id] : []);
  const pools = new Map(ids.map(id => [id, []])), sheets = new Map(), sheetRev = new Map();
  for (let i = 0; i < ids.length; i += 10) {
    const part = ids.slice(i, i + 10), values = part.flatMap(both);
    const [ps, xs] = await Promise.all([
      rd.get(col(POOL).where("orderId", "in", values).limit(2000)),
      rd.get(col(SHEETS).where("orders", "array-contains-any", values).limit(HISTORY_CAP.sheets).select(...PIECE_SHEET_FIELDS))
    ]);
    for (const d of ps.docs) { const r = d.data(), rid = String(r.orderId == null ? String(d.id).split("_")[0] : r.orderId); if (pools.has(rid)) { pools.get(rid).push(msRow(r)); revs.get(rid).push(`p:${d.id}:${Placement.revOf(d)}`); } }
    for (const d of xs.docs) { sheets.set(d.id, { ...d.data(), id: d.id }); sheetRev.set(d.id, Placement.revOf(d)); }
  }
  // sheets that list one of the order's pieces although their `orders` list does not name the order (an older or cut-down record)
  const listed = new Set([...sheets.values()].flatMap(s => s.poolIds || []).map(String));
  const missing = [...pools.values()].flat().map(p => String(p.poolId)).filter(id => !listed.has(id));
  for (let i = 0; i < missing.length; i += 30) for (const d of (await rd.get(col(SHEETS).where("poolIds", "array-contains-any", missing.slice(i, i + 30)).select(...PIECE_SHEET_FIELDS))).docs) if (!sheets.has(d.id)) { sheets.set(d.id, { ...d.data(), id: d.id }); sheetRev.set(d.id, Placement.revOf(d)); }
  // the sheets the pool rows name that none of the reads above found: gone (deleted), archived, or not listing the piece
  const named = new Set([...pools.values()].flat().filter(p => p.sheetId && !Placement.TAKE_OFF_STATES.has(p.state)).map(p => String(p.sheetId)).filter(x => isId(x) && !sheets.has(x))), hinted = new Map();
  const asked = [...named].slice(0, 120);
  for (let i = 0; i < asked.length; i += 30) for (const d of await rd.getAll(...asked.slice(i, i + 30).map(id => col(SHEETS).doc(id)), { fieldMask: ["archived", "poolIds"] })) {
    const s = d.exists ? d.data() : null; hinted.set(d.id, { exists: !!s, archived: !!(s && s.archived), listed: s ? (s.poolIds || []).length : null }); parts.push(`h:${d.id}:${Placement.revOf(d)}`);
  }
  const orders = {};
  for (const rid of ids) {
    const mineSheets = [...sheets.values()].filter(s => !s.archived && ((s.orders || []).map(String).includes(rid) || (s.poolIds || []).some(p => String(p).startsWith(rid + "_"))));
    const rec = Placement.reconcile({ orderId: rid, pools: pools.get(rid), sheets: mineSheets, hinted });
    const mine = rec.sheets.map(s => ({ id: s.id, metal: s.metal || null, metalLabel: s.metalLabel || null, fileBase: s.fileBase || s.folder || null, folder: s.folder || null, sheetIndex: num(s.sheetIndex) || null, page: num(s.page) || null, setId: s.setId || null, setSeq: num(s.setSeq) || null,
      poolIds: (s.poolIds || []).map(String).filter(p => p.startsWith(rid + "_")), poolCount: (s.poolIds || []).length, laserDoneAt: num(s.laserDoneAt) || null, roseCutAt: num(s.roseCutAt) || null, draft: !!s.draft, solidIncluded: s.solidIncluded == null ? null : !!s.solidIncluded,
      status: s.status || null, runId: s.runId || null, updatedAt: ms(s.updatedAt), createdAt: ms(s.createdAt) }));
    const mineRev = revs.get(rid).concat(mineSheets.map(s => `s:${s.id}:${sheetRev.get(s.id)}`), [...hinted].filter(([id]) => pools.get(rid).some(p => String(p.sheetId) === id)).map(([id, h]) => `h:${id}:${h.exists ? 1 : 0}`));
    parts.push(...mineRev);
    // pools: the rows as the answer shows them (a row naming a sheet that is gone or does not list it says it is on none)
    // (an order the records know nothing of is answered as it always was: no pieces, no sheets)
    // splits (only when there are some): the order lines whose pieces are not all in one place, so a page can say plainly that the other ear of a pair is on another sheet
    orders[rid] = rec.pools.length || mine.length ? { pools: rec.pools, sheets: mine, placement: rec.placement, repaired: rec.repaired.slice(0, 40), summary: rec.summary, ...(rec.splits ? { splits: rec.splits.slice(0, 40) } : {}), rev: Placement.digest(mineRev) } : { pools: rec.pools, sheets: mine };
  }
  return { ok: true, orders, sheets: bySheet, rev: Placement.digest(parts) };
}
// ── backs ──
/* ── the sandbox snapshot: what the emulated Etsy serves (etsySandbox.js). The sorter uploads the JSON through
   charmNestOutput and records it here; reset clears the sandbox's own records so a run can start clean. ── */
const SANDBOX = "Charm_Sandbox";
/* The Sep 17 style snapshot (the sorter uploaded a copy of the open orders and recorded it here) is retired as a source (Paul,
   10 Oct 2026): the sandbox always pulls the newest Etsy orders (250 unless the setting below says otherwise, up to 1000; sandboxPullOrders, _charmNestSandboxPull.js), a pull
   replaces the previous set completely, and only a pointer written by a pull (source "etsy-pull") is ever served or played. */
const SandboxPull = require("./_charmNestSandboxPull");
const pulled = d => (d && d.source === SandboxPull.SOURCE ? d : null);   // a pointer that is not a pull (an old snapshot) is no set
async function op_sandboxPut() {
  return { ok: false, error: "The sandbox snapshot is retired: the sandbox pulls the newest Etsy orders each time it starts (op sandboxPullOrders).", reason: "retired", status: 410 };
}
/** The sandbox pulls the newest Etsy receipts, 250 unless Paul's number says otherwise (see _charmNestSandboxPull.js and plans/sandbox-wipe-1010/ETSYPULL-contract.md). */
async function op_sandboxPullOrders(b) {
  if (!PREFIX) return { ok: false, error: "The order pull exists only in the sandbox.", reason: "bad", empty: false, status: 403 };
  return SandboxPull.pull(b, { stream: op_sandboxStream });
}
/** Paul's number (Settings, 11 Oct 2026): how many of the newest Etsy orders each sandbox pull brings. A SETTING, not sandbox data: it lives in
    config/charmNestSandboxPull, which no wipe touches (charm-nest-sandbox-families.js protected()). The HTTP door asks for the Charm repo
    password's token first (_charmNestRepoAuth.js LIBRARY: need "modify"); the server then holds the number to 10..1000. Reading it is free: sandboxStatus. */
async function op_sandboxPullLimitSet(b) { return SandboxPull.setLimit(b); }
const Families = require("../../charm-nest-sandbox-families.js");   // the ONE list of what a sandbox run leaves behind: the status below, the wipe after it and tests/charm-nest/sandbox-wipe-guard.cjs all read it
const OrderDays = require("../../charm-nest-order-days.js");   // SAL1: the Orders head's Today / Yesterday / Last 7 days (one small document, Charm_Nest_Order_Days/recent)
/** The id that ends a prefix range: "olsb_" → "olsb`" (the character after the last one), as the wipe has always asked it. */
const idAfter = p => p.slice(0, -1) + String.fromCharCode(p.charCodeAt(p.length - 1) + 1);
/** One count for EVERY server family of the registry (0 included), read-only: an aggregation count() of each Sandbox_ collection
    (one read per 1,000 records), the same for the marked places of shared collections, the documents of the sandbox's own
    collection but its budget ledger, and the files of each Storage prefix (a list, no Firestore read; 1,000 at most, recordsCapped says so).
    kept: what a wipe never touches, as counts only (the Charm repo's designs, the employee efficiency's day records). */
async function op_sandboxStatus(b) {
  const doc = await db.collection(SANDBOX).doc("current").get(), set = pulled(doc.exists ? doc.data() : null);
  // light: the snapshot alone (a production page that is not in the sandbox only needs to know one was taken): one read, no counts
  // (withLimit: Settings on a production page also shows Paul's pull number, one more read: COST (Oct 2026) that is all it reads on opening)
  if (b && b.light === true) return Object.assign({ ok: true, light: true, snapshot: set, records: {} }, b.withLimit === true ? { pullLimit: await SandboxPull.readLimit().catch(() => null) } : {});
  const counts = {}, capped = {}, kept = {}, jobs = [];
  const count = q => q.count().get().then(s => s.data().count);
  // each count is asked on its own and all at once; one that cannot be read is null (the page says so), never the whole answer lost
  const ask = (into, key, fn) => jobs.push(Promise.resolve().then(fn).then(n => { into[key] = n; }, e => { console.warn("[charmNestLibrary] sandbox count of", key, "failed:", e && e.message); into[key] = null; }));
  const budget = SandboxPull.readBudget().catch(() => null);   // (one read of Charm_Sandbox/pulls, the pull budget ledger)
  const pullLimit = SandboxPull.readLimit().catch(() => null); // (one read of config/charmNestSandboxPull: Paul's number of newest orders per pull; the page reads it here once, no poll)
  for (const f of Families.server()) {
    if (f.store === "firestore") ask(counts, f.key, () => count(db.collection("Sandbox_" + f.key)));
    else if (f.store === "shared" && f.idPrefix) ask(counts, f.key, () => { const id = admin.firestore.FieldPath.documentId(); return count(db.collection(f.collection).where(id, ">=", f.idPrefix).where(id, "<", idAfter(f.idPrefix))); });
    else if (f.store === "shared" && f.flag) ask(counts, f.key, () => count(db.collection(f.collection).where(Object.keys(f.flag)[0], "==", Object.values(f.flag)[0])));
    else if (f.store === "shared" && f.field) ask(counts, f.key, () => count(db.collection(f.collection).where(f.field + ".kind", "in", require("./_charmNestCustomRead").KINDS)));
    else if (f.store === "doc" && f.keepDocs) ask(counts, f.key, () => db.collection(f.collection).select().get().then(s => s.docs.filter(d => !f.keepDocs.includes(d.id)).length));
    else if (f.store === "doc" && f.docs) ask(counts, f.key, () => Promise.all(f.docs.map(n => db.collection(f.collection).doc(n).get())).then(l => l.filter(d => d.exists).length));
    else if (f.store === "storage") ask(counts, f.key, () => admin.storage().bucket().getFiles({ prefix: f.prefix, autoPaginate: false, maxResults: 1000 }).then(([list, next]) => { if (next && next.pageToken) capped[f.key] = true; return list.filter(x => !(f.keep || []).some(k => x.name.startsWith(k))).length; }));
  }
  ask(kept, "charmRepo", () => count(db.collection("Charm_Master_Index")));                    // the Charm repo's designs (one document each)
  ask(kept, "efficiencyDays", () => count(db.collection("Efficiency_Daily")));                 // employee efficiency: one daily rollup per person per day
  ask(kept, "efficiencySandboxDays", () => count(db.collection("Sandbox_Efficiency_Daily")));  // the same, as the sandbox's stations wrote them (kept too)
  await Promise.all(jobs);
  return { ok: true, snapshot: set, budget: await budget, pullLimit: await pullLimit, records: counts, recordsCapped: capped, kept };
}
/* THE ONE WIPE of everything a sandbox run leaves behind (Paul, 10 Oct 2026: "completely wipe ALL sandbox data and order info; the
   only thing that remains is the employee efficiency and the Charm repo"). Reset sandbox records, Reset the sandbox... and Purge
   all run history... all end here (sandboxReset, and purgeHistory after production's own part), and every family it clears is read
   from charm-nest-sandbox-families.js, never listed here: a family added to the registry is wiped, counted in sandboxStatus and
   tested by tests/charm-nest/sandbox-wipe-guard.cjs, which also fails when a sandbox write lands somewhere the registry does not name.
   It clears: every Sandbox_ collection of the registry (the sorter's own records: sheets, sets and counters, runs, pool and back rows,
   cancelled orders and their history, custom orders and custom seals, cuts and leftovers, the Rose Gold rehearsals, the sandbox's
   copies of the learned maps, the stations' orders with their messages, finished orders, locks and archive, the order timeline,
   the engraving jobs, shape guidance and saved readings), the sandbox's customer messages in the inbox's collection (olsb_ and
   sandbox:true), the sandbox's decision on shared line readings (decidedSandbox), the stream and the snapshot of orders it
   plays (Charm_Sandbox, but the pull budget ledger: a Reset must not hand out new Etsy calls), the sandbox's partial-sheets
   setting, and every file under charmnest/sandbox/ and design-archive/sandbox/ (but the master files the shared index points to).
   It NEVER touches: production records, the Charm repo, employee efficiency (Station_Activity, Efficiency_Daily, Station_Sessions,
   Station_Live, Laser_Sheet_Times, and the sandbox's copies of them), config and passcodes (see protected() in the registry).
   It works against a clock: a sandbox that streamed for days holds more than one call can delete. A call deletes in pages, a parent
   only once its subcollections are empty, and answers more:true when its time is up; the page calls again until it is done.
   Used by sandboxReset and, after production's own part, by purgeHistory. */
const ORDERLINKS = "EtsyMail_OrderLinks";
async function sandboxWipe(budgetMs) {
  const until = Date.now() + budgetMs, late = () => Date.now() > until;
  let deleted = 0, files = 0;
  const fam = Families.server(), names = fam.filter(f => f.store === "firestore");
  // this instance's own memory of sandbox answers (the runs that hold an order, kept a minute) goes with the records they came from
  for (const k of [...holders.keys()]) if (k.startsWith("Sandbox_")) holders.delete(k);
  const wipe = async q => { for (;;) { if (late()) return false; const s = await q.select().limit(300).get(); if (s.empty) return true; const batch = db.batch(); s.docs.forEach(d => batch.delete(d.ref)); await batch.commit(); deleted += s.size; if (s.size < 300) return true; } };   // (deleting a document never deletes its subcollections: they go first)
  const more = () => ({ ok: true, more: true, deleted, files });
  /* The sandbox's own documents in shared collections go FIRST (they went last): the stream and the snapshot of orders it played (the next sandbox
     run pulls its own), but the pull budget ledger (keepDocs) stays, and the one named setting of config. The stream is the run's mark, the only thing
     a second computer shares with this one (Sandbox.advance: its next step finds it gone, stops writing and reloads clean), and with the snapshot gone
     no step can start another meanwhile. Gone last, a computer still playing the run kept saving its sets and sheets while the rest was deleted, and
     what it saved after the last pass stood in the Library of the next run (Paul, 26 Oct 2026: "information contamination where I'm not sure which
     set is old from a previous test-run and which is new current run"). */
  for (const f of fam.filter(x => x.store === "doc")) {
    const ids = f.docs ? f.docs.slice() : (await db.collection(f.collection).select().get()).docs.map(d => d.id).filter(n => !(f.keepDocs || []).includes(n));
    for (const n of ids) { if (late()) return more(); const ref = db.collection(f.collection).doc(n); if ((await ref.get()).exists) { await ref.delete(); deleted++; } }
  }
  // which collections still hold anything, asked all at once: a call that follows another goes straight to the work left
  const left = await Promise.all(names.map(f => db.collection("Sandbox_" + f.key).select().limit(1).get().then(s => !s.empty)));
  for (const [i, f] of names.entries()) {
    if (!left[i]) continue;
    const coll = db.collection("Sandbox_" + f.key);
    if (!f.subs) { if (!(await wipe(coll))) return more(); continue; }
    for (;;) {
      if (late()) return more();
      const page = await coll.select().limit(100).get(); if (page.empty) break;
      const gone = []; let cursor = 0;
      await Promise.all(Array.from({ length: Math.min(16, page.size) }, async () => {
        while (cursor < page.docs.length) {
          const d = page.docs[cursor++]; let clear = true;
          for (const sub of f.subs) clear = (await wipe(d.ref.collection(sub))) && clear;
          if (clear) gone.push(d.ref);
        }
      }));
      if (gone.length) { const batch = db.batch(); gone.forEach(r => batch.delete(r)); await batch.commit(); deleted += gone.length; }
      if (gone.length < page.size) return more();   // the clock ran out inside a page
    }
  }
  // what hangs under a parent nothing else names (an order's messages under a Brites_Orders document that was never written, a bridge log or
  // a cut under a record that is gone): the collection's parents, written or not (listDocuments names a document that only holds a subcollection too)
  for (const f of names.filter(x => x.subs)) {
    const coll = db.collection("Sandbox_" + f.key), parents = typeof coll.listDocuments === "function" ? await coll.listDocuments() : []; let cursor = 0, incomplete = false;
    await Promise.all(Array.from({ length: Math.min(16, parents.length) }, async () => { while (cursor < parents.length) { const p = parents[cursor++]; for (const sub of f.subs) if (!(await wipe(p.collection(sub)))) incomplete = true; } }));
    if (incomplete || late()) return more();
  }
  // the places production shares, cut by the sandbox's own marks only
  for (const f of fam.filter(x => x.store === "shared")) {
    if (f.idPrefix) {
      // the sorter's customer messages the sandbox keeps in the inbox's collection: only a document that says sandbox:true AND
      // is named olsb_… (production's engagements are ol_… and say sandbox:false), a page at a time by name
      let after = null;
      for (;;) {
        if (late()) return more();
        const id = admin.firestore.FieldPath.documentId();
        let q = db.collection(f.collection).where(id, ">=", f.idPrefix).where(id, "<", idAfter(f.idPrefix)).orderBy(id).select(...Object.keys(f.flag)).limit(300);
        if (after) q = q.startAfter(after);
        const s = await q.get(); if (s.empty) break;
        const doomed = s.docs.filter(d => d.id.startsWith(f.idPrefix) && Object.entries(f.flag).every(([k, v]) => (d.data() || {})[k] === v));
        if (doomed.length) { const batch = db.batch(); doomed.forEach(d => batch.delete(d.ref)); await batch.commit(); deleted += doomed.length; }
        after = s.docs[s.docs.length - 1].id; if (s.size < 300) break;
      }
    } else if (f.flag) {
      // a shared collection whose sandbox documents say so (the nesting jobs: sandbox:true): only those, a page at a time
      const [k, v] = Object.entries(f.flag)[0];
      if (!(await wipe(db.collection(f.collection).where(k, "==", v)))) return more();
    } else if (f.field) {
      // the readings of lines are shared with production and stay, and so does production's own decision (decided); the
      // sandbox's decision beside them (decidedSandbox) is the rehearsal's and goes with it, or the replay of the same real
      // order meets its line already decided and its timeline says so
      for (const KINDS = require("./_charmNestCustomRead").KINDS;;) {
        if (late()) return more();
        const s = await db.collection(f.collection).where(f.field + ".kind", "in", KINDS).limit(300).get(); if (s.empty) break;
        // a record the sandbox created alone (nothing but its own field, and the time older builds stamped) goes whole; one production also
        // holds (a reading, its decision) only loses the sandbox's field
        const batch = db.batch(); s.docs.forEach(d => { const own = Object.keys(d.data() || {}).filter(k => k !== f.field && k !== "updatedAt"); own.length ? batch.update(d.ref, { [f.field]: FV.delete() }) : batch.delete(d.ref); }); await batch.commit(); deleted += s.size;
        if (s.size < 300) break;
      }
    }
  }
  // the files: every one under the sandbox's prefixes but the master files the shared index points to (the Charm repo)
  let filesError = null;
  try {
    const bucket = admin.storage().bucket();
    for (const f of fam.filter(x => x.store === "storage")) {
      let pageToken;
      do {
        if (late()) return more();
        const [list, next] = await bucket.getFiles({ prefix: f.prefix, autoPaginate: false, maxResults: 500, pageToken });
        const doomed = list.filter(x => !(f.keep || []).some(k => x.name.startsWith(k))); let cursor = 0;
        await Promise.all(Array.from({ length: Math.min(16, doomed.length) }, async () => { while (cursor < doomed.length) { await doomed[cursor++].delete({ ignoreNotFound: true }); files++; } }));
        pageToken = next && next.pageToken;
      } while (pageToken);
    }
  } catch (e) { console.warn("[charmNestLibrary] sandbox files not deleted:", e.message); filesError = e.message; }
  // (the sandbox's own documents in shared collections went first, above)
  return { ok: true, more: false, deleted, files, filesError };
}
async function op_sandboxReset() { return sandboxWipe(7000); }
/* ── the sandbox order stream: in place of the whole snapshot at once, the emulated Etsy lists a few of the snapshot's own
   orders per simulated ten minutes, oldest first, under their real Etsy numbers (etsySandbox.js plans them from this seed
   and step). The sorter moves the clock one step per check, and only once it has taken in the last step's orders, so a
   replay at 50x plays a day out in half an hour. Each order comes once: when all of them have come (`total`, the
   snapshot's open orders) the clock stops at that step, so nothing ships by hand while the last ones are worked, and `done`
   tells the sorter to stop hurrying its checks.
   get · ensure (start one for the current snapshot, or resume it) · tick (one step of a playing stream; `expect` is the
   clock the caller last saw, so two tabs never step twice) · off (the whole snapshot again) · reset. Charm_Sandbox only. ── */
const STREAM_STEP_MS = 600000;
// v2: the snapshot's own orders under their real numbers. A stream of the old kind (copies under made-up numbers) is not
// resumed: the next ensure, or the next check's step, starts a new one in its place.
const STREAM_V = 2;
const streamHash = t => { let h = 2166136261; for (let i = 0; i < t.length; i++) h = Math.imul(h ^ t.charCodeAt(i), 16777619); return h >>> 0; };
/** How many orders step k brings: the first draw of the step's own generator, exactly as etsySandbox.js draws it. */
function streamCount(s, k) {
  let a = streamHash(`${s.seed}:${k}`); a = (a + 0x6D2B79F5) | 0;
  let t = Math.imul(a ^ (a >>> 15), 1 | a); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return s.min + Math.floor((((t ^ (t >>> 14)) >>> 0) / 4294967296) * (s.max - s.min + 1));
}
/** How many of the snapshot's orders have come by step k: at most its count. */
function streamBrought(s, k) { const total = +s.total || Infinity; let n = 0; for (let j = 1; j <= k && n < total; j++) n += streamCount(s, j); return Math.min(n, total); }
/** How many of a snapshot's orders the stream brings: the ones that play (paid, not cancelled; shipped ones too, SBX1000), as etsySandbox.js picks them
    (one rule: _charmNestSandboxOrders.js). Read from the file once per snapshot and instance, when a stream starts; the count recorded with the snapshot
    if the file cannot be read. */
const streamOpen = require("./_charmNestSandboxOrders").plays;
const snapshotOpen = new Map();
async function streamTotal(path, recorded) {
  if (!snapshotOpen.has(path)) {
    try { const [buf] = await admin.storage().bucket().file(path).download(), parsed = JSON.parse(buf.toString("utf8")); snapshotOpen.set(path, (Array.isArray(parsed) ? parsed : parsed.receipts || []).filter(streamOpen).length); }
    catch (e) { console.warn("[sandboxStream] snapshot not read, its recorded count stands:", e.message); return recorded; }
  }
  return snapshotOpen.get(path);
}
async function op_sandboxStream(b) {
  if (!PREFIX) return { error: "the order stream exists only in the sandbox", status: 403 };
  const ref = db.collection(SANDBOX).doc("stream"), action = str(b.action, 12) || "get";
  if (action === "reset") { await ref.delete(); return { ok: true, stream: null }; }
  if (!["get", "ensure", "tick", "off"].includes(action)) return { error: "unknown stream action: " + action };
  return db.runTransaction(async t => {
    const [cur, snap] = await Promise.all([t.get(ref), t.get(db.collection(SANDBOX).doc("current"))]);
    const was = cur.exists ? cur.data() : null, set = pulled(snap.exists ? snap.data() : null), path = set ? set.path : null;
    if (action === "get") return { ok: true, stream: was };
    if (action === "off") { if (was && was.on) t.set(ref, Object.assign({}, was, { on: false })); return { ok: true, stream: null }; }
    if (!path) return { error: "no sandbox orders yet: the sandbox pulls the newest Etsy orders when it starts (sandboxPullOrders)", status: 409 };
    const now = Date.now(), speed = Math.max(1, Math.min(1000, Math.round(num(b.speed)) || 50));
    const mine = !!was && was.snapshotPath === path && was.v === STREAM_V;
    let s = mine ? Object.assign({}, was, { on: true, speed }) : null;
    // only ensure starts or resumes one: a step asked of a stream a reset deleted (a check still out) starts none, but a
    // step asked of a playing stream of the old kind starts the new kind in its place, at step 0
    if (action === "tick" && !(s && was.on) && !(was && was.on && !mine)) return { ok: true, stream: null, advanced: false };
    // a new stream starts at this ten minutes of the real clock; a seed given in Settings replays a recorded one
    if (!s) { const simStart = Math.floor(now / STREAM_STEP_MS) * STREAM_STEP_MS; s = { on: true, v: STREAM_V, seed: Math.floor(num(b.seed)) > 0 ? Math.floor(num(b.seed)) % 2147483647 || 1 : 1 + Math.floor(Math.random() * 2147483646), speed, stepMs: STREAM_STEP_MS, min: 2, max: 5, simStart, simNow: simStart, tick: 0, snapshotPath: path, total: set.open != null && set.shipped != null ? Math.max(0, Math.floor(num(set.open))) : await streamTotal(path, Math.max(0, Math.floor(num(set.count)))), startedAt: now, tickAt: now }; }
    let advanced = false;
    // every order of the snapshot has come by this step: the clock stays here
    const done = !!s.total && streamBrought(s, s.tick) >= s.total;
    if (action === "tick" && mine && !done && (b.expect == null || num(b.expect) === s.simNow)) { s.tick += 1; s.simNow = s.simStart + s.tick * s.stepMs; s.tickAt = now; advanced = true; }
    s.brought = streamBrought(s, s.tick); s.done = !!s.total && s.brought >= s.total;
    if (JSON.stringify(s) !== JSON.stringify(was)) t.set(ref, s);
    return { ok: true, stream: s, advanced };
  });
}
/* ── purge: every RECORD of past runs in production (its history families only: its seals, custom orders and cancel
   records are permanent), and the sandbox COMPLETELY (sandboxWipe: every family, the stream included). Master files, the
   SKU index, aliases, option maps, calibration and the sandbox snapshot are not history and stay. Files in Storage are not touched here: a sheet
   folder nothing refers to is an orphan the app never shows, and clearing folders is a decision made in the console.
   Gated by the delete passcode. ── */
async function op_purgeHistory(b) {
  if (String(b.code || "") !== DELETE_CODE) return { error: "wrong passcode", status: 403 };
  /* Never under a run that is still working: a purge that ran while a set was nesting took that set's finished
     sheets with it, and the run re-saved its own record afterwards as if nothing had happened. */
  if (!b.force) {
    for (const prefix of ["", "Sandbox_"]) {
      const snap = await db.collection(prefix + RUNS).where("status", "in", ["running", "review", "paused", "processed"]).limit(5).get();
      const live = snap.docs.map(d => d.data()).filter(r => ["running", "review", "paused", "processed"].includes(r.status) && Date.now() - (ms(r.updatedAt) || 0) < 6 * 3600 * 1000);
      if (live.length) return { error: `a run is still open (${live.map(r => r.runId).join(", ")}) — stop or abandon it first`, status: 409 };
    }
  }
  /* check: the page asks first, and nothing is deleted or written (Paul, 26 Oct 2026: "When I purge all history while running in Sandbox mode, that must
     also delete ALL records from the Library tab (Sets of Sheets) so that on the next run I do not get information contamination where I'm not sure which
     set is old from a previous test-run and which is new current run"). The sandbox page and every other tab of its browser are put down BEFORE the
     purge deletes anything (Sandbox.wipe, charm-nest-bridge.js): a page that kept running under the purge saved its sets and sheets straight back.
     So a wrong passcode or an open run is answered here, before any page is put down, and the purge itself follows once they are. */
  /* FRESHSTART (Paul, 11 Nov 2026, after a false start of the first real pull: "the historical library is still persistent and all the information about
     these orders on the cloud is still persistent and I needed it wiped. I need a fresh clean start."). The purge also takes what the runs left
     beside their own records: each order's first arrival (Charm_Nest_Arrivals: a re-pulled order is new again), a piece's own artwork edits
     (Charm_Pool_Art: kept by pool id, which a re-pull gives back), the engraving jobs (Charm_Nest_Agent) and the nesting jobs (Charm_Nest_Jobs;
     a Charm repo master job stays). And, only when the person says yes to the page's question, the custom-order records (stickers, completions,
     Send to Sheet) made since the oldest run being purged: kept for good otherwise (Paul, 29 Sep). The order timeline stays: employee efficiency. */
  const born = d => { if (d.createTime && typeof d.createTime.toMillis === "function") return d.createTime.toMillis(); const x = (d.data && d.data()) || {}; return ms(x.createdAt) || ms(x.startedAt) || num(x.updatedAtMs) || ms(x.updatedAt) || null; };
  const runsSince = async () => { const s = await db.collection(RUNS).select("createdAt", "startedAt", "updatedAt").get(); let t = null; s.docs.forEach(d => { const v = born(d); if (v && (t == null || v < t)) t = v; }); return t; };
  const customSince = async since => { const out = []; for (const c of [CUSTOM, CUSTOM_SHEET]) { const s = await db.collection(c).select("createdAt", "updatedAtMs").get(); s.docs.forEach(d => { const v = born(d); if (d.id !== "rev" && v && v >= since) out.push(d.ref); }); } return out; };
  if (b.check === true) {
    const since = await runsSince(), customs = since ? (await customSince(since)).length : 0;
    return { ok: true, check: true, customs: since && customs ? { since, count: customs } : null };
  }
  const since = b.customs === true ? await runsSince() : null, customRefs = since ? await customSince(since) : [];
  const names = [RUNS, RUN_LINES, RUN_LIVE, SHEETS, SETS, POOL, BACK, COUNTERS, RELEASE, BRIDGE, "Charm_Nest_Arrivals", ART, AGENT];
  const SUBS = { [BRIDGE]: ["log"] };
  const wipe = async q => { let n = 0; for (;;) { const s = await q.select().limit(300).get(); if (s.empty) break; const batch = db.batch(); s.docs.forEach(d => batch.delete(d.ref)); await batch.commit(); n += s.size; if (s.size < 300) break; } return n; };
  const drop = async refs => { for (let i = 0; i < refs.length; i += 300) { const batch = db.batch(); refs.slice(i, i + 300).forEach(r => batch.delete(r)); await batch.commit(); } return refs.length; };
  const docs = {};
  // FRESHSTART: the nesting jobs (a Charm repo master job, kind "master", stays), then the custom-order records the person said may go
  { const s = await db.collection(JOBS).select("kind").get(); docs[JOBS] = await drop(s.docs.filter(d => (d.data() || {}).kind !== "master").map(d => d.ref)); }
  if (customRefs.length) {
    docs[CUSTOM] = await drop(customRefs);
    // an open page that holds the Send to Sheet revision reads it all again (a moved number its log does not cover)
    try { const rv = db.collection(CUSTOM_SHEET).doc("rev"); if ((await rv.get()).exists) await rv.update({ n: FV.increment(1), log: [] }); } catch (e) { console.warn("[charmNestLibrary] Send to Sheet revision not moved after the purge:", (e && e.message) || e); }
  }
  // production's own part, exactly as it was: its history families only (never its seals, custom orders or cancel records)
  for (const name of names) {
    const coll = db.collection(name);
    for (const sub of SUBS[name] || []) { const parents = await coll.select().get(); for (const d of parents.docs) await wipe(d.ref.collection(sub)); }
    docs[name] = await wipe(coll);
  }
  /* (Paul, 26 Oct 2026) what the Library reads of production's runs goes with them, whichever page asked: this instance's memory of the runs that
     held an order (holders), and, from a sandbox page (which moves only the sandbox's counters), production's own three, so an open production
     Library, its Completed count and the order windows read the cloud again at once rather than answer "unchanged" over sets that are gone. (A
     production page's purge moves them in the handler, as every op does; the plain +1 is what readers take as "not known": bumpRev, doneCounts. A call
     that found no production record left, the next press of a purge that ran out of time, moves none.) */
  holders.clear();
  if (PREFIX && Object.values(docs).some(x => x > 0)) await Promise.all([db.collection(REV).doc(REV_DOC).set({ n: FV.increment(1), at: Date.now() }, { merge: true }), db.collection(REV_COLL).doc("done").set({ n: FV.increment(1), op: "purgeHistory", nAt: FV.serverTimestamp() }, { merge: true }),
    db.collection(REV_COLL).doc("placement").set({ n: FV.increment(1), at: FV.serverTimestamp(), op: "purgeHistory" }, { merge: true })].map(p => p.catch(e => console.warn("[charmNestLibrary] production counter not raised after the purge:", (e && e.message) || e))));
  /* The sandbox goes completely, on the reset's clock (Paul, 3 Oct: the purge left the sandbox's custom orders, custom
     sheets, cancel records, timeline, arrivals, stations' copies, files… and they came back): the same wipe as "Reset the
     sandbox", the stream included. When its time is up it says so with a 503 the page shows as a failure ("press Purge
     again", more:true in the answer): a purge that has not finished is never reported as done. */
  const sb = await sandboxWipe(7000);
  docs.Sandbox_all = sb.deleted;   // (the page adds the counts up)
  if (sb.more) return { error: `The purge removed ${sb.deleted} sandbox record(s) and is not finished: press Purge again`, more: true, docs, status: 503 };
  return { ok: true, docs, sandbox: { deleted: sb.deleted, files: sb.files, filesError: sb.filesError } };
}
/* ── restore: a sheet record rebuilt from the files its run wrote (the nest report, the outputs, the preview), for a
   record that was lost while its files were not. The folder is the sheet's own: …/sets/<day>/Set-<n>/<fileBase>/ ── */
async function op_restoreSheet(b) {
  const folder = str(b.folder, 400).replace(/\/+$/, ""); if (!/^charmnest\/(sandbox\/)?(sets|sheets)\//.test(folder)) return { error: "bad folder" };
  const name = folder.split("/").pop(); const bucket = admin.storage().bucket();
  const rp = `${folder}/${name}_nest-report.json`; const [exists] = await bucket.file(rp).exists(); if (!exists) return { error: "no nest report at " + rp };
  const [buf] = await bucket.file(rp).download(); const rep = JSON.parse(buf.toString("utf8"));
  const m = /\/sets\/(\d{4}-\d{2}-\d{2})\/Set-(\d+)\//.exec(folder + "/"); const day = m ? m[1] : (rep.createdAt ? String(rep.createdAt).slice(0, 10) : null); const seq = m ? +m[2] : null;
  const setId = seq && day ? `set-${day}-${seq}` : null;
  let runId = str(b.runId, 80) || null; if (!runId && setId) { const st = await col(SETS).doc(setId).get(); if (st.exists) runId = st.data().runId || null; }
  const id = str(b.id, 80) || rep.sheetId; if (!isId(id)) return { error: "no sheet id" };
  const out = {}; for (const [k, suffix] of [["ai", `${name}.ai`], ["pdf", `${name}.pdf`], ["labelled", `${name}_labelled.pdf`], ["report", `${name}_nest-report.json`], ["preview", "preview.png"]]) { const p = `${folder}/${suffix}`; const [ok] = await bucket.file(p).exists(); out[k] = ok ? { path: p, url: await tokenUrl(p) } : null; }
  const placements = rep.placements || [], charms = rep.charms || [];
  const orders = [...new Set(placements.map(p => String(p.name || p.layer || "").split("·")[0].trim()).filter(x => /^\d{6,}$/.test(x)))];
  const doc = { id, metal: rep.metal, metalLabel: rep.metalLabel || null, day, folder: name, fileBase: name, seq, runId, setId, setSeq: seq, sheetIndex: +((/_Sheet-(\d+)$/.exec(name) || [])[1]) || null,
    status: "complete", endedBy: rep.endedBy || null, trials: rep.trials || 0, elapsedMs: rep.elapsedMs || 0, stock: rep.stock || null, params: rep.params || null, density: rep.density || 0, freePt2: Math.round(rep.freePt2 || 0), usablePt2: Math.round(rep.usablePt2 || 0), pocket: rep.pocket || null,
    charmCount: charms.length || placements.length, placedCount: placements.length, rejectCount: (rep.rejects || []).length, page: 1, verification: rep.verification ? { ok: !!rep.verification.ok, minGapPt: rep.verification.minGapPt, minEdgePt: rep.verification.minEdgePt } : null,
    outputs: out, sources: [], orders, poolIds: charms.map(c => c.poolId).filter(Boolean), backPool: [], backOutputs: null, label: null, charms, placements, rejects: rep.rejects || [], names: charms.map(c => c.name).filter(Boolean).join(" "), restored: true, archived: false, current: true, sourcesLite: [], updatedAt: FV.serverTimestamp(), ...(out.preview ? { previewAt: Date.now() } : {}) };
  // (current: true — a restored record is in the Current list's reads, CURRENT_MARK; one the laser had cut is cleared by the next read)
  const ref = col(SHEETS).doc(id); const ex = await ref.get(); if (!ex.exists) doc.createdAt = FV.serverTimestamp();
  await ref.set(doc, { merge: true });
  if (setId) { const st = col(SETS).doc(setId); const sd = await st.get(); if (sd.exists) { const ids = new Set(sd.data().sheetIds || []); ids.add(id); await st.set({ sheetIds: [...ids] }, { merge: true }); } }
  return { ok: true, id, fileBase: name, placed: placements.length, orders: orders.length, outputs: Object.fromEntries(Object.entries(out).map(([k, v]) => [k, !!v])) };
}
/* A sheet's backs are recorded in one transaction (at most BACKS_PER_TX in each): the sheet, the backs' records and the
   sheets they leave are read once, each back is checked as it always was, in the order sent, and each record and each
   sheet is written once. A transaction per back ran past the function's time limit at about 85 backs, and one refused
   back stopped every back after it. Now a refused back is reported in `errors` (its copy, its sheet and why) and the
   others are still recorded; and one recorded already as it is sent (the same approval on the same sheet, nothing in it
   changed) is not written again, so sending a sheet's backs again costs a read. */
const BACKS_PER_TX = 200;
// a map as Firestore keeps one (not a list, a timestamp or a field value), from whichever context made it
const plainMap = v => !!v && typeof v === "object" && !Array.isArray(v) && (p => p === null || Object.getPrototypeOf(p) === null)(Object.getPrototypeOf(v));
/** Whether two values are the same, lists and maps entry by entry. */
function sameValue(a, b) {
  if (Array.isArray(a) || Array.isArray(b)) return Array.isArray(a) && Array.isArray(b) && a.length === b.length && a.every((v, i) => sameValue(v, b[i]));
  if (plainMap(a) || plainMap(b)) { if (!plainMap(a) || !plainMap(b)) return false; const k = Object.keys(a); return k.length === Object.keys(b).length && k.every(key => sameValue(a[key], b[key])); }
  return a === b;
}
/** Whether a set with merge of `patch` would leave `stored` as it is: a map merges key by key, anything else (an empty map
    too) replaces. */
const merges = v => plainMap(v) && Object.keys(v).length > 0;
const holds = (stored, patch) => (merges(patch) ? plainMap(stored) && Object.keys(patch).every(k => holds(stored[k], patch[k])) : sameValue(stored, patch));
/** `patch` merged into `into` as a set with merge does it; a map of `into` it changes is copied first. */
function mergeInto(into, patch) { for (const [k, v] of Object.entries(patch)) into[k] = merges(v) && plainMap(into[k]) ? mergeInto(Object.assign({}, into[k]), v) : v; return into; }
/** One transaction's backs, every one for the sheet `sheetId`. Returns how many were written and skipped, the refused
    ones (errors) and the files to archive once it commits. */
async function putBacks(tx, sheetId, list, expected, artAts) {
  const target = col(SHEETS).doc(sheetId), ids = [...new Set(list.map(recKeyOf))];   // (the doc of a back is its poolId, the doc of a FRONT is "<poolId>~front": two records, never one overwriting the other)
  /* ARTSTAMP (Paul, 15 Nov 2026: "I wanna make sure they're absolutely rock solid between the cloud and all the computers"): a back that says the art-edit stamp its fit was made around (artAt) is refused,
     in this same transaction, when the pool row's stamp for its face is newer: the Approve would land on old artwork. A back with no artAt (an older page) is taken as before. */
  const artIds = [...new Set(list.filter(x => artAts && artAts.has(x)).map(x => x.poolId))];
  const [sheet, ...rest] = await tx.getAll(target, ...ids.map(id => col(BACK).doc(id)), ...artIds.map(id => col(POOL).doc(id)));
  const priors = rest.slice(0, ids.length), poolSnaps = new Map(artIds.map((id, i) => [id, rest[ids.length + i]]));
  const stored = new Map(priors.map((s, i) => [ids[i], s.exists ? s.data() : {}]));
  const formerIds = [...new Set([...stored.values()].map(r => r.sheetId).filter(id => id && id !== sheetId))];
  const formers = new Map(formerIds.length ? (await tx.getAll(...formerIds.map(id => col(SHEETS).doc(id)))).filter(s => s.exists).map(s => [s.id, s.data().backPool || []]) : []);
  const poolIds = sheet.exists ? sheet.data().poolIds || [] : [], patches = new Map(), leaving = new Set(), out = { written: 0, skipped: 0, errors: [], moved: [], staleArt: [], sheet: sheet.exists ? sheetLabel(sheet.data()) : "" };
  let pool = sheet.exists ? sheet.data().backPool || [] : null;
  for (const x of list) {
    const key = recKeyOf(x), old = stored.get(key), currentBack = pool && pool.find(v => recKeyOf(v) === key);
    if (artAts && artAts.has(x)) { const ps = poolSnaps.get(x.poolId), ae = ps && ps.exists && ps.data().artEdit, at = ae && typeof ae === "object" ? +ae[x.face === "front" ? "front" : "back"] || 0 : 0; if (at > artAts.get(x)) { out.staleArt.push(x.poolId); out.staleRows = (out.staleRows || []).concat([x]); continue; } }
    const refused = !sheet.exists || !poolIds.includes(x.poolId) ? "The target sheet does not contain this exact charm copy"
      : (old.invalidated && (+old.approvedAt || 0) >= +x.approvedAt) || (+old.approvedAt || 0) > +x.approvedAt || (+old.invalidatedAt || 0) >= +x.approvedAt ? "This approval has been superseded; reopen the engraving"
      : null;
    if (refused) { out.errors.push({ row: x, error: refused }); continue; }
    x.engravingSeals=EngravingSeals.merge(old,x);
    // Restore reuses the original approval timestamp. Its additional version
    // belongs only to that approval, never to a later replacement.
    if (old.restoredAt) x.restoredAt = num(old.approvedAt) === num(x.approvedAt) ? old.restoredAt : null;
    const copy = sheetBack(x);
    // already recorded as sent, and the sheet already lists it so: nothing would change but the time stamps
    // A committed edit retried after its response was lost still carries the prior expectedApprovedAt. Recognize only
    // this exact, already-recorded approval before comparing that old expectation; a different payload still conflicts.
    if (old.invalidated === false && old.sheetId === sheetId && holds(old, x) && sameValue(currentBack, copy)) { out.skipped++; continue; }
    if (expected != null && +expected !== +(currentBack?.approvedAt || old.approvedAt || 0)) { out.errors.push({ row: x, error: "This back was edited elsewhere. Reopen it before saving your changes." }); continue; }
    const record = Object.assign({}, x, {invalidated:false, updatedAt:FV.serverTimestamp()});
    /* A new approval of the same copy replaces the prior one's files. They were approved once, so they are archived, not
       deleted: moved to the archive path once this commits, and the record says where each went (a file whose move
       failed is still at `from`). */
    const next = new Set(["ai", "png"].map(k => x.outputs && x.outputs[k] && x.outputs[k].path).filter(Boolean));
    const moved = old.approvedAt && +old.approvedAt !== +x.approvedAt ? ["ai", "png"].map(k => old.outputs && old.outputs[k] && old.outputs[k].path).filter(p => p && !next.has(p) && /^charmnest\//.test(p)).map(from => ({ from, to: archivePath(from) })) : [];
    if (moved.length) record.superseded = (Array.isArray(old.superseded) ? old.superseded : []).concat([{ approvedAt: +old.approvedAt, approvedBy: old.approvedBy || null, files: moved, at: Date.now() }]).slice(-20);
    // a later row for the same copy is checked against this one, as when each was its own transaction; a copy sent twice is
    // written once, whole, as the two writes would have left it (null)
    patches.set(key, patches.has(key) ? null : record); stored.set(key, mergeInto(Object.assign({}, old), record));
    pool = pool.filter(b => recKeyOf(b) !== key).concat([copy]);
    if (old.sheetId && old.sheetId !== sheetId && formers.has(old.sheetId)) { formers.set(old.sheetId, formers.get(old.sheetId).filter(b => recKeyOf(b) !== key)); leaving.add(old.sheetId); }
    out.moved.push(...moved); out.written++;
  }
  for (const [id, patch] of patches) if (patch) tx.set(col(BACK).doc(id), patch, {merge:true}); else tx.set(col(BACK).doc(id), stored.get(id));
  if (patches.size) tx.set(target, {backPool:pool, updatedAt:FV.serverTimestamp()}, {merge:true});
  for (const id of leaving) tx.set(col(SHEETS).doc(id), {backPool:formers.get(id), updatedAt:FV.serverTimestamp()}, {merge:true});
  return out;
}
/* One ear of a mismatched pair (or one disc of a necklace) says so on its approval's seal, as the page's own event does (Engrave.timelineApproved:
   whichever writes the event first lands on the same key, so the two must read alike). A back of a line that is not cut into slots says nothing more. */
/* PIECES (Paul, 16 Oct 2026): a line bought several times is cut into pieces too, slots "C1".."CN" (a copy of a charm) and "L.2" / "R.2" / "D1.2" (a later unit of an ear pair or a disc necklace). The words are charm-nest-engrave-sides.js earOf's:
   the page's own event for the same approval is worded by it, and whichever writes first lands on the same key. (tests/charm-nest/pieces-downstream.cjs reads the two against each other.) */
const SLOT_WORDS = /^(?:(L|R)|D(\d{1,2}))(?:\.(\d{1,3}))?$|^C(\d{1,3})$/;
const earWords = slot => {
  const m = SLOT_WORDS.exec(String(slot || "")); if (!m) return "";
  const unit = m[3] && +m[3] > 1 ? (m[1] ? " · pair " : " · set ") + +m[3] : "";
  return m[1] ? (m[1] === "L" ? "Left ear" : "Right ear") + unit : m[2] ? "Disc " + +m[2] + unit : m[4] ? "Piece " + +m[4] : "";
};
const earCaption = (x, joined) => { const w = earWords(str(x && x.slot, 8)); return w ? (joined ? " · " : "") + w : ""; };
const pieceData = x => { const slot = str(x && x.slot, 8); return earWords(slot) ? { slot, ...(x.side === "L" || x.side === "R" ? { side: x.side } : {}) } : {}; };
async function op_backPut(b) {
  const rows = (Array.isArray(b.backs) ? b.backs : [b.back]).filter(x => x && isPoolId(x.poolId)).slice(0, 400); if (!rows.length) return { error: "no back rows" };
  for (const x of rows) if (x.face !== "front") delete x.face;   // (a back carries no `face`: the record is byte for byte what it was; only "front" is a face)
  const bySheet = new Map(), errors = [], moved = [], labels = new Map(), artAts = new Map(), staleArt = [], staleRows = new Set(); let written = 0, skipped = 0;
  for (const x of rows) { if (x.artAt != null) { const n = num(x.artAt); if (Number.isFinite(n)) artAts.set(x, n); } delete x.artAt; }   // (ARTSTAMP: the stamp is the request's, never kept on the record)
  for (const x of rows) {
    if (!isId(x.sheetId) || !x.approvedAt || !x.approvedBy) { errors.push({ row: x, error: "approved back and sheet identity required", identity: true }); continue; }
    if (!bySheet.has(x.sheetId)) bySheet.set(x.sheetId, []); bySheet.get(x.sheetId).push(x);
  }
  for (const [sheetId, list] of bySheet) for (let i = 0; i < list.length; i += BACKS_PER_TX) {
    const part = list.slice(i, i + BACKS_PER_TX); let out;
    try { out = await db.runTransaction(FENCE ? async tx => { await fenceTx(tx); return putBacks(tx, sheetId, part, b.expectedApprovedAt, artAts); } : tx => putBacks(tx, sheetId, part, b.expectedApprovedAt, artAts)); }   // (CLOUDDRIVE P7: fenced for the cloud's call only)
    catch (e) { if (e && e.fenced) throw e; errors.push(...part.map(x => ({ row: x, error: e.message || String(e) }))); continue; }
    await archiveFiles(out.moved); moved.push(...out.moved); written += out.written; skipped += out.skipped; errors.push(...out.errors); staleArt.push(...out.staleArt); for (const r of out.staleRows || []) staleRows.add(r); labels.set(sheetId, out.sheet);
  }
  /* Each approved back on its order's timeline, one event a piece (its copy), once per approval: a copy recorded again
     keeps its one event. The Engraved seal (station tracking, Paul 28 Sep 23:51): who approved it, as the sorter's own
     sign-in knows them (approvedBy: an approval without a name is refused above, so it is a signed-in person),
     where (the sorter, its page) and when (the approval, not the save). No employee id: the sorter's login has none. */
  const refused = new Set([...errors.map(x => x.row), ...staleRows]), device = str(b.device, 40) || "charm-nest-1";
  await stamp(() => rows.filter(x => !refused.has(x)).map(x => {
    // (the caption is one line: the back's lines joined as the seal and the derived history show them)
    const words = str((typeof x.text === "string" ? x.text : Array.isArray(x.lines) ? x.lines.join(" / ") : "").trim().replace(/\s*\n\s*/g, " / "), 180), by = str(x.approvedBy, 80).trim();
    const front = Faces.isFront(x);   // (a FRONT engraving's event says so and has its own id, so a piece's front and back each keep their one event)
    return { orderId: String(x.order || orderOfKey(x.poolId)), type: "engraveApproved", at: num(x.approvedAt), by, station: "sorter", device, lineKey: lineOfCopy(x.poolId), transactionId: str(x.transactionId || String(x.poolId).split("_")[1], 30),
      sheetId: x.sheetId, sheet: labels.get(x.sheetId) || "", setId: str(x.setId, 100), text: (front ? "Front: " : "") + (words ? `“${words}”` : "") + earCaption(x, !!words), data: Object.assign({ text: str(x.text, 400), poolId: x.poolId, copy: num(x.copy) || null, sku: str(x.sku, 60), signedIn: !!by }, front ? { face: "front" } : {}, x.side === "L" || x.side === "R" ? { side: x.side } : {}, pieceData(x)), id: `${recKeyOf(x)}-${num(x.approvedAt)}` };
  }), "engraving approved");
  const done = Object.assign({ count: rows.length, written, skipped, superseded: moved.length }, staleArt.length ? { staleArt } : {});
  if (!errors.length) return Object.assign({ ok: true }, done);
  // what went wrong, back by back in the order sent; the rest were recorded. Refused as before: 400 when a back said
  // nothing of whose it is, 500 otherwise
  const order = new Map(rows.map((x, i) => [x, i])); errors.sort((p, q) => order.get(p.row) - order.get(q.row));
  return Object.assign({ error: errors[0].error + (errors.length > 1 ? ` (and ${errors.length - 1} more of the ${rows.length} backs)` : ""), status: errors.every(x => x.identity) ? 400 : 500,
    errors: errors.map(x => ({ poolId: x.row.poolId, sheetId: str(x.row.sheetId, 80) || null, error: x.error })) }, done);
}
/** Invalidate the backs of pieces. `face` absent = the back only (what it always did); "front" = the front record; "all" = both. */
async function op_backInvalidate(b) {
  const faces = b.face === "all" ? ["back", "front"] : b.face === "front" ? ["front"] : ["back"], why = str(b.why, 160).trim(), by = str(b.by, 80).trim();
  const ids = [...new Set((b.poolIds || []).filter(isPoolId))];
  if (!ids.length || ids.length > 400) return { status: 400, error: "Choose the copies to withdraw" };
  const entries = ids.flatMap(id => faces.map(face => ({ id, face, key: Faces.recKey(id, face) })));
  // One transaction for the whole selection. A retry rechecks BOTH copies of each
  // approval, including a restoration that retained the original approval date.
  const taken = await db.runTransaction(async tx => {
    const refs = entries.map(x => col(BACK).doc(x.key));
    const snaps = await tx.getAll(...refs);
    const rows = entries.map((x,i) => ({ ...x, ref: refs[i], o: snaps[i].exists ? snaps[i].data() : {} }));
    const sids = [...new Set(rows.map(x => x.o.sheetId).filter(Boolean))];
    const sheets = sids.length ? await tx.getAll(...sids.map(id => col(SHEETS).doc(id))) : [];
    const byKey = new Map(rows.map(x => [x.key, x])), changed = new Map(), gone = [];
    for (const ss of sheets) if (ss.exists) {
      const pool = ss.data().backPool || [], keep = [];
      for (const row of pool) {
        const x = byKey.get(recKeyOf(row));
        if (!x || x.o.sheetId !== ss.id) { keep.push(row); continue; }
        if (num(row.approvedAt) !== num(x.o.approvedAt) || (row.restoredAt && num(row.restoredAt) !== num(x.o.restoredAt))) return null;
      }
      if (keep.length !== pool.length) changed.set(ss.id, keep);
    }
    for (const {key, o} of rows) {
      if (o.invalidated) continue;
      if ((num(o.approvedAt) > 0 && b.expectedApprovedAt?.[key] !== num(o.approvedAt)) ||
          num(b.expectedRestoredAt?.[key]) !== num(o.restoredAt)) return null;
    }
    if (rows.length + changed.size > 500) return null;
    for (const {id, key, face, ref, o} of rows) {
      if (o.invalidated) continue;
      tx.set(ref, {poolId:id, invalidated:true, invalidatedAt:Date.now(), updatedAt:FV.serverTimestamp(),
        ...(why ? { invalidatedWhy:why } : {}), ...(by ? { invalidatedBy:by } : {}), ...(face === "front" ? { face } : {})}, {merge:true});
      if (num(o.approvedAt) > 0 && o.approvedBy) gone.push({ id, key, face, o });
    }
    for (const [sid, backPool] of changed) tx.set(col(SHEETS).doc(sid), {backPool, updatedAt:FV.serverTimestamp()}, {merge:true});
    return gone;
  });
  if (!taken) return { status:409, conflict:true, error:"The approval changed or could not be confirmed. Reopen the engraving before withdrawing it." };
  /* WITHDRAWNSAID (Paul, 23 Nov 2026: three approvals were lost and nothing said when, why or by whom): an approval taken back is one line on its order's timeline */
  if (taken.length) await stamp(() => taken.map(g => ({ orderId: String(g.o.order || orderOfKey(g.id)), type: "note", at: Date.now(), by: by || "System", station: "sorter", lineKey: lineOfCopy(g.id), id: `${g.key}-withdrawn-${num(g.o.approvedAt)}`,
    text: `${g.face === "front" ? "Front engraving" : "Engraving"} approval (${str(g.o.approvedBy, 60)}) taken back${why ? ": " + why : ""}`.slice(0, 200), data: { poolId: g.id, face: g.face, approvedAt: num(g.o.approvedAt), approvedBy: str(g.o.approvedBy, 80), why: why || null } })), "engraving withdrawn");
  return {ok:true};
}
/* RESTORE (Paul, 4 Dec 2026, order 4248686254 BEADY BUTTON on GF_Nov.27.26_Set-1_Sheet-1: its approved back was withdrawn when its art changed, nobody approved it again, and the sheet was cut
   with no back for it; "Nothing should be reversed until the user presses the approve button": "Yes, restore it"). One withdrawn approval put back as it was: the same record (its words, its
   files, who approved it and when), valid again and on its sheet's list of backs. Only when the record was withdrawn, holds an approval and its file, and its sheet still lists the piece and
   holds no other approval of that face; otherwise nothing is written. Who restored it and the withdrawal it undid are kept on the record, and one line goes on the order's timeline. */
async function op_backRestore(b) {
  const id = b.poolId, face = b.face === "front" ? "front" : "back", by = str(b.by, 80).trim();
  if (!isPoolId(id)) return { error: "poolId required", status: 400 };
  if (!by) return { error: "who restores it is required", status: 400 };
  const key = Faces.recKey(id, face); let r = null, label = "";
  try { await db.runTransaction(async tx => {
    const ref = col(BACK).doc(key), sn = await tx.get(ref); r = sn.exists ? sn.data() : null;
    if (!r) throw Object.assign(new Error("no engraving record for this piece"), { status: 404 });
    if (r.invalidated !== true) throw Object.assign(new Error("this approval was not withdrawn"), { status: 409 });
    if (!(num(r.approvedAt) > 0) || !str(r.approvedBy, 80).trim() || !(r.outputs && r.outputs.ai && r.outputs.ai.path)) throw Object.assign(new Error("the record holds no approval with its file"), { status: 409 });
    if (!isId(r.sheetId)) throw Object.assign(new Error("the record names no sheet"), { status: 409 });
    const sr = col(SHEETS).doc(r.sheetId), ss = await tx.get(sr); if (!ss.exists) throw Object.assign(new Error("its sheet is gone"), { status: 409 });
    const d = ss.data(), pool = d.backPool || [];
    if (!(d.poolIds || []).includes(id)) throw Object.assign(new Error("its sheet no longer holds this piece"), { status: 409 });
    if (pool.some(x => x && x.poolId === id && Faces.faceOf(x) === face)) throw Object.assign(new Error("its sheet already holds an approval for this face"), { status: 409 });
    label = sheetLabel(d);
    r.restoredAt = Date.now();
    tx.set(ref, { invalidated: false, invalidatedAt: null, restoredAt: r.restoredAt, restoredBy: by, invalidatedWas: { at: num(r.invalidatedAt) || null, by: str(r.invalidatedBy, 80) || null, why: str(r.invalidatedWhy, 160) || null }, updatedAt: FV.serverTimestamp() }, { merge: true });
    tx.set(sr, { backPool: pool.concat([sheetBack(Object.assign({}, r, { invalidated: false }))]), updatedAt: FV.serverTimestamp() }, { merge: true });
  }); } catch (e) { return { error: e.message || String(e), status: e.status || 500 }; }
  await stamp(() => [{ orderId: String(r.order || orderOfKey(id)), type: "note", at: Date.now(), by, station: "sorter", lineKey: lineOfCopy(id), id: `${key}-restored-${num(r.approvedAt)}`, sheetId: r.sheetId, sheet: label,
    text: `${face === "front" ? "Front engraving" : "Engraving"} approval (${str(r.approvedBy, 60)}) restored`.slice(0, 200), data: { poolId: id, face, approvedAt: num(r.approvedAt), approvedBy: str(r.approvedBy, 80) } }], "engraving restored");
  return { ok: true, poolId: id, face, sheetId: r.sheetId, approvedAt: num(r.approvedAt), approvedBy: str(r.approvedBy, 80) };
}
async function op_backList(b) {
  let q = col(BACK);
  if (b.sheetId) q = q.where("sheetId", "==", str(b.sheetId, 80)); else if (b.setId) q = q.where("setId", "==", str(b.setId, 80)); else if (b.runId) q = q.where("runId", "==", str(b.runId, 80)); else return { error: "sheetId, setId or runId required" };
  const snap = await q.limit(2000).get();
  return { backs: snap.docs.map(d => { const r = d.data(); r.updatedAt = ms(r.updatedAt); return r; }) };
}
/* ── ART EDIT (Paul, 27 Oct 2026): "The user needs full control similar to Adobe Illustrator over each individual layer on any charm ... select and fully manipulate (size, position,
   rotation, deletion, copy, paste, add/remove text) each layer of engravings and cut lines, outlines ... e.g. add a date inside a given calendar day square and update the month name
   located on top of the calendar charm." The master drawing (charmnest/master/<SKU>.ai) is shared by every order of its SKU and is never changed for one order: what a person changes
   on ONE piece is kept here, beside it, as that piece's own record, and the page draws the piece and writes its laser files from the master with this record put over it
   (charm-nest-art-edit.js apply; charm-nest-pdf.js buildSheet redraws only that piece).
     Charm_Pool_Art/{recKey}   recKey = the piece's pool id for its BACK, "<poolId>~front" for its FRONT (charm-nest-engrave-faces.js recKey, as Charm_Pool_Back)
       { poolId, face, v: 1, baseKey (the master drawing the member ids were read from), removed [memberId], cutIds [memberId: the master cut lines among those removed or changed],
         changed { memberId: item }, added [item], cut (a cut line is touched), cutKey, by, at, sku, orderId, sheetId, prev { at, by }, edits (how many saves), updatedAt }
       item = { id, kind "path" | "text" (text arrives as outlines), role "cut" | "line" | "hatch" | "art", d (the path in the charm's own points, y up: M x y, L x y, C x1 y1 x2 y2 x y, Z),
                stroke [r,g,b] | null, fill [r,g,b] | null (or keep: true, a changed part keeps its own paint), lwPt, even (even-odd fill), text (the words, for people), group,
                weightMm (27 Oct 2026: the weight the outlines in d were made at, mm thicker or thinner than drawn; d already has it, it is kept so the words opened again say it) }
   The geometry is a string, never an array of arrays (Firestore refuses an array inside an array). Every number, the vocabulary of the path, the roles and the size are checked
   here; a record that does not pass is refused whole, nothing is written.
   Who and when: `by` (a signed-in person, required as for an approval) and `at` (this server's clock). The piece's pool row says it has an edit (artEdit { front | back: at }), so a page
   that makes the piece again from the master (a reload, a recall, a checkpoint) reads a record only for a piece that has one: the pool rows are read anyway, nothing is read for the rest
   (Paul is careful of the Firestore bill).
   A piece already on a saved sheet: its sheet record owes its files again (filesOwed, artOwed), and the cloud writes them at once. Its CUT LINE changes too (SHAREDSHAPE, Paul 29 Oct 2026: "Don't
   block the person"); the sheet was nested with the old shape, so its record says so (cutCheck { poolId: { at, by } }) until its writer has seated the new shape (CESAVE, _charmNestFinish.js
   seatChanged); a set with such a sheet is not released. A sheet already cut by the laser is never changed. The back's record never holds a part of the
   drawing (its shape is the front record's). ── */
const ART = "Charm_Pool_Art";
const ART_DRAFT = "Charm_Pool_Art_Draft";   // (CEAUTOSAVE, below)
const ART_FACES = new Set(["front", "back"]), ART_ROLES = new Set(["cut", "line", "hatch", "art"]), ART_KINDS = new Set(["path", "text"]);
const ART_MEMBER = /^\d{1,5}-[0-9a-z]{1,13}$/, ART_ITEM = /^[A-Za-z0-9_.:-]{1,64}$/, ART_KEY = /^[0-9a-z]{1,13}$/;
const ART_MAX = { bytes: 600000, removed: 2000, changed: 2000, added: 400, ops: 60000, d: 200000, coord: 20000, lwPt: 20, weightMm: 5, text: 200, list: 200 };
/* (TQ1, Paul 9 Nov 2026: "When I vectorize an image, it looks really good in a preview, but then when it gets applied to the actual charm ... it loses all its fidelity and quality") A traced
   photograph at the detail its preview shows is far more than one record holds (a cat at 16 greys, Detail 100, on a 10 mm charm: 115 000 path operators, 4.2 MB of path; the record holds
   600 KB, so the Image step simplified it into blobs to fit). Its big paths are not kept in the record: the page sends them with the save, gzipped (blob: base64 of the gzip of
   JSON { v: 1, ds: [d, …] }), each added part that is in it says which (bi: its index, no d of its own), and they are kept as ONE file in Storage named by its own SHA-256
   (charmnest/[sandbox/]art-blob/<32 hex>.json.gz, never changed: the same paths are the same file, so a file is never deleted while a record might name it). The record names it
   (blob { key, path, url, gz, n, ops }); the page reads it through charmNestAsset (the asset door) wherever it reads a record (charm-nest-art-edit.js load), so everything that draws the piece or
   writes its laser file has the whole of every path. Every path in it is checked here as the record's own are (M L C Z, numbers within ±coord), within ART_BLOB: gz under one function call's
   6 MB as base64; ops 250 000 (the Image step asks at most 200 000 for one picture, charm-nest-ce-image.js IMAGE_BUDGET: measured, its laser file is written in seconds). A cut line is never in it
   (the cut key is made from the record's own paths). */
const ART_BLOB = { gz: 4200000, json: 12000000, d: 4000000, ops: 250000, ds: 64 }, ART_BLOB_KEY = /^[0-9a-f]{32}$/;
const artBlobPath = key => (PREFIX ? "charmnest/sandbox/art-blob/" : "charmnest/art-blob/") + key + ".json.gz";
/** The paths a save sent beside its record: { ds, key, gz (the bytes as sent), n (the JSON's length) } | { error } | null (none sent). */
function artBlobOf(b) {
  if (b == null || b === "") return null;
  const raw = String(b).replace(/^data:[a-z]+\/[a-z0-9.+-]+;base64,/i, "");
  if (raw.length > Math.ceil(ART_BLOB.gz / 3) * 4 + 8) return { error: `the picture's paths are ${Math.ceil(raw.length * 0.75 / 1e6 * 10) / 10} MB gzipped; one piece keeps at most ${ART_BLOB.gz / 1e6} MB` };
  let gz, text;
  try { gz = Buffer.from(raw, "base64"); text = require("zlib").gunzipSync(gz, { maxOutputLength: ART_BLOB.json }).toString("utf8"); }
  catch (_) { return { error: `the picture's paths are not a gzip of at most ${ART_BLOB.json / 1e6} MB` }; }
  let j; try { j = JSON.parse(text); } catch (_) { return { error: "the picture's paths are not JSON" }; }
  const ds = j && j.v === 1 && Array.isArray(j.ds) ? j.ds : null;
  if (!ds || !ds.length || ds.length > ART_BLOB.ds || ds.some(d => typeof d !== "string")) return { error: `the picture's paths are { v: 1, ds: [1 to ${ART_BLOB.ds} path strings] }` };
  return { ds, gz, n: text.length, key: require("crypto").createHash("sha256").update(text).digest("hex").slice(0, 32) };
}
/** The number of path operators in `d` (M x y · L x y · C x1 y1 x2 y2 x y · Z), or 0 when it is not a path this app writes: another letter, a number out of range, a path that does not start with M.
 *  max: its longest (ART_MAX.d in a record, ART_BLOB.d in a picture's file). */
function artPathOps(d, max) {
  if (typeof d !== "string" || !d || d.length > (max || ART_MAX.d)) return 0;
  const tok = d.match(/[MLCZ]|[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?|\S/g) || [], need = { M: 2, L: 2, C: 6, Z: 0 };
  let i = 0, ops = 0, started = false;
  while (i < tok.length) {
    const c = tok[i++]; if (!Object.prototype.hasOwnProperty.call(need, c)) return 0;
    if (c === "M") started = true; else if (!started) return 0;
    for (let k = 0; k < need[c]; k++) { const v = Number(tok[i++]); if (!Number.isFinite(v) || Math.abs(v) > ART_MAX.coord) return 0; }
    ops++;
  }
  return started ? ops : 0;
}
/** The page's short hash of a path (charm-nest-art-edit.js fnv: FNV-1a, 32 bits, base 36). */
const artFnv = s => { let h = 0x811c9dc5; for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 0x01000193) >>> 0; } return h.toString(36); };
/** A colour as [r, g, b] in 0..1, null for none, undefined when it is not a colour. */
const artRgb = v => v == null || v === false ? null : Array.isArray(v) && v.length === 3 && v.every(x => typeof x === "number" && Number.isFinite(x) && x >= 0 && x <= 1) ? v.map(x => Math.round(x * 1000) / 1000) : undefined;
function artItem(x, keyId, blob) {
  const no = why => ({ error: `${keyId || (x && x.id) || "an item"}: ${why}` });
  if (!x || typeof x !== "object" || Array.isArray(x)) return no("not an item");
  const id = keyId || str(x.id, 64); if (!ART_ITEM.test(id)) return no("its id is not a short name");
  const role = String(x.role || ""); if (!ART_ROLES.has(role)) return no("its role must be cut, line, hatch or art");
  const kind = x.kind == null ? "path" : String(x.kind); if (!ART_KINDS.has(kind)) return no("its kind must be path or text (text as outlines)");
  // (TQ1) a big path kept in the picture's file: bi, its index there (an added part only, never a cut line); its operators count toward the file's, not the record's
  const inBlob = x.bi != null && !keyId;
  if (inBlob) {
    if (!blob || !Number.isInteger(x.bi) || x.bi < 0 || x.bi >= blob.ds.length) return no("its path is in the picture's file (bi), but the save sent no such path");
    if (role === "cut") return no("a cut line is kept in the record itself, never in the picture's file");
  }
  const ops = inBlob ? artPathOps(blob.ds[x.bi], ART_BLOB.d) : artPathOps(x.d); if (!ops) return no(`its path is not M / L / C / Z with numbers within ±${ART_MAX.coord} pt`);
  const out = inBlob ? { id, kind, role, bi: x.bi } : { id, kind, role, d: x.d };
  if (keyId && x.keep === true) out.keep = true;
  else { const stroke = artRgb(x.stroke), fill = artRgb(x.fill); if (stroke === undefined || fill === undefined) return no("a colour is [r, g, b] from 0 to 1"); if (!stroke && !fill) return no("it is neither stroked nor filled"); out.stroke = stroke; out.fill = fill; }
  if (x.lwPt != null) { const lw = Number(x.lwPt); if (!Number.isFinite(lw) || lw < 0 || lw > ART_MAX.lwPt) return no(`its line width is 0 to ${ART_MAX.lwPt} pt`); out.lwPt = Math.round(lw * 1000) / 1000; }
  if (x.even === true) out.even = true;
  if (x.weightMm != null) { const w = Number(x.weightMm); if (!Number.isFinite(w) || Math.abs(w) > ART_MAX.weightMm) return no(`its weight is -${ART_MAX.weightMm} to ${ART_MAX.weightMm} mm`); if (Math.round(w * 1000)) out.weightMm = Math.round(w * 1000) / 1000; }
  if (x.text != null) out.text = str(x.text, ART_MAX.text);
  if (x.group != null) { const g = str(x.group, 64); if (!ART_ITEM.test(g)) return no("its group is not a short name"); out.group = g; }
  // (Design & Engrave, 28 Oct 2026: a traced image's part keeps its own grey to the laser's file, so it says so: a grey fill [g, g, g] and no line)
  if (x.artGrey === true) { const f = out.fill; if (!f || out.stroke || Math.max(f[0], f[1], f[2]) - Math.min(f[0], f[1], f[2]) > 0.001) return no("a grey part is a grey fill [g, g, g] with no line"); out.artGrey = true; }
  return { item: out, ops, blobOps: inBlob ? ops : 0 };
}
/** The record a page sent, checked whole: { art, cutKey } or { error }. blob: the paths sent beside it (artBlobOf), whose parts name them by bi. */
function cleanArt(a, blob) {
  if (!a || typeof a !== "object" || Array.isArray(a)) return { error: "the artwork edit is missing" };
  const size = bytesOf(a); if (size > ART_MAX.bytes) return { error: `the artwork edit is ${Math.ceil(size / 1000)} KB; one piece's edit is at most ${ART_MAX.bytes / 1000} KB` };
  const baseKey = str(a.baseKey, 13); if (!ART_KEY.test(baseKey)) return { error: "the artwork edit does not say which master drawing it was made on (baseKey)" };
  const ids = v => (Array.isArray(v) ? v : []).map(x => String(x));
  const removed = [...new Set(ids(a.removed))]; if (removed.length > ART_MAX.removed || removed.some(x => !ART_MEMBER.test(x))) return { error: `removed: at most ${ART_MAX.removed} part ids of the master drawing` };
  const ch = a.changed && typeof a.changed === "object" && !Array.isArray(a.changed) ? a.changed : {}, keys = Object.keys(ch);
  if (keys.length > ART_MAX.changed || keys.some(k => !ART_MEMBER.test(k))) return { error: `changed: at most ${ART_MAX.changed} part ids of the master drawing` };
  if (keys.some(k => removed.includes(k))) return { error: "a part is both removed and changed" };
  let ops = 0; const changed = {};
  for (const k of keys) {
    const r = artItem(ch[k], k); if (r.error) return { error: "changed " + r.error };
    // (EDITSAVE, Paul 28 Oct 2026, order 4211572095: a save refused for a cut line nobody touched) a part sent with `from`, the hash of the master part's own path (charm-nest-art-edit.js fnv of
    //  toD), whose path IS still that one is no change: left out of the record, so it is never a cut line changed and never refuses the save
    if (typeof ch[k].from === "string" && ART_KEY.test(ch[k].from) && artFnv(r.item.d) === ch[k].from) continue;
    changed[k] = r.item; ops += r.ops;
  }
  const list = Array.isArray(a.added) ? a.added : []; if (list.length > ART_MAX.added) return { error: `added: at most ${ART_MAX.added} new parts on one piece` };
  const added = [], seen = new Set();
  let blobOps = 0; const used = new Set();
  for (const x of list) { const r = artItem(x, null, blob); if (r.error) return { error: "added " + r.error }; if (seen.has(r.item.id)) return { error: `added ${r.item.id}: the id is used twice` }; seen.add(r.item.id); added.push(r.item); if (r.blobOps) { blobOps += r.blobOps; if (used.has(r.item.bi)) return { error: `added ${r.item.id}: two parts name one path of the picture's file` }; used.add(r.item.bi); } else ops += r.ops; }
  if (ops > ART_MAX.ops) return { error: `the artwork edit has ${ops} path operators; one piece's edit is at most ${ART_MAX.ops}` };
  if (blob && used.size !== blob.ds.length) return { error: "the picture's file holds a path no part of the edit names" };
  if (blobOps > ART_BLOB.ops) return { error: `the picture's paths have ${blobOps} operators; one piece keeps at most ${ART_BLOB.ops} (place it smaller, or use fewer levels)` };
  const cutIds = [...new Set(ids(a.cutIds))].filter(x => removed.includes(x) || Object.prototype.hasOwnProperty.call(changed, x) || !keys.includes(x));   // (EDITSAVE: a part left out above is no cut line changed)
  if (cutIds.some(x => !removed.includes(x) && !Object.prototype.hasOwnProperty.call(changed, x))) return { error: "cutIds names a part that is neither removed nor changed" };
  const cutItems = Object.keys(changed).filter(k => changed[k].role === "cut").map(k => [k, changed[k].d]).concat(added.filter(x => x.role === "cut").map(x => [x.id, x.d]));
  const cut = cutIds.length > 0 || cutItems.length > 0;
  const cutKey = cut ? require("crypto").createHash("sha256").update(JSON.stringify([cutIds.slice().sort(), cutItems.sort((p, q) => (p[0] < q[0] ? -1 : p[0] > q[0] ? 1 : 0))])).digest("hex").slice(0, 16) : "";
  return { art: { v: 1, baseKey, removed, cutIds, changed, added, cut }, cutKey, blobOps };
}
const artOut = r => { if (!r) return null; const o = Object.assign({}, r); o.updatedAt = ms(o.updatedAt); return o; };
async function op_artPut(b) {
  const poolId = str(b.poolId, 80); if (!isPoolId(poolId)) return { error: "bad pool id", status: 400 };
  const face = String(b.face || ""); if (!ART_FACES.has(face)) return { error: "face must be front or back", status: 400 };
  const by = str(b.by, 80).trim(); if (!by) return { error: "an artwork edit needs the name of the signed-in person who made it", status: 400 };
  const clear = b.clear === true; let art = null, cutKey = "";
  if (!clear) {
    const blob = artBlobOf(b.blob); if (blob && blob.error) return { error: blob.error, status: 400 };
    const c = cleanArt(b.art, blob); if (c.error) return { error: c.error, status: 400 }; art = c.art; cutKey = c.cutKey;
    if (face === "back" && (art.removed.length || Object.keys(art.changed).length || art.cut)) return { error: "the back shows only the cut lines: on the back, parts are added; the drawing is changed on the front", status: 400 };
    // (TQ1) the picture's paths kept before the record names them (a file named by its own bytes: one already there is the same paths, and is not written again)
    if (blob) { const f = await designFile(artBlobPath(blob.key), blob.gz, "application/octet-stream"); art.blob = { key: blob.key, path: f.path, url: f.url, gz: blob.gz.length, n: blob.n, ops: c.blobOps }; }
  }
  const key = Faces.recKey(poolId, face), ref = col(ART).doc(key), poolRef = col(POOL).doc(poolId);
  // (ARTEVERYWHERE, Paul 15 Nov 2026: "all the changes and updates automatically reflect across all the sheets and all the thumbnails": the feed names the piece's order (p:<order>) and, when it stands on a sheet, that sheet (s:<id>), so the other computers react at once and to this piece only)
  /* SHIPPEDFIXED (Paul, 16 Nov 2026: "How did this order end up on the RG sheet when it's already been shipped? This is a serious problem and needs a permanent solution"). An order Etsy has
     shipped, completed or cancelled is finished: its pieces may still stand on a sheet whose cut was recorded before it shipped (they were cut with it), but nothing of them is changed any
     more. One read of the order's Etsy record; an order a person put back on its sheet on purpose after Etsy closed it (the run's keepShipped list) is still worked on. Not in the sandbox
     (its orders are replayed ones), and an order the mirror does not hold is as before. */
  if (!PREFIX && !clear) {
    const rid = (/^(\d{6,30})_/.exec(poolId) || [])[1];
    if (rid) {
      let closed = "";
      try { const rs = await db.collection("EtsyMail_Receipts").doc(rid).get(), rc = rs.exists ? rs.data() || {} : null, status = String((rc && rc.status) || "").toLowerCase();
        if (rc) closed = /cancel/.test(status) ? "cancelled" : ""; } catch (_) { closed = ""; }
      // (OURSHIPONLY, Paul 16 Nov 2026: what Etsy shows of shipping is not followed; an order is shipped when a shipping station marked it so)
      if (!closed) { try { const ours = await Timeline.shippedByUs(db, [rid], PREFIX); if (ours[rid]) closed = "shipped"; } catch (_) { /* not known: not closed */ } }
      if (closed) {
        let kept = false;
        try { const pr = await col(POOL).doc(poolId).get(), runId = pr.exists ? str((pr.data() || {}).runId, 80) : ""; if (runId && isId(runId)) { const rn = await col(RUNS).doc(runId).get(); kept = rn.exists && (((rn.data() || {}).keepShipped) || []).map(String).includes(rid); } } catch (_) { kept = false; }
        if (!kept) return { error: closed === "cancelled" ? `Order ${rid} was cancelled on Etsy: this piece's artwork is no longer changed` : `Order ${rid} was already shipped at the shipping station: this piece's artwork is no longer changed`, status: 409, orderClosed: closed };
      }
    }
  }
  feedOrders(b, [[poolId]]);
  const contentOn = (await cloudMode()) !== "off";   // (CLOUDDRIVE P2, dormant: an artwork edit on a sheet raises the sheet's contentRev, never its layoutRev, only while the drive is on)
  const out = await db.runTransaction(async tx => {
    const snap = await tx.get(ref), pool = await tx.get(poolRef);
    /* ARTPRE (Paul, 12 Nov 2026: "The charm editor won't let me save this change", nesting paused: no piece pooled yet). A piece not pooled yet keeps its edit too, under the pool id it WILL have
       (the order's line and copy name it): no pool row is written now; op_poolPut stamps the row with the edit when the piece is pooled, so every page reads it then. */
    const row = pool.exists ? pool.data() || {} : {}, old = snap.exists ? snap.data() : null, now = Date.now();
    if (b.expectedAt != null && b.expectedAt !== "" && num(b.expectedAt) !== num(old && old.at)) return { error: "This piece's artwork was edited elsewhere. Reopen it before saving your changes.", status: 409, conflict: true, art: artOut(old) };
    const sid = row.sheetId && !Placement.TAKE_OFF_STATES.has(row.state) ? str(row.sheetId, 80) : "", sheetRef = sid && isId(sid) ? col(SHEETS).doc(sid) : null;
    const sheet = sheetRef ? await tx.get(sheetRef).then(s => (s.exists ? s.data() : null)) : null, onSheet = !!sheet && !sheet.archived && Array.isArray(sheet.poolIds) && sheet.poolIds.map(String).includes(poolId);
    if (onSheet && num(sheet.laserDoneAt) > 0) return { error: `${sheetLabel(sheet) || "Its sheet"} was already cut by the laser: this piece's artwork is no longer changed`, status: 409 };
    /* CESAVE (Paul, 23 Nov 2026: "if I user makes small changes to the charm, any kind of changes and then presses the blue Save button that all those changes are correctly reflected on the same sheet ... the only reason
       a charm would be removed and not placed back on original sheet, as if the update to the charm made the charm not fit"): any edit of a piece on a sheet the laser has not cut is taken, a recorded green line or not. The
       sheet owes its picture and laser file with it (artOwed) and its writer is started at once (_charmNestFinish.js); a changed cut line (cutCheck) is seated by that writer before it writes: where it lay, else in free
       room of the same sheet, else its line goes on to the next draft. Until it is seated the sheet goes to no laser (the same cut edit sent again is no change) */
    const wasCut = (old && old.cutKey) || "", nowCut = clear ? "" : cutKey, cutChanged = onSheet && nowCut !== wasCut;
    if (clear) { if (old) tx.delete(ref); }
    else tx.set(ref, Object.assign({ poolId, face, sku: str(row.sku, 60) || null, orderId: str(row.orderId || poolId.split("_")[0], 30), sheetId: onSheet ? sid : null }, art, { cutKey, by, at: now, edits: num(old && old.edits) + 1, updatedAt: FV.serverTimestamp() }, old ? { prev: { at: num(old.at), by: str(old.by, 80) } } : {}));
    // (the whole map is written: a merge keeps the pool row's other fields, and the other face's stamp is carried over by hand)
    // (PREPOOLLIST, Paul 12 Nov 2026: "This piece's artwork was edited elsewhere" on the second Save of a piece not pooled yet: no pool row carries its stamp, so a page could not know of the first.
    //  ONE document lists the pre-pool edits by record key, read once by a page (artPrepoolList), in place of a stamp on a row that does not exist yet)
    if (!pool.exists) tx.set(col(ART).doc("_prepool"), { ids: { [key]: clear ? FV.delete() : now }, updatedAt: FV.serverTimestamp() }, { merge: true });
    if (pool.exists) tx.set(poolRef, { artEdit: Object.assign({}, row.artEdit && typeof row.artEdit === "object" ? row.artEdit : {}, { [face]: clear ? null : now }), updatedAt: FV.serverTimestamp() }, { merge: true });   // (ARTPRE: none yet: stamped when pooled)
    if (onSheet) tx.set(sheetRef, Object.assign({ filesOwed: now, ...(face === "front" ? { artOwed: now } : {}), updatedAt: FV.serverTimestamp() }, contentOn ? { contentRev: (num(sheet.contentRev) || 0) + 1 } : {}, cutChanged ? { cutCheck: Object.assign({}, sheet.cutCheck && typeof sheet.cutCheck === "object" ? sheet.cutCheck : {}, { [poolId]: { at: now, by } }) } : {}), { merge: true });
    if (onSheet) revTouch(b, ["s:" + sid]);
    return { ok: true, key, art: clear ? null : Object.assign({ poolId, face }, art, { cutKey, by, at: now }), sheetId: onSheet ? sid : null, sheetName: onSheet ? sheetLabel(sheet) : null, runId: (onSheet && sheet.runId) || null, filesOwed: onSheet ? now : null, cutChanged };
  });
  if (!out || !out.ok || !out.sheetId) return out;
  if (!out.cutChanged) await stamp({ orderId: poolId.split("_")[0], type: "note", id: `${poolId.replace(/_\d+$/, "")}.ce.${Math.floor(out.filesOwed / 60000)}`, at: out.filesOwed, by, station: "sorter", sheetId: out.sheetId, sheet: str(out.sheetName, 80), text: `Charm Editor save · on ${out.sheetName || "its sheet"}, in its place` }, "Charm Editor save");
  if (contentOn && !PREFIX) await require("./_charmNestFinishOps").startWriter(db, out.sheetId, { runId: out.runId, reason: "owed" });
  return out;
}
async function op_artGet(b) {
  const poolId = str(b.poolId, 80); if (!isPoolId(poolId)) return { error: "bad pool id", status: 400 };
  const face = String(b.face || ""); if (!ART_FACES.has(face)) return { error: "face must be front or back", status: 400 };
  const s = await col(ART).doc(Faces.recKey(poolId, face)).get();
  return { art: s.exists ? artOut(s.data()) : null };
}
/** The records of several pieces in one read: `keys` (recKeys), or `poolIds` with `faces` (both when not said). Only the documents asked for are read. */
async function op_artList(b) {
  const faces = (Array.isArray(b.faces) && b.faces.length ? b.faces : ["front", "back"]).map(String).filter(f => ART_FACES.has(f));
  const keys = [...new Set(Array.isArray(b.keys) ? b.keys.map(String).filter(k => isPoolId(Faces.parseRecKey(k).poolId)) : (Array.isArray(b.poolIds) ? b.poolIds : []).map(String).filter(isPoolId).flatMap(id => faces.map(f => Faces.recKey(id, f))))];
  if (keys.length > ART_MAX.list) return { error: `at most ${ART_MAX.list} records in one read`, status: 400 };
  const arts = {};
  for (let i = 0; i < keys.length; i += 100) (await db.getAll(...keys.slice(i, i + 100).map(k => col(ART).doc(k)))).forEach((s, j) => { if (s.exists) arts[keys[i + j]] = artOut(s.data()); });
  return { arts };
}
/* ── THUMBSYNC (Paul, 28 Oct 2026: "the same changes should be saved as thumbnails to represent those particular orders so that a user scrolling through a list of orders can see updated thumbnails
   that already include the given charm's engraving for both back and front when necessary ... updated on the cloud fairly quickly for others to see on other computers"). The page that changed a piece
   (its words fitted or moved, a Charm Editor save) draws it as it will be made (charm-nest-made-thumb.js) and sends the picture here, once its changes have stopped:
     madeThumbPut { poolId, png (a PNG data URL, at most MADE_MAX), sig (the page's signature of what it drew), faces ["front", "back"], by, dev (the computer that drew it) } | { poolId, clear: true }
       → the PNG is kept in Storage, named by its own bytes beside the piece (charmnest/made/<poolId>/<sha>.png; charmnest/sandbox/made/... in the sandbox, which its reset clears), and the pool row says
         where (made { url, path, at, sig, faces, base: the row's charmHash it was drawn on, by, dev }); the picture it replaces is deleted. The row is the piece's own: a page that shows the order reads it
         anyway (getOrderPieces, poolList), so another computer learns of the picture with no read of its own, when the changes feed names the order (p:<order>, below) and its placement feed reads it.
   One read and one write of the pool row (a transaction), one file kept, one deleted. The placement counter moves (a pool row was written): a reader's `unchanged` must not hide the new picture. ── */
const MADE_MAX = 400 * 1024, MADE_SIG = /^[0-9a-z]{1,40}$/, MADE_DEV = /^d[0-9a-z]{4,12}$/;
async function op_madeThumbPut(b) {
  const poolId = str(b.poolId, 80); if (!isPoolId(poolId)) return { error: "bad pool id", status: 400 };
  const clear = b.clear === true, sig = str(b.sig, 40), dev = MADE_DEV.test(String(b.dev || "")) ? String(b.dev) : null, by = str(b.by, 80).trim() || null;
  const faces = [...new Set((Array.isArray(b.faces) ? b.faces : []).map(String).filter(f => f === "front" || f === "back"))];
  let buf = null;
  if (!clear) {
    if (!MADE_SIG.test(sig)) return { error: "the picture's signature is missing", status: 400 };
    buf = Buffer.from(String(b.png == null ? "" : b.png).replace(/^data:image\/png;base64,/, ""), "base64");
    if (buf.length < 8 || buf.length > MADE_MAX || buf.readUInt32BE(0) !== 0x89504e47) return { error: `a piece's picture is a PNG of at most ${MADE_MAX / 1024} KB`, status: 400 };
  }
  feedOrders(b, [[poolId]]);   // (FEED: the order whose pool row moves: the other computers' placement feed reads it)
  const bucket = admin.storage().bucket(), crypto = require("crypto");
  let file = null;
  if (buf) {
    const path = (PREFIX ? "charmnest/sandbox/made/" : "charmnest/made/") + poolId + "/" + crypto.createHash("sha256").update(buf).digest("hex").slice(0, 24) + ".png", token = crypto.randomUUID();
    await bucket.file(path).save(buf, { resumable: false, contentType: "image/png", metadata: { cacheControl: "private, max-age=86400", metadata: { firebaseStorageDownloadTokens: token, uploadedBy: "charm-nest-made-thumb" } } });
    file = { path, url: designUrl(bucket.name, path, token) };
  }
  const ref = col(POOL).doc(poolId);
  const out = await db.runTransaction(async tx => {
    const snap = await tx.get(ref); if (!snap.exists) return { error: "this piece is not in the pool", status: 404 };
    const row = snap.data() || {}, old = row.made && typeof row.made === "object" ? row.made : null, at = Math.max(Date.now(), num(old && old.at) + 1);
    // (the address names its own version, v: charmNestAsset lets a browser keep it a day, and a new picture is a new address)
    // (MADEV, 28 Oct 2026: the drawing that made it, v: a page draws again and sends a picture of an older drawing than its own; a picture sent without one is the first drawing's, 1)
    const made = file ? { url: file.url + "&v=" + at, path: file.path, at, sig, faces, base: row.charmHash == null ? null : String(row.charmHash), by, dev, v: Math.max(1, Math.min(99, Math.floor(num(b.v)) || 1)) } : null;
    tx.set(ref, { made: made || FV.delete(), updatedAt: FV.serverTimestamp() }, { merge: true });
    return { ok: true, poolId, made, was: old && old.path ? String(old.path) : null };
  });
  // (the picture it replaced goes; a picture that was not taken goes too: nothing is kept that no row names)
  const drop = out.ok ? (out.was && (!file || out.was !== file.path) ? out.was : null) : file && file.path;
  if (drop && /^charmnest\/(?:sandbox\/)?made\//.test(drop)) { try { await bucket.file(drop).delete(); } catch (_) { /* a file left behind is only bytes */ } }
  delete out.was;
  return out;
}
/* ── ENGRSYNC (Paul, 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer"): the engraving WORK of an order line, shared by every computer. Until now the person's
   engraving decisions lived in the computer that made them (its workspace, IndexedDB): the Front / Back / Both / None choice, the words and their reading, the font, the place, turn and size,
   an approval not yet written as a back file. Another computer showed its own stale copy. Now the page that changes a line's engraving sends the line's whole engraving state here (once the
   presses stop), and every other computer learns of it from the changes feed (p:<order>) and reads it (engraveSyncGet), so all computers show and continue the same work.
     engraveSyncPut { lines: [{ key: the line key "<receipt>_<transaction>", rec: { v, override, engrave, jobs: [...] } (plain JSON, at most ENGR_MAX), sig }], by, dev }
       → { ok, lines: [{ key, at }] }   one document per line (Charm_Nest_Engrave/<key>, Sandbox_ in the sandbox), written whole; the newest write wins (at = server time)
     engraveSyncGet { orders: [receipt ids] (at most 600) } | { keys: [line keys] } | { since: ms (the lines written after it, at most 500) }   → { lines: [{ key, order, rec, at, by, dev, sig }] }
   No placement counter moves (nothing a placement reads is written); the feed names p:<order>, which every page's placement feed already follows. ── */
const ENGR = "Charm_Nest_Engrave", ENGR_MAX = 400000, ENGR_LINE = /^\d{4,30}_[\w\-]{1,80}$/;
/* KEEPPLACED (Paul, 18 Nov 2026, order 4225100553: a computer that opened the order with no charm wrote its job with no place and back in Review over the approved placement): a job sent with NO place, for the very same words as
   the stored job that has one, keeps the stored place; and when the stored job was approved (or written), its approval too. A job whose words changed, or that was never placed, is written as it is sent. */
function keepPlaced(curJson, nextJson) {
  let c, n; try { c = JSON.parse(curJson); n = JSON.parse(nextJson); } catch (_) { return nextJson; }
  if (!c || !n || !Array.isArray(c.jobs) || !Array.isArray(n.jobs)) return nextJson;
  let kept = 0;
  n.jobs = n.jobs.map(nj => {
    if (!nj || nj.place) return nj;
    const cj = c.jobs.find(x => x && x.key === nj.key);
    if (!cj || !cj.place || String(cj.text == null ? "" : cj.text) !== String(nj.text == null ? "" : nj.text)) return nj;
    kept++;
    const keep = Object.assign({}, nj, { place: cj.place });
    if (["approved", "written"].includes(cj.state) && !["approved", "written"].includes(nj.state)) Object.assign(keep, { state: cj.state, approvedAt: cj.approvedAt, approvedBy: cj.approvedBy });
    return keep;
  });
  return kept ? JSON.stringify(n) : nextJson;
}
/** (CLOUDDRIVE §1.4, mode "on" only): every job keeps the stored place, whatever the page sends, unless the page marks the job as moved by a person (movedByPerson). */
function keepPlacedAll(curJson, nextJson) {
  let c, n; try { c = JSON.parse(curJson); n = JSON.parse(nextJson); } catch (_) { return nextJson; }
  if (!c || !n || !Array.isArray(c.jobs) || !Array.isArray(n.jobs)) return nextJson;
  let kept = 0;
  n.jobs = n.jobs.map(nj => { const cj = nj && !nj.movedByPerson ? c.jobs.find(x => x && x.key === nj.key) : null; if (!cj || !cj.place || JSON.stringify(cj.place) === JSON.stringify(nj.place)) return nj; kept++; return Object.assign({}, nj, { place: cj.place }); });
  return kept ? JSON.stringify(n) : nextJson;
}
/** (CLOUDDRIVE build step 11, dormant: a stored job carries `approving` only while the cloud writes its approved file, engraveApprove): a page's write of the line keeps that approval waiting
    when the page's own copy of the job (which never carries it) still has the very same words and is still being placed; a change of the words, or a face put to words / none / skipped, lets it
    go (the cloud's task then ends as superseded). The cloud's own writes are never changed here. */
function keepApproving(curJson, nextJson) {
  let c, n; try { c = JSON.parse(curJson); n = JSON.parse(nextJson); } catch (_) { return nextJson; }
  if (!c || !n || !Array.isArray(c.jobs) || !Array.isArray(n.jobs)) return nextJson;
  let kept = 0;
  n.jobs = n.jobs.map(nj => {
    if (!nj || nj.approving) return nj;
    const cj = c.jobs.find(x => x && x.key === nj.key && x.approving && +x.approving.at > 0);
    if (!cj || !["review", "ready", "fitting"].includes(nj.state) || String(cj.approving.text == null ? "" : cj.approving.text) !== String(nj.text == null ? "" : nj.text) || +nj.approvedAt >= +cj.approving.at) return nj;
    kept++;
    return Object.assign({}, nj, { approving: cj.approving }, cj.place ? { place: cj.place } : {});
  });
  return kept ? JSON.stringify(n) : nextJson;
}
/* KEEPWRITTEN (Paul, 22 Nov 2026: "This piece did not get approved correctly even though it's approved ... I don't ever wanna see these ... the approved button ... must be 100% resilient"; orders 4242795385
   piece 3 and 4243151567: an approval the cloud had saved, with its back file, was written back to Review by a computer re-sending its own older copy of the line). The cloud's approved back file
   (Charm_Pool_Back) is what an approval made: while it stands (not invalidated) for the very same words, font and place, a computer's write of that job un-approved does not take the approval away,
   whatever copy that computer held. Every real change still un-approves: new art invalidates the back file (backInvalidate), and words, font, a move or a resize no longer match it; None, skipped and
   words-to-confirm are a person's decision and pass. Only a page's write (never the cloud's own), only a job the cloud holds approved or written now. */
const KW_WRITTEN = ["approved", "written"], KW_OPEN = ["review", "ready", "fitting"];
const kwNear = (a, b, e) => Number.isFinite(+a) && Number.isFinite(+b) && Math.abs(+a - +b) <= e;
const kwPlaceIs = (p, bk) => !!p && Array.isArray(p.centre) && Array.isArray(bk.centre) && kwNear(p.centre[0], bk.centre[0], 0.02) && kwNear(p.centre[1], bk.centre[1], 0.02) && kwNear(p.size, bk.sizePt, 0.01) && kwNear(+p.angle || 0, +bk.angle || 0, 0.5);
/** The approved back files of one job of a line (its transaction, its slot, its face) among the backs of its order. */
const kwBacksOf = (job, lineKey, backs) => { const tr = String(lineKey).split("_")[1] || "", slot = job.slot || null, front = job.face === "front";
  return (backs || []).filter(bk => bk && String(bk.transactionId || String(bk.poolId || "").split("_")[1] || "") === tr && (bk.slot || null) === slot && (bk.face === "front") === front); };
/** Whether a page's write of a line would take an approval the cloud holds off one of its jobs (then the line's back files are read). */
function writtenAtRisk(curJson, nextJson) {
  let c, n; try { c = JSON.parse(curJson); n = JSON.parse(nextJson); } catch (_) { return false; }
  if (!c || !n || !Array.isArray(c.jobs) || !Array.isArray(n.jobs)) return false;
  return n.jobs.some(nj => nj && KW_OPEN.includes(nj.state) && c.jobs.some(cj => cj && cj.key === nj.key && KW_WRITTEN.includes(cj.state) && +cj.approvedAt > 0));
}
function keepWritten(curJson, nextJson, lineKey, backs) {
  let c, n; try { c = JSON.parse(curJson); n = JSON.parse(nextJson); } catch (_) { return nextJson; }
  if (!c || !n || !Array.isArray(c.jobs) || !Array.isArray(n.jobs)) return nextJson;
  let kept = 0;
  n.jobs = n.jobs.map(nj => {
    if (!nj || !KW_OPEN.includes(nj.state)) return nj;
    const cj = c.jobs.find(x => x && x.key === nj.key);
    if (!cj || !KW_WRITTEN.includes(cj.state) || !(+cj.approvedAt > 0) || +nj.approvedAt > +cj.approvedAt) return nj;
    if (String(nj.text == null ? "" : nj.text) !== String(cj.text == null ? "" : cj.text) || JSON.stringify(nj.lines || []) !== JSON.stringify(cj.lines || [])) return nj;   // (other words: a person's edit)
    if (nj.fontKey && cj.fontKey && nj.fontKey !== cj.fontKey) return nj;   // (another font)
    const mine = kwBacksOf(cj, lineKey, backs);
    if (!mine.length || mine.some(bk => bk.invalidated || +bk.approvedAt !== +cj.approvedAt || String(bk.text == null ? "" : bk.text) !== String(cj.text == null ? "" : cj.text))) return nj;   // (no standing approved file: new art, or never written)
    if (nj.place && !mine.every(bk => kwPlaceIs(nj.place, bk))) return nj;   // (moved, turned or resized by a person)
    kept++;
    const seals = new Map(); for (const s of [].concat(cj.engravingSeals || [], nj.engravingSeals || [])) if (s && s.id && !seals.has(s.id)) seals.set(s.id, s);
    return Object.assign({}, nj, { state: cj.state, approvedAt: cj.approvedAt, approvedBy: cj.approvedBy, engravingSeals: [...seals.values()] }, cj.place ? { place: cj.place } : {});
  });
  return kept ? JSON.stringify(n) : nextJson;
}
async function op_engraveSyncPut(b) {
  const list = Array.isArray(b.lines) ? b.lines.slice(0, 40) : [], dev = MADE_DEV.test(String(b.dev || "")) ? String(b.dev) : null, by = str(b.by, 80).trim() || null;
  const out = [], stale = [], todo = [];
  for (const l of list) {
    const key = str(l && l.key, 120); if (!ENGR_LINE.test(key)) { out.push({ key, error: "bad line key" }); continue; }
    let json = ""; try { json = JSON.stringify(l.rec == null ? null : l.rec); } catch (_) { json = ""; }
    if (!json || json === "null" || json.length > ENGR_MAX) { out.push({ key, error: `a line's engraving is plain JSON of at most ${ENGR_MAX / 1000} KB` }); continue; }
    todo.push({ key, json, sig: str(l.sig, 60) || null, base: l.baseRev == null || l.baseRev === "" || !Number.isFinite(+l.baseRev) ? null : Math.max(0, Math.floor(+l.baseRev)) });
  }
  /* ENGREV (Paul, 15 Nov 2026: "I wanna make sure they're absolutely rock solid between the cloud and all the computers"): every line carries a revision (rev, up one at each accepted write). A line sent with the revision the page last
     read or wrote (baseRev) is written only when the cloud still holds that revision; otherwise it is not written and is answered in `stale` with the cloud's rev (the page reads that line again). A line with no baseRev is taken as before. */
  if (todo.length) {
    for (let i = todo.length - 1; i >= 0; i--) if (todo.findIndex(t => t.key === todo[i].key) !== i) todo.splice(i, 1);   // (a line named twice: the first kept)
    const placedAll = !MARKED && (await cloudMode()) === "on";   // (CLOUDDRIVE §1.4, dormant: while the cloud carries every run, a page keeps every stored place unless a person moved it)
    const res = await db.runTransaction(async tx => {
      if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
      const snaps = await tx.getAll(...todo.map(t => col(ENGR).doc(t.key))), done = [], old = [];
      // (KEEPWRITTEN: the approved back files of an order whose stored approval a page's write would take away, read before anything is written)
      const backsOf = new Map();
      if (!MARKED) for (let i = 0; i < todo.length; i++) {
        const t = todo[i], cur = snaps[i].exists ? snaps[i].data() : null, rev = cur && Number.isFinite(+cur.rev) ? +cur.rev : 0, order = orderOfKey(t.key);
        if (!cur || !cur.rec || (t.base != null && t.base !== rev) || !order || backsOf.has(order) || !writtenAtRisk(cur.rec, t.json)) continue;
        try { backsOf.set(order, (await tx.get(col(BACK).where("order", "==", order).limit(200))).docs.map(d => d.data())); } catch (_) { backsOf.set(order, []); }
      }
      todo.forEach((t, i) => {
        const cur = snaps[i].exists ? snaps[i].data() : null, rev = cur && Number.isFinite(+cur.rev) ? +cur.rev : 0;
        if (t.base != null && cur && t.base !== rev) { old.push({ key: t.key, rev }); return; }
        const at = Date.now(), next = rev + 1;
        if (cur && cur.rec) t.json = keepPlaced(cur.rec, t.json);   // (KEEPPLACED)
        if (cur && cur.rec && placedAll) t.json = keepPlacedAll(cur.rec, t.json);
        if (cur && cur.rec && !MARKED && cur.rec.indexOf('"approving"') >= 0) t.json = keepApproving(cur.rec, t.json);   // (CLOUDDRIVE step 11, dormant: an approval the cloud is writing stays waiting)
        if (cur && cur.rec && !MARKED && backsOf.has(orderOfKey(t.key))) t.json = keepWritten(cur.rec, t.json, t.key, backsOf.get(orderOfKey(t.key)));   // (KEEPWRITTEN)
        tx.set(col(ENGR).doc(t.key), { key: t.key, order: t.key.split("_")[0], rec: t.json, at, by, dev, sig: t.sig, rev: next, updatedAt: FV.serverTimestamp() });
        done.push({ key: t.key, at, rev: next });
      });
      return { done, old };
    });
    out.push(...res.done); stale.push(...res.old);
    if (res.done.length) feedOrders(b, [res.done.map(x => x.key)]);
  }
  return Object.assign({ ok: true, lines: out }, stale.length ? { stale } : {});
}
async function op_engraveSyncGet(b) {
  const docs = [];
  if (Array.isArray(b.keys) && b.keys.length) {
    const keys = [...new Set(b.keys.map(k => str(k, 120)).filter(k => ENGR_LINE.test(k)))].slice(0, 500);
    for (let i = 0; i < keys.length; i += 100) { const snaps = await db.getAll(...keys.slice(i, i + 100).map(k => col(ENGR).doc(k))); for (const s of snaps) if (s.exists) docs.push(s.data()); }
  } else if (b.since != null && !Array.isArray(b.orders)) {
    const qs = await col(ENGR).where("at", ">", Math.max(0, num(b.since))).orderBy("at").limit(500).get(); qs.forEach(d => docs.push(d.data()));   // (what was written since: the feed's net, one read per line changed)
  } else {
    const orders = [...new Set((Array.isArray(b.orders) ? b.orders : []).map(x => String(x == null ? "" : x)).filter(x => /^\d{4,30}$/.test(x)))].slice(0, 600);
    for (let i = 0; i < orders.length; i += 30) { const qs = await col(ENGR).where("order", "in", orders.slice(i, i + 30)).get(); qs.forEach(d => docs.push(d.data())); }
  }
  const lines = [];
  for (const d of docs) { let rec = null; try { rec = JSON.parse(d.rec); } catch (_) { rec = null; } if (rec) lines.push({ key: d.key, order: d.order, rec, at: num(d.at), rev: Number.isFinite(+d.rev) ? +d.rev : 0, by: d.by || null, dev: d.dev || null, sig: d.sig || null }); }
  return { lines };
}
/* ── TRACESRC (Paul, 28 Oct 2026: "When I Press Image Trace on an existing already vectorized image, it does not open the actual chosen image"). The picture a traced image
   was made from, kept in Storage so that Re-trace opens it on any computer (charm-nest-ce-image.js; it used to be kept only in the browser that traced it, IndexedDB):
     traceSrcPut { key, ext, data (base64, or a data URL), name?, w0?, h0? }  → { ok, key, ext, had, file: { path, url, name, size, w, h } }
       named by its own bytes: charmnest/trace-src/<key>.<ext> (charmnest/sandbox/trace-src/… in the sandbox, which its reset clears with the rest of charmnest/sandbox/),
       key the first 16 hex of the bytes' SHA-256 (checked here), so the same picture is kept once: one already there is answered as it is (had) and nothing is written.
       A PNG, JPEG or WebP by its own bytes (the kind named), at most TRACE_SRC.bytes and TRACE_SRC.px on its long side. name, w0 × h0: the file as it was chosen (the step says them).
     traceSrcGet { key, ext }  → { file: { path, url, name, size, w, h } | null }   (read only; the page reads the bytes through charmNestAsset)
   The page sends the picture in the background once it is placed (and again later when it could not); its reference travels in the image's own name (the `group` of its
   parts, which a piece's record and a design's version keep). Neither op writes a pool row, a sheet or anything the Library reads (NO_GEN_BUMP). ── */
const TRACE_SRC = { bytes: 4000000, px: 3000 }, TRACE_KEY = /^[0-9a-f]{16}$/, TRACE_EXT = { png: "image/png", jpg: "image/jpeg", webp: "image/webp" };
/** A picture's kind and size read off its own bytes (PNG's IHDR, JPEG's SOF, WebP's VP8 / VP8L / VP8X header): { ext, w, h } | null. Nothing is decoded. */
function traceImageDims(buf) {
  if (!Buffer.isBuffer(buf) || buf.length < 16) return null;
  if (buf.readUInt32BE(0) === 0x89504e47 && buf.readUInt32BE(4) === 0x0d0a1a0a && buf.toString("latin1", 12, 16) === "IHDR" && buf.length >= 24) return { ext: "png", w: buf.readUInt32BE(16), h: buf.readUInt32BE(20) };
  if (buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) {
    for (let i = 2; i + 9 < buf.length;) {
      if (buf[i] !== 0xff) { i++; continue; }
      const m = buf[i + 1]; if (m === 0xff) { i++; continue; }
      if (m === 0xd8 || m === 0x01 || (m >= 0xd0 && m <= 0xd7)) { i += 2; continue; }
      const len = buf.readUInt16BE(i + 2);
      if (m >= 0xc0 && m <= 0xcf && m !== 0xc4 && m !== 0xc8 && m !== 0xcc) return { ext: "jpg", w: buf.readUInt16BE(i + 7), h: buf.readUInt16BE(i + 5) };
      if (m === 0xda || len < 2) return { ext: "jpg", w: 0, h: 0 };
      i += 2 + len;
    }
    return { ext: "jpg", w: 0, h: 0 };
  }
  if (buf.toString("latin1", 0, 4) === "RIFF" && buf.toString("latin1", 8, 12) === "WEBP" && buf.length >= 30) {
    const kind = buf.toString("latin1", 12, 16);
    if (kind === "VP8 " && buf[23] === 0x9d && buf[24] === 0x01 && buf[25] === 0x2a) return { ext: "webp", w: buf.readUInt16LE(26) & 0x3fff, h: buf.readUInt16LE(28) & 0x3fff };
    if (kind === "VP8L" && buf[20] === 0x2f) { const b0 = buf[21], b1 = buf[22], b2 = buf[23], b3 = buf[24]; return { ext: "webp", w: 1 + (((b1 & 0x3f) << 8) | b0), h: 1 + (((b3 & 0x0f) << 10) | (b2 << 2) | ((b1 & 0xc0) >> 6)) }; }
    if (kind === "VP8X") return { ext: "webp", w: 1 + buf.readUIntLE(24, 3), h: 1 + buf.readUIntLE(27, 3) };
    return { ext: "webp", w: 0, h: 0 };
  }
  return null;
}
const traceSrcPath = (key, ext) => (PREFIX ? "charmnest/sandbox/trace-src/" : "charmnest/trace-src/") + key + "." + ext;
/** The picture kept at `path` (with its download token and what was said of it), else null. */
async function traceSrcAt(path) {
  const bucket = admin.storage().bucket();
  try {
    const [meta] = await bucket.file(path).getMetadata(), md = (meta && meta.metadata) || {}, t = md.firebaseStorageDownloadTokens; if (!t) return null;
    return { path, url: designUrl(bucket.name, path, String(t).split(",")[0]), name: md.name ? String(md.name) : null, size: num(meta.size), w: num(md.w0) || null, h: num(md.h0) || null, sha: md.sha256 ? String(md.sha256) : null };
  } catch (_) { return null; }
}
const traceSrcOut = f => (f ? { path: f.path, url: f.url, name: f.name, size: f.size, w: f.w, h: f.h } : null);
async function op_traceSrcGet(b) {
  const key = String(b.key || ""), ext = String(b.ext || "");
  if (!TRACE_KEY.test(key) || !Object.prototype.hasOwnProperty.call(TRACE_EXT, ext)) return { error: "a traced picture is named by 16 hex of its hash and png, jpg or webp", status: 400 };
  return { file: traceSrcOut(await traceSrcAt(traceSrcPath(key, ext))) };
}
async function op_traceSrcPut(b) {
  const key = String(b.key || ""), ext = String(b.ext || "");
  if (!TRACE_KEY.test(key) || !Object.prototype.hasOwnProperty.call(TRACE_EXT, ext)) return { error: "a traced picture is named by 16 hex of its hash and png, jpg or webp", status: 400 };
  const raw = String(b.data == null ? "" : b.data).replace(/^data:[a-z]+\/[a-z0-9.+-]+;base64,/i, "");
  if (raw.length > Math.ceil(TRACE_SRC.bytes / 3) * 4 + 8) return { error: `a traced picture is kept up to ${TRACE_SRC.bytes / 1e6} MB`, status: 400 };
  const buf = Buffer.from(raw, "base64");
  if (buf.length < 16 || buf.length > TRACE_SRC.bytes) return { error: `a traced picture is kept up to ${TRACE_SRC.bytes / 1e6} MB`, status: 400 };
  const dims = traceImageDims(buf);
  if (!dims || dims.ext !== ext) return { error: `the picture is not a ${ext === "jpg" ? "JPEG" : ext.toUpperCase()} by its own bytes (a traced picture is a PNG, JPEG or WebP)`, status: 400 };
  if (!(dims.w > 0 && dims.h > 0) || Math.max(dims.w, dims.h) > TRACE_SRC.px) return { error: `a traced picture is kept at most ${TRACE_SRC.px} px on its long side`, status: 400 };
  const crypto = require("crypto"), sha = crypto.createHash("sha256").update(buf).digest("hex");
  if (sha.slice(0, 16) !== key) return { error: "the key is not the picture's own (the first 16 hex of its SHA-256)", status: 400 };
  const path = traceSrcPath(key, ext), had = await traceSrcAt(path);
  if (had) {
    if (had.sha && had.sha !== sha) return { error: "another picture is kept under this key", status: 409 };
    return { ok: true, key, ext, had: true, file: traceSrcOut(had) };
  }
  const name = str(b.name, 80).replace(/[^\w .()+-]+/g, "_").trim() || "image";
  const side = v => { const n = Math.round(num(v)); return n >= 1 && n <= 100000 ? n : 0; }, w0 = side(b.w0) || dims.w, h0 = side(b.h0) || dims.h;
  const bucket = admin.storage().bucket(), token = crypto.randomUUID();
  await bucket.file(path).save(buf, { resumable: false, contentType: TRACE_EXT[ext], metadata: { cacheControl: "private, max-age=31536000", metadata: { firebaseStorageDownloadTokens: token, uploadedBy: "charm-nest-trace-src", sha256: sha, name, w0: String(w0), h0: String(h0) } } });
  return { ok: true, key, ext, had: false, file: { path, url: designUrl(bucket.name, path, token), name, size: buf.length, w: w0, h: h0 } };
}
// ── sets: the number is allocated in a transaction, per date, across every material ──
async function op_setAllocate(b) {
  const day = str(b.day, 10); if (!isDay(day)) return { error: "bad day" };
  revTouch(b, []);   // COST (Oct 2026): a set already allocated writes nothing the Library reads (the new one is named below)
  const runId = str(b.runId, 80), group = str(b.group, 120) || "";
  /* Idempotent per (run, kin group): a run's SS set and its GF+14K set are two sets with two numbers, and asking for
     either again returns the one already allocated. Every set of the day counts up the same day counter, so the second
     run of the day is Set-2 whatever the first run made. Nothing is ever renumbered. */
  /* After a commit the run's next dispatch set names the committed set it follows, so it is numbered afresh (once, however
     often it is asked for) instead of being handed the set that was already cut. */
  const after = b.after == null || b.after === "" ? "" : str(b.after, 80);
  if (after) {
    if (!isId(after) || !runId) return { error: "bad set id" };
    const prior = await col(SETS).doc(after).get();
    // (Paul, 12 Oct: a set that has formed is closed to automatic joining and the run's next sheets form the NEXT set, committed or not: it must be a set of this run that was committed or holds sheets)
    if (!prior.exists || prior.data().runId !== runId || !(prior.data().committedAt || (Array.isArray(prior.data().sheetIds) && prior.data().sheetIds.length))) return { error: "the set this one follows is not a committed set of the run" };
  }
  const key = (group ? `${runId}|${group}` : runId) + (after ? `|after:${after}` : "");
  // (NEXTSETFRESH, Paul 13 Nov 2026: "Why is GF and SS draft One sheets still not part of a set": the cloud handed back Set-4 as the set after Set-5, because Set-5 had reused the record of the day's first set and the answer remembered for that record was Set-4): a set remembered for this ask that already holds sheets, is committed or was superseded is never handed back as the NEXT set (the page refuses it and no set can form): a fresh number is given
  const used = d => !!(d && (d.committedAt || (Array.isArray(d.sheetIds) && d.sheetIds.length) || /^superseded/.test(String(d.status || ""))));
  let usedUp = false;
  if (runId) { const ex = await col(SETS).where("key", "==", key).limit(10).get(); const keep = after ? ex.docs.map(x => x.data()).find(d => !used(d)) : (ex.empty ? null : ex.docs[0].data()); if (keep) { const d = keep; return { ok: true, setId: d.setId, seq: d.seq, day: d.day, existing: true, setRev: setRevOf(d) }; } if (after && !ex.empty) usedUp = true;   // (FRESHWRITE: the revision of a set handed back, read with it)
    if (!group && !after) { const ex2 = await col(SETS).where("runId", "==", runId).limit(1).get(); if (!ex2.empty) { const d = ex2.docs[0].data(); return { ok: true, setId: d.setId, seq: d.seq, day: d.day, existing: true, setRev: setRevOf(d) }; } } }
  const res = await db.runTransaction(async t => {
    if (FENCE) await fenceTx(t);   // (CLOUDDRIVE P7/C7)
    const allocation = runId ? col(COUNTERS).doc("allocation-" + require("crypto").createHash("sha256").update(key).digest("hex").slice(0, 40)) : null;
    // (audit, 25 Oct 2026: the set already allocated for this key keeps ITS day: a second ask past midnight answered the new day with the old set's id, so the page named its folder and files for the wrong day.
    //  An allocation written before it stored the day reads it from the set id, set-YYYY-MM-DD-n)
    if (allocation && !usedUp) { const prior = await t.get(allocation); if (prior.exists) { const d = prior.data(), m = /^set-(\d{4}-\d{2}-\d{2})-/.exec(String(d.setId || "")); return { setId: d.setId, seq: d.seq, day: d.day || (m ? m[1] : day), existing: true }; } }   // (NEXTSETFRESH: a used answer is replaced below)
    const cref = col(COUNTERS).doc(day); const cs = await t.get(cref);
    const seq = (cs.exists ? num(cs.data().seq) : 0) + 1;
    // A rose-only attempt must not consume an odd number just to make itself eligible.
    if (b.roseOnly && seq % 2 !== 0) return { deferred: true, nextSeq: seq };
    const setId = `set-${day}-${seq}`;
    t.set(cref, { day, seq, updatedAt: FV.serverTimestamp() }, { merge: true });
    t.set(col(SETS).doc(setId), { setId, runId: runId || null, key, group: group || null, day, seq, name: `Set-${seq}`, folder: `charmnest/sets/${day}/Set-${seq}`, materials: [], sheetIds: [], orders: {}, labels: null, status: "open", current: true, createdAt: FV.serverTimestamp(), updatedAt: FV.serverTimestamp() });   // (current: COST Oct 2026, CURRENT_MARK)
    if (allocation) t.set(allocation, { setId, seq, day });
    return { setId, seq };
  });
  if (res && res.setId && !res.deferred) revTouch(b, ["t:" + res.setId]);   // COST (Oct 2026): a new set record (or none, revTouch above) and its counters, which the Library does not read
  return Object.assign({ ok: true, day }, res);
}
/* FRESHWRITE (Paul, 27 Nov 2026: "I have also seen sheets update and reverse back to their previous incorrect state"): the cloud's set assembly and labels unit read a set at the start of a look
   and wrote its order lines, label files and labels back whole a minute later, while a person's Change SKU (cmdSwapLine, in its own process) had rewritten the same set's order lines in between:
   the line moved to another sheet came back on its old sheet's set. A set's content revision, setRev, moves by one with every write of the set (this op, a Change SKU, a take-out, a set edit,
   a merge: each in its own transaction); a write that says which revision it was planned on (setBase) and finds another is refused (409, conflict) and nothing is written: the unit plans its
   look again on the set as it is now. A write without setBase (a page) is taken as before. The answer says the revision now (setRev), so a unit's next write of the same look chains on it. */
const setRevOf = d => num(d && d.setRev);
async function op_setUpdate(b) {
  const id = str(b.setId, 80); if (!isId(id)) return { error: "bad set id" };
  const ref=col(SETS).doc(id), base = typeof b.setBase === "number" && Number.isFinite(b.setBase) ? b.setBase : null;
  let wrote = true, rev = 0;
  const refused = await db.runTransaction(async tx=>{
    wrote = true;
    if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
    const old0 = await tx.get(ref); rev = setRevOf(old0.exists ? old0.data() : null);
    if (base !== null && base !== rev) { wrote = false; return { error: `${str(old0.exists && old0.data().name, 80) || "The set"} was changed since this save was planned (a person's change, or another of the cloud's): nothing was overwritten, it is planned again on the set as it is now`, status: 409, conflict: true, setRev: rev }; }   // (FRESHWRITE)
    const old=old0,patch=await withoutTakenOff(tx,old.exists?old.data():null,await keepListed(tx,id,old.exists?old.data():null,await withoutOwnerOut(tx,id,keepEditedSheets(old.exists?old.data():null,withoutCleared(old.exists?old.data():null,b.patch || {}))))),next={...(old.exists?old.data():{}),...patch};
    if(Array.isArray(patch.sheetIds)){
      const prev=old.exists?old.data():{}, prior=prev.sheetIds||[];
      const joins=patch.sheetIds.filter(key=>!prior.includes(key));
      if(joins.length){
        const deny=await roseJoinCheck(tx,{...prev,setId:id},prior,joins.map(id=>({id})));
        if(deny)return deny;
      }
    }
    // the numbers a set has given out (`sheetNos`, the highest of each metal) only go up: a page holding an older copy cannot lower them (charm-nest-sheet-name.js)
    // (SETSTAYSCLOSED, Paul 16 Nov 2026: "why this sheet was allowed to be added to an existing set"): the time a set formed is kept for good: the earliest one wins, and no page takes it back
    { const was=old.exists?+old.data().formedAt||0:0, now=+patch.formedAt||0; if(was>0||now>0){ const keep=was>0&&now>0?Math.min(was,now):(was||now); patch.formedAt=keep; next.formedAt=keep; } else delete patch.formedAt; }
    if(Object.prototype.hasOwnProperty.call(patch,'sheetNos')){patch.sheetNos=SheetName.mergeNos(old.exists?old.data().sheetNos:null,patch.sheetNos);next.sheetNos=patch.sheetNos;}
    // (Paul, 7 Oct) a committed set whose sheets were added or taken out (its `setEdit`) may hold a sheet that is not ready yet: the set then waits
    // in In progress (readiness is derived from the sheets), and a later save of it by a page is never refused for that
    const editedCommitted=!!(old.exists && old.data().setEdit && SetEdit.committedSet(old.data()));
    if(/^complete/.test(next.status || '') && !editedCommitted) await completeCheck(tx,id,next,old);   // (CLOUDDRIVE step 12: the same check setCommitCheck asks before the cloud sends a set to the station)
    // each field the patch names replaces the stored one whole, and a field it leaves out stays as it was: a set with merge
    // merged a map into the stored one key by key, so an order taken off a set stayed on its record for good
    const doc=Object.assign({}, patch,{setId:id,updatedAt:FV.serverTimestamp()});
    delete doc.laserDoneAt;delete doc.laserDoneBy;delete doc.processSeals;delete doc.processReady;   // process records are server-owned
    delete doc.flowHistory; delete doc.laserOverride;   // (OVERRIDE: the owner's alone, behind his password)
    // COST (Oct 2026): the current flag is the server's (CURRENT_MARK): a set made here has no laser mark, so it is current
    delete doc.current; if(!old.exists)doc.current=true;
    delete doc.setRev;   // (FRESHWRITE: the revision is the server's alone)
    if(old.exists && !/^complete/.test(String(next.status || '')) && setSame(old.data(),doc)){ wrote=false; return; }   // (SETNOOP: the very record it already is; a completed set is saved as it always was)
    rev = rev + 1; doc.setRev = rev;   // (FRESHWRITE)
    if(old.exists)tx.update(ref,doc);else tx.set(ref,doc);
  });
  if (refused) { revTouch(b, []); PLACE_QUIET = true; return refused; }   // (FRESHWRITE: refused, nothing written, nothing named)
  if (wrote) revTouch(b, ["t:" + id]);   // COST (Oct 2026): it writes this set record alone
  else { revTouch(b, []); PLACE_QUIET = true; }   // (SETNOOP: nothing was written: it names nothing (an empty list, never the "*" an op that named nothing gets) and the placement counter stays)
  return { ok: true, setRev: rev, ...(wrote ? {} : { same: true }) };
}
/** A set's completion rules (op_setUpdate's, moved here unchanged so the cloud can ask them first): every sheet ready (engraving, back and front files, QR labels),
    the GF/SS principle and the cardinal rule. Throws the refusal, in words; a set already committed or completed is never refused afterwards. */
async function completeCheck(tx,id,next,old) {
    const ids=[...new Set(next.sheetIds || [])];
    if(!ids.length)throw new Error('A set without sheets is not ready for laser');
    const docs=[];for(const sheetId of ids)docs.push(await tx.get(col(SHEETS).doc(sheetId)));
    // (a person's hold back from Laser cutting is about the laser, not about whether this set may be recorded complete)
    const records=docs.filter(d=>d.exists).map(d=>({...d.data(),id:d.id,laserHold:null}));
    await productionReadiness(records,{tx});
    // Paul, 10 Oct: a set is completed (committed) only with at least 1 completed GF sheet and 1 completed SS sheet (charm-nest-set-rules.js; read from the records just read, no extra read);
    // a set already committed or completed is never refused afterwards
    const principle=Readiness.setRules(old.exists?old.data():{},records.filter(s=>s.setId===id));   // (the stored set: one already committed or completed is exempt)
    if(principle.applies && !principle.ok)throw new Error(`Set cannot be completed: ${next.name || 'the set'} ${principle.short}. A set needs at least 1 completed GF sheet and 1 completed SS sheet, or 2 completed GF sheets.`);
    if(records.some(s=>s.setId!==id) || !Readiness.set(next,records).ready)throw new Error('Set cannot be completed: every sheet needs approved engraving, verified back files, front files and QR labels');
    // the cardinal rule (charm-nest-shared-orders.js): a set is completed only with every sheet that shares a multi-piece
    // order with one of its own, unless that sheet can no longer join (cut, or in a set already sent to the station)
    if(!(old.exists && /^complete/.test(String(old.data().status || '')))){
      const split=await splitOfSet(id,ids);
      if(split.length){
        const there=[...new Set(split.flatMap(it=>it.there))];
        // (a pair, a mismatched pair or an order of discs says what its pieces are: one read of at most 24 pool rows, only on this refusal)
        if(split.length===1){const meta=await pieceMeta(tx,split).catch(()=>null);if(meta){SharedRule.describe(split,meta);if(split[0].words)throw new Error(`Set cannot be completed: order ${split[0].orderId} ${split[0].words}, and ${there.join(', ')} ${there.length===1?'is':'are'} not in this set. Sheets that share a multi-piece order stay in the same set: put them in one set, or take the order off one of the sheets.`);}}
        throw new Error(`Set cannot be completed: ${split.length===1?'order '+split[0].orderId+' also has pieces':split.length+' orders ('+split.slice(0,4).map(it=>it.orderId).join(', ')+(split.length>4?', ...':'')+') also have pieces'} on ${there.join(', ')}, which ${there.length===1?'is':'are'} not in this set. Sheets that share a multi-piece order stay in the same set: put them in one set, or take the order off one of the sheets.`);
      }
    }
}
/* (CLOUDDRIVE build step 12, hard-parts §2.5 stage 3): setCommitCheck { setId } → { ready, why }: the cloud asks the server's own completion rules of a set as it would be
   saved complete, BEFORE it marks any order design-complete at the station (a page wrote the station first and the set after). Reads only. */
const SET_COMPLETE_REFUSAL = /^(Set cannot be completed|A set without sheets)/;
async function op_setCommitCheck(b) {
  const id = str(b.setId, 80); if (!isId(id)) return { error: "bad set id" };
  const ref = col(SETS).doc(id);
  try {
    const found = await db.runTransaction(async tx => {
      const old = await tx.get(ref); if (!old.exists) return false;
      const next = Object.assign({}, old.data(), { status: "complete" }), editedCommitted = !!(old.data().setEdit && SetEdit.committedSet(old.data()));
      if (!editedCommitted) await completeCheck(tx, id, next, old);
      return true;
    }, { readOnly: true });
    if (!found) return { ok: true, ready: false, why: "This set is no longer in the Library" };
  } catch (e) { const why = String((e && e.message) || e); if (SET_COMPLETE_REFUSAL.test(why)) return { ok: true, ready: false, why }; throw e; }
  return { ok: true, ready: true };
}
/* SETNOOP (Paul, 18 Nov 2026: "We can't have an unintentional rewrite"): a computer saved every set of the run about every 19 s with the very record the cloud already held. Each save moved the set's updatedAt and
   the change counters (and, with them, every other computer's placement counter), so every computer read again and redrew. A save that names nothing the stored record does not already say (every field it
   carries equal, timestamps compared as the instant they are; one that carries a server stamp other than updatedAt is never "the same") writes nothing and moves no counter. */
function setSame(old, doc) {
  if (!old || !doc) return false;
  const stamp = v => !!v && typeof v === "object" && (typeof v._methodName === "string" || (v.constructor && /FieldValue|Transform/.test(String(v.constructor.name))));
  const norm = v => { if (v === undefined) return null; if (v && typeof v === "object") { if (stamp(v)) return { __stamp: 1 }; if (typeof v.toMillis === "function") return v.toMillis(); if (Array.isArray(v)) return v.map(norm); const o = {}; for (const k of Object.keys(v).sort()) if (v[k] !== undefined) o[k] = norm(v[k]); return o; } return v; };
  for (const k of Object.keys(doc)) {
    if (k === "updatedAt") continue;
    if (doc[k] === undefined) { if (old[k] === undefined) continue; return false; }
    if (stamp(doc[k])) return false;
    if (JSON.stringify(norm(doc[k])) !== JSON.stringify(norm(old[k]))) return false;
  }
  return true;
}
/* (Paul, 27 Oct 2026, the false "Set 1 breaks your rules: 14K Sheet 1 shares an order with a sheet of this set but is not in it") A sheet's own record says which set it is in (the Library draws a
   set's sheets from them, SetEdit.inSetOf); the set's record keeps a list beside it. A page that saves an older list (a second screen that did not see the sheet join, a workspace from before it, a
   page whose own write of the sheet was refused) took the sheet off the set's list, labels and order lines while the sheet's record kept it in the set. A sheet the saved list leaves out stays
   listed, with its labels and its pieces in the order lines, while its own record says it is in this set; a sheet that really leaves is saved out of the set first (the page's assembly writes its
   draft before the set, tendSet; the Library's set edit writes both itself), so it goes as before. Only the sheets the save leaves out are read. */
/** (OWNEROVERRIDE) A sheet the owner took out of this set (its record's ownerSet names another set or none) is not put back by a page's older list of the set's sheets. */
async function withoutOwnerOut(tx, setId, patch) {
  if (!patch || !Array.isArray(patch.sheetIds) || !patch.sheetIds.length) return patch;
  const ids = [...new Set(patch.sheetIds.map(String))].filter(isId).slice(0, 60);
  if (!ids.length) return patch;
  const docs = await txGetAll(tx, ids.map(i => col(SHEETS).doc(i)), ["ownerSet"]);
  const out = new Set(docs.filter(d => d.exists && d.data().ownerSet && (d.data().ownerSet.setId || null) !== setId).map(d => d.id));
  if (!out.size) return patch;
  const next = Object.assign({}, patch, { sheetIds: patch.sheetIds.filter(i => !out.has(String(i))) });
  if (Array.isArray(patch.labelFiles)) next.labelFiles = patch.labelFiles.filter(f => !(f && out.has(String(f.sheetId))));
  return next;
}
async function keepListed(tx, setId, old, patch) {
  if (!old || !patch || !Array.isArray(patch.sheetIds) || !Array.isArray(old.sheetIds)) return patch;
  const now = new Set(patch.sheetIds.map(String)), out = [...new Set(old.sheetIds.map(String))].filter(i => !now.has(i) && isId(i));
  if (!out.length) return patch;
  const docs = await txGetAll(tx, out.map(i => col(SHEETS).doc(i)), ["setId", "draft", "solidIncluded", "archived", "metal"]);
  const keep = docs.filter(d => d.exists && !d.data().archived && SetEdit.inSetOf(d.data()) === setId);
  if (!keep.length) return patch;
  const ids = new Set(keep.map(d => d.id)), next = Object.assign({}, patch, { sheetIds: patch.sheetIds.concat([...ids]) });
  if (Array.isArray(patch.materials)) next.materials = [...new Set(patch.materials.concat(keep.map(d => d.data().metal).filter(Boolean)))];
  if (Array.isArray(patch.labelFiles)) next.labelFiles = patch.labelFiles.concat((Array.isArray(old.labelFiles) ? old.labelFiles : []).filter(f => f && ids.has(String(f.sheetId)) && !patch.labelFiles.some(g => g && g.path === f.path)));
  if (patch.orders && typeof patch.orders === "object" && old.orders && typeof old.orders === "object") {
    const orders = Object.assign({}, patch.orders);
    for (const [rid, o] of Object.entries(old.orders)) {
      const was = (o && Array.isArray(o.lines) ? o.lines : []).map(l => [l, (Array.isArray(l && l.copies) ? l.copies : []).filter(c => c && ids.has(String(c.sheetId)))]).filter(([, cs]) => cs.length);
      if (!was.length) continue;
      const mine = orders[rid] = Object.assign({ held: (o && o.held) || null }, orders[rid] || {}), lines = mine.lines = (Array.isArray(mine.lines) ? mine.lines : []).slice();
      for (const [l, cs] of was) {
        const i = lines.findIndex(x => x && String(x.transactionId) === String(l.transactionId)), line = i >= 0 ? Object.assign({}, lines[i], { copies: (lines[i].copies || []).slice() }) : Object.assign({}, l, { copies: [] });
        for (const c of cs) if (!line.copies.some(x => x && x.poolId === c.poolId)) line.copies.push(c);
        if (i >= 0) lines[i] = line; else lines.push(line);
      }
    }
    next.orders = orders;
  }
  return next;
}
/* TAKEOFFSOLID G3 (Paul, 15 Nov 2026: "rock solid ... between the cloud and all the computers"): a computer that took a piece off a sheet drops it from the set's order lines and
   saves the set (setUpdate replaces `orders` whole); the computer that carries the run never heard of it and its next save of the set listed the piece again. A copy the saved
   `orders` names that the stored set did not list, and whose pool row is TAKEN OFF (abandoned/superseded, on no sheet: Placement.takenOff), is left out of what is written; a copy the
   stored set already lists is never touched here (a take-off's own removal is the page's), and a piece put back (its row live again) is let in. Lines/orders left empty by this go too.
   Only the copies the save adds are read (one getAll, four fields). */
async function withoutTakenOff(tx, old, patch) {
  if (!patch || !patch.orders || typeof patch.orders !== "object") return patch;
  const had = new Set(), copiesOf = l => (l && Array.isArray(l.copies) ? l.copies : []), linesOf = o => (o && Array.isArray(o.lines) ? o.lines : o && o.lines && typeof o.lines === "object" ? Object.values(o.lines) : []);
  if (old && old.orders && typeof old.orders === "object") for (const o of Object.values(old.orders)) for (const l of linesOf(o)) for (const c of copiesOf(l)) if (c && c.poolId) had.add(String(c.poolId));
  const added = new Set(); for (const o of Object.values(patch.orders)) for (const l of linesOf(o)) for (const c of copiesOf(l)) if (c && c.poolId && !had.has(String(c.poolId)) && isPoolId(String(c.poolId))) added.add(String(c.poolId));
  if (!added.size) return patch;
  const off = new Set(), ids = [...added];
  for (let i = 0; i < ids.length; i += 200) for (const r of await txGetAll(tx, ids.slice(i, i + 200).map(x => col(POOL).doc(x)), ["state", "sheetId", "heldAt", "removedAt", "heldBy", "removedBy", "repooledAt"])) if (r.exists && Placement.takenOff(r.data())) off.add(r.id);
  if (!off.size) return patch;
  const keep = l => Object.assign({}, l, { copies: copiesOf(l).filter(c => !(c && off.has(String(c.poolId)))) }), orders = {};
  for (const [k, o] of Object.entries(patch.orders)) {
    if (!o || typeof o !== "object") { orders[k] = o; continue; }
    if (Array.isArray(o.lines)) { const lines = []; let hit = false; for (const l of o.lines) { const hot = copiesOf(l).some(c => c && off.has(String(c.poolId))); if (!hot) { lines.push(l); continue; } hit = true; const n = keep(l); if (n.copies.length) lines.push(n); } if (lines.length || !hit) orders[k] = Object.assign({}, o, { lines }); continue; }
    if (o.lines && typeof o.lines === "object") { const lines = {}; let hit = false; for (const [t, l] of Object.entries(o.lines)) { const hot = copiesOf(l).some(c => c && off.has(String(c.poolId))); if (!hot) { lines[t] = l; continue; } hit = true; const n = keep(l); if (n.copies.length) lines[t] = n; } if (Object.keys(lines).length || !hit) orders[k] = Object.assign({}, o, { lines }); continue; }
    orders[k] = o;
  }
  return Object.assign({}, patch, { orders });
}
/* Copies a cleanup took off a set's sheet on purpose (the set's `cleanup`, rg-cleanup-2026-09-29) stay off the set when a
   page that still lists them saves its orders. Nothing else in the patch changes. */
function withoutCleared(set, patch) {
  const gone = new Set(set && set.cleanup && Array.isArray(set.cleanup.removedPoolIds) ? set.cleanup.removedPoolIds : []);
  if (!gone.size || !patch || !patch.orders || typeof patch.orders !== "object") return patch;
  const orders = {};
  for (const [k, o] of Object.entries(patch.orders)) orders[k] = o && Array.isArray(o.lines) ? Object.assign({}, o, { lines: o.lines.map(l => (l && Array.isArray(l.copies) ? Object.assign({}, l, { copies: l.copies.filter(c => !(c && gone.has(c.poolId))) }) : l)) }) : o;
  return Object.assign({}, patch, { orders });
}
/* (Paul, 7 Oct) A committed set whose sheets were added or taken out (its `setEdit`) keeps the sheets, orders, labels and committed list the
   edit left: a page that still lists the sheets it had before saves its other fields (status, completion, files) and not these. */
function keepEditedSheets(set, patch) {
  if (!set || !set.setEdit || !SetEdit.committedSet(set) || !patch || !Array.isArray(patch.sheetIds)) return patch;
  const have = (Array.isArray(set.sheetIds) ? set.sheetIds : []).map(String).sort().join("|");
  if (patch.sheetIds.map(String).sort().join("|") === have) return patch;
  const out = Object.assign({}, patch);
  for (const k of ["sheetIds", "materials", "orders", "labelFiles", "labels", "committed"]) delete out[k];
  return out;
}
async function op_setGet(b) { const id = str(b.setId, 80); if (!isId(id)) return { error: "bad set id" }; const s = await col(SETS).doc(id).get(); if (!s.exists) return { set: null }; const d = s.data(); d.updatedAt = ms(d.updatedAt); d.createdAt = ms(d.createdAt); d.committedAt = ms(d.committedAt) || d.committedAt || null; return { set: d }; }
/** What chooses the sets op_setList answers with: its filters (status, laserDoneAt, the completion day and time) and its order (seq). */
const FILTER_SET = ["setId", "seq", "day", "status", "completionDay", "completedAt", "committedAt", "laserDoneAt", "updatedAt"];
async function op_setList(b) {
  // Completion can occur days after allocation. Filter and sort before limiting;
  // legacy sets keep their original saved day until an actual completion exists.
  // Only the most recently saved sets are read (completion saves the set again, so a newly completed one is among them),
  // never every set on record; given `from`, none saved a week before it. The sandbox's days run on a simulated clock, so
  // there the bound is only the count.
  // The answer comes in parts (ANSWER_BYTES): the sets first, then their sheets, read for what their list entries show
  // (SLIM_SHEET) where every sheet used to be read whole; `next` names the sets and sheets left, in order, and a later part
  // reads those by id.
  // LOCAL (see LOCAL_READS): ifRev unchanged is { unchanged: true, rev } for one read; since sends whole only the sets written after it (and, with
  // includeSheets, those sets' sheets: a sheet that changed in a set that did not is in the Current sheet list read beside this one, listSheets with since)
  const cur = b.cursor && typeof b.cursor === "object" ? b.cursor : null, ask = await localAsk(b, !!cur);
  if (ask.unchanged) return { sets: [], ...(b.includeSheets ? { sheets: [] } : {}), next: null, truncated: false, unchanged: true, rev: ask.rev, checkedAt: Date.now() };
  const seen = ask.since ? new Map() : null;
  const setRow = d => { const r=d.data(); r.setId ||= d.id; for(const k of ["updatedAt","createdAt","completedAt","committedAt"]) r[k]=ms(r[k]); if (seen) seen.set(d.id, revOf(d)); return [d.id, r]; };
  const budget = answerBudget();
  let rows = [], sheetIds = [], ids = null;
  if (cur) {
    const ids = (Array.isArray(cur.sets) ? cur.sets : []).filter(isId).slice(0, 500);
    for (let i = 0; i < ids.length; i += 100) for (const d of await db.getAll(...ids.slice(i, i + 100).map(id => col(SETS).doc(id)))) if (d.exists) rows.push(setRow(d));
    sheetIds = (Array.isArray(cur.sheets) ? cur.sheets : []).filter(isId).slice(0, 20000);
  } else {
    const limit = Math.min(500, num(b.limit) || 200);
    if (b.excludeDone && !isDay(b.from) && !isDay(b.to) && await currentFlagReady()) {
      // COST (Oct 2026): the Sets view's sets are the FLAGGED ones (see CURRENT_MARK), not the 600 saved last of which most were cut (587
      // reads at 1,500 completed sheets); the same filter and order choose among them, and a set still open but saved long ago is no longer missed
      const snap = await col(SETS).where("current", "==", true).limit(CURRENT_CAP).select(...FILTER_SET).get();
      rows = snap.docs.map(setRow);
      const stale = rows.filter(([, r]) => setUnflagged(r)).map(([id]) => id);
      if (stale.length) await clearStale("set", stale);
    } else {
    let q = col(SETS).orderBy("updatedAt", "desc");
    if (isDay(b.from) && !PREFIX) q = q.where("updatedAt", ">=", new Date(Date.parse(b.from + "T00:00:00Z") - 7 * 86400000));
    // (the up to 3 x limit sets are read for the fields that choose among them, FILTER_SET; the `limit` chosen are then read whole: a set
    // record holds its orders with their lines and copies, and most of the sets read were left out again — Firebase cost, FC2)
    const snap = await q.limit(Math.min(1000, 3 * limit)).select(...FILTER_SET).get();
    rows = snap.docs.map(setRow);
    }
    rows=rows.filter(([,r])=>(!isDay(b.from) || OrderRules.completionDay(r)>=b.from)&&(!isDay(b.to) || OrderRules.completionDay(r)<=b.to)&&(!b.status || r.status===b.status)&&!(b.excludeDone && num(r.laserDoneAt)>0)).sort(([,x],[,y])=>OrderRules.compareCompleted(x,y)).slice(0,limit);
    if (seen) { ids = rows.map(([id]) => id); rows = rows.filter(([id]) => !seen.has(id) || revAfter(seen.get(id), ask.since)); }   // (LOCAL: every set named, in order; only those written since read whole)
    const whole = new Map();
    for (let i = 0; i < rows.length; i += 100) for (const d of await db.getAll(...rows.slice(i, i + 100).map(([id]) => col(SETS).doc(id)))) if (d.exists) whole.set(d.id, setRow(d)[1]);
    rows = rows.filter(([id]) => whole.has(id)).map(([id]) => [id, whole.get(id)]);
    if (b.includeSheets) sheetIds = [...new Set(rows.flatMap(([,r])=>r.sheetIds || []))].filter(isId);
  }
  let n = 0; while (n < rows.length && budget.fits(rows[n][1])) n++;
  const part = b.includeSheets && n === rows.length ? await sheetEntries(sheetIds.map(id => [id]), budget) : { sheets: [], rest: sheetIds };
  const next = n < rows.length || part.rest.length ? { sets: rows.slice(n).map(([id]) => id), sheets: part.rest } : null;
  return {sets:rows.slice(0, n).map(([,r])=>r), ...(b.includeSheets ? {sheets:part.sheets} : {}), next, truncated: !!next, ...(ids ? { ids, upTo: [...seen.values()].reduce(revMax, ask.since), revs: Object.fromEntries(rows.slice(0, n).map(([id]) => [id, seen.get(id) || "0"])) } : {}), ...(ask.rev !== null ? { rev: ask.rev } : {})};
}
// ── release: when each slow material last went out, and the days a person opened one early (shop-wide, not per browser) ──
async function op_releaseGet() { const s = await col(RELEASE).doc("current").get(); const d = s.exists ? s.data() : {}; return { lastReleased: d.lastReleased || {}, released: d.released || {}, updatedAt: ms(d.updatedAt) }; }
async function op_releasePut(b) {
  const ok = v => v && typeof v === "object" && Object.entries(v).every(([k, d]) => /^[a-z0-9]{1,16}$/.test(k) && isDay(d));
  const patch = { updatedAt: FV.serverTimestamp() };
  if (b.lastReleased !== undefined) { if (!ok(b.lastReleased)) return { error: "bad lastReleased" }; patch.lastReleased = b.lastReleased; }
  if (b.released !== undefined) { if (!ok(b.released)) return { error: "bad released" }; patch.released = b.released; }
  await col(RELEASE).doc("current").set(patch, { merge: true });
  return op_releaseGet();
}
async function op_archiveEmptySheet(b) {
  if (!isId(b.id) || !isId(b.runId)) return { error: "bad sheet/run id" };
  const done = await db.runTransaction(async tx => {
    if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
    const ref = col(SHEETS).doc(b.id), sheet = await tx.get(ref);
    if (!sheet.exists || sheet.data().runId !== b.runId) return { error: "sheet does not belong to this run" };
    const run = await tx.get(col(RUNS).doc(b.runId));
    if (!run.exists || ["complete", "abandoned"].includes(run.data().status)) return { error: "finished sheets cannot be changed by intake" };
    if (!sheet.data().roseCutAt && (sheet.data().rosePlanJson || sheet.data().roseProtectedJson)) throw require('./_charmNestRoseStock').protectedConflict('A planned or protected ' + CutLine.cutWord(sheet.data().metal) + ' contour cannot be archived');
    // (CLOUD STEP 10a: the cloud's checkpoint archives only a sheet that is empty as it reads it here, in this transaction: a piece put on it since the cloud looked keeps it. A page's call is as before)
    if (MARKED && ((sheet.data().charms || []).length || (sheet.data().poolIds || []).length || (sheet.data().placements || []).length)) return { error: `${Placement.labelOf(sheet.data()) || "This sheet"} has pieces on it again: it is not archived`, status: 409, notEmpty: true };
    // its files go only if it was never cut or released: a cut Rose Gold contour or a sheet of a committed set keeps them
    const d = sheet.data(), set = isId(d.setId) ? await tx.get(col(SETS).doc(d.setId)) : null, keep = !!d.roseCutAt || !!(set && set.exists && set.data().committedAt);
    // a laser mark is kept beside it (archivedLaserDoneAt/By): an archived sheet is in no list, nor in the Completed count
    // (current: false — an archived sheet whose mark is put aside is on no Current list, COST Oct 2026, CURRENT_MARK)
    tx.set(ref, Object.assign({ archived: true, archivedReason: "open sheets repacked", current: false, updatedAt: FV.serverTimestamp() }, keep ? {} : { outputs: null }, num(d.laserDoneAt) > 0 ? archivedMark(d) : {}), { merge: true });
    return { ok: true, files: keep ? [] : outputPaths(d) };
  });
  if (!done.ok) return done;
  /* The repacked sheet was never cut (a finished run is refused above): its own five files go with it. Its back files and
     labels stay, as their records still name them. A file another live sheet record also names is left alone. */
  const ai = done.files.find(p => /\.ai$/.test(p));
  let shared = true;
  try { shared = !!ai && (await col(SHEETS).where("outputs.ai.path", "==", ai).limit(5).get()).docs.some(d => d.id !== b.id && !d.data().archived); } catch (_) { shared = true; }
  if (!shared) { const bucket = admin.storage().bucket(); await Promise.all(done.files.map(p => bucket.file(p).delete().catch(() => {}))); }
  return { ok: true, deletedFiles: shared ? 0 : done.files.length };
}
// ── arrival ledger, separate in production and sandbox ──
async function op_arrivalRecord(b) {
  const receipts = [...new Map((b.orders || []).filter(o => /^\d{1,30}$/.test(String(o.id))).map(o => [String(o.id), o])).values()];
  if (receipts.length > 5000) return { error: "too many receipts" };
  // the sandbox order stream stamps first arrivals with its simulated clock, so its 24 h and 1 h counts read in it
  const now = [true, 1, "1"].includes(b.sandbox) && num(b.now) > 0 ? num(b.now) : Date.now(), collection = col("Charm_Nest_Arrivals"), firstSeen = {};
  // the counts read the last 24 hours; a TTL policy on expireAt removes an arrival after 180 days (the sandbox's after 3),
  // on the real clock, which the sandbox's simulated one runs ahead of
  const expireAt = new Date(Date.now() + ([true, 1, "1"].includes(b.sandbox) ? 3 : 180) * 86400000);
  // Existing receipts need one batched read; transact only first arrivals.
  const known = receipts.length ? await db.getAll(...receipts.map(o => collection.doc(String(o.id)))) : [];
  const missing = receipts.filter((o, i) => { if (!known[i].exists) return true; firstSeen[String(o.id)] = known[i].data().firstSeenAt; return false; });
  // Bound concurrency; transactions keep simultaneous stations from counting an order twice.
  let cursor = 0; const arrived = [];
  await Promise.all(Array.from({ length: Math.min(8, missing.length) }, async () => {
    while (cursor < missing.length) {
      const o = missing[cursor++], id = String(o.id), ref = collection.doc(id); let made = false;
      firstSeen[id] = await db.runTransaction(async t => {
        made = false; const old = await t.get(ref); if (old.exists) return old.data().firstSeenAt;
        t.set(ref, { id, firstSeenAt: now, seenAt: Date.now(), createTs: num(o.createTs), expireAt }); made = true; return now;
      });
      if (made) arrived.push(o);
    }
  }));
  // an order's first arrival is the first milestone of its timeline (once: the ledger is written for it once). Stamped on
  // the real clock, as every other event of the timeline is (seenAt above too): the sandbox stream's simulated moment
  // (firstSeenAt, for the counts) is kept beside it, since the two clocks cannot be compared (_orderTimeline chronology)
  const sim = [true, 1, "1"].includes(b.sandbox) && num(b.now) > 0, real = sim ? Date.now() : now;
  await stamp(() => arrived.map(o => ({ orderId: String(o.id), type: "arrived", at: real, by: "System", station: "sorter", text: "First seen by the sorter",
    data: Object.assign({ firstSeenAt: now, createTs: num(o.createTs) || null, clock: "real" }, sim ? { simAt: now } : {}), milestone: true, id: "first" })), "arrivals");
  const [day,hour]=await Promise.all([collection.where("firstSeenAt",">=",now-86400000).count().get(),collection.where("firstSeenAt",">=",now-3600000).count().get()]);
  // what the counts no longer read goes, a page per check: the sandbox stream's records first seen over 45 simulated days
  // ago (it plays days in hours; far past any order it still lists, and as long as the sorter keeps its own), production's
  // over 180 days ago (a TTL policy on expireAt, if one is switched on, does the same)
  await collection.where("firstSeenAt", "<", now - ([true, 1, "1"].includes(b.sandbox) ? 45 : 180) * 86400000).limit(200).get().then(s => { if (s.empty) return; const batch = db.batch(); s.docs.forEach(d => batch.delete(d.ref)); return batch.commit(); }).catch(e => console.warn("[charmNestLibrary] old arrivals not deleted:", e.message));
  // SAL1 (Paul, 9 Nov 2026): the Orders head's Today / Yesterday / Last 7 days ride on this check: its receipts go into the day counts (one transaction, a write
  // only when one of them is new there), and the counts come back with the answer, so the page asks nothing more. A receipt new there is named to the other
  // computers (d:orderdays, the changes feed) so their heads move at once. Never the check's failure.
  let days = null;
  try {
    // (SALSB, Paul 9 Nov 2026: "I actually want these numbers to be correct even in the sandbox": the sandbox shows the REAL shop's counts and
    //  never writes them; its replayed orders are not the shop's sales)
    const m = receipts.length && !PREFIX ? await OrderDays.merge(db, "", receipts.map(o => ({ id: String(o.id), createTs: num(o.createTs) })), now) : null;
    if (m && m.ok && m.changed) revTouch(b, ["d:orderdays"]);
    days = OrderDays.forAnswer(m && m.ok && m.doc ? m.doc : await OrderDays.read(db, ""), Date.now());
  } catch (e) { console.warn("[charmNestLibrary] order days not counted:", e && e.message); }
  return {ok:true,firstSeen,count24:day.data().count,count1:hour.data().count,at:now,days};
}
/** SAL1: the Orders head's day counts, one document read (the page's first look; afterwards the order check's answer and the changes feed carry them). */
async function op_getOrderDays(b) {
  const doc = await OrderDays.read(db, "");   // (SALSB: the real shop's counts, in the sandbox too)
  return doc ? { ok: true, days: OrderDays.forAnswer(doc, Date.now()) } : { error: "the day counts could not be read" };
}
// ── runs ──
// The page keeps a run's record small (RunCtl.save): the lines of the orders it is done with go to its line archive, and
// those still in progress are kept beside it (liveLines). A record that still nears a document's limits (1 MiB, 40,000
// index entries) is said once per function instance in the log, in words, before the day it can no longer be saved.
const RUN_DOC_BYTES = 1048576, RUN_DOC_ENTRIES = 40000, runSizeWarned = new Set();
/* COST (Oct 2026): what laserStatus takes from a run record (productionReadiness, runsOfOrders): its lines (in its live parts, named by their content, or
   in the record itself for an older one), whether it has a line archive, and the orders it lists. A runPut that changes none of these touches nothing the
   Library reads, and the Library's revision is not moved for it (it was, for every save of a nesting run). */
const runLibrarySig = d => JSON.stringify(d ? [d.liveLines && Array.isArray(d.liveLines.ids) ? d.liveLines.ids : null, d.lines && typeof d.lines === "object" ? d.lines : null, d.lineArchive || null, Array.isArray(d.orders) ? d.orders.map(String) : null, d.intakeRecovery && Array.isArray(d.intakeRecovery.retire) ? d.intakeRecovery.retire.map(String).sort() : null, d.sheets && typeof d.sheets === "object" && !Array.isArray(d.sheets) ? Object.keys(d.sheets).sort() : null] : null);   // GRIDGAPS, Paul 15 Nov 2026 (also the list of the run's sheets: a sheet made by the carrier, e.g. a spill onto a new sheet, is unknown to the following computer until it hears "r:<run>"; the sheet's own "s:<id>" names nothing it shows yet): a computer that follows the run must hear that the carrier deleted an emptied sheet. The delete only adds the sheet to the run record's retire list (intakeRecovery.retire); that change used to be "nothing the Library reads", so no "r:<run>" went into the changes feed and the following computer kept listing the deleted sheet until its ten-minute check
async function op_runPut(b) {
  const r = b.run || {}; const id = str(r.runId, 80); if (!isId(id)) return { error: "bad run id" };
  { const c = await carriedElsewhere(id, str(b.dev, 60)); if (c) return { error: `This run is carried by ${c.by} on another computer: nothing was saved from this computer, which follows it`, status: 409, notCarrier: true, carrier: c }; }   // (CARRIERONLY)
  const doc = Object.assign({}, r, { runId: id, updatedAt: FV.serverTimestamp() }); delete doc.liveLines;
  let parts = r.lines && typeof r.lines === "object" && !Array.isArray(r.lines) ? liveParts(id, r.lines) : null;
  if (parts && parts.some(p => p.bytes > 1000000)) return { error: "a piece of this run is too large to save" };
  if (parts) { delete doc.lines; doc.liveLines = { ids: parts.map(p => p.id), lines: parts.reduce((n, p) => n + p.lines, 0), bytes: parts.reduce((n, p) => n + p.bytes, 0) }; }
  const plain = Object.assign({}, doc, { updatedAt: 0 }), bytes = Buffer.byteLength(JSON.stringify(plain)), entries = OrderRules.indexEntries(plain);   // measured without the server's time mark
  if (Math.max(bytes / RUN_DOC_BYTES, entries / RUN_DOC_ENTRIES) > 0.7 && !runSizeWarned.has(PREFIX + id)) { runSizeWarned.add(PREFIX + id); console.warn(`[charmNestLibrary] run ${id}${PREFIX ? " (sandbox)" : ""}: its record is ${Math.round(bytes / 1024)} KB of the 1,024 KB and ${entries} of the 40,000 index entries one Firestore document can hold. A full record cannot be saved, and the run stops.`); }
  const ref = col(RUNS).doc(id);
  let read = true;   // (whether this save changed what the Library's live read takes from a run record: see runLibrarySig)
  let othersAt = 0, othersKept = 0;   // (OTHERSLINES, Paul 15 Nov 2026: "Michelle's computer is showing 791 orders, whereas my computer is only showing 790"): when the lines of this run were last changed by a computer through runLinesPatch / runLinesAdd, told to the page that saves the run so it reads them at once, not at its next five-minute look
  /* (ONERUN, Paul 15 Nov 2026: "There can only be one master version of it in the cloud there may never be any other versions"): ONE run is open at a time, and the cloud is what says so. A run's record was made by
     whichever page saved one, and nothing here looked for a run already open: a second computer made a second run of the same orders beside the first (run-2026-11-15 beside run-2026-11-12), each with sheets of its
     own. A record that does not exist yet is refused (409, openRun: the run that is open) while any other run is open (not complete, abandoned or archived); nothing is written. A run that exists is saved as ever,
     so a run is still resumed, taken over, finished and given up on any computer. Read only when a new run is made. */
  let openRun = null, noMint = false;
  await db.runTransaction(async tx => {
    if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
    const ex = await tx.get(ref), old = ex.exists ? ex.data() : null, put = Object.assign({}, doc);
    if (old && old.retiredInto) { openRun = String(old.retiredInto); return; }   // (RUNRETIRE: a run retired into another is closed for good: a page that still holds it cannot bring it back)
    if (!old && process.env.CN_TEST_SEED_RUNS !== "1") { noMint = true; return; }   // (CN_TEST_SEED_RUNS: the offline tests that write a run record straight into their fake cloud; never set on the site)   // (RUNOPEN: a run is made by the cloud, runOpen; a page saves only a run that exists)
    if (!old && !["complete", "abandoned", "archived"].includes(String(r.status || ""))) {
      const others = await col(RUNS).orderBy("updatedAt", "desc").limit(50).select("runId", "status").get();
      const open = others.docs.map(d => d.data()).find(x => x && x.runId && x.runId !== id && !["complete", "abandoned", "archived"].includes(String(x.status || "")));
      if (open) { openRun = open.runId; return; }
    }
    put.createdAt = old ? (old.createdAt || FV.serverTimestamp()) : FV.serverTimestamp();
    othersAt = (old && +old.lineEditAt) || 0; othersKept = 0;
    const had = old && old.liveLines && Array.isArray(old.liveLines.ids) ? old.liveLines.ids : [];
    // (CLOUDALL S2, Paul 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer": an order line changed on any computer (taken off, held, cancelled) is written to the cloud run by that computer): a line another computer changed (its stamp _lp) after the copy this save was made from keeps that change
    if (parts && old && old.lineEditAt && had.length) {
      const { texts } = await livePartsTx(tx, had), stored = {};   // (CHANGEFEED)
      for (const x of had) if (texts.has(x)) { try { Object.assign(stored, JSON.parse(texts.get(x) || "{}")); } catch (_) { /* unreadable: nothing kept from it */ } }
      const merged = Object.assign({}, r.lines); let kept = 0;
      // (CLOUDALL S3, Paul 13 Nov 2026: "New orders. They join the run only on that computer" -> any computer that reads new orders writes them into the cloud run): a line another computer ADDED stays until a save that held it (addedTaken) leaves it out; a save that never held it cannot drop it
      const taken = Object.assign({}, old.addedTaken || {}); let takenMoved = false;
      for (const [k, l] of Object.entries(stored)) {
        const lp = l && l._lp; if (!lp) continue;
        if (!merged[k]) { if (lp.added && !taken[k]) { merged[k] = l; kept++; if (l.orderId != null && l.orderId !== "" && Array.isArray(put.orders) && !put.orders.map(String).includes(String(l.orderId))) put.orders = put.orders.concat([l.orderId]); } continue; }
        if (lp.added && !taken[k]) { taken[k] = +lp.at || 1; takenMoved = true; }
        const inLp = merged[k]._lp; if (!inLp || (+inLp.at || 0) < (+lp.at || 0)) { merged[k] = l; kept++; }
        // (CLOUDDRIVE P3, dormant: only a line the CLOUD stamped last, which no page can stamp: the fields only the cloud writes stay when the page's copy lacks them.
        //  The strictly-newer rule above is today's and is kept: an equal stamp never reverts the carrier's own change)
        else if (lp.dev === CLOUD_DEV) { let filled = false; const into = Object.assign({}, merged[k]); for (const f of CLOUD_LINE_FIELDS) if (into[f] === undefined && l[f] !== undefined) { into[f] = l[f]; filled = true; } if (filled) { merged[k] = into; kept++; } }
      }
      if (takenMoved) put.addedTaken = taken;
      othersKept = kept;
      if (kept) { parts = liveParts(id, merged); put.liveLines = { ids: parts.map(p => p.id), lines: parts.reduce((n, p) => n + p.lines, 0), bytes: parts.reduce((n, p) => n + p.bytes, 0) }; }
    }
    if (parts) {
      // a part is named by its content: one the record already lists is there as it is
      const keep = new Set(put.liveLines.ids), have = new Set(had);
      for (const p of parts) if (!have.has(p.id)) tx.set(col(RUN_LIVE).doc(p.id), { runId: id, json: p.json, bytes: p.bytes, lines: p.lines, seq: p.seq, createdAt: FV.serverTimestamp() });
      for (const x of had) if (!keep.has(x)) tx.delete(col(RUN_LIVE).doc(x));
      if (b.merge) put.lines = FV.delete();
    } else if (!b.merge && had.length) put.liveLines = old.liveLines;   // a whole record sent without its lines keeps those it had
    delete put.control; if (!b.merge && old && old.control) put.control = old.control;   // (CLOUDDRIVE §1.5, dormant: a run's control presses are runControl's alone; a whole save keeps them. No run has them while the drive is off)
    delete put.carrier; if (!b.merge && old && old.carrier) put.carrier = old.carrier;   // (RUNCARRIER, Paul 14 Nov 2026: "You must put all this in the cloud ... make sure that all computers have equal access"): which computer carries the run is runCarrier's alone; a save of the run never changes it
    const after = b.merge ? Object.assign({}, old || {}, put) : Object.assign({}, put); if (parts) delete after.lines;   // (shallow: a merged map read as changed when it is not, never the other way)
    read = !old || runLibrarySig(old) !== runLibrarySig(after);
    tx.set(ref, put, { merge: !!b.merge });
  });
  if (noMint) { let cur = null; try { cur = (await op_runOpen({ only: "get" })).runId; } catch (_) {} return { error: "A run is made by the cloud, never by a page: this record does not exist and was not saved", status: 409, noMint: true, openRun: cur || null }; }
  if (openRun) return { error: `A run is already open in the cloud (${openRun}): one run at a time. This computer follows it; resume it, finish it or give it up before another is started`, status: 409, openRun };   // (ONERUN)
  revTouch(b, read ? ["r:" + id] : []);   // COST (Oct 2026): a save of the run's step, status or counts (most of a nesting run's saves) moves the Library's revision no more
  return Object.assign({ ok: true, runId: id }, othersAt ? { lineEditAt: othersAt } : {}, othersKept ? { othersKept } : {});
}
/* ── RUNRETIRE (Paul, 15 Nov 2026: "There can only be one master version of it in the cloud there may never be any other versions"; "just do it and monitor the output yourself").
   A second run of the same orders was made beside the open one (before ONERUN refused it) and took its waiting pieces: each piece has ONE record, which then named the second run. This puts the one truth back:
   {from, into, dry} → every piece record that names `from` names `into` again (its set id as the other pieces of `into` have it when the piece is on one of `into`'s sheets; a sheet id of `from` is cleared; its
   state, its engraving and everything else stay), `from`'s sheets are archived (their files are KEPT; nothing is deleted), and `from` is closed (abandoned, retiredInto: runPut then refuses to save it again).
   Refused when `from` has a committed set or a cut sheet, or `into` is not open. dry: true answers what would change and writes nothing. The app's own "Abandon run" is NOT this: it marks the shared pieces abandoned. */
/* ── RUNOPEN (Paul, 15 Nov 2026: "Why would any computer even ever request? ... Computers are only fed the truth and whatever changes they make that goes to the cloud to be updating, the truth, never
   duplicating the truth in their own way"). A run is MADE BY THE CLOUD, never by a page. {mode, day, solidIncluded} → {runId, created}: the one open run when there is one (created: false: the page follows it),
   else a new run made here, its id minted here (created: true: the page that asked carries it). One transaction over the one document that names the open run (Charm_Nest_Open/run), so two computers asking in
   the same moment get the same run. only: "get" never makes one. runPut refuses a run record that does not exist: a page can no longer bring a run into being by saving one. */
const OPEN_RUN = "Charm_Nest_Open";
const runClosed = st => ["complete", "abandoned", "archived"].includes(String(st || ""));
async function op_runOpen(b) {
  const mode = b.mode === "auto" ? "auto" : "manual", day = /^\d{4}-\d{2}-\d{2}$/.test(String(b.day || "")) ? String(b.day) : new Date().toISOString().slice(0, 10);
  const ref = col(OPEN_RUN).doc("run"), now = Date.now();
  const out = await db.runTransaction(async tx => {
    const cur = await tx.get(ref), named = cur.exists ? cur.data().runId : null;
    if (isId(named)) { const rs = await tx.get(col(RUNS).doc(named)); if (rs.exists && !runClosed(rs.data().status) && !rs.data().retiredInto) return { ok: true, created: false, runId: named, status: rs.data().status || null }; }
    // (a run opened before this door existed: the newest open one is the run)
    const others = await col(RUNS).orderBy("updatedAt", "desc").limit(50).select("runId", "status", "retiredInto").get();
    const open = others.docs.map(d => d.data()).find(x => x && isId(x.runId) && !runClosed(x.status) && !x.retiredInto);
    if (open) { tx.set(ref, { runId: open.runId, at: now }); return { ok: true, created: false, runId: open.runId, status: open.status || null }; }
    if (b.only === "get") return { ok: true, created: false, runId: null };
    /* (CLOUDDRIVE §1.3, build step 1d; DORMANT): a run made while the drive is "on", or made by the cloud itself, is carried by the cloud from its first moment (the same commit):
       a page that pressed Start follows it (created: false), as it follows any run open in the cloud. The drive switch is read only here, where a run is made, never in the sandbox. */
    let cloudCarries = MARKED;
    if (!cloudCarries && !PREFIX) { const dv = await tx.get(driveRef()); cloudCarries = driveModeOf(dv.exists ? dv.data() : null) === "on"; }
    const id = `run-${day}-${require("crypto").randomBytes(5).toString("hex")}`;
    const solid = b.solidIncluded && typeof b.solidIncluded === "object" && !Array.isArray(b.solidIncluded) ? b.solidIncluded : {};
    tx.set(col(RUNS).doc(id), { runId: id, day, setId: null, releasePolicy: 2, solidIncluded: solid, step: "pull", status: "running", mode, startedAt: now, sheets: {}, holds: {}, errors: [], resumable: true, stoppedBy: null, fix: null, orders: [], madeBy: "cloud", createdAt: FV.serverTimestamp(), updatedAt: FV.serverTimestamp() });
    tx.set(ref, { runId: id, at: now });
    if (cloudCarries) { tx.set(col(CARRIER).doc(id), { runId: id, carrier: { dev: CLOUD_DEV, by: "Cloud", at: now, since: now }, expireAt: new Date(now + 30 * 86400000) }); return { ok: true, created: !!MARKED, runId: id, day, status: "running", cloudCarries: true }; }
    return { ok: true, created: true, runId: id, day, status: "running" };
  });
  if (out.created) revTouch(b, ["r:" + out.runId]);
  return out;
}
OPS_LATE.runOpen = op_runOpen;
async function op_runRetire(b) {
  const from = str(b.from, 80), into = str(b.into, 80), dry = !(b.dry === false || b.dry === "0" || b.dry === 0 || b.dry === "false");
  if (!isId(from) || !isId(into) || from === into) return { error: "bad run ids" };
  const [fs, is] = await Promise.all([col(RUNS).doc(from).get(), col(RUNS).doc(into).get()]);
  if (!fs.exists || !is.exists) return { error: "run not found", status: 404 };
  const F = fs.data(), I = is.data();
  if (["complete", "abandoned", "archived"].includes(String(I.status || ""))) return { error: "the run to keep is not open", status: 409 };
  if (I.retiredInto) return { error: "the run to keep was itself retired", status: 409 };
  const [fSheets, iSheets, rows] = await Promise.all([col(SHEETS).where("runId", "==", from).get(), col(SHEETS).where("runId", "==", into).get(), col(POOL).where("runId", "==", from).get()]);
  const fromSheets = fSheets.docs.map(d => Object.assign({}, d.data(), { id: d.id })), intoSheets = iSheets.docs.map(d => Object.assign({}, d.data(), { id: d.id })).filter(x => !x.archived);
  const cut = fromSheets.filter(x => num(x.laserDoneAt) > 0 || x.roseCutAt || (x.setId && !x.draft));
  if (cut.length) return { error: `the run to retire has ${cut.length} sheet(s) cut or in a set: it is not retired by this`, status: 409, sheets: cut.map(x => x.id) };
  const fromIds = new Set(fromSheets.map(x => x.id)), home = new Map();   // piece → the sheet of the run kept that holds it
  for (const sh of intoSheets) for (const id of sh.poolIds || []) if (!home.has(id)) home.set(id, sh);
  const keepSet = isId(I.setId) ? I.setId : null;
  const plan = [], count = { rows: rows.size, onKeptSheet: 0, waiting: 0, sheetCleared: 0, states: {} };
  for (const d of rows.docs) {
    const r = d.data(), sh = home.get(d.id) || null, patch = { runId: into };
    count.states[r.state || "?"] = (count.states[r.state || "?"] || 0) + 1;
    if (sh) { count.onKeptSheet++; if (!sh.draft && isId(sh.setId)) { patch.setId = sh.setId; } else if (keepSet && !r.setId) patch.setId = keepSet; }
    else count.waiting++;
    if (r.sheetId && fromIds.has(r.sheetId)) { patch.sheetId = sh && !sh.draft ? sh.id : null; count.sheetCleared++; }
    plan.push([d.ref, patch, d.id]);
  }
  const out = { ok: true, dry, from, into, fromStatus: F.status || null, intoStatus: I.status || null, pieces: count, sheetsArchived: fromSheets.filter(x => !x.archived).map(x => x.fileBase || x.id), keptSheets: intoSheets.length,
    waitingPieces: plan.filter(x => !home.has(x[2])).map(x => x[2]).slice(0, 100) };
  if (dry) return out;
  const now = Date.now();
  for (let i = 0; i < plan.length; i += 400) { const batch = db.batch(); for (const [ref, patch] of plan.slice(i, i + 400)) batch.set(ref, Object.assign({}, patch, { updatedAt: FV.serverTimestamp(), retiredFrom: from }), { merge: true }); await batch.commit(); }
  { const batch = db.batch(); for (const sh of fromSheets) if (!sh.archived) batch.set(col(SHEETS).doc(sh.id), { archived: true, archivedReason: `run retired into ${into}`, current: false, updatedAt: FV.serverTimestamp() }, { merge: true });
    batch.set(col(RUNS).doc(from), { status: "abandoned", abandonedAt: now, retiredInto: into, stoppedBy: "retired: a second run of the same orders", updatedAt: FV.serverTimestamp() }, { merge: true }); await batch.commit(); }
  revTouch(b, ["*"]);
  return out;
}
OPS_LATE.runRetire = op_runRetire;
/* ── a run's line archive: the lines of the orders a run is done with, sent by the page before it leaves them out of the
   run's record (RunCtl.save). One document per part, at most 900 KB of JSON kept as one text (two index entries, where
   the same lines as fields were some sixty each), named by its content, so a part sent twice is written once. Beside
   it, the part lists its lines (keys) and orders, so a reader finds the parts that hold the few it wants, and keeps its
   copies' engraving decisions by line (decisions), which readiness reads instead of the lines. Nothing here is ever
   changed: a line archived again is a new part, and the newer part wins (mergeParts, decisionsOfRun). ── */
const LINE_PART_BYTES = 900000;
async function op_runArchive(b) {
  const id = str(b.runId, 80); if (!isId(id)) return { error: "bad run id" };
  const parts = Array.isArray(b.parts) ? b.parts : [];
  if (!parts.length || parts.length > 8) return { error: "send one to eight parts" };
  const at = Date.now(), docs = [];
  for (const [i, p] of parts.entries()) {
    const json = p && typeof p.json === "string" ? p.json : "", bytes = Buffer.byteLength(json);
    if (!bytes || bytes > LINE_PART_BYTES) return { error: "an archive part is JSON text of at most 900 KB" };
    let lines = null; try { lines = JSON.parse(json); } catch (_) { return { error: "an archive part is not JSON" }; }
    if (!lines || typeof lines !== "object" || Array.isArray(lines) || !Object.keys(lines).length) return { error: "an archive part holds no pieces" };
    const keys = Object.keys(lines), orders = [...new Set(Object.values(lines).map(l => String((l && l.orderId) ?? "")).filter(Boolean))];
    const decisions = JSON.stringify(decisionsByLine(lines));
    if (bytes + Buffer.byteLength(decisions) + Buffer.byteLength(JSON.stringify(keys.concat(orders))) > 1000000) return { error: "an archive part is too large to keep with its lists; send fewer pieces in it" };
    const digest = require("crypto").createHash("sha256").update(json).digest("hex").slice(0, 40);
    docs.push([col(RUN_LINES).doc(`${id}~${digest}`), { runId: id, lines: keys.length, bytes, json, keys, orders, decisions, decisionsVersion: DECISIONS_VERSION, at, seq: i, createdAt: FV.serverTimestamp() }]);
  }
  const batch = FENCE ? fencedBatch() : db.batch(); for (const [ref, doc] of docs) batch.set(ref, doc); await batch.commit();   // (CLOUDDRIVE P7: fenced for the cloud's call only)
  return { ok: true, parts: docs.length, lines: docs.reduce((n, [, d]) => n + d.lines, 0) };
}
/* ── (CLOUDALL S2, Paul 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer": an order line changed on any computer (taken off, held, cancelled) is written to the cloud run by that computer) ──
   runLinesPatch { runId, lines: { lineKey: { state, poolIds, reason, hold, heldAt, holdSeen, wait, frontAt, engrave } }, dev, by }: in ONE transaction the run's live lines are read,
   the named lines get those fields (a line the run no longer holds is left alone) and a stamp _lp { at, dev, by }, and the record notes lineEditAt. A whole save of the run (runPut)
   made from a copy older than a line's stamp keeps that line as the stamp left it (see op_runPut), so one computer's change is never undone by another's older copy. */
const LINE_PATCH_FIELDS = ["state", "poolIds", "reason", "hold", "heldAt", "holdSeen", "wait", "frontAt", "engrave"];
/* (CLOUDDRIVE §1.9, build step 1c; DORMANT): the cloud is the only writer of a run's lines once it carries the run, and it writes these as well. Only the cloud's own calls (MARKED)
   may write the wider list: a page's patch writes exactly the fields it wrote before. CLOUD_LINE_FIELDS: the fields only the cloud writes (runPut keeps them, see op_runPut). */
const CLOUD_LINE_FIELDS = ["poolProblems", "designHold", "changedAt", "changedWhy"];
const LINE_PATCH_CLOUD = LINE_PATCH_FIELDS.concat(["groupSize", "sides", "pieceCount", "material", "sku", "quantity", "noDesign", "poolProblems", "designHold", "releasing", "releaseAnyway", "releaseHold", "blockOverride", "skuOverride", "etsyClosed", "shippedAt", "changePending", "repoolChanged", "changedAt", "changedWhy", "arrivedAt", "activityAt"]);
LINE_PATCH_CLOUD.splice(LINE_PATCH_CLOUD.length, 0, "vacated", "roseAfter");   // (CLOUDDRIVE build step 13, INPLACE: a line whose pieces left their sheet to be made again in that place; the cloud's placement leaves it to the request)
/* S1 (Paul, 21 Nov 2026: a Review answer made on a staff computer in cloud mode "on" stayed in that page's memory; the cloud never saw it). A person's Review answer is a press: a page's patch
   sent with decision: true may also carry the answer's own fields (a material, a size: the cloud's world reads the line again with them, READ_FACTS, and the intake makes it), and, on each line,
   `decided` { type: decided | skipped, id, at, by, text, data }: the answer's step on the order's timeline, written here once (its id), for the lines the run still holds. The answer comes back
   whole (lines: what each line now says), so the page shows the cloud's answer, not its own. A patch without decision writes exactly what it wrote before. */
const LINE_PATCH_DECISION = ["materialOverride", "sizeOverride"];
const DECIDED_TYPES = new Set(["decided", "skipped"]);
function decisionOk(k, p) {
  if (p.materialOverride != null && !/^[a-z0-9_]{2,20}$/.test(String(p.materialOverride))) return `${k}: not a material`;
  if (p.sizeOverride != null && !(typeof p.sizeOverride === "string" && p.sizeOverride.length <= 40)) return `${k}: not a size`;
  if (p.state != null && !["skipped", "pulled", "held"].includes(p.state)) return `${k}: a person's answer does not set "${str(p.state, 20)}"`;
  return "";
}
async function op_runLinesPatch(b) {
  const id = str(b.runId, 80); if (!isId(id)) return { error: "bad run id" };
  const set = b.lines && typeof b.lines === "object" && !Array.isArray(b.lines) ? b.lines : null;
  const keys = set ? Object.keys(set).filter(k => /^[\w\-]{3,80}$/.test(k)).slice(0, 300) : [];
  if (!keys.length) return { error: "no lines to change" };
  const at = Date.now(), dev = str(b.dev, 40) || "", by = str(b.by, 80) || "", ref = col(RUNS).doc(id);
  let applied = [];
  const decision = !MARKED && b.decision === true;   // (S1: a person's Review answer from a page)
  if (decision) for (const k of keys) { const why = decisionOk(k, set[k] && typeof set[k] === "object" ? set[k] : {}); if (why) return { error: why, status: 400 }; }
  const fields = MARKED ? LINE_PATCH_CLOUD : decision ? LINE_PATCH_FIELDS.concat(LINE_PATCH_DECISION) : LINE_PATCH_FIELDS;   // (CLOUDDRIVE §1.9: the wider list for the cloud's own calls only)
  const after = {};
  let made = [];   // (CHANGEFEED: the parts this save wrote, kept once it lands: the next save reads them for one field)
  const refused = await db.runTransaction(async tx => {
    if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
    const ex = await tx.get(ref); if (!ex.exists) return { error: "that run is not in the cloud", status: 404 };
    const old = ex.data(), had = old.liveLines && Array.isArray(old.liveLines.ids) ? old.liveLines.ids : [];
    let lines = {};
    if (had.length) { const { texts, missing } = await livePartsTx(tx, had); if (missing) throw new Error("the run was saved while its lines were read: try again"); for (const x of had) Object.assign(lines, JSON.parse(texts.get(x) || "{}")); }   // (CHANGEFEED)
    else lines = Object.assign({}, old.lines || {});
    applied = [];
    for (const k of keys) {
      const cur = lines[k]; if (!cur || typeof cur !== "object") continue;
      const patch = set[k] && typeof set[k] === "object" ? set[k] : {}, next = Object.assign({}, cur);
      // A delayed wake-up must not undo a cancellation, a replacement,
      // or a later wait for a different cut. Use the existing transaction.
      if (MARKED && patch.roseBase) {
        const base = patch.roseBase;
        if (cur.state !== base.state || (cur.wait?.sheetId || null) !== base.sheetId ||
            (cur.wait?.at || 0) !== base.at || JSON.stringify(cur.poolIds || []) !== JSON.stringify(base.poolIds || [])) continue;
      }
      for (const f of fields) if (Object.prototype.hasOwnProperty.call(patch, f)) next[f] = patch[f];
      if (decision) for (const f of LINE_PATCH_DECISION) if (next[f] === null) delete next[f];   // (S1: an answer taken back leaves no field behind)
      next._lp = { at, dev, by }; lines[k] = next; applied.push(k);
      if (decision) after[k] = Object.fromEntries(["state", "reason", "hold", "heldAt", "poolIds", "materialOverride", "sizeOverride", "_lp"].map(f => [f, next[f] === undefined ? null : next[f]]));
    }
    if (!applied.length) return null;
    const parts = liveParts(id, lines);
    if (parts.some(p => p.bytes > 1000000)) return { error: "a piece of this run is too large to save" };
    made = parts;
    const keep = new Set(parts.map(p => p.id)), have = new Set(had);
    for (const p of parts) if (!have.has(p.id)) tx.set(col(RUN_LIVE).doc(p.id), { runId: id, json: p.json, bytes: p.bytes, lines: p.lines, seq: p.seq, createdAt: FV.serverTimestamp() });
    for (const x of had) if (!keep.has(x)) tx.delete(col(RUN_LIVE).doc(x));
    tx.set(ref, { liveLines: { ids: parts.map(p => p.id), lines: parts.reduce((n, p) => n + p.lines, 0), bytes: parts.reduce((n, p) => n + p.bytes, 0) }, lines: FV.delete(), lineEditAt: at, updatedAt: FV.serverTimestamp() }, { merge: true });
    return null;
  });
  if (refused) return refused;
  for (const p of made) keepPart(RUN_LIVE, p.id, p.json);   // (CHANGEFEED: a part's name is its content)
  if (applied.length) { revTouch(b, ["r:" + id]); feedOrders(b, [applied]); }   // (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud" / "Make Firebase and Etsy cheaper without losing any real-time function"): its orders, never p:* (no pool row or sheet moved)
  if (decision && applied.length) {   // (S1: the answer's step on each order's timeline, once per answer: its id)
    const events = [];
    for (const k of applied) {
      const d = set[k] && set[k].decided; if (!d || typeof d !== "object" || !DECIDED_TYPES.has(d.type)) continue;
      const eid = str(d.id, 160); if (!eid) continue;
      let data = d.data && typeof d.data === "object" && !Array.isArray(d.data) ? d.data : {}; try { if (JSON.stringify(data).length > 1500) data = { kind: str(data.kind, 40) || null, from: "review" }; } catch (_) { data = {}; }
      events.push({ orderId: orderOfKey(k), type: d.type, id: eid, at: num(d.at) > 1e12 ? Math.round(num(d.at)) : at, by: str(d.by, 80) || by || "someone", station: "sorter", lineKey: k, transactionId: String(k).split("_")[1] || "", text: str(d.text, 200), data: Object.assign({}, data, { cloud: true }) });
    }
    if (events.length) await stamp(events, "a Review answer");
    return { ok: true, runId: id, applied, at, lines: after, decided: events.length };
  }
  return { ok: true, runId: id, applied, at };
}
/* ── (CLOUDALL S3, Paul 13 Nov 2026: "New orders. They join the run only on that computer" -> any computer that reads new orders writes them into the cloud run) ──
   runLinesAdd { runId, lines: { lineKey: line }, dev, by }: in ONE transaction the lines the run does not hold yet are added to its live lines, stamped _lp { at, dev, by, added: true },
   their orders join run.orders, and lineEditAt is noted. A line the run already holds is left as it is (two computers that read the same order add it once). */
async function op_runLinesAdd(b) {
  const id = str(b.runId, 80); if (!isId(id)) return { error: "bad run id" };
  const add = b.lines && typeof b.lines === "object" && !Array.isArray(b.lines) ? b.lines : null;
  const keys = add ? Object.keys(add).filter(k => /^[\w\-]{3,80}$/.test(k) && add[k] && typeof add[k] === "object").slice(0, 300) : [];
  if (!keys.length) return { error: "no lines to add" };
  const at = Date.now(), dev = str(b.dev, 40) || "", by = str(b.by, 80) || "", ref = col(RUNS).doc(id);
  let added = [], made = [];   // (made, CHANGEFEED: the parts this save wrote, kept once it lands)
  const refused = await db.runTransaction(async tx => {
    if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
    const ex = await tx.get(ref); if (!ex.exists) return { error: "that run is not in the cloud", status: 404 };
    const old = ex.data(); if (["complete", "abandoned"].includes(old.status)) return { error: "that run is finished", status: 409 };
    const had = old.liveLines && Array.isArray(old.liveLines.ids) ? old.liveLines.ids : [];
    let lines = {};
    if (had.length) { const { texts, missing } = await livePartsTx(tx, had); if (missing) throw new Error("the run was saved while its lines were read: try again"); for (const x of had) Object.assign(lines, JSON.parse(texts.get(x) || "{}")); }   // (CHANGEFEED)
    else lines = Object.assign({}, old.lines || {});
    added = [];
    for (const k of keys) { if (lines[k]) continue; const l = Object.assign({}, add[k]); delete l._lp; l._lp = { at, dev, by, added: true }; lines[k] = l; added.push(k); }
    if (!added.length) return null;
    const parts = liveParts(id, lines);
    if (parts.some(p => p.bytes > 1000000)) return { error: "a piece of this run is too large to save" };
    made = parts;
    const keep = new Set(parts.map(p => p.id)), have = new Set(had);
    for (const p of parts) if (!have.has(p.id)) tx.set(col(RUN_LIVE).doc(p.id), { runId: id, json: p.json, bytes: p.bytes, lines: p.lines, seq: p.seq, createdAt: FV.serverTimestamp() });
    for (const x of had) if (!keep.has(x)) tx.delete(col(RUN_LIVE).doc(x));
    const orders = Array.isArray(old.orders) ? old.orders.slice() : [], seen = new Set(orders.map(String));
    for (const k of added) { const o = lines[k].orderId; if (o != null && o !== "" && !seen.has(String(o))) { orders.push(o); seen.add(String(o)); } }
    tx.set(ref, { liveLines: { ids: parts.map(p => p.id), lines: parts.reduce((n, p) => n + p.lines, 0), bytes: parts.reduce((n, p) => n + p.bytes, 0) }, lines: FV.delete(), orders, lineEditAt: at, updatedAt: FV.serverTimestamp() }, { merge: true });
    return null;
  });
  if (refused) return refused;
  for (const p of made) keepPart(RUN_LIVE, p.id, p.json);   // (CHANGEFEED: a part's name is its content)
  if (added.length) { revTouch(b, ["r:" + id]); feedOrders(b, [added]); }   // (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud" / "Make Firebase and Etsy cheaper without losing any real-time function")
  return { ok: true, runId: id, added, at };
}
async function op_runGet(b) {
  const id = str(b.runId, 80); if (!isId(id)) return { error: "bad run id" };
  const s = await col(RUNS).doc(id).get(); if (!s.exists) return { run: null };
  // the lines of the orders still in progress, kept beside the record, come back in it as they always did
  const d = await withLiveLines(id, s.data()); if (!d) return { run: null };
  delete d.liveLines; d.updatedAt = ms(d.updatedAt); d.createdAt = ms(d.createdAt);
  // Asked for, the lines of the orders the run is done with come back from its line archive under the record's own: those
  // of the orders named, or the newest megabyte of them, about as many as a record held before it filled. A resume never
  // asks: it takes the orders still in progress, which are the record's.
  if (b.archived && d.lineArchive) {
    const orders = Array.isArray(b.orders) ? new Set(b.orders.slice(0, 2000).map(String)) : null;
    const old = await archivedLines(id, { orders });
    d.lines = Object.assign(old.lines, d.lines || {}); if (old.truncated) d.archiveTruncated = true;
  }
  return { run: d };
}
async function op_runList(b) {
  // (only the fields a row is made of: a run record is a big document, and a list of 10 to 50 of them read whole to count their lines — FC2)
  const snap = await col(RUNS).orderBy("updatedAt", "desc").limit(Math.min(200, num(b.limit) || 50)).select("runId", "setId", "day", "step", "status", "mode", "lines", "holds", "errors", "liveLines", "lineArchive", "updatedAt", "createdAt", "stoppedBy").get();
  // counts include what the record left out for its line archive
  let rows = snap.docs.map(d => { const r = d.data(), out = r.lineArchive || {}; return { runId: r.runId, setId: r.setId || null, day: r.day, step: r.step, status: r.status, mode: r.mode || null, lines: (r.lines ? Object.keys(r.lines).length : num((r.liveLines || {}).lines)) + num(out.lines), holds: (r.holds ? Object.keys(r.holds).length : 0) + num(out.held), errors: (r.errors || []).length, updatedAt: ms(r.updatedAt), createdAt: ms(r.createdAt), stoppedBy: r.stoppedBy || null }; });
  if (b.status) rows = rows.filter(r => r.status === b.status);
  return { runs: rows };
}
/* "Find that order from last Tuesday." Firestore has no full-text search, and a shop's history grows every day, so no
   answer reads all of it. Groups (sets, working and standalone sheets, runs that wrote none) are read a day at a time,
   newest first:
   · a listing reads the newest days that hold a page of groups, each set with its whole membership, and never the line
     archive;
   · a search reads the days of one window (30 by default, `days` up to 90, the page's `today` its newest) and the line
     archive of the runs in it, newest part first, 16 MB of it at most; an order number is also looked up exactly, however
     old, in the order lists sheets, runs and archive parts keep;
   · `next` is where the following page starts: the groups on or before its day, after the first `skip` of that day;
   · a page is `limit` groups, fewer when their sheets would pass ANSWER_BYTES (truncated.size), each sheet in its group.
   The answer says what it read (scanned), the days it covered (window) and whether a cap cut it short (truncated).
   Every query is a single-field equality, range or array-contains: no composite index is needed. */
const HISTORY_CAP = { sets: 300, sheets: 600, runs: 300, parts: 3000 }, HISTORY_PART_BYTES = 16000000;
const HISTORY_SET = ["seq", "day", "runId", "status", "updatedAt", "materials", "orders", "laserDoneAt", "laserDoneBy", "processSeals", "processReady", "archivedLaserDoneAt", "archivedLaserDoneBy", "updatedAt", "activityAt"];
// (label: the Sets window says of each sheet whether its QR label is made — Paul, 27 Sep: "add all the appropriate
// functionality to this pop-up"; the label record is a few small entries, not the sheet's charms)
const HISTORY_SHEET = ["id", "setId", "setSeq", "runId", "day", "metal", "metalLabel", "status", "orders", "sheetIndex", "page", "updatedAt", "archived", "folder", "fileBase", "saving", "draft", "releaseFull", "endedBy", "charmCount", "placedCount", "rejectCount", "density", "freePt2", "verification", "outputs", "names", "poolIds", "backPool", "solidIncluded", "sources", "stock", "laserDoneAt", "laserDoneBy", "listings", "label", "cardStartedAt", "createdAt", "processSeals", "processReady", "archivedLaserDoneAt", "archivedLaserDoneBy", "updatedAt", "activityAt"];
const HISTORY_RUN = ["runId", "setId", "seq", "day", "status", "step", "sheets", "lineArchive", "liveLines", "errors", "stoppedBy", "orders", "createdAt", "updatedAt"];
const dayOf = x => (isDay(x && x.day) ? x.day : "");
const dayShift = (day, n) => { const d = new Date(day + "T12:00:00Z"); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
/** Newest first by day: a range (from, to inclusive) or one day (eq); records without a day are in none. */
function byDay(name, fields, { from = null, to = null, eq = null, n }) {
  let q = eq ? col(name).where("day", "==", eq) : col(name).where("day", from ? ">=" : ">", from || "");
  if (!eq && to) q = q.where("day", "<=", to);
  if (!eq) q = q.orderBy("day", "desc");
  return q.limit(n).select(...fields).get();
}
/** The newest day on record before a day (or at all), over sets, runs and sheets. */
async function newestDay(before = null) {
  const days = await Promise.all([SETS, RUNS, SHEETS].map(async name => { const s = await col(name).where("day", before ? "<" : ">", before || "").orderBy("day", "desc").limit(1).select("day").get(); return s.size ? dayOf(s.docs[0].data()) : ""; }));
  return days.filter(Boolean).sort().pop() || null;
}
async function whereIn(name, field, values, fields, cap) {
  const chunks = []; for (let i = 0; i < values.length; i += 30) chunks.push(values.slice(i, i + 30));
  return (await Promise.all(chunks.map(c => col(name).where(field, "in", c).limit(cap).select(...fields).get()))).flatMap(s => s.docs);
}
function historyRows(q, sets, sheets, runs) {
  const groups = new Map([...sets].map(([id, x]) => ["set:" + id, { key: "set:" + id, name: "Set " + x.seq, setId: id, seq: x.seq, day: x.day, runId: x.runId, status: x.status, updatedAt: ms(x.updatedAt), sheets: [], materials: x.materials || [], orderIds: Object.keys(x.orders || {}), search: [], exact: !!x.exact, laserDoneAt: num(x.laserDoneAt) || null, laserDoneBy: x.laserDoneBy || null }]));
  for (const x of sheets.values()) {
    if (x.archived) continue;
    const meta = OrderRules.libraryGroup(x), key = meta.key;
    if (!groups.has(key)) groups.set(key, { ...meta, day: x.day, runId: x.runId, status: meta.standalone ? "standalone" : meta.working ? "held" : x.status, draft: meta.working, sheets: [], materials: [], orderIds: [], search: [] });
    const g = groups.get(key); g.sheets.push(Object.assign(slim(x), { orders: (x.orders || []).length, orderIds: x.orders || [], sheetIndex: SheetName.numberOf(x) || x.page || 1 }));
    if (!g.materials.includes(x.metal)) g.materials.push(x.metal);
    g.search.push(x.names || "", x.metalLabel || "", ...(x.charms || []).map(c => c.sku || ""));
    g.orderIds.push(...(x.orders || [])); g.updatedAt = Math.max(g.updatedAt || 0, ms(x.updatedAt) || 0); if (x.exact) g.exact = true;
  }
  const hits = (r, k) => [...new Set(Object.values(r.lines || {}).map(l => String((l && l[k]) || "")))].filter(x => q && x.toLowerCase().includes(q));
  const runRows = [...runs.values()].map(r => ({ runId: r.runId, setId: r.setId || null, seq: r.seq || null, day: r.day, status: r.status, step: r.step, lines: (r.recordLines || r.lines ? Object.keys(r.recordLines || r.lines).length : num((r.liveLines || {}).lines)) + num((r.lineArchive || {}).lines), orders: new Set(Object.values(r.lines || {}).map(l => l && l.orderId)).size, sheets: Object.keys(r.sheets || {}).length + num((r.lineArchive || {}).sheets), updatedAt: ms(r.updatedAt), createdAt: ms(r.createdAt), stoppedBy: r.stoppedBy || null, hitOrders: hits(r, "orderId"), hitSkus: hits(r, "sku"), exact: !!r.exact }));
  const named = new Set([...groups.values()].map(g => g.runId).filter(Boolean));
  for (const r of runRows) if (!named.has(r.runId)) groups.set("run:" + r.runId, { key: "run:" + r.runId, setId: r.setId, seq: r.seq, runId: r.runId, day: r.day, status: r.status, sheets: [], materials: [], orderIds: [], orders: r.orders, updatedAt: r.updatedAt, exact: r.exact });
  const rows = [...groups.values()].map(g => {
    const r = runs.get(g.runId), ids = new Set(g.orderIds.map(String));
    const lines = Object.values(r?.lines || {}).filter(l => l && (!ids.size || ids.has(String(l.orderId))));
    const hay = [g.setId, "Set " + g.seq, g.day, g.runId, g.status, r?.stoppedBy, ...(r?.errors || []).map(e => e && e.why), ...g.materials, ...(g.search || []), ...ids, ...lines.flatMap(l => [l.orderId, l.sku, l.engrave?.text, l.snap?.title]), ...g.sheets.map(x => x.fileBase)].join(" ").toLowerCase();
    return Object.assign(g, { orders: ids.size || g.orders || new Set(lines.map(l => l.orderId)).size, status: g.standalone ? "standalone" : g.draft ? "held" : g.status === "superseded" ? g.status : r?.status === "complete" ? (String(g.status).startsWith("complete") ? g.status : "complete") : r?.status || g.status, match: !q || hay.includes(q) });
  }).filter(g => g.match).sort((a, b) => String(b.day || "").localeCompare(String(a.day || "")) || (b.seq || 0) - (a.seq || 0) || (b.updatedAt || 0) - (a.updatedAt || 0) || String(a.key).localeCompare(String(b.key)));
  return { rows, runRows };
}
/* COST (Oct 2026): the History window by last activity read the whole of Charm_Nest_Sets, Charm_Nest_Sheets and Charm_Nest_Runs at every
   open and every "Load more" (939 reads at 300 completed sheets, 4,539 at 3,000), to show 60 groups. It now reads each by updatedAt (one
   field, its own index), newest first (oldest first for "Oldest"), a window at a time, and stops when the page is decided:
   · a group's activity (Activity.at) is at least the updatedAt of each of its records (updatedAt is one of the times it takes), and at
     most the newest of them plus ACTIVITY_SKEW (a laser mark or a seal is stamped by the function's clock, its updatedAt by Firestore's);
   · so a group none of whose records was read yet is older than the oldest record read in any collection still being read (plus the skew),
     newest first; and newer than the newest record read, oldest first. A group past that line is decided: it is on the page in the order
     the whole read gave it, and one before it is never missing;
   · the groups that are decided are made whole first (completeGroups): their sets and runs read by id, the sheets of their sets and runs
     (and a run's sets, so a run that a set or sheet names is not shown alone), as the whole read had them.
   A cursor's time (newest first) starts the read there: every record of a group after it is at most that time. Records with no updatedAt
   are not in an updatedAt query (all of these collections stamp it on every write). Only a list (no q): a search reads everything, as before. */
const ACTIVITY_SKEW = 10 * 60000, ACTIVITY_ROUNDS = 6;
async function activityWindow(b, fields, direction, cur, limit) {
  const names = [SETS, SHEETS, RUNS], maps = [new Map(), new Map(), new Map()], desc = direction === "desc";
  const put = (i, d) => maps[i].set(d.id, { ...d.data(), ...(i === 1 ? { id: d.id } : i === 2 ? { runId: d.id } : {}) });
  const want = [limit + 10, limit + 10, 20], edge = [null, null, null], ties = [0, 0, 0], ended = [false, false, false], seen = { sets: new Set(), runs: new Set(), days: new Set(), alone: new Set() };
  const start = cur && desc && num(cur.at) > 0 ? admin.firestore.Timestamp.fromMillis(num(cur.at)) : null;
  const range = Activity.bounds(b.range), lo = range ? Activity.dayStart(range[0]) : null, hi = range ? Activity.dayStart(Activity.shift(range[1], 1)) : null;
  const whole = new Set();   // (the groups made whole: only those are ever on the page, until every record has been read)
  let line = desc ? -Infinity : Infinity, sure = () => true, pick = [0, 1, 2];
  for (let round = 0; round < ACTIVITY_ROUNDS; round++) {
    await Promise.all(pick.map(async i => {
      let query = col(names[i]).orderBy("updatedAt", direction);
      const from = edge[i] != null ? edge[i] : start;
      if (from != null) query = query.startAt(from);   // (inclusive: the records of the last time read are asked for again, ties counted in the limit)
      const n = want[i] + (edge[i] != null ? ties[i] : 0), snap = await query.limit(n).select(...fields[i]).get();
      snap.docs.forEach(d => put(i, d));
      if (snap.size < n) { ended[i] = true; return; }
      const lastAt = snap.docs[snap.size - 1].data().updatedAt, t = Activity.ms(lastAt);
      edge[i] = lastAt; ties[i] = snap.docs.filter(d => Activity.ms(d.data().updatedAt) === t).length; want[i] *= 2;
    }));
    const open = [0, 1, 2].filter(i => !ended[i]), at = i => Activity.ms(edge[i]);
    line = !open.length ? (desc ? -Infinity : Infinity) : desc ? Math.max(...open.map(at)) + ACTIVITY_SKEW : Math.min(...open.map(at));
    const decided = r => { const t = Activity.at(r); return desc ? t > line : t > 0 && t < line; };
    sure = r => !open.length || (decided(r) && whole.has(r.key));
    const shown = () => historyRows("", ...maps).rows.filter(r => (!open.length || decided(r)) && Activity.matches(r, b.range) && (!cur || Activity.compare(r, { key: cur.key, activityAt: cur.at }, direction) > 0)).sort((x, y) => Activity.compare(x, y, direction));
    // the first page's worth of decided groups are made whole; one that is then no longer decided (oldest first: a later record of it), or
    // a run that a set or sheet now names, gives its place to the next, made whole in turn
    if (open.length) for (let k = 0; k < 6; k++) {
      const todo = shown().slice(0, limit).filter(r => !whole.has(r.key));
      if (!todo.length) break;
      await completeGroups(todo, maps, fields, seen); todo.forEach(r => whole.add(r.key));
    }
    if (!open.length) break;
    if (shown().filter(sure).length >= limit) break;
    if (range && (desc ? line < lo : line >= hi)) break;   // (every group not read yet is outside the date range)
    // the next window is read only where the line is drawn: the collection read least far
    const bound = desc ? Math.max(...open.map(at)) : Math.min(...open.map(at));
    pick = open.filter(i => at(i) === bound);
  }
  const more = ended.some(e => !e) && !(range && (desc ? line < lo : line >= hi));
  // (in the order the whole read had them, by document id: a group's sheets and the runs are listed in it)
  const byId = m => new Map([...m].sort(([x], [y]) => (x < y ? -1 : x > y ? 1 : 0)));
  return { maps: maps.map(byId), sizes: maps.map(x => x.size), sure, more };
}
/** Makes the groups given whole (see activityWindow): their set records, the sheets of their sets and of their runs (or, for a loose sheet
    with no run, of its day), the sets of a run shown alone, and the run of each. Each set, run and day is asked for once a call (seen). */
async function completeGroups(groups, maps, fields, seen) {
  const [sets, sheets, runs] = maps, put = (map, docs, extra) => docs.forEach(d => map.set(d.id, { ...d.data(), ...extra(d) }));
  const setIds = new Set(), runIds = new Set(), days = new Set(), alone = new Set();
  for (const g of groups) {
    const key = String(g.key || "");
    if (key.startsWith("set:") && g.setId) setIds.add(g.setId);
    else if (key.startsWith("run:")) alone.add(g.runId);
    else for (const x of g.sheets || []) { const r = sheets.get(x.id); if (r && r.runId) runIds.add(r.runId); else if (r && isDay(r.day)) days.add(r.day); }
  }
  const fresh = (xs, done) => [...xs].filter(x => x && !done.has(x) && done.add(x));
  const sIds = fresh(setIds, seen.sets).filter(isId), rIds = fresh(new Set([...runIds, ...alone]), seen.runs).filter(isId), aIds = [...alone].filter(isId), dIds = fresh(days, seen.days);
  const missing = sIds.filter(id => !sets.has(id));
  for (let i = 0; i < missing.length; i += 100) put(sets, (await db.getAll(...missing.slice(i, i + 100).map(id => col(SETS).doc(id)), { fieldMask: fields[0] })).filter(d => d.exists), () => ({}));
  const sheetOf = () => d => ({ id: d.id }), [bySet, byRun, byDay, setsOfRuns] = await Promise.all([
    sIds.length ? whereIn(SHEETS, "setId", sIds, fields[1], HISTORY_CAP.sheets) : [], rIds.length ? whereIn(SHEETS, "runId", rIds, fields[1], HISTORY_CAP.sheets) : [],
    dIds.length ? whereIn(SHEETS, "day", dIds, fields[1], HISTORY_CAP.sheets) : [], aIds.length ? whereIn(SETS, "runId", aIds.filter(id => !seen.alone.has(id) && seen.alone.add(id)), fields[0], HISTORY_CAP.sets) : []]);
  put(sheets, bySet, sheetOf()); put(sheets, byRun, sheetOf()); put(sheets, byDay, sheetOf()); put(sets, setsOfRuns, () => ({}));
  // the run of every group given, and of the sets just read (the status a group shows is its run's)
  const want = new Set([...groups.map(g => g.runId), ...sIds.map(id => sets.get(id) && sets.get(id).runId)].filter(id => isId(id) && !runs.has(id)));
  const ids = [...want];
  for (let i = 0; i < ids.length; i += 100) put(runs, (await db.getAll(...ids.slice(i, i + 100).map(id => col(RUNS).doc(id)), { fieldMask: fields[2] })).filter(d => d.exists), d => ({ runId: d.id }));
}
async function activityHistory(b) {
  const omit=new Set(['outputs','backPool','sources','poolIds','verification','stock','sheets','processSeals']);
  const fields=[HISTORY_SET,HISTORY_SHEET,HISTORY_RUN].map((xs,i)=>xs.filter(x=>!omit.has(x) && !(i===0 && x==='orders')));
  const q=String(b.q||'').trim().toLowerCase(), direction=b.direction==='asc'?'asc':'desc';
  const cur=b.cursor?.activity ? b.cursor:null, limit=Math.min(100,Math.max(1,num(b.limit)||60));
  let maps, sizes, sure=null, more=false;
  if(q){
    // (an order number is looked for in every group's orders and lines: the whole of the three collections, as before)
    const snaps=await Promise.all([SETS,SHEETS,RUNS].map((name,i)=>col(name).select(...fields[i]).get()));
    maps=snaps.map((snap,i)=>new Map(snap.docs.map(d=>[d.id,{...d.data(),...(i===1?{id:d.id}:i===2?{runId:d.id}:{})}])));
    sizes=snaps.map(s=>s.size);
  } else ({maps,sizes,sure,more}=await activityWindow(b,fields,direction,cur,limit));
  const {rows:all,runRows}=historyRows(q,...maps);
  const rows=all.filter(r=>Activity.matches(r,b.range)).sort((a,b)=>Activity.compare(a,b,direction));
  let after=cur?rows.filter(r=>Activity.compare(r,{key:cur.key,activityAt:cur.at},direction)>0):rows;
  if(sure){const cut=after.findIndex(r=>!sure(r));if(cut>=0)after=after.slice(0,cut);}   // (a window: the groups it decided, in order, up to the first it did not)
  const chosen=after.slice(0,limit), budget=answerBudget(), page=[];
  const ids=[...new Set(chosen.flatMap(g=>g.sheets.map(x=>x.id)))].filter(isId), full=new Map();
  for(let i=0;i<ids.length;i+=100)for(const d of await db.getAll(...ids.slice(i,i+100).map(id=>col(SHEETS).doc(id)),{fieldMask:HISTORY_SHEET}))if(d.exists)full.set(d.id,{...d.data(),id:d.id});
  for(const g of chosen){g.sheets=g.sheets.map(x=>full.has(x.id)?{...slim(full.get(x.id)),orders:x.orders,orderIds:x.orderIds,sheetIndex:x.sheetIndex}:x);delete g.search;delete g.match;delete g.exact;if(!budget.fits(g))break;page.push(g);}
  const last=page[page.length-1], onPage=new Set(page.map(g=>g.runId));
  return {sets:page,runs:runRows.filter(r=>onPage.has(r.runId)),next:(after.length>page.length || more) && last?{activity:true,at:Activity.at(last),key:last.key}:null,total:rows.length,scanned:{sets:sizes[0],sheets:sizes[1],runs:sizes[2]},truncated:{size:page.length<chosen.length}};
}
async function op_history(b) {
  if(b.sort==="activity" && /^\d*$/.test(String(b.q || "").trim()))return activityHistory(b);
  const q = String(b.q || "").trim().toLowerCase(), limit = Math.min(100, Math.max(1, num(b.limit) || 60));
  const cur = b.cursor && isDay(b.cursor.day) ? { day: b.cursor.day, skip: Math.max(0, Math.floor(num(b.cursor.skip))) } : null;
  const scanned = { runs: 0, sheets: 0, sets: 0, lineParts: 0 }, truncated = { runs: false, sheets: false, sets: false, lineParts: false, size: false };
  const sets = new Map(), sheets = new Map(), runs = new Map(), parts = new Map();
  const add = (kind, docs, extra) => { scanned[kind] += docs.length; const map = { sets, sheets, runs }[kind]; for (const d of docs) if (!map.has(d.id)) map.set(d.id, Object.assign(d.data(), extra, kind === "runs" ? { runId: d.data().runId || d.id } : {})); };
  const sheetFields = q ? HISTORY_SHEET.concat(["charms"]) : HISTORY_SHEET, runFields = q ? HISTORY_RUN.concat(["lines"]) : HISTORY_RUN;
  const hi = cur ? cur.day : null; let lo = null;
  if (!q) {
    // the newest (skip + limit) of each kind on or before the cursor's day; every day after the newest day a full read
    // stopped at is then read whole, and that day too
    const n = (cur ? cur.skip : 0) + limit, want = [["sets", SETS, HISTORY_SET, n + 1], ["runs", RUNS, runFields, n + 1], ["sheets", SHEETS, sheetFields, Math.min(HISTORY_CAP.sheets, 4 * n + 20)]];
    const got = await Promise.all(want.map(([, name, fields, cap]) => byDay(name, fields, { to: hi, n: cap })));
    const stops = want.map((w, i) => (got[i].size >= w[3] ? dayOf(got[i].docs[got[i].size - 1].data()) || null : null));
    lo = stops.filter(Boolean).sort().pop() || null;
    got.forEach((s, i) => add(want[i][0], s.docs));
    if (lo) await Promise.all(want.map(async ([kind, name, fields], i) => { if (stops[i] !== lo) return; const s = await byDay(name, fields, { eq: lo, n: HISTORY_CAP[kind] }); if (s.size >= HISTORY_CAP[kind]) truncated[kind] = true; add(kind, s.docs); }));
  } else {
    const span = Math.min(90, Math.max(1, Math.floor(num(b.days)) || 30)), top = hi || (isDay(b.today) ? b.today : await newestDay());
    if (top) {
      lo = dayShift(top, -(span - 1));
      const want = [["sets", SETS, HISTORY_SET], ["runs", RUNS, runFields], ["sheets", SHEETS, sheetFields]];
      const got = await Promise.all(want.map(([kind, name, fields]) => byDay(name, fields, { from: lo, to: hi, n: HISTORY_CAP[kind] })));
      got.forEach((s, i) => { if (s.size >= HISTORY_CAP[want[i][0]]) truncated[want[i][0]] = true; add(want[i][0], s.docs); });
    }
    // an order number, however old: the sheets and runs that list it, and the archive parts that hold its lines
    if (!cur && /^\d{4,20}$/.test(q)) {
      const ids = [q].concat(Number.isSafeInteger(+q) ? [+q] : []), has = x => (x.orders || []).map(String).includes(q);
      const [ps, xs, rs] = await Promise.all([col(RUN_LINES).where("orders", "array-contains", q).limit(20).select("runId", "json", "at", "seq", "orders").get(), col(SHEETS).where("orders", "array-contains-any", ids).limit(HISTORY_CAP.sheets).select(...sheetFields).get(), col(RUNS).where("orders", "array-contains-any", ids).limit(50).select(...runFields).get()]);
      const found = ps.docs.filter(d => has(d.data()));
      scanned.lineParts += found.length; for (const d of found) parts.set(d.id, { id: d.id, ...d.data() });
      add("sheets", xs.docs.filter(d => has(d.data())), { exact: true }); add("runs", rs.docs.filter(d => has(d.data())), { exact: true });
      const more = [...new Set(found.map(d => d.data().runId))].filter(id => isId(id) && !runs.has(id));
      if (more.length) add("runs", await whereIn(RUNS, "runId", more, runFields, 50), { exact: true });
    }
  }
  // each set a sheet here belongs to, with its whole membership, and each run a set or sheet here belongs to: for the
  // days this answer covers (and an exact order-number match wherever it is), not for the older ones a read ran into
  const shown = x => x.exact || !lo || String(x.day || "") >= lo;
  const setIds = [...new Set([...sheets.values()].filter(x => !x.archived && shown(x) && OrderRules.libraryGroup(x).setId).map(x => x.setId))].filter(id => isId(id) && !sets.has(id));
  for (let i = 0; i < setIds.length; i += 100) add("sets", (await db.getAll(...setIds.slice(i, i + 100).map(id => col(SETS).doc(id)))).filter(d => d.exists));
  for (const x of sheets.values()) if (x.exact && x.setId && sets.has(x.setId)) sets.get(x.setId).exact = true;
  const members = [...sets.entries()].filter(([id, x]) => isId(id) && shown(x)).map(([id]) => id);
  if (members.length) add("sheets", await whereIn(SHEETS, "setId", members, sheetFields, HISTORY_CAP.sheets));
  const runIds = [...new Set([...sets.values(), ...sheets.values()].filter(shown).map(x => x.runId))].filter(id => isId(id) && !runs.has(id));
  if (runIds.length) add("runs", await whereIn(RUNS, "runId", runIds, runFields, HISTORY_CAP.runs));
  const named = new Set([...sets.values(), ...sheets.values()].map(x => x.runId).filter(Boolean));
  if (!q) {
    // a listing counts the lines of the runs a person can resume or that wrote no sheet: their own records' lines
    const open = [...runs.values()].filter(r => !["complete", "abandoned", "superseded"].includes(r.status) || !named.has(r.runId)).map(r => r.runId).filter(isId);
    for (const d of await whereIn(RUNS, "runId", open, ["runId", "lines"], HISTORY_CAP.runs)) { const r = runs.get(d.data().runId || d.id); if (r && d.data().lines) r.lines = d.data().lines; }
    await eachWithLiveLines(open.map(id => runs.get(id)));
  } else {
    // a search reads the lines in progress of the runs in its answer, and their line archive, newest part first, up to
    // HISTORY_PART_BYTES
    await eachWithLiveLines([...runs.values()]);
    const archived = [...runs.values()].filter(r => r.lineArchive && num(r.lineArchive.parts) > 0).map(r => r.runId).filter(isId), listed = [];
    for (const d of await whereIn(RUN_LINES, "runId", archived, ["runId", "bytes", "at", "seq"], HISTORY_CAP.parts)) listed.push({ id: d.id, ...d.data() });
    if (listed.length >= HISTORY_CAP.parts) truncated.lineParts = true;
    listed.sort((x, y) => num(y.at) - num(x.at) || num(y.seq) - num(x.seq));
    let bytes = 0; const chosen = [];
    for (const p of listed) { if (parts.has(p.id)) continue; if (chosen.length && bytes + num(p.bytes) > HISTORY_PART_BYTES) { truncated.lineParts = true; break; } bytes += num(p.bytes); chosen.push(p.id); }
    for (let i = 0; i < chosen.length; i += 100) for (const d of await db.getAll(...chosen.slice(i, i + 100).map(id => col(RUN_LINES).doc(id)))) if (d.exists) { parts.set(d.id, { id: d.id, ...d.data() }); scanned.lineParts++; }
    const byRun = new Map(); for (const p of parts.values()) { if (!byRun.has(p.runId)) byRun.set(p.runId, []); byRun.get(p.runId).push(p); }
    for (const [id, list] of byRun) { const r = runs.get(id); if (r) { r.recordLines = r.lines || {}; r.lines = Object.assign(mergeParts(list), r.lines || {}); } }
  }
  const { rows: all, runRows } = historyRows(q, sets, sheets, runs);
  // this page's days: after the cursor's first `skip` groups of its day, down to the oldest day read whole (and an exact
  // order-number match wherever it is)
  let rows = all.filter(g => g.exact || ((!hi || String(g.day || "") <= hi) && (!lo || String(g.day || "") >= lo)));
  if (cur) { let skip = cur.skip; rows = rows.filter(g => !(g.day === cur.day && skip-- > 0)); }
  for (const row of rows) { delete row.search; delete row.match; delete row.exact; }
  // a page is `limit` groups, or fewer where they would pass ANSWER_BYTES (a group carries its sheets, and they their
  // backs): `next` then starts at the first group left out, as after `limit` groups
  const budget = answerBudget(); let n = 0;
  while (n < Math.min(limit, rows.length) && budget.fits(rows[n])) n++;
  if (n < Math.min(limit, rows.length)) truncated.size = true;
  const page = rows.slice(0, n), last = page[page.length - 1];
  let next = null;
  if (rows.length > page.length && last && isDay(last.day)) next = { day: last.day, skip: page.filter(g => g.day === last.day).length + (cur && cur.day === last.day ? cur.skip : 0) };
  else if (lo) { const older = await newestDay(lo); if (older) next = { day: older, skip: 0 }; }
  const onPage = new Set(page.map(g => g.runId).filter(Boolean));
  // each sheet is sent once, in its group (the page reads them there): a second list of them used to double the answer
  return { sets: page, runs: runRows.filter(r => onPage.has(r.runId)).map(r => { delete r.exact; return r; }), total: rows.length, setCount: page.filter(g => g.setId && g.sheets.length && g.status !== "superseded").length, workingCount: page.filter(g => g.draft).length,
    next, window: { from: lo, to: hi }, scanned, truncated };
}
/* ── The Library's two tabs. The laser operator marks a sheet, or a set, cut: "completed". The Library then shows it
   under Completed instead of Current. A sheet record says when and by whom (laserDoneAt in ms, laserDoneBy); so does a
   set's record, which is completed with its last sheet and taken back with any of them. Only op_laserDone writes the two
   fields (op_putSheet and op_setUpdate leave them out of what they write), so an open run saving its copy of a sheet
   again keeps its mark. Every query below is on one field (laserDoneAt, orders, listings, day, runId): no composite index. ── */
const DONE_SHEET = ["id", "metal", "metalLabel", "day", "setId", "setSeq", "sheetIndex", "page", "folder", "fileBase", "orders", "placedCount", "charmCount", "density", "outputs", "laserDoneAt", "laserDoneBy", "archived", "draft", "solidIncluded", "processSeals", "processReady", "archivedLaserDoneAt", "archivedLaserDoneBy", "updatedAt", "activityAt"];
const DONE_FIND = DONE_SHEET.concat(["names", "sources", "listings", "runId"]);
const DONE_SET = ["setId", "seq", "day", "runId", "name", "sheetIds", "materials", "status", "laserDoneAt", "laserDoneBy", "processSeals", "processReady", "archivedLaserDoneAt", "archivedLaserDoneBy", "updatedAt", "activityAt"];
const DONE_MEMBER = ["metal", "sheetIndex", "page", "density", "placedCount", "orders", "outputs", "archived", "laserDoneAt", "processSeals", "processReady", "archivedLaserDoneAt", "archivedLaserDoneBy", "updatedAt", "activityAt"];
const DONE_SCAN = { sheets: 800, sets: 240 };          // the records one call of a search or a metal may read
// an archived sheet's laser mark, kept aside where the one-field Completed count and list do not read it (doneCounts)
const archivedMark = d => ({ processSeals: Readiness.processStamps(d), processReady: false, laserDoneAt: FV.delete(), laserDoneBy: FV.delete(), archivedLaserDoneAt: num(d.laserDoneAt), archivedLaserDoneBy: d.laserDoneBy || null });
const METAL_CODE = { gold: "GF", silver: "SS", rose: "RG", gold10k: "10K", gold14k: "14K" };
const isMetal = m => Object.prototype.hasOwnProperty.call(METAL_CODE, String(m || ""));
const previewOf = d => (d.outputs && d.outputs.preview && d.outputs.preview.url) || null;
/** Text as a search compares it: lower case, and "Sep.24.26", "2026-09-24" or "GF_Sep" split into words. */
const foldText = s => String(s == null ? "" : s).toLowerCase().replace(/[._\-/·,:]+/g, " ").replace(/\s+/g, " ").trim();
function doneSheetRow(id, d) {
  return { kind: "sheet", id, metal: d.metal || null, metalLabel: d.metalLabel || null, day: d.day || null, setId: d.setId || null, setSeq: num(d.setSeq) || null, sheetIndex: SheetName.numberOf(d) || num(d.page) || 1,
    fileBase: d.fileBase || d.folder || null, draft: !!d.draft || d.solidIncluded === false, orders: (d.orders || []).length, pieces: num(d.placedCount), charms: num(d.charmCount), fill: num(d.density),
    preview: previewOf(d), activityAt:Activity.at(d), processSeals: Readiness.processStamps(d), at: num(d.laserDoneAt) || null, by: d.laserDoneBy || null };
}
function doneSetRow(id, d, members) {
  const live = members.filter(m => m && !m.archived), orders = new Set(live.flatMap(m => (m.orders || []).map(String)));
  return { kind: "set", setId: id, seq: num(d.seq) || null, day: d.day || null, name: d.name || null, materials: (d.materials && d.materials.length ? d.materials : [...new Set(live.map(m => m.metal))]).filter(Boolean), sheetIds: d.sheetIds || [], status: d.status || null,
    sheets: live.map(m => ({ id: m.id, metal: m.metal || null, sheetIndex: SheetName.numberOf(m) || num(m.page) || 1, fill: num(m.density), pieces: num(m.placedCount), orders: (m.orders || []).length, preview: previewOf(m) })).sort((a, b) => String(a.metal).localeCompare(String(b.metal)) || a.sheetIndex - b.sheetIndex),
    orders: orders.size, pieces: live.reduce((n, m) => n + num(m.placedCount), 0), fill: live.length ? live.reduce((n, m) => n + num(m.density), 0) / live.length : 0,
    activityAt:Activity.at(d), processSeals: Readiness.processStamps(d), at: num(d.laserDoneAt) || null, by: d.laserDoneBy || null };
}
const sheetHay = (id, d) => [id, d.fileBase, d.folder, d.names, d.day, d.metal, String(d.metalLabel || "").replace(/\s*·\s*sheet\s+\d+$/i, ""), METAL_CODE[d.metal], d.setId, d.setSeq ? "set " + d.setSeq : "", SheetName.name(d).toLowerCase(), (d.orders || []).join(" "), (d.listings || []).join(" "), d.laserDoneBy, (d.sources || []).map(s => s && s.name).join(" "), d.laserDoneAt ? new Date(num(d.laserDoneAt)).toISOString().slice(0, 10) : ""].join(" ");
/** Each set's sheets, read for what a Completed row shows (and a search reads): [[setId, [sheet…]]]. */
async function doneMembers(sets, fields) {
  const ids = [...new Set(sets.flatMap(([, d]) => d.sheetIds || []))].filter(isId), read = new Map();
  for (let i = 0; i < ids.length; i += 100) for (const s of await db.getAll(...ids.slice(i, i + 100).map(id => col(SHEETS).doc(id)), { fieldMask: fields })) if (s.exists) read.set(s.id, Object.assign({ id: s.id }, s.data()));
  return new Map(sets.map(([id, d]) => [id, (d.sheetIds || []).map(x => read.get(x)).filter(Boolean)]));
}
/* What the tab counts is what Completed lists: sheets not archived. A sheet is never marked while archived (op_laserDone)
   and one archived with a mark keeps it as archivedLaserDoneAt/By (op_archiveEmptySheet; laserDoneList moves one marked
   before that as it reads it), so the one-field count below holds no archived sheet, with no composite index. */
async function countDone() {
  /* COST (Oct 2026): every completed sheet (with its set) was read to count them (2,002 reads at 1,500 completed sheets, 4,002 at 3,000), at
     every laserDone and each time the kept count was behind. The same number now: the sheets with a mark are COUNTED (count(), one read
     per 1,000), less the marked ones that are not filed — waiting for their set, or archived with their mark — which are all flagged
     current (CURRENT_MARK) and read here, a few dozen, with their sets. Without the flag (the sandbox, a marker not readable) it counts as before. */
  if (await currentFlagReady()) {
    const [n, t, f] = await Promise.all([col(SHEETS).where("laserDoneAt", ">", 0).count().get(), col(SETS).where("laserDoneAt", ">", 0).count().get(), flaggedSheets()]);
    if (f.stale.length) await clearStale("sheet", f.stale);
    const notFiled = f.rows.filter(d => num(d.laserDoneAt) > 0 && (d.archived || !Readiness.filed(d))).length;
    return { sheets: n.data().count - notFiled, sets: t.data().count };
  }
  const [s,t]=await Promise.all([col(SHEETS).where("laserDoneAt",">",0).select("setId","draft","solidIncluded","laserDoneAt","archived").get(),col(SETS).where("laserDoneAt",">",0).count().get()]);
  const records=await filingRecords(s.docs.map(d=>d.data()));
  return {sheets:records.filter(d=>!d.archived && Readiness.filed(d)).length,sets:t.data().count};
}
/* That count reads every sheet ever completed (and their sets), each time the Completed list opens and each minute an open
   Library asks for its tab's number, and it only grows (seals are permanent). It is the same number until something that
   decides it is written, so the answer is kept in ONE document, Charm_Nest_Rev/done { n, forN, sheets, sets, at }: `n` is a
   counter raised by the writes that can change the count (laserDone, a sheet deleted, archived or restored, a purge, and a
   saved sheet that was completed and changed its set, draft or archive state: bumpDoneRev), `forN` the counter the kept
   numbers were counted at. A reader that finds forN equal to n and the numbers younger than DONE_COUNTS_TTL answers them for
   one document read; otherwise it counts as before and keeps the result (a counter raised while it counted leaves forN
   behind, so the next reader counts again). The time limit covers a record written by hand, which nothing here raised the
   counter for. Production only: the sandbox counts every time (it keeps no counter: a reset would leave it behind). */
const DONE_COUNTS_TTL = 20 * 60000;
async function doneCounts(o = {}) {
  if (PREFIX) return countDone();
  let rev = null;
  if (!o.fresh) { try { const s = await db.collection(REV_COLL).doc("done").get(); rev = s.exists ? (s.data() || {}) : {}; } catch (e) { console.warn("[charmNestLibrary] done counts not read:", (e && e.message) || e); } }
  const age = Date.now() - num(rev && rev.at);
  if (rev && Number.isFinite(rev.sheets) && Number.isFinite(rev.sets) && num(rev.forN) === num(rev.n) && num(rev.at) > 0 && age >= 0 && age < DONE_COUNTS_TTL) return { sheets: rev.sheets, sets: rev.sets };
  const counts = await countDone();
  if (rev) { try { await db.collection(REV_COLL).doc("done").set({ sheets: counts.sheets, sets: counts.sets, forN: num(rev.n), at: Date.now() }, { merge: true }); } catch (e) { console.warn("[charmNestLibrary] done counts not kept:", (e && e.message) || e); } }
  return counts;
}
/** Raises the done revision (see doneCounts): true when it was raised. Production only; tried twice, as the placement counter is. */
async function bumpDoneRev(op) {
  if (PREFIX) return false;
  for (let tries = 0; tries < 2; tries++) {
    try { await db.collection(REV_COLL).doc("done").set({ n: FV.increment(1), op: String(op || "").slice(0, 40), nAt: FV.serverTimestamp() }, { merge: true }); return true; }
    catch (e) { console.warn("[charmNestLibrary] done revision not raised:", (e && e.message) || e); if (!tries) await new Promise(r => setTimeout(r, 120)); }
  }
  return false;
}
// the ops whose writes can change the Completed count (laserDone raises it itself, before it counts; putSheet sets DONE_TOUCH when a completed sheet changes what decides it)
const DONE_BUMP_OPS = new Set(["deleteSheet", "archiveEmptySheet", "restoreSheet", "purgeHistory"]);
let DONE_TOUCH = false;
/** Marks a sheet or a set cut on the laser (done), or takes the mark back (done:false), in one transaction. A set marks
    each of its sheets; a sheet marked earlier keeps its own time and name. The set of a sheet is completed with its last
    sheet and taken back with any of them. */
async function op_laserDone(b) {
  const kind = b.kind === "set" ? "set" : b.kind === "sheet" ? "sheet" : null, id = str(b.id, 80);
  if (!kind || !isId(id)) return { error: "bad sheet or set id" };
  const done = b.done !== false && b.done !== "false", by = str(b.by, 80).trim(), at = Date.now();
  if (done && !by) return { error: "Say who marked it completed" };
  // where it was marked, for the orders' timelines (station tracking B): the page (device) and its view (via)
  const device = str(b.device, 40).replace(/[^\w.-]/g, ""), via = str(b.via, 24).replace(/[^\w .-]/g, "").trim();
  const mark = done ? { laserDoneAt: at, laserDoneBy: by } : { laserDoneAt: FV.delete(), laserDoneBy: FV.delete() };
  const res = await db.runTransaction(async tx => {
    let setRef = null, set = null;
    const own = kind === "sheet" ? await tx.get(col(SHEETS).doc(id)) : null;
    if (own && !own.exists) return { error: "There is no such sheet", status: 404 };
    // a sheet repacked into others (archived) is in no list: it is not marked, so the count stays what the list shows
    if (own && done && own.data().archived) return { error: "That sheet was repacked into other sheets: it is no longer in the Library", status: 409 };
    if (kind === "set") setRef = col(SETS).doc(id);
    else if (isId(own.data().setId) && !own.data().draft && own.data().solidIncluded !== false) setRef = col(SETS).doc(own.data().setId);
    if (setRef) { const s = await tx.get(setRef); if (s.exists) set = s.data(); else if (kind === "set" || done) return { error: "There is no such set", status: 404 }; else setRef = null; }
    const ids = set ? [...new Set(set.sheetIds || [])].filter(isId).slice(0, 300) : [];
    // (with what the orders' timelines say of each sheet: its orders, its label and the mark it had)
    const members = ids.length ? await tx.getAll(...ids.map(x => col(SHEETS).doc(x)), { fieldMask: SLIM_SHEET.concat(["placements"]) }) : [];
    const facts = new Map(members.filter(m => m.exists).map(m => [m.id, m.data()])); if (own) facts.set(id, own.data());
    const recovered=new Map();
    for(const [sid,s] of facts)recovered.set('sheet:'+sid,await processHistory('sheet',sid,s));
    if(setRef)recovered.set('set:'+setRef.id,await processHistory('set',setRef.id,set));
    if (done) {
      if (b.stage !== "laser") return {error:"Complete sheets from the Laser cutting section only",status:409};
      const records=members.filter(m=>m.exists && !m.data().archived).map(m=>({...m.data(),id:m.id,processSeals:recovered.get('sheet:'+m.id)}));
      if (set && (!ids.length || members.some(m=>!m.exists || m.data().archived) || (own && !ids.includes(id)))) return {error:"The complete set must be present in Laser cutting first",status:409};
      if (!set && own) records.push({...own.data(),id,processSeals:recovered.get('sheet:'+id)});
      await processDecisions(tx,records);
      const blocked=records.filter(s=>!Readiness.completedBefore(s)).flatMap(Readiness.orderBlockers);
      if(blocked.length)return {error:`Not ready for Laser cutting: order ${blocked[0].id} — ${Readiness.blockText(blocked[0])}`,status:409};
      const ready=set ? records.every(s=>s.setId===setRef.id) && Readiness.laserGroup(set,records).ready : records.length===1 && Readiness.laserSheet(records[0]).ready;
      if (!ready) return {error:"Not ready for Laser cutting: every remaining sheet needs approved engraving, verified files and QR labels",status:409};
    }
    const state = new Map(members.filter(m => m.exists && !m.data().archived).map(m => [m.id, num(m.data().laserDoneAt) > 0]));
    // every read is made: the writes follow. Reopening changes the current flag, never the seal history.
    const touched = [], process = [], added = [];
    /* COST (Oct 2026): the current flag (CURRENT_MARK) is written with the mark. What the set will be when this commits (every member
       marked) is worked out first: a sheet marked is no longer current when it is in no set it waits for, or its set is completed here. */
    const after = new Map(state);
    if (kind === "sheet") { if (after.has(id) || !set) after.set(id, done); } else for (const sid of after.keys()) after.set(sid, done);
    const setWillBeDone = !!setRef && after.size > 0 && after.size === ids.length && [...after.values()].every(Boolean);
    const flagOf = (k, d, completed) => (k === "set" ? !completed : !completed || (inCommittedSet(d) && !(setRef && d.setId === setRef.id && setWillBeDone)));
    const write = (k,key,old,completed) => {
      const processSeals=recovered.get(k+':'+key).slice();
      const add=how=>{const event=processEvent(how,at,by,processSeals.length);processSeals.push(event);added.push({kind:k,id:key,eventId:event.id});};
      if(completed!==false && !old.processReady && !num(old.laserDoneAt))add('laserReady');
      if(completed===true)add('laserDone');
      const current=completed==null?{}:{...(completed?{laserDoneAt:at,laserDoneBy:by}:mark),current:flagOf(k,old,completed)};
      tx.set(col(k==='set'?SETS:SHEETS).doc(key),{...current,processSeals,processReady:completed==null,updatedAt:FV.serverTimestamp()},{merge:true});
      process.push(processRecord(k,key,{...old,...(completed==null?{}:{laserDoneAt:completed?at:null,laserDoneBy:completed?by:null}),processSeals,processReady:completed==null}));
    };
    if (kind === "sheet") { if (!done || !(num(own.data().laserDoneAt)>0)) { write('sheet',id,own.data(),done); touched.push(id); } if (state.has(id) || !set) state.set(id, done); }
    else for (const [sid, was] of state) if (!done || !was) { write('sheet',sid,facts.get(sid),done); touched.push(sid); state.set(sid, done); }
    let setDone = null, setChanged = false;
    if (setRef) {
      const all = state.size > 0 && state.size === ids.length && [...state.values()].every(Boolean), was = num(set.laserDoneAt) > 0;
      setDone = all; setChanged = setDone !== was;
      if (setDone !== was) write('set',setRef.id,set,setDone);
      else if(!was && done && !set.processReady)write('set',setRef.id,set,undefined);
      else if(!done && set.processReady)write('set',setRef.id,set,false);
      // (COST Oct 2026: the set's other cut sheets are filed with it, or wait for it again when it is taken back: their current flag with it)
      if (setChanged) for (const [sid, cut] of state) if (cut && !touched.includes(sid) && (!setDone || (inCommittedSet(facts.get(sid)) && facts.get(sid).setId === setRef.id))) tx.set(col(SHEETS).doc(sid), { current: !setDone }, { merge: true });
    }
    // (a sheet saved without its `orders` list still names them in its pieces' pool ids, "rid_tid_copy")
    const ordersOf = d => Array.isArray(d.orders) && d.orders.length ? d.orders : (Array.isArray(d.poolIds) ? d.poolIds : []).map(orderOfKey).filter(Boolean);
    const marks = touched.map(sid => { const d = facts.get(sid) || {}; return { sheetId: sid, was: num(d.laserDoneAt), wasBy: d.laserDoneBy || "", orders: ordersOf(d), d }; });
    return { ok: true, kind, id, done, at: done ? at : null, by: done ? by : null, sheetIds: touched, setId: setRef ? setRef.id : null, setDone, setChanged, marks, process, added };
  });
  if (res.error) return res;
  /* RV1: the sheets are marked (or taken back) as of this line. Everything below (laser time, timeline notes, the Completed recount: every completed sheet
     ever) takes seconds, and the handler raises the placement counter only after laserDone has returned, so another computer's order window, which asks
     getOrderPieces by that counter, would learn of the mark that much later. Raised here, at once; the handler's own raise after the op stays.
     The Completed memo's counter likewise: a tab that refreshed its count between the commit and a late raise kept the old number for its minute. */
  await bumpPlacementGen("laserDone");
  const raised = await bumpDoneRev("laserDone");   // (raised before the count below: it is then made again, not read from what it was)
  const marks = res.marks || []; delete res.marks;
  /* How long each sheet marked here took (Paul, 6 Oct: "elapsed time since most recent login or, if login is continuous, since the last sheet was marked completed";
     _laserSheetTime.js): decided once, on the server's own clock, from the person's Laser sign-in (Station_Sessions) and their earlier completions, and written once to
     Laser_Sheet_Times beside the page's own figure (b.laserTime). A completion taken back writes a marker, never an edit. It never fails the press: a failure is logged and
     the sheet is marked as it was. */
  let timed = null;
  try {
    const LT = require("./_laserSheetTime"), changed = marks.filter(m => (done ? !(m.was > 0) : m.was > 0));
    if (done) {
      timed = await LT.recordDone(db, FV, PREFIX, { by, at, device, via, client: LT.cleanClient(b.laserTime),
        marks: changed.map(m => ({ sheetId: m.sheetId, sheet: sheetLabel(m.d), setId: m.d.setId || res.setId || "", setSeq: m.d.setSeq, metal: m.d.metal,
          pieces: num(m.d.placedCount) || (Array.isArray(m.d.placements) ? m.d.placements.length : 0), orders: new Set(m.orders.map(String)).size, orderIds: [...new Set(m.orders.map(String))] })) });
      if (timed.sheets.length) res.laserTime = { at, sheets: timed.sheets };
    } else await LT.recordUndone(db, FV, PREFIX, { by, at, marks: changed.map(m => ({ sheetId: m.sheetId, was: m.was })) });
  } catch (e) { console.warn("[charmNestLibrary] sheet time not recorded:", (e && e.message) || e); }
  const timeOf = new Map(((timed && timed.sheets) || []).map(x => [x.sheetId, x]));
  /* every order on each sheet the call marked (laserDone, a milestone) or took the mark from (a note, "laser cut
     undone"). Only a sheet whose mark changed: one marked again keeps its first event, a retry adds none. */
  await stamp(() => marks.filter(m => (done ? !(m.was > 0) : m.was > 0)).flatMap(m => {
    const sheet = sheetLabel(m.d), orders = [...new Set(m.orders.map(String))].slice(0, 300), tm = timeOf.get(m.sheetId);
    return orders.map(orderId => done
      ? { orderId, type: "laserDone", at, by, station: "laser", device, sheetId: m.sheetId, sheet, setId: res.setId || "", text: sheet, data: Object.assign({ signedIn: true, marked: kind, via: via || undefined }, tm && tm.seconds != null ? { sheetSeconds: tm.seconds, startedFrom: tm.startedFrom } : {}), id: `${m.sheetId}-${at}` }
      : { orderId, type: "note", at, by, station: "laser", device, sheetId: m.sheetId, sheet, setId: res.setId || "", text: `laser cut undone · ${sheet}`, data: { undone: "laserDone", laserDoneAt: m.was, laserDoneBy: m.wasBy, signedIn: !!by, via: via || undefined }, id: `laserUndone-${m.sheetId}-${m.was}` });
  }), "laser done");
  return Object.assign(res, { counts: await doneCounts({ fresh: !raised }) });
}
/* LBF1 (Paul, 9 Nov 2026: the Library has no Sheets | Sets switch now, it is always Sets): the Completed Sets list ends with the completed sheets that belong to no set (a draft, a loose
   or a cut sheet outside every set, a 14K / 10K solid left out of its set), asked as kind "sheets" with `loose`. A sheet is in a set as the Library groups it (charm-nest-orders.js libraryGroup). */
const inASet = d => !!(d.setId && !d.draft && d.solidIncluded !== false);
/** A page of what the laser has done, newest first: sheets, or sets with a summary of their sheets (kind: "sets"); sheets with `loose`: only those in no set (LBF1). A
    cursor ({ at, skip }) is where the last page stopped: the records completed at or before `at`, past the first `skip`
    of those completed at `at` itself (a set's sheets are marked in the same moment). A search (q) and a metal are applied
    as the records are read, and one call reads at most DONE_SCAN of them: a rare match is found page after page, never
    by reading every record at once. The first page counts what is completed (two aggregates), and countOnly asks for
    nothing else. */
async function op_laserDoneList(b) {
  if(b.sort === "activity" && !b.countOnly)return activityDoneList(b);
  const kind = b.kind === "sets" ? "sets" : "sheets", name = kind === "sets" ? SETS : SHEETS;
  const cur = b.cursor && num(b.cursor.at) > 0 ? { at: num(b.cursor.at), skip: Math.max(0, Math.floor(num(b.cursor.skip))) } : null;
  const counts = cur ? null : await doneCounts();
  if (b.countOnly) return { counts };
  const limit = Math.min(200, Math.max(1, Math.floor(num(b.limit)) || 60)), q = foldText(str(b.q, 120)), metal = isMetal(b.metal) ? b.metal : null;
  const cap = kind === "sheets" || q || metal ? DONE_SCAN[kind] : limit, fields = kind === "sets" ? DONE_SET : q ? DONE_FIND : DONE_SHEET;
  const rows = [], repair = []; let at = cur ? cur.at : null, skip = cur ? cur.skip : 0, scanned = 0, end = false;
  while (rows.length < limit && scanned < cap && !end) {
    const want = Math.max(1, Math.min(cap - scanned, q || metal ? Math.max(100, limit) : limit - rows.length)), skipped = skip;
    const snap = await col(name).where("laserDoneAt", at == null ? ">" : "<=", at == null ? 0 : at).orderBy("laserDoneAt", "desc").limit(skipped + want).select(...fields).get();
    let pass = skipped; const docs = snap.docs.filter(d => !(at != null && num(d.data().laserDoneAt) === at && pass-- > 0));
    const filing = kind === "sheets" ? await filingRecords(docs.map(d=>d.data())) : null;
    const members = kind === "sets" ? await doneMembers(docs.map(d => [d.id, d.data()]).filter(([, d]) => !metal || !(d.materials || []).length || d.materials.includes(metal)), q ? DONE_MEMBER.concat(["names", "fileBase", "folder", "listings", "day", "setSeq"]) : DONE_MEMBER) : null;
    let i = 0;
    for (; i < docs.length && rows.length < limit; i++) {
      const d = docs[i].data(), t = num(d.laserDoneAt); scanned++;
      if (t === at) skip++; else { at = t; skip = 1; }
      if (kind === "sheets") {
        if (d.archived) { if (repair.length < 20) repair.push([docs[i].id, d, t]); continue; }
        if (!Readiness.filed(filing[i])) continue;
        if ((metal && d.metal !== metal) || (q && !foldText(sheetHay(docs[i].id, d)).includes(q))) continue;
        if (b.loose && inASet(d)) continue;   // (LBF1: loose, the sheets that belong to no set only)
        rows.push(doneSheetRow(docs[i].id, d));
      } else {
        const list = members.get(docs[i].id); if (!list) continue;
        if (metal && !list.some(m => m.metal === metal) && !(d.materials || []).includes(metal)) continue;
        if (q && !foldText([docs[i].id, d.name, d.day, "set " + d.seq, d.laserDoneBy, ...(d.materials || []).map(m => METAL_CODE[m]), ...list.map(m => sheetHay(m.id, m))].join(" ")).includes(q)) continue;
        rows.push(doneSetRow(docs[i].id, d, list));
      }
    }
    if (i === docs.length && snap.size < skipped + want) end = true;
  }
  // a sheet archived with its mark before archiving kept the mark aside: kept aside now, so the count comes to what the
  // list shows (one at the page's last moment stays, as the next page's cursor counts it among those it passes)
  const fix = repair.filter(([, , t]) => t !== at);
  // (current: false with it — archived, its mark put aside: CURRENT_MARK)
  if (fix.length) { const batch = db.batch(); for (const [id, d] of fix) batch.set(col(SHEETS).doc(id), { ...archivedMark(d), current: false }, { merge: true }); await batch.commit().catch(() => {}); }
  return { kind, rows, next: end ? null : { at, skip }, scanned, ...(counts ? { counts } : {}) };
}
/* Activity pages scan a single updatedAt index. Cursor ties retain every record; completion
   dates remain historical facts. The date range is shop-local, including DST boundaries. */
async function activityDoneList(b) {
  const kind=b.kind==='sets'?'sets':'sheets', name=kind==='sets'?SETS:SHEETS, direction=b.direction==='asc'?'asc':'desc';
  const limit=Math.min(200,Math.max(1,num(b.limit)||60)), q=foldText(str(b.q,120)), metal=isMetal(b.metal)?b.metal:null;
  const cur=b.cursor?.activity ? b.cursor : null, range=Activity.bounds(b.range), counts=cur?null:await doneCounts();
  let at=cur?.at || null, skip=cur?.skip || 0, stamp=cur?.stamp!==false, scanned=0, end=false;
  const rows=[], fields=kind==='sets'?DONE_SET:q?DONE_FIND:DONE_SHEET;
  while(rows.length<limit && scanned<DONE_SCAN[kind] && !end){
    const want=Math.min(100,DONE_SCAN[kind]-scanned), skipped=skip;
    let query=col(name).orderBy('updatedAt',direction);
    if(at!=null)query=query.where('updatedAt',direction==='asc'?'>=':'<=',stamp?admin.firestore.Timestamp.fromMillis(at):at);
    if(range){query=query.where('updatedAt','>=',admin.firestore.Timestamp.fromMillis(Activity.dayStart(range[0]))).where('updatedAt','<',admin.firestore.Timestamp.fromMillis(Activity.dayStart(Activity.shift(range[1],1))));}
    const snap=await query.limit(skipped+want).select(...fields).get();
    let pass=skipped;const docs=snap.docs.filter(d=>!(at!=null && Activity.ms(d.data().updatedAt)===at && pass-->0));
    const filing=kind==='sheets'?await filingRecords(docs.map(d=>d.data())):null;
    const members=kind==='sets'?await doneMembers(docs.filter(d=>num(d.data().laserDoneAt)>0).map(d=>[d.id,d.data()]),q?DONE_MEMBER.concat(['names','fileBase','folder','listings','day','setSeq']):DONE_MEMBER):null;
    let i=0;
    for(;i<docs.length && rows.length<limit;i++){
      const doc=docs[i], d=doc.data(), t=Activity.ms(d.updatedAt);scanned++;
      if(t===at)skip++;else{at=t;skip=1;}stamp=typeof d.updatedAt==='object';
      if(!num(d.laserDoneAt) || d.archived || !Activity.matches(d,b.range))continue;
      if(kind==='sheets'){
        if(!Readiness.filed(filing[i]) || (metal && d.metal!==metal) || (q && !foldText(sheetHay(doc.id,d)).includes(q)))continue;
        if(b.loose && inASet(d))continue;   // (LBF1: loose, the sheets that belong to no set only)
        rows.push(doneSheetRow(doc.id,d));
      }else{
        const list=members.get(doc.id)||[];
        if(metal && !list.some(m=>m.metal===metal) && !(d.materials||[]).includes(metal))continue;
        if(q && !foldText([doc.id,d.name,d.day,'set '+d.seq,d.laserDoneBy,...list.map(m=>sheetHay(m.id,m))].join(' ')).includes(q))continue;
        rows.push(doneSetRow(doc.id,d,list));
      }
    }
    if(i===docs.length && snap.size<skipped+want)end=true;
  }
  return {kind,rows,next:end?null:{activity:true,at,skip,stamp},scanned,...(counts?{counts}:{})};
}
/* "Where is order 3712345?" and "Which sheets hold listing 1718000?" A number is looked up as both, however old:
   · an order: the sheets whose `orders` list it (as the history search finds one);
   · a listing: the sheets whose `listings` list it (written with each sheet saved since the Library could look for one),
     and — for a sheet saved before, which has no `listings` — the orders whose line was bought from that listing, read
     from the runs of the window's sheets without `listings` (their lines, those kept beside them and their line archive,
     newest part first, capped as the history search caps it), then the sheets that list those orders. `fallback` says
     what that read and whether a cap cut it short. A number found as an order is not looked for as a listing that way.
     A sheet found that way whose every piece's line was read is given its `listings` (a few a search, FIND_CAP.fill), so
     the next search finds it directly, whatever its day.
   The answer gives each sheet with how it matched (match: order, listing): the ones not completed as the Library's cards
   show them (sheets, with laser readiness) and the completed ones as the Completed list shows them (rows), and the sets
   they belong to (sets, those not completed, with only what the Library's Sets view reads; setRows for the completed
   ones), all in one answer's room (answerBudget): what does not fit is left out and `truncated` says so. */
const FIND_CAP = { sheets: 400, window: 600, runs: 120, fill: 20 };
async function legacyListingOrders(q, b) {
  // listingOf: each line read, by its key ("{order}_{transaction}"), to the listing it was bought from
  const out = { orders: new Set(), listingOf: new Map(), window: null, runs: 0, parts: 0, capped: false };
  const span = Math.min(90, Math.max(1, Math.floor(num(b.days)) || 30)), top = isDay(b.today) ? b.today : await newestDay();
  if (!top) return out;
  const lo = dayShift(top, -(span - 1)); out.window = { from: lo, to: top };
  const snap = await byDay(SHEETS, ["runId", "listings", "archived", "day"], { from: lo, n: FIND_CAP.window });
  if (snap.size >= FIND_CAP.window) out.capped = true;
  const runIds = [...new Set(snap.docs.map(d => d.data()).filter(d => !d.archived && !Array.isArray(d.listings) && isId(d.runId)).map(d => d.runId))];
  if (runIds.length > FIND_CAP.runs) out.capped = true;
  if (!runIds.length) return out;
  const runs = (await whereIn(RUNS, "runId", runIds.slice(0, FIND_CAP.runs), ["runId", "lines", "liveLines", "lineArchive"], FIND_CAP.runs)).map(d => Object.assign({}, d.data(), { runId: d.data().runId || d.id }));
  out.runs = runs.length;
  await eachWithLiveLines(runs);
  const take = lines => {
    for (const [key, l] of Object.entries(lines || {})) {
      const lid = l && l.snap ? String(l.snap.listingId || "") : "";
      if (/^\d{1,24}$/.test(lid) && out.listingOf.size < 200000) out.listingOf.set(l.orderId != null && l.transactionId != null ? `${l.orderId}_${l.transactionId}` : key, lid);
      if (lid === q && l.orderId != null && String(l.orderId)) out.orders.add(String(l.orderId));
    }
  };
  for (const r of runs) take(r.lines);
  const archived = runs.filter(r => r.lineArchive && num(r.lineArchive.parts) > 0).map(r => r.runId).filter(isId);
  const listed = (await whereIn(RUN_LINES, "runId", archived, ["runId", "bytes", "at", "seq"], HISTORY_CAP.parts)).map(d => ({ id: d.id, ...d.data() }));
  if (listed.length >= HISTORY_CAP.parts) out.capped = true;
  listed.sort((x, y) => num(y.at) - num(x.at) || num(y.seq) - num(x.seq));
  let bytes = 0; const chosen = [];
  for (const p of listed) { if (chosen.length && bytes + num(p.bytes) > HISTORY_PART_BYTES) { out.capped = true; break; } bytes += num(p.bytes); chosen.push(p.id); }
  for (let i = 0; i < chosen.length; i += 100) for (const d of await db.getAll(...chosen.slice(i, i + 100).map(id => col(RUN_LINES).doc(id)), { fieldMask: ["json"] })) {
    if (!d.exists) continue; out.parts++;
    try { take(JSON.parse(d.data().json || "{}")); } catch (_) { /* an unreadable part is left out */ }
  }
  return out;
}
/* ORDERNOTE (Paul, 11 Nov 2026: a piece of no order is found by its identifying note "just like any other order number"): a search that is no number is a CUSTOM-<yyyymmdd>-<n> number or
   words of a note: the pieces of no order whose note holds them (the pool's orderless rows, their note and number only) give the numbers the sheets are found by. -> [ids] (at most 30), or null. */
async function customOrdersOf(q) {
  const t = String(q || "").trim(); if (CUSTOM_ORDER_ID.test(t.toUpperCase())) return [t.toUpperCase()];
  if (t.length < 3 || !/\p{L}/u.test(t)) return null;
  const fold = s => String(s || "").toLowerCase().replace(/\s+/g, " ").trim(), want = fold(t), out = new Set();
  const snap = await col(POOL).where("orderless", "==", true).select("orderId", "customName").limit(3000).get();
  for (const d of snap.docs) { const x = d.data() || {}; if (x.orderId && x.customName && fold(x.customName).includes(want)) out.add(String(x.orderId)); if (out.size >= 30) break; }
  return [...out];
}
async function op_findSheets(b) {
  const q = String(b.q == null ? "" : b.q).trim();
  const keys = /^\d{4,20}$/.test(q) ? null : await customOrdersOf(q);   // (ORDERNOTE)
  if (!/^\d{4,20}$/.test(q) && !keys) return { error: "Search for an order or a listing number, or a custom piece's note" };
  const forms = v => [String(v)].concat(Number.isSafeInteger(+v) ? [+v] : []), listed = (list, set) => (list || []).some(v => set.has(String(v)));
  const found = new Map(), mine = new Set(keys || [q]);
  const add = (docs, why, hit) => { for (const s of docs) { const d = s.data(); if (d.archived || !hit(d)) continue; const f = found.get(s.id) || { d, match: new Set() }; f.match.add(why); found.set(s.id, f); } };
  const none = { docs: [], size: 0 };
  const [byOrder, byListing] = keys ? [keys.length ? await col(SHEETS).where("orders", "array-contains-any", keys).limit(FIND_CAP.sheets).select(...SLIM_SHEET).get() : none, none] : await Promise.all([col(SHEETS).where("orders", "array-contains-any", forms(q)).limit(FIND_CAP.sheets).select(...SLIM_SHEET).get(), col(SHEETS).where("listings", "array-contains-any", forms(q)).limit(FIND_CAP.sheets).select(...SLIM_SHEET).get()]);
  add(byOrder.docs, "order", d => listed(d.orders, mine)); add(byListing.docs, "listing", d => listed(d.listings, mine));
  let truncated = byOrder.size >= FIND_CAP.sheets || byListing.size >= FIND_CAP.sheets, fallback = null;
  if (!keys && !byOrder.docs.some(s => listed(s.data().orders, mine)) && b.fallback !== false) {
    const legacy = await legacyListingOrders(q, b), orders = [...legacy.orders], before = new Set(found.keys());
    fallback = { window: legacy.window, runs: legacy.runs, parts: legacy.parts, orders: orders.length, capped: legacy.capped, filled: 0 };
    for (let i = 0; i < orders.length && i < 600; i += 15) {
      const chunk = orders.slice(i, i + 15), snap = await col(SHEETS).where("orders", "array-contains-any", chunk.flatMap(forms)).limit(FIND_CAP.sheets).select(...SLIM_SHEET).get();
      if (snap.size >= FIND_CAP.sheets) truncated = true;
      const bought = new Set(chunk); add(snap.docs, "listing", d => listed(d.orders, bought));
    }
    if (orders.length > 600) fallback.capped = true;
    // the sheets found through their run's lines, each piece's line read: their listings are written, a few a search
    const fill = [];
    for (const [id, f] of found) {
      if (fill.length >= FIND_CAP.fill) break;
      if (before.has(id) || Array.isArray(f.d.listings) || !(f.d.poolIds || []).length) continue;
      const ids = f.d.poolIds.map(p => legacy.listingOf.get(String(p).replace(/_[^_]*$/, "")));
      if (ids.every(Boolean)) fill.push([id, [...new Set(ids)].slice(0, 500)]);
    }
    const wrote = await Promise.all(fill.map(([id, listings]) => col(SHEETS).doc(id).update({ listings }).then(() => { found.get(id).d.listings = listings; return 1; }, () => 0)));
    fallback.filled = wrote.reduce((n, x) => n + x, 0);
  }
  const filing=await filingRecords([...found.values()].map(f=>f.d));let fi=0;
  for(const f of found.values())f.d=filing[fi++];
  const all = [...found.entries()], isDone = f => Readiness.filed(f.d);
  // one answer's room for all of it, in the order the page needs it: the cards, the completed rows, then the sets
  const budget = answerBudget(); let cut = false;
  const fitting = list => { let n = 0; while (n < list.length && budget.fits(list[n])) n++; if (n < list.length) cut = true; return list.slice(0, n); };
  const open = all.filter(([, f]) => !isDone(f)), { sheets, rest } = await sheetEntries(open.map(([id, f]) => [id, f.d]), budget);
  for (const s of sheets) s.match = [...found.get(s.id).match];
  const rows = fitting(all.filter(([, f]) => isDone(f)).map(([id, f]) => Object.assign(doneSheetRow(id, f.d), { match: [...f.match] })).sort((x, y) => y.at - x.at));
  const setIds = [...new Set(all.map(([, f]) => f.d.setId))].filter(isId).slice(0, 200), read = [];
  for (let i = 0; i < setIds.length; i += 100) for (const d of await db.getAll(...setIds.slice(i, i + 100).map(id => col(SETS).doc(id)), { fieldMask: FIND_SET })) if (d.exists) read.push([d.id, d.data()]);
  const doneSets = read.filter(([, s]) => num(s.laserDoneAt) > 0), members = await doneMembers(doneSets, DONE_MEMBER);
  const sets = fitting(read.filter(([, s]) => !(num(s.laserDoneAt) > 0)).map(([id, s]) => findSetRow(id, s)));
  const setRows = fitting(doneSets.map(([id, s]) => doneSetRow(id, s, members.get(id) || [])).sort((x, y) => y.at - x.at));
  const count = why => all.filter(([, f]) => f.match.has(why)).length;
  return { q, sheets, rows, sets, setRows, matches: { order: count("order"), listing: count("listing") }, fallback, truncated: truncated || cut || rest.length > 0 };
}
/* A set the search found that is not completed, for the Library's Sets view (Sets.libraryGroups and libraryCard): what they
   read, and no more — its orders' held notes but not their lines, its label files but not their payloads. `partial` says
   so: undoing its completion reads the whole record first (setGet). */
const FIND_SET = DONE_SET.concat(["orders", "labels", "labelFiles", "refused", "completionDay", "completedAt", "committedAt", "updatedAt"]);
function findSetRow(id, d) {
  const orders = {}; for (const [rid, o] of Object.entries(d.orders || {})) orders[rid] = o && o.held ? { held: o.held } : {};
  return { setId: d.setId || id, seq: num(d.seq) || null, day: d.day || null, name: d.name || null, runId: d.runId || null, status: d.status || null, sheetIds: d.sheetIds || [], materials: d.materials || [], orders,
    labels: d.labels || null, labelFiles: (d.labelFiles || []).map(f => ({ path: f.path || null, url: f.url || null, sheetId: f.sheetId || null, part: f.part || 1, parts: f.parts || 1, orders: f.orders || [] })),
    refused: d.refused || null, completionDay: d.completionDay || null, completedAt: ms(d.completedAt), committedAt: ms(d.committedAt), updatedAt: ms(d.updatedAt), partial: true };
}
/* ── bridge session log. COST (Oct 2026): it wrote a row per station command to Design_Bridge/{session}/log (and the
   session's document, and swept old sessions later) and nothing read it back; the page no longer sends it. The op stays
   for a page still open from before, and answers as it did without writing anything. Rows already written go with a
   TTL policy on expireAt where one is on, and with the purge and the sandbox wipe (they still clear Design_Bridge). ── */
async function op_bridgeLog(b) {
  const session = str(b.session, 80); if (!/^[\w\-]{6,80}$/.test(session)) return { error: "bad session" };
  return { ok: true, rows: 0 };
}
// ── learned maps: aliases, no-design list, option maps ──
/** Every document of a map, read 500 at a time in document order, as much as fits in one answer and is read within
    ANSWER_MS (truncated says what that left out). Each map used to stop at a count (3,000 aliases, 2,000 option maps,
    1,000 no-design rows) and a map past it lost the rest without a word. */
async function pagedDocs(name, budget) {
  const docs = []; let after = null;
  for (;;) {
    let page = db.collection(name).orderBy(docOrder()).limit(500); if (after) page = page.startAfter(after);
    const snap = await page.get();
    for (const d of snap.docs) { if (!budget.fits([d.id, d.data()])) return { docs, truncated: true }; docs.push(d); after = d.id; }
    if (snap.size < 500) return { docs, truncated: false };
    if (budget.late()) return { docs, truncated: true };
  }
}
/** A map as this request sees it: the shared documents, and in the sandbox `own` too, the sandbox's copy (Sandbox_<name>),
    which only a sandbox answer ever wrote. One answer's room is shared by both. */
async function mapDocs(name) {
  const budget = answerBudget(), shared = await pagedDocs(name, budget);
  if (!PREFIX) return shared;
  const own = await pagedDocs(PREFIX + name, budget);
  return { docs: shared.docs, own: own.docs, truncated: shared.truncated || own.truncated };
}
/** The no-design rows (the shared ones the sandbox did not take off its own list, then the sandbox's own) as plain objects
    with their id; `get` reads a collection (a query, or a transaction's read). */
async function noDesignRows(get) {
  const shared = (await get(db.collection(NODESIGN))).docs.map(d => Object.assign({ id: d.id }, d.data()));
  if (!PREFIX) return shared;
  const own = (await get(db.collection(PREFIX + NODESIGN))).docs.map(d => Object.assign({ id: d.id }, d.data()));
  const hidden = new Set(own.filter(r => r.tombstone).map(r => r.tombstone));
  return shared.filter(r => !hidden.has(r.id)).concat(own.filter(r => !r.tombstone));
}
/* A learned map's signature (cost, 7 Oct 2026): how many documents a collection holds and the stamp of the newest write to
   one, read as an aggregation and one masked document instead of every document. A page that holds the map sends the
   signature it came with (ifSig) and is answered `unchanged` with nothing read but those; a map is written only by the
   ops below, each of which stamps its document (updatedAt; a no-design row createdAt, and a removal changes the count), so a
   change always changes the signature. The signature is taken BEFORE the documents are read: a write that lands meanwhile
   shows as a change the next time. In the sandbox the signature covers the shared collection and the sandbox's own copy. */
const MAP_STAMP = { [ALIASES]: "updatedAt", [OPTMAP]: "updatedAt", [NODESIGN]: "createdAt" };
const stampOf = t => (t && t.seconds != null ? `${t.seconds}.${t.nanoseconds}` : String(ms(t) || 0));
/* (a signature that cannot be taken, for whatever reason, is null: the page is then answered with the whole map, as before) */
async function collSig(name, stamp) {
  try {
    const c = db.collection(name);
    const [n, top] = await Promise.all([c.count().get(), c.orderBy(stamp, "desc").limit(1).select(stamp).get()]);
    return `${n.data().count}:${top.docs.length ? stampOf(top.docs[0].data()[stamp]) : "0"}`;
  } catch (e) { console.warn(`[charmNestLibrary] signature of ${name} not taken:`, (e && e.message) || e); return null; }
}
async function mapSig(name) {
  const shared = await collSig(name, MAP_STAMP[name]); if (!shared || !PREFIX) return shared;
  const own = await collSig(PREFIX + name, MAP_STAMP[name]); return own ? `${shared}~${own}` : null;
}
/* COST (Oct 2026): a map whose signature moved (any aliasPut / optionMapPut / noDesignPut, by anyone) was read whole again by every sorter tab:
   about 3,000 alias, 2,000 option-map and 300 no-design documents. A page now sends what its copy was read with (since: the signature, and `n`,
   how many documents of each collection it read) and is answered with the documents written at or after the signature's stamp (every writer
   stamps it: updatedAt, createdAt for a no-design row), one single-field range query per collection that moved. A removal is in no such read,
   so the count says it: each collection must now hold exactly what the copy read plus what was created since (createTime later than the stamp,
   exact to the nanosecond); anything else (a removal, a create during the copy's read, a store that gives no createTime, more than MAP_SINCE_MAX
   written since) answers null and the caller sends the whole map, as before. In the sandbox both the shared collection and the sandbox's own
   copy are asked, and each changed key is merged from both documents exactly as a whole read merges it (REVLINK, HUGTWIN). */
const MAP_SINCE_MAX = 1000;
const tsOfStamp = t => { const m = /^(\d+)\.(\d+)$/.exec(String(t || "")); return m ? new admin.firestore.Timestamp(+m[1], +m[2]) : String(t) === "0" ? new admin.firestore.Timestamp(0, 0) : null; };
const tsLater = (a, b) => a.seconds > b.seconds || (a.seconds === b.seconds && a.nanoseconds > b.nanoseconds);
async function mapSince(name, b, sig) {
  const s = b.since, cols = PREFIX ? [name, PREFIX + name] : [name];
  if (!sig || !s || typeof s !== "object" || typeof s.sig !== "string" || !Array.isArray(s.n) || s.n.length !== cols.length) return null;
  const was = s.sig.split("~"), now = sig.split("~"); if (was.length !== cols.length || now.length !== cols.length) return null;
  const got = cols.map(() => new Map());
  for (let i = 0; i < cols.length; i++) {
    const known = Math.round(num(s.n[i])), count = Math.round(num(now[i].split(":")[0]));
    if (!(known >= 0)) return null;
    if (was[i] === now[i]) { if (count !== known) return null; continue; }   // (this collection did not move: what the copy read is all of it)
    const at = tsOfStamp(was[i].split(":")[1]); if (!at) return null;
    const snap = await db.collection(cols[i]).where(MAP_STAMP[name], ">=", at).limit(MAP_SINCE_MAX + 1).get();
    if (snap.size > MAP_SINCE_MAX) return null;
    let created = 0;
    for (const d of snap.docs) { if (!d.createTime || d.createTime.seconds == null) return null; if (tsLater(d.createTime, at)) created++; got[i].set(d.id, d.data()); }
    if (count !== known + created) return null;
  }
  return { got, cols, n: now.map(p => Math.round(num(p.split(":")[0]))) };
}
/* the other collection's document of each key that changed in one (the sandbox merges the two): read by key, what is already in hand is not read again */
async function mapCounterparts(m) {
  if (m.cols.length < 2) return;
  for (let i = 0; i < 2; i++) {
    const other = 1 - i, ids = [...m.got[i].keys()].filter(id => !m.got[other].has(id));
    for (let k = 0; k < ids.length; k += 100) for (const sn of await db.getAll(...ids.slice(k, k + 100).map(id => db.collection(m.cols[other]).doc(id)))) m.got[other].set(sn.id, sn.exists ? sn.data() : null);
  }
}
/* The SKU table of each listing a line waits on (the SKU Etsy keeps for each product: charm-nest-orders.js inventorySku). One
   stored table per listing, kept 7 days; Etsy is asked at most once per listing then, 6 listings a request and 60 a day for the
   whole shop, the sandbox included (at most 30 of the 60, and the table it stores is the shop's table: the cache is shared, not
   prefixed). Only a request that says cacheOnly asks Etsy nothing. See _charmNestListingSkus.js for the cost. */
async function op_listingSkus(b = {}) {
  const ids = Array.isArray(b.listingIds) ? b.listingIds : String(b.listingIds || b.listingId || "").split(",");
  const nameIds = Array.isArray(b.nameIds) ? b.nameIds.slice(0, 25) : [];   // (the listings a line needs Etsy's value names for: a table stored without them is asked again once)
  const refreshIds = Array.isArray(b.refreshIds) ? b.refreshIds.slice(0, 25) : [];   // (FALSEHOLD, 19 Oct 2026: the listings whose stored one-SKU table a line showed to be stale: asked of Etsy again when older than ten minutes)
  return require("./_charmNestListingSkus").lookup(ids, { db, nameIds, refreshIds, sandbox: !!PREFIX, cacheOnly: b.cacheOnly === true || b.cacheOnly === "1", fetchInventory: id => require("./_etsyMailEtsy").getListingInventory(id) });
}
// the sandbox's own answer for a listing stands over the shared one's, field by field (its per-SKU answers join the shared ones)
// (a listing's saved pairs of two designs, pairBySku, join the same way)
// REVLINK: a person's pick is written to the shared store in the sandbox too (aliasPut), so a copy the sandbox kept BEFORE that stands only while it is the later write:
// the sandbox's old copy never hides a pick made since (the SKU answers sku / v / huggie, bySku and pairBySku follow the document's own update time)
function aliasMerged(was, mine) {
  if (!mine) return was; if (!was) return mine;
  // (HUGTWIN, 14 Oct 2026: the time of the sandbox copy's ANSWERS is `answeredAt` when listingKindPut carried it, else its update time: a listing-kind write bumps updatedAt and must not make an old answer look newer than a pick)
  const sharedLater = (ms(was.updatedAt) || 0) > (ms(mine.answeredAt) || ms(mine.updatedAt) || 0), a = sharedLater ? mine : was, z = sharedLater ? was : mine;   // (z = the later write of the two)
  const next = Object.assign({}, was, mine, was.bySku || mine.bySku ? { bySku: Object.assign({}, a.bySku, z.bySku) } : {}, was.pairBySku || mine.pairBySku ? { pairBySku: Object.assign({}, a.pairBySku, z.pairBySku) } : {}, was.byVia || mine.byVia ? { byVia: Object.assign({}, a.byVia, z.byVia) } : {});
  if (sharedLater) { for (const k of ["sku", "v", "huggie"]) { if (was[k] !== undefined) next[k] = was[k]; else if (k === "v" && was.sku !== undefined) delete next.v; } }
  return next;
}
async function op_aliasGet(b = {}) {
  const sig = await mapSig(ALIASES); if (sig && b.ifSig === sig) return { unchanged: true, sig };
  // COST (Oct 2026): only what was written since the page's copy, each key merged as a whole read merges it (mapSince); null reads the whole map
  const m = b.since ? await mapSince(ALIASES, b, sig) : null;
  if (m) {
    await mapCounterparts(m);
    const changes = {}; for (const id of new Set([...m.got[0].keys(), ...(m.got[1] ? m.got[1].keys() : [])])) changes[id] = aliasMerged(m.got[0].get(id) || null, m.got[1] ? m.got[1].get(id) || null : null) || null;
    return { since: true, changes, sig, n: m.n };
  }
  const { docs, own = [], truncated } = await mapDocs(ALIASES), out = {};
  docs.forEach(d => { out[d.id] = d.data(); });
  own.forEach(d => { out[d.id] = aliasMerged(out[d.id], d.data()); });
  return Object.assign({ aliases: out, truncated }, sig ? { sig } : {}, !truncated ? { n: PREFIX ? [docs.length, own.length] : [docs.length] } : {});
}
/* "Use this charm": for the listing and the SKU the line came with (fromSku, kept under bySku), so on a listing whose
   variations each have a SKU one variation's answer is never another's; a line with no SKU answers for the listing (sku).
   v: 2 marks the listing's sku as answered this way (charm-nest-orders.js resolveSku). An answer for one SKU leaves v as it
   was: an alias saved before 27 Sep (sku, no v) goes on standing in for its SKU (v: 2 there silently dropped it).
   A charm-only listing's Huggie CHARM SET with no SKU answers for the listing's huggie (huggie), never its necklace (sku). */
/* A pair of TWO designs for the listing and the SKU its lines carry (Paul, 10 Oct 2026: the Tennis Ball / Tennis Racket huggie hoops, one Etsy SKU for the whole listing, "link those charms
   to this listing specifically, one for the left and one for the right"): pair {L, R}, two different master SKUs, kept under pairBySku[fromSku] = { L, R, by, at } (a map, never an array).
   Only this listing and this SKU read it (charm-nest-orders.js pairMembers); both designs must be in the master index now, so a link never names a design that is not there. */
async function putPairAlias(b, lid, from) {
  const p = b.pair && typeof b.pair === "object" ? b.pair : {}, L = String(p.L || "").trim().toUpperCase(), R = String(p.R || "").trim().toUpperCase();
  if (!lid || !from) return { error: "a pair of designs is kept for one listing and the SKU its pieces carry: listingId and fromSku required" };
  if (!Master.isSku(L) || !Master.isSku(R) || L === R) return { error: "pair.L and pair.R are two different master SKUs" };
  for (const k of [L, R]) { const s = await db.collection(Master.INDEX).doc(k).get(); if (!s.exists || !(s.data() || {}).sku) return { error: `${k} is not in the master index` }; }
  const doc = { listingId: lid, by: str(b.by || "operator", 80), title: str(b.title, 200), updatedAt: FV.serverTimestamp(), pairBySku: { [from]: { L, R, by: str(b.by || "operator", 80), at: Date.now() } } };
  // REVLINK: a person's pick is kept in the shared store in the sandbox too, and read back before it is called saved
  const ref = db.collection(ALIASES).doc(lid); await ref.set(doc, { merge: true });
  const got = (((await ref.get()).data() || {}).pairBySku || {})[from];
  if (!got || String(got.L) !== L || String(got.R) !== R) return { error: "the pair was written but could not be read back, so it is not counted as saved: press the choice again", status: 500 };
  return { ok: true, verified: true, kind: "pair", listingId: lid, key: from, sku: L + " + " + R };
}
async function op_aliasPut(b) {
  const lid = str(b.listingId, 30).replace(/\D/g, ""), sku = String(b.sku || "").trim().toUpperCase(), from = String(b.fromSku || "").trim().toUpperCase().slice(0, 120);
  if (b.pair) return putPairAlias(b, lid, from);
  if (!lid || !Master.isSku(sku)) return { error: "listingId and sku required" };
  // REVLINK: a link names a design the library holds now (the page checks it too), never one that is not there
  { const held = await db.collection(Master.INDEX).doc(sku).get(); if (!held.exists || !(held.data() || {}).sku) return { error: `${sku} is not in the master index`, status: 409 }; }
  const doc = { listingId: lid, by: str(b.by || "operator", 80), title: str(b.title, 200), updatedAt: FV.serverTimestamp() };
  const kind = from ? "bySku" : b.huggie === true ? "huggie" : "sku";
  if (from) doc.bySku = { [from]: sku }; else if (b.huggie === true) doc.huggie = sku; else { doc.sku = sku; doc.v = 2; }
  // REVLINK (13 Oct 2026): which PRODUCT of the listing the pick was for ("P"+product id, "O"+option ids), kept as byVia[key] = fromSku, so a new order of that product is found without Etsy's table
  // (charm-nest-orders.js linkedSku). Only beside a SKU answer (bySku) and only for keys of that shape; a map, never an array.
  const viaKeys = from && Array.isArray(b.via) ? [...new Set(b.via.map(k => String(k || "").trim()).filter(k => /^[PO][0-9:|]{1,200}$/.test(k)))].slice(0, 4) : [];
  if (viaKeys.length) doc.byVia = Object.fromEntries(viaKeys.map(k => [k, from]));
  // REVLINK (Paul, 12 Oct 2026): a person's pick is kept in the SHARED store in the sandbox too (Reset and Purge never reach it, production reads it), written once and read back
  // before it is called saved. Asked of the document just written, so the proof is the stored link itself, not the answer of the write.
  const ref = db.collection(ALIASES).doc(lid); await ref.set(doc, { merge: true });
  const back = (await ref.get()).data() || {}, got = kind === "bySku" ? (back.bySku || {})[from] : kind === "huggie" ? back.huggie : back.sku;
  if (String(got || "").toUpperCase() !== sku || viaKeys.some(k => String((back.byVia || {})[k] || "").toUpperCase() !== from)) return { error: "the link was written but could not be read back, so it is not counted as saved: press the choice again", status: 500 };
  return Object.assign({ ok: true, verified: true, kind, listingId: lid, key: from || null, sku }, viaKeys.length ? { via: viaKeys } : {});
}
/* A listing's kind, as a person says it (charm-nest-orders.js addOnOf, 10 Oct 2026: "Huggie Charm + Shipping" is an add-on listing, every order of it a custom order).
   Kept on the listing's own document in the aliases map, Charm_Sku_Aliases/{listing id}.listingKind = { kind, by, at, title, note }, beside the SKU answers
   it never touches, so the page reads it with the aliases it already reads (aliasGet, same signature) and a new add-on listing needs no code change.
   kind: custom, rework, addOnToOrder, chainOnly, other, or "regular" (the listing is none of these: the title wording stops applying to it); empty removes the word.
   In the sandbox it is the sandbox's own copy only. */
const LISTING_KINDS = ["custom", "rework", "addOnToOrder", "chainOnly", "other", "regular"];
async function op_listingKindPut(b = {}) {
  const lid = str(b.listingId, 30).replace(/\D/g, ""); if (!lid) return { error: "listingId required" };
  const kind = b.kind == null || b.kind === "" ? null : String(b.kind);
  if (kind !== null && !LISTING_KINDS.includes(kind)) return { error: `kind must be one of ${LISTING_KINDS.join(", ")}, or empty to remove it` };
  const ref = db.collection(PREFIX + ALIASES).doc(lid);
  // HUGTWIN (14 Oct 2026): this write bumps updatedAt (the maps' signature reads it), which is not the time of any ANSWER the sandbox's own copy holds from before REVLINK (bySku, sku, huggie, pairBySku, byVia).
  // aliasGet decides the later write of a key by that time, so the old answers' time is kept as answeredAt, once: a listing-kind word never makes a stale sandbox answer newer than a person's pick in the shared store.
  const snap = PREFIX || kind === null ? await ref.get() : null, was = snap && snap.exists ? snap.data() || {} : null;   // (production sets a kind with no read, as before)
  const keep = PREFIX && was && !was.answeredAt && was.updatedAt && ["bySku", "sku", "huggie", "pairBySku", "byVia"].some(k => was[k] !== undefined) ? { answeredAt: was.updatedAt } : {};
  if (kind === null) { if (!snap.exists) return { ok: true, listingId: lid, kind: null }; await ref.set(Object.assign({ listingKind: FV.delete(), updatedAt: FV.serverTimestamp() }, keep), { merge: true }); return { ok: true, listingId: lid, kind: null }; }
  await ref.set(Object.assign({ listingId: lid, listingKind: { kind, by: str(b.by || "operator", 80), at: Date.now(), title: str(b.title, 200), note: str(b.note, 200) }, updatedAt: FV.serverTimestamp() }, keep), { merge: true });
  return { ok: true, listingId: lid, kind };
}
async function op_noDesignGet(b = {}) {
  const sig = await mapSig(NODESIGN); if (sig && b.ifSig === sig) return { unchanged: true, sig };
  // COST (Oct 2026): the rows written since the page's copy (mapSince), by row id; null takes a row away (the sandbox's mark del_<id> hides the shared row <id>)
  const m = b.since ? await mapSince(NODESIGN, b, sig) : null;
  if (m) {
    const changes = {}, own = m.got[1], ask = own ? [...m.got[0].keys()].filter(id => !own.has("del_" + id)) : [];
    for (let k = 0; k < ask.length; k += 100) for (const sn of await db.getAll(...ask.slice(k, k + 100).map(id => db.collection(m.cols[1]).doc("del_" + id)))) own.set(sn.id, sn.exists ? sn.data() : null);
    for (const [id, d] of m.got[0]) changes[id] = own && own.get("del_" + id) ? null : Object.assign({ id }, d);
    if (own) for (const [id, d] of own) { if (d && d.tombstone) changes[d.tombstone] = null; else if (d && !/^del_/.test(id)) changes[id] = Object.assign({ id }, d); }
    return { since: true, changes, sig, n: m.n };
  }
  const { docs, own = [], truncated } = await mapDocs(NODESIGN);
  const hidden = new Set(own.map(d => d.data()).filter(r => r.tombstone).map(r => r.tombstone));
  const rows = docs.filter(d => !hidden.has(d.id)).concat(own.filter(d => !d.data().tombstone)).map(d => Object.assign({ id: d.id }, d.data()));
  return Object.assign({ list: { patterns: rows.filter(r => r.pattern).map(r => r.pattern), skus: rows.filter(r => r.sku).map(r => r.sku), rows }, truncated }, sig ? { sig } : {}, !truncated ? { n: PREFIX ? [docs.length, own.length] : [docs.length] } : {});
}
async function op_noDesignPut(b) { const doc = { by: str(b.by || "operator", 80), note: str(b.note, 200), createdAt: FV.serverTimestamp() }; if (b.pattern) { try { new RegExp(String(b.pattern)); } catch (_) { return { error: "bad pattern" }; } doc.pattern = str(b.pattern, 120); } else if (b.sku) doc.sku = String(b.sku).trim().toUpperCase().slice(0, 40); else return { error: "pattern or sku required" }; const ref = await db.collection(PREFIX + NODESIGN).add(doc); return { ok: true, id: ref.id }; }
/* In the sandbox only the sandbox's own row is deleted. A shared row (production's) is never touched from there: the
   sandbox takes it off its own list with a mark in its copy (tombstone: the row's id), which Reset deletes too. */
async function op_noDesignDelete(b) {
  if (!isId(b.id)) return { error: "bad id" };
  if (!PREFIX) { await db.collection(NODESIGN).doc(b.id).delete(); return { ok: true }; }
  const own = db.collection(PREFIX + NODESIGN).doc(b.id);
  if ((await own.get()).exists) { await own.delete(); return { ok: true }; }
  await db.collection(PREFIX + NODESIGN).doc("del_" + b.id).set({ tombstone: b.id, by: str(b.by || "operator", 80), createdAt: FV.serverTimestamp() });
  return { ok: true };
}
// the sandbox's own answer for an option value stands over the shared one's (the listing's other answers are kept)
// REVLINK: except a person's pick of the charm an option gives (field design), which is written to the shared store in the sandbox too: a copy the sandbox kept before stands only while it is the later pick (its `at`)
function optionMerged(was, own) {
  const mine = own.map || {}, next = {}; was = was || {};
  for (const n of new Set([...Object.keys(was), ...Object.keys(mine)])) {
    next[n] = Object.assign({}, was[n], mine[n]);
    for (const v of Object.keys(was[n] || {})) { const w = was[n][v], m = mine[n] && mine[n][v]; if (m && w && w.field === "design" && (+w.at || 0) > (+m.at || 0)) next[n][v] = w; }
  }
  return next;
}
async function op_optionMapGet(b = {}) {
  const sig = await mapSig(OPTMAP); if (sig && b.ifSig === sig) return { unchanged: true, sig };
  // COST (Oct 2026): only what was written since the page's copy, each listing merged as a whole read merges it (mapSince); null reads the whole map
  const m = b.since ? await mapSince(OPTMAP, b, sig) : null;
  if (m) {
    await mapCounterparts(m);
    const changes = {};
    for (const id of new Set([...m.got[0].keys(), ...(m.got[1] ? m.got[1].keys() : [])])) {
      const shared = m.got[0].get(id), own = m.got[1] ? m.got[1].get(id) : null;
      changes[id] = own ? optionMerged(shared ? shared.map || {} : undefined, own) : shared ? shared.map || {} : null;
    }
    return { since: true, changes, sig, n: m.n };
  }
  const { docs, own = [], truncated } = await mapDocs(OPTMAP), out = {};
  docs.forEach(d => { out[d.id] = d.data().map || {}; });
  own.forEach(d => { out[d.id] = optionMerged(out[d.id], d.data()); });
  return Object.assign({ maps: out, truncated }, sig ? { sig } : {}, !truncated ? { n: PREFIX ? [docs.length, own.length] : [docs.length] } : {});
}
async function op_optionMapPut(b) {
  const lid = b.listingId === "*" ? "*" : str(b.listingId, 30).replace(/\D/g, ""); const name = str(b.optionName, 80).toLowerCase().trim(), value = str(b.optionValue, 200).toLowerCase().replace(/\s+/g, " ").trim();
  if (!lid || !name || !value) return { error: "listingId, optionName and optionValue required" };
  const m = b.map || {}; const field = ["form", "size", "chain", "ignore", "design", "count"].includes(m.field) ? m.field : null; if (!field) return { error: "map.field must be form, size, chain, ignore, design or count" };
  // count: how many separate pieces ONE of this product makes in all when the buyer chose this option value ("2 Disc" is 2; 1 = just one piece, not a count), 1 to 12
  const count = field === "count" ? Math.floor(+m.value) : 0;
  if (field === "count" && !(count >= 1 && count <= 12)) return { error: "the count an option gives is a whole number from 1 to 12" };
  // design: the option picks the charm (Zodiac Sign: Pisces), for one listing, a SKU of the master index
  const design = field === "design" ? String(m.value || "").trim().toUpperCase() : "";
  if (field === "design" && (lid === "*" || !Master.isSku(design))) return { error: "the charm an option picks is saved for one listing, as a master SKU" };
  // REVLINK: the charm an option picks is a person's pick of a vector file for a listing: kept in the SHARED store in the sandbox too (Reset never reaches it, production reads it) and read back; the other answers stay the sandbox's own copy
  if (field === "design") { const held = await db.collection(Master.INDEX).doc(design).get(); if (!held.exists || !(held.data() || {}).sku) return { error: `${design} is not in the master index`, status: 409 }; }
  const ref = db.collection((field === "design" ? "" : PREFIX) + OPTMAP).doc(lid); const snap = await ref.get(); const cur = snap.exists ? (snap.data().map || {}) : {};   // (the sandbox's copy starts from its own answers, never from production's)
  cur[name] = cur[name] || {}; cur[name][value] = { field, value: field === "ignore" ? null : field === "count" ? String(count) : design || str(m.value, 80), by: str(b.by || "operator", 80), at: Date.now() };
  await ref.set({ listingId: lid, map: cur, updatedAt: FV.serverTimestamp() }, { merge: true });
  if (field !== "design") return { ok: true };
  const got = ((((await ref.get()).data() || {}).map || {})[name] || {})[value];
  if (!got || got.field !== "design" || String(got.value || "").toUpperCase() !== design) return { error: "the choice was written but could not be read back, so it is not counted as saved: press it again", status: 500 };
  return { ok: true, verified: true, kind: "option", listingId: lid, key: name + "=" + value, sku: design };
}

// ── Custom Orders: a special line (custom, rework, chain only, add-on…) finished by hand ──
/* Review → Custom Orders prints the sorting station's QR sticker for a special line and marks it completed: the line is
   then never pooled and no longer holds its order. One document per order line (its sorter key, "{receipt}_{transaction}"),
   kept with the sticker it printed so it can be printed again after the order has left the pull. Every sorter browser
   reads the same records (customGet). A record is kept for good (Paul, 29 Sep 00:35: "the seal must always remain and
   follow that order forever"): reopening or undoing (customReopen) only sets its state to "open", with who and when in
   its history; its seals (stamps) are never cleared. Sandboxed with the sorter's own records. */
const CUSTOM = "Charm_Custom_Orders";
SANDBOXED.add(CUSTOM);
const CUSTOM_DAYS = 180;
const lineKeyOk = s => /^[\w\-]{3,120}$/.test(String(s || ""));
// the list every sorter reads with its maps carries no stickers (hasLabel says one is kept); one line's record, with its
// sticker, is read by its key when that sticker is printed again. The lists read every field but the sticker (up to 20 KB
// each); a record written before hasLabel was kept is taken to have one (every print hands one), and printing it again
// reads it by its key and says so when there is none.
const CUSTOM_FIELDS = ["key", "receiptId", "transactionId", "sku", "title", "category", "kind", "state", "lastPrintedAt", "lastPrintedBy", "prints", "printedAt", "printedBy", "completedAt", "completedBy", "how", "stamps", "history", "reopenedAt", "reopenedBy", "updatedAtMs", "hasLabel", "review", "release", "cancel", "sheet", "engrave"];   // (ENGDONE, Paul 28 Nov 2026: engrave, the Complete Engraving seal on the Review document)   // (SEALCANCEL, Paul 20 Oct 2026: cancel, the Cancel Order seal on the Review document)
const customRow = (d, withLabel) => { const x = Object.assign({}, d); delete x.updatedAt; if (!withLabel) { x.hasLabel = typeof x.hasLabel === "boolean" ? x.hasLabel : x.label !== undefined ? !!x.label : true; delete x.label; } return x; };
async function op_customGet(b) {
  if (b.key != null) { const key = String(b.key); if (!lineKeyOk(key)) return { error: "bad key" }; const s = await col(CUSTOM).doc(key).get(); return { record: s.exists ? customRow(s.data(), true) : null }; }
  // the lines a sorter has pulled, read by their keys (it polls these every minute): a key with no record was never
  // completed; one reopened says state "open" and keeps its seals; `keys` says how many were read, the first that many asked for
  if (Array.isArray(b.keys)) {
    const keys = [...new Set(b.keys.map(String))].filter(lineKeyOk).slice(0, 1000), records = {};
    for (let i = 0; i < keys.length; i += 100) for (const s of await db.getAll(...keys.slice(i, i + 100).map(k => col(CUSTOM).doc(k)), { fieldMask: CUSTOM_FIELDS })) if (s.exists) records[s.id] = customRow(s.data(), false);
    return { records, keys: keys.length, truncated: new Set(b.keys.map(String)).size > keys.length };
  }
  /* The changes feed (the open Review tab, every 2.5 s: Paul, 5 Oct, "in real time" for a completion made on another
     computer): the records written at or after `since` (this server's clock, milliseconds; the page sends the `at` of its last
     answer less a margin, so a write that committed a moment after another with a later time is not missed), oldest first,
     with no sticker. One query on the one field every write sets (updatedAtMs); nothing is written, and when nothing changed
     the answer is { records: {}, at } and one document read. `more` says the page of CUSTOM_FEED records was full: ask again
     from `last`. `at` is read before the query, so what commits during it is in the next answer's margin. */
  if (b.since != null) {
    const at = Date.now(), from = Math.max(0, Math.min(at, num(b.since)));
    const snap = await col(CUSTOM).where("updatedAtMs", ">=", from).orderBy("updatedAtMs", "asc").limit(CUSTOM_FEED + 1).select(...CUSTOM_FIELDS).get();
    const docs = snap.docs.slice(0, CUSTOM_FEED), records = {}; docs.forEach(d => { records[d.id] = customRow(d.data(), false); });
    return { records, at, more: snap.size > CUSTOM_FEED, last: docs.length ? num(docs[docs.length - 1].data().updatedAtMs) : 0 };
  }
  const at = Date.now(), since = at - Math.max(1, Math.min(CUSTOM_DAYS, b.days == null ? CUSTOM_DAYS : num(b.days))) * 86400000;
  if (b.days == null && !PREFIX) { const kept = await customListKept(at, since); if (kept) return kept; }
  const snap = await col(CUSTOM).where("updatedAtMs", ">=", since).orderBy("updatedAtMs", "desc").limit(1000).select(...CUSTOM_FIELDS).get();
  const records = {}; snap.docs.forEach(d => { records[d.id] = customRow(d.data(), false); });
  if (b.days == null && !PREFIX) customList = { at, rows: new Map(snap.docs.map(d => [d.id, records[d.id]])), born: at };
  return { records, truncated: snap.size >= 1000, at };
}
/* COST (Oct 2026): the whole list above (every sorter tab at load and every 30 minutes, Orders.loadMaps) read up to 1000 records of 180
   days at every call (~600 reads and growing). A warm instance keeps the list it read and tops it up from the changes feed: the records
   written at or after what it held, less CUSTOM_LIST_MARGIN (the same guard as the Review tab's feed: updatedAtMs is this server's clock
   taken BEFORE the write's read and commit, and another instance's clock may differ), then answers exactly what a fresh read would (newest
   first, the 180-day window, the 1000 cap, truncated). A record is never deleted in production (a reopen is a write with a new updatedAtMs),
   so a top-up cannot miss a removal; the sandbox (Reset deletes its records) and a call with its own `days` always read the store. One
   read when nothing changed; a feed page that comes back full, or a list older than CUSTOM_LIST_MAX, is read again whole. */
const CUSTOM_LIST_MARGIN = 60000, CUSTOM_LIST_MAX = 6 * 3600000;
let customList = null;   // { at, rows: Map key → row (no sticker), born }
async function customListKept(at, since) {
  const L = customList;
  if (!L || at - L.born > CUSTOM_LIST_MAX || at < L.at) return null;
  const snap = await col(CUSTOM).where("updatedAtMs", ">=", Math.max(0, L.at - CUSTOM_LIST_MARGIN)).orderBy("updatedAtMs", "asc").limit(CUSTOM_FEED + 1).select(...CUSTOM_FIELDS).get();
  if (snap.size > CUSTOM_FEED || customList !== L) return null;
  snap.docs.forEach(d => { L.rows.set(d.id, customRow(d.data(), false)); });
  const rows = [...L.rows].filter(([, r]) => num(r.updatedAtMs) >= since).sort((a, b) => num(b[1].updatedAtMs) - num(a[1].updatedAtMs) || (a[0] < b[0] ? 1 : a[0] > b[0] ? -1 : 0));
  const top = rows.slice(0, 1000), records = {};
  top.forEach(([k, r]) => { records[k] = r; });
  L.rows = new Map(top); L.at = at;   // (a record past the top 1000 or out of the window can only come back by a write, which the next top-up reads)
  return { records, truncated: rows.length >= 1000, at };
}
const CUSTOM_FEED = 300;
/* Custom designs accepted by Send to Sheet are a different decision from a Custom Order completed by hand.
   The pending record survives a close before pooling; the sent phase and each line's timeline commit together.
   A retry uses the original files, copy mapping, signer and time. It never writes a completion, QR or engraving seal. */
const CUSTOM_SHEET = "Charm_Custom_Sheet";
SANDBOXED.add(CUSTOM_SHEET);
const customSheetKeyOk = key => typeof key === "string" && key.length >= 3 && key.length <= 240 && !/[\x00-\x1f]/.test(key);
const customSheetHash = key => require("crypto").createHash("sha256").update(key).digest("hex");
const customSheetRef = key => col(CUSTOM_SHEET).doc("card-" + customSheetHash(key));
const customSheetLineRef = key => col(CUSTOM_SHEET).doc("line-" + customSheetHash(key));
const customSheetRow = d => { const r = Object.assign({}, d); delete r.updatedAt; delete r.fingerprint; return r; };
/* COST (Oct 2026): every sorter tab asked customSheetGet about once a minute for EVERY pulled line (getAll of line-<hash>, a missing document
   is still a read) and every card key: about 1,400 reads a minute per tab to learn that nothing changed. customSheetPut is the only writer of
   this collection, so it raises ONE revision document in its own transaction: rev = { id (made once, so a Reset that deletes the collection
   never gives back a number a page already holds), n, log: the last CUSTOM_SHEET_LOG puts, each with its card key and its lines }. A page
   sends the revision it last read at (ifRev) with the keys and lines it already asked about at it (heldKeys, heldLines) and only the new
   ones (keys, lineKeys): an unchanged revision reads nothing for the held ones (one read for the revision), a moved one whose puts the log
   still covers re-reads only the cards those puts wrote that touch what the page holds, and anything else reads everything, as before
   (`full`). The revision is read BEFORE the documents: a put that lands meanwhile is in the next answer's log. */
const CUSTOM_SHEET_LOG = 60;
const customSheetRevRef = () => col(CUSTOM_SHEET).doc("rev");
const customSheetRevOf = d => ({ id: d && typeof d.id === "string" ? d.id : "0", n: d ? Math.max(0, Math.round(num(d.n))) : 0, log: d && Array.isArray(d.log) ? d.log : [] });
function customSheetCanonical(v) {
  return JSON.stringify(v, function (_, x) { return x && typeof x === "object" && !Array.isArray(x) ? Object.fromEntries(Object.keys(x).sort().map(k => [k, x[k]])) : x; });
}
function cleanCustomSheet(b) {
  const r = b.record, phase = b.phase || r?.phase;
  if (!r || !customSheetKeyOk(r.ck) || !/^\d{1,30}$/.test(String(r.rid || "")) || !["pending", "sent"].includes(phase)) return null;
  const sent = r.sent, by = str(sent?.by, 80).trim(), at = num(sent?.at), id = str(sent?.id, 600);
  if (!by || !(at > 1e12 && at <= Date.now() + 3600000) || !id || id !== String(sent.id) || !sent.lines || Array.isArray(sent.lines) || typeof sent.lines !== "object") return null;
  if (!Array.isArray(r.files) || !r.files.length || r.files.length > 100) return null;
  const files = [], ids = new Map();
  for (const f of r.files) {
    if (!f || typeof f.id !== "string" || !/^[\w.:-]{1,120}$/.test(f.id) || ids.has(f.id) || !["ai", "dxf"].includes(f.kind) || f.state !== "ready" || !isMetal(f.metal)) return null;
    const qty = num(f.qty), pieces = num(f.pieces);
    if (!Number.isInteger(qty) || qty < 1 || qty > 99 || !Number.isInteger(pieces) || pieces < 1 || pieces > 10000) return null;
    const cloud = f.cloud && typeof f.cloud === "object" ? { path: str(f.cloud.path, 400), url: str(f.cloud.url, 1600) } : null;
    if (!cloud || !((/^charmnest\//.test(cloud.path) && !cloud.path.includes("..")) || /^https:\/\//.test(cloud.url))) return null;
    const file = { id: f.id, name: str(f.name, 200), kind: f.kind, size: Math.max(0, num(f.size)), hash: str(f.hash, 100), cloud,
      metal: str(f.metal, 60), qty, pieces, state: "ready" };
    for (const key of ["wMm", "hMm", "maxPt", "minPt", "maxAreaPt2"]) file[key] = Math.max(0, num(f[key]));
    if (typeof f.thumb === "string" && f.thumb.length <= 60000 && /^data:image\/png;base64,/.test(f.thumb)) file.thumb = f.thumb;
    if (typeof f.units === "string") file.units = str(f.units, 60);
    /* MULTICHARM (25 Nov 2026, Paul: "the users should still be able to manually change the quantity of EACH charm inside the popup modal"): a file of several charms keeps each charm's own count
       (a map "<charm index>": 0..99, never an array inside the files' array), so the card reads the same after a reload and on every computer. A count that is not one is left out. */
    if (pieces > 1 && f.charmQty && typeof f.charmQty === "object" && !Array.isArray(f.charmQty)) {
      const cq = {}; for (const k of Object.keys(f.charmQty).slice(0, 400)) { const i = Number(k), v = f.charmQty[k], n = typeof v === "number" ? v : NaN; if (/^\d{1,5}$/.test(k) && i < pieces && Number.isInteger(n) && n >= 0 && n <= 99) cq[String(i)] = n; }
      if (Object.keys(cq).length) file.charmQty = cq;
    }
    // (CUSTOMBACK, 26 Nov 2026: the charms of the file that have a back drawn above them, by index: their pieces' backs are engraved from it, approved in Design & Engrave)
    if (Array.isArray(f.charmBacks)) { const cb = [...new Set(f.charmBacks.filter(i => Number.isInteger(i) && i >= 0 && i < Math.max(1, pieces)))].slice(0, 400); if (cb.length) file.charmBacks = cb; }
    files.push(file); ids.set(file.id, file);
  }
  const lines = {}, keys = Object.keys(sent.lines);
  if (!keys.length || keys.length > 100) return null;
  let count = 0;
  for (const key of keys) {
    if (!lineKeyOk(key) || orderOfKey(key) !== String(r.rid) || key.length > 80 || !Array.isArray(sent.lines[key])) return null;
    lines[key] = [];
    for (const pc of sent.lines[key]) {
      const f = ids.get(pc?.f), i = pc?.i;
      if (!f || !Number.isInteger(i) || i < 0 || i >= f.pieces || ++count > 10000) return null;
      const copy = { f: f.id, i };
      if (pc.removed) copy.removed = typeof pc.removed === "string" ? str(pc.removed, 120) : true;
      lines[key].push(copy);
    }
  }
  if (!count) return null;
  // (NODUPDROP: replaces, the recorded send of this card a new design takes the place of, when the page reopened the card for it: customSheetPut checks it, it is no part of the decision)
  const replaces = typeof sent.replaces === "string" && sent.replaces && sent.replaces !== id ? str(sent.replaces, 600) : "";
  const doc = { ck: r.ck, rid: String(r.rid), at: num(r.at) > 0 ? num(r.at) : at, phase, files, sent: Object.assign({ id, at, by, lines }, replaces ? { replaces } : {}) };
  if (bytesOf(doc) > 800000) return null;
  return doc;
}
function customSheetEvents(r) {
  return Object.keys(r.sent.lines).map(key => Timeline.clean({ orderId: r.rid, type: "designSent", id: `${key}.${r.sent.at}`, at: r.sent.at, by: r.sent.by, station: "sorter", lineKey: key, transactionId: key.split("_")[1] || "",
    // (MULTICHARM, 25 Nov 2026: a file of several charms says the pieces it makes, each charm its own count)
    text: `Custom design${r.files.length === 1 ? "" : "s"} sent to the sheets by ${r.sent.by}: ${r.files.map(f => `${f.charmQty ? `${f.name}: ${Object.values(f.charmQty).reduce((a, n) => a + n, 0)} pieces` : `${f.name} × ${f.qty}`} → ${METAL_CODE[f.metal] || f.metal}`).join(", ")}`.slice(0, 200),
    data: { decisionId: r.sent.id, card: r.ck, files: r.files.map(f => ({ name: f.name, qty: f.qty, metal: f.metal, pieces: f.pieces })).slice(0, 12), pieces: r.sent.lines[key].length }
  }, { source: "sorter" })).filter(Boolean);
}
/* NODUPDROP (Paul, 28 Nov 2026: "The user added an .ai file to a custom order that was already nested. This duplicated the pieces of this order"; order 4249694385 read 25 pieces where its
   necklace holds 12). A send is recorded here before any of its pieces is made, so this is where a send is held against the pieces its lines ALREADY have, whichever page or computer sends it
   (an older page too): each line's pieces (the pool rows <line>_1 .. <line>_n, n the most copies either send makes: read by id, never a scan) and the sheets they name are read in the same
   transaction and charm-nest-pool-pieces.js dropRule decides, the rule the page reads at the drop. A line whose pieces were made from designs dropped before (custom rows, or a recorded send of
   the line) keeps them while one is on a sheet: the send is refused in words (status 409, refused "nodupdrop", nothing written), never made beside them. With none on a sheet, a send that names
   the send it replaces (sent.replaces: the page reopened that card for its new design) takes its place, same card, every line of it: the record and its lines' claims are the new send's, the
   old design's pieces (on no sheet) are superseded here, in the same commit, so none of them is ever placed, and the send makes the line again from the new design under the same pool ids
   (fewer pieces than before: the copies past the new count stay superseded). A send that names none is refused as before (a retry never changes a recorded send). A line whose pieces are its
   matched charm's (none custom, no send recorded) is replaced in place as before (REVDROP). A record that only describes the pieces already made from it (a send recorded after its pieces,
   the same files and charms copy for copy) is taken as it is. A retry of the same send changes nothing. */
const NODUP_TAKEN = new Set(["abandoned", "superseded"]);
const nodupPath = v => String(v || "").replace(/#fit-.*$/, "");
/** Are these live rows exactly the pieces this record makes for the line (copy n = entry n: its file's path and its charm), nothing more, nothing less? */
function nodupSameAsPieces(doc, key, live) {
  const list = doc.sent.lines[key] || [], files = new Map(doc.files.map(f => [f.id, f])), kept = list.filter(pc => !pc.removed);
  if (!live.length || live.length !== kept.length || live.some(p => p.custom !== true)) return false;
  return live.every(p => { const c = (PoolPieces.parsePoolId(p.poolId) || {}).copy, pc = c ? list[c - 1] : null, f = pc && !pc.removed ? files.get(pc.f) : null;
    return !!f && nodupPath(p.aiPath) === nodupPath(f.cloud && f.cloud.path) && (p.customIndex == null || p.customIndex === "" || +p.customIndex === pc.i); });
}
/** A line's live pieces <key>_1 .. <key>_n, each with the live sheet that lists it (dropRule's pieces), read by id in the transaction. */
async function nodupPieces(tx, key, n) {
  const ids = Array.from({ length: Math.max(1, Math.min(300, n)) }, (_, i) => `${key}_${i + 1}`);
  const got = await txGetAll(tx, ids.map(id => col(POOL).doc(id)));
  const live = got.map((s, i) => (s.exists ? Object.assign({}, s.data(), { poolId: ids[i] }) : null)).filter(p => p && !NODUP_TAKEN.has(String(p.state || "")));
  const sheetIds = [...new Set(live.map(p => String(p.sheetId || "")).filter(isId))].slice(0, 40), sheets = new Map();
  if (sheetIds.length) for (const s of await txGetAll(tx, sheetIds.map(id => col(SHEETS).doc(id)), ["poolIds", "archived", "fileBase", "laserDoneAt", "roseCutAt"])) if (s.exists) sheets.set(s.id, s.data() || {});
  return live.map(p => { const r = sheets.get(String(p.sheetId || "")), on = !!(r && !r.archived && (r.poolIds || []).map(String).includes(p.poolId));
    return { row: p, poolId: p.poolId, custom: p.custom === true, sheet: on ? str(r.fileBase || p.sheetName || p.sheetId, 80) || "its sheet" : "", cut: p.state === "committed" || !!(on && (num(r.laserDoneAt) > 0 || num(r.roseCutAt) > 0)) }; });
}
async function op_customSheetPut(b) {
  const doc = cleanCustomSheet(b); if (!doc) return { error: "valid custom sheet files, signed decision and piece copy mapping required" };
  // Cleanup markers describe what happened to a copy later; its original assignment and signed decision stay fixed.
  const decision = r => ({ ck: r.ck, rid: r.rid, files: r.files, sent: { id: r.sent.id, at: r.sent.at, by: r.sent.by,
    lines: Object.fromEntries(Object.entries(r.sent.lines).map(([key, pcs]) => [key, pcs.map(pc => ({ f: pc.f, i: pc.i }))])) } });
  const fingerprint = customSheetCanonical(decision(doc));
  const ref = customSheetRef(doc.ck), keys = Object.keys(doc.sent.lines), lineRefs = keys.map(customSheetLineRef);
  const out = await db.runTransaction(async tx => {
    const snap = await tx.get(ref), old = snap.exists ? snap.data() : null, same = !!old && customSheetCanonical(decision(old)) === fingerprint;
    const claimed = lineRefs.length ? await tx.getAll(...lineRefs) : [];
    const foreign = claimed.map(s => s.exists && (s.data().ck !== doc.ck || s.data().sendId !== doc.sent.id));
    // NODUPDROP: a new send (not a retry of this one) is held against what its lines already have
    let replacing = false; const extras = [];
    if (!same) {
      const refuse = error => ({ error, status: 409, refused: "nodupdrop" });
      if (claimed.some(s => s.exists && s.data().ck !== doc.ck)) return refuse(`A piece of order ${doc.rid} already belongs to designs sent from another card: reload the page, open the order and look at its pieces before you drop a new design. Nothing was changed.`);
      const oldLines = (old && old.sent && old.sent.lines) || {}, names = !!old && !!doc.sent.replaces && doc.sent.replaces === old.sent.id;
      if (old && Object.keys(oldLines).some(k => !Object.prototype.hasOwnProperty.call(doc.sent.lines, k))) return { error: "These custom designs were already sent with a different decision; reload the original send before retrying", status: 409 };
      for (const [i, key] of keys.entries()) {
        const decided = foreign[i] || Object.prototype.hasOwnProperty.call(oldLines, key), pieces = await nodupPieces(tx, key, Math.max(doc.sent.lines[key].length, (oldLines[key] || []).length));
        if (!decided && !pieces.some(p => p.custom)) continue;   // (its matched charm's pieces, or none: REVDROP, as before)
        if (!decided && nodupSameAsPieces(doc, key, pieces.map(p => p.row))) continue;   // (the record of the pieces already made from it)
        const rule = PoolPieces.dropRule({ rid: doc.rid, decided, pieces });
        if (!rule.ok) return Object.assign(refuse(rule.words), { nodup: { lineKey: key, sheets: rule.sheets, pieces: rule.n, cut: !!rule.cut } });
        if (rule.replace && decided && !names) return { error: "These custom designs were already sent with a different decision; reload the original send before retrying", status: 409 };   // (a retry never changes a recorded send: only a send that names it replaces it)
        if (rule.replace) { replacing = true; for (const p of pieces) extras.push(p.poolId); }   // (every piece of the old design, none on a sheet: none of them is ever placed now; the send makes the line again)
      }
      if ((old || foreign.some(Boolean)) && !replacing) return { error: "These custom designs were already sent with a different decision; reload the original send before retrying", status: 409 };
    }
    const now = Date.now(), phase = !replacing && old?.phase === "sent" ? "sent" : doc.phase, next = Object.assign({}, replacing ? doc : old || doc, { phase });
    let removalChanged = false;
    if (old && !replacing) next.sent = Object.assign({}, old.sent, { lines: Object.fromEntries(Object.entries(old.sent.lines).map(([key, pcs]) => [key, pcs.map((pc, i) => {
      const removed = doc.sent.lines[key][i].removed;
      if (!removed || pc.removed) return pc;
      removalChanged = true; return Object.assign({}, pc, { removed });
    })])) });
    const events = phase === "sent" ? customSheetEvents(next) : [], eventRefs = events.map(e => db.collection(PREFIX + Timeline.COL).doc(e.key));
    const recorded = eventRefs.length ? await tx.getAll(...eventRefs) : [];
    const revRef = customSheetRevRef(), revSnap = await tx.get(revRef);
    // COST (Oct 2026): the revision every page asks with (customSheetGet ifRev) moves with each put that writes the card or claims a line
    if (!old || old.phase !== phase || removalChanged || replacing || claimed.some(s => !s.exists)) {
      const r = customSheetRevOf(revSnap.exists ? revSnap.data() : null), id = r.id !== "0" ? r.id : require("crypto").randomBytes(6).toString("hex"), n = r.n + 1;
      tx.set(revRef, { id, n, log: r.log.concat([{ n, ck: next.ck, lines: Object.keys(next.sent.lines).slice(0, 100) }]).slice(-CUSTOM_SHEET_LOG), updatedAt: FV.serverTimestamp() });
    }
    if (!old || old.phase !== phase || removalChanged || replacing) {
      // (NODUPDROP: a send replaced is kept in the history, who sent it and who replaced it)
      const prior = replacing && old ? (old.history || []).concat([{ phase: "replaced", id: old.sent.id, at: num(old.sent.at), by: str(old.sent.by, 80), replacedAt: now, replacedBy: doc.sent.by, replacedById: doc.sent.id }]) : (old?.history || []);
      next.history = prior.concat((!replacing && old?.phase === "sent") || phase !== "sent" ? [] : [{ phase: "sent", id: next.sent.id, at: next.sent.at, by: next.sent.by }]);
      next.updatedAtMs = now; next.updatedAt = FV.serverTimestamp(); next.fingerprint = fingerprint;
      tx.set(ref, next);
    }
    for (const [i, s] of claimed.entries()) if (!s.exists || foreign[i]) tx.set(lineRefs[i], { ck: next.ck, rid: next.rid, sendId: next.sent.id });
    for (const id of extras) tx.set(col(POOL).doc(id), { state: "superseded", sheetId: null, setId: null, supersededAt: now, supersededBy: str(doc.sent.by, 80), supersededWhy: "a new design replaced it before it was on a sheet", updatedAt: FV.serverTimestamp() }, { merge: true });
    for (const [i, e] of events.entries()) if (!recorded[i].exists) tx.set(eventRefs[i], Object.assign({}, e.doc, { createdAt: FV.serverTimestamp() }));
    if (events.some((e, i) => !recorded[i].exists)) Timeline.touch(tx, db, FV, [next.rid], PREFIX);   // (COST, Oct 2026: the order window's Order_Rev moves with its events)
    return Object.assign({ ok: true, record: customSheetRow(next) }, replacing ? { replaced: old ? old.sent.id : null, superseded: extras } : {});
  });
  // (NODUPDROP: a piece superseded by a replacing send is a pool row written: the placement answers and the feed move with it)
  if (out && out.ok && Array.isArray(out.superseded) && out.superseded.length) { feedOrders(b, [out.superseded]); await bumpPlacementGen("poolUpdate"); }
  return out;
}
/* Older Send to Sheet saved its receipt only in that browser. Recover it from a recorded designSent decision plus
   the exact custom pool copies and uploaded sources, never from a placement, a sheet's date or a screenshot.
   Explicit candidate lines only: no scan of regular orders, no writes, and no inferred copies to put back on a sheet. */
async function legacyCustomSheets(lineKeys, known) {
  const lines = [...new Set(lineKeys.map(String).filter(k => lineKeyOk(k) && orderOfKey(k)))], candidates = lines.filter(k => !Object.values(known).some(r => r.sent?.lines && Object.prototype.hasOwnProperty.call(r.sent.lines, k))).slice(0, 40);
  const records = Object.create(null), events = new Map(), sheets = new Map(), end = Date.now() + 3500;
  let timedOut = false, next = 0;
  async function read(task) {
    const left = end - Date.now(); if (left <= 0) { timedOut = true; return null; }
    let timer;
    try { return await Promise.race([task, new Promise(resolve => { timer = setTimeout(() => { timedOut = true; resolve(null); }, left); })]); }
    catch (_) { return null; } finally { clearTimeout(timer); }
  }
  const timelineFor = rid => {
    if (!events.has(rid)) events.set(rid, read(db.collection(PREFIX + Timeline.COL).where("orderId", "==", rid).where("type", "==", "designSent").limit(101).select("orderId", "type", "lineKey", "at", "by", "source", "station", "data").get()));
    return events.get(rid);
  };
  const sheetFor = id => {
    if (!sheets.has(id)) sheets.set(id, read(db.getAll(col(SHEETS).doc(id), { fieldMask: ["sources", "charms"] })).then(rows => rows?.[0] || null));
    return sheets.get(id);
  };
  async function recover(lineKey) {
    const rid = orderOfKey(lineKey), history = await timelineFor(rid);
    if (!history || history.size > 100 || Date.now() >= end) return;
    const decisions = history.docs.map(d => ({ id: d.id, ...d.data() })).filter(e => e.orderId === rid && e.type === "designSent" && e.lineKey === lineKey && num(e.at) > 1e12 && str(e.by, 80).trim() && (!e.source || e.source === "sorter"));
    if (!decisions.length) return;
    const snap = await read(col(POOL).where("lineKey", "==", lineKey).limit(301).get());
    if (!snap || snap.size > 300 || Date.now() >= end) return;
    const pool = snap.docs.map(d => ({ ...d.data(), poolId: d.id })).filter(p => p.custom === true && String(p.orderId) === rid && p.lineKey === lineKey).sort((a, b) => num(a.copy) - num(b.copy));
    if (!pool.length || pool.some((p, i) => p.copy !== i + 1 || p.poolId !== `${lineKey}_${i + 1}` || !/^charmnest\/(sandbox\/)?custom\//.test(p.aiPath || ""))) return;
    const sheetIds = [...new Set(pool.map(p => p.sheetId).filter(isId))];
    if (sheetIds.length > 40) return;
    const loaded = [];
    for (let i = 0; i < sheetIds.length && Date.now() < end; i += 8) loaded.push(...await Promise.all(sheetIds.slice(i, i + 8).map(sheetFor)));
    if (Date.now() >= end) return;
    const sheetRows = loaded.filter(d => d?.exists).map(d => d.data());
    for (const event of decisions.sort((a, b) => num(b.at) - num(a.at)).slice(0, 10)) {
      const metadata = event.data?.files, count = num(event.data?.pieces);
      if (!Array.isArray(metadata) || !metadata.length || !Number.isInteger(count) || count !== pool.length || pool.some(p => num(p.quantity) !== count)) continue;
      const paths = new Map(), files = [], mapping = [], seenCounts = new Map(); let valid = true, lastFile = -1;
      for (const p of pool) {
        const choices = metadata.map((f, i) => ({ f, i })).filter(({ f }) => f?.name === p.customFile && f.metal === p.material);
        if (choices.length !== 1) { valid = false; break; }
        const { f: original, i: fileNo } = choices[0], pieces = num(original.pieces), qty = num(original.qty);
        if (!Number.isInteger(pieces) || pieces < 1 || pieces > 10000 || !Number.isInteger(qty) || qty < 1 || qty > 99 || fileNo < lastFile || (paths.has(fileNo) && paths.get(fileNo) !== p.aiPath) || files.some(f => f.cloud.path === p.aiPath && f.legacyFileNo !== fileNo)) { valid = false; break; }
        paths.set(fileNo, p.aiPath); lastFile = fileNo;
        const index = (seenCounts.get(fileNo) || 0) % pieces;
        const descriptors = sheetRows.flatMap(sh => Array.isArray(sh.charms) ? sh.charms : []).filter(c => c?.poolId === p.poolId && c.custom === true), descriptor = descriptors[0];
        if (descriptors.some(c => c.aiPath && c.aiPath !== p.aiPath || Number.isInteger(c.index) && c.index !== index)) { valid = false; break; }
        let file = files.find(f => f.legacyFileNo === fileNo);
        if (!file) {
          const source = sheetRows.flatMap(sh => Array.isArray(sh.sources) ? sh.sources : []).find(src => src?.custom === true && src.path === p.aiPath && (!descriptor || src.id === descriptor.sourceId));
          // Resolve its current download URL through the existing output helper when opened; old signed URLs can expire.
          file = { id: "legacy-" + customSheetHash(p.aiPath).slice(0, 24), name: str(original.name, 200), kind: /\.dxf$/i.test(original.name) ? "dxf" : "ai", size: Math.max(0, num(source?.bytes)), hash: str(source?.hash, 100), cloud: { path: p.aiPath, url: "" },
            metal: p.material, qty, pieces, wMm: 0, hMm: 0, maxPt: 0, minPt: 0, maxAreaPt2: 0, state: "ready", legacyFileNo: fileNo };
          files.push(file);
        }
        if (descriptor) { file.maxPt = Math.max(file.maxPt, num(descriptor.widthPt), num(descriptor.heightPt)); file.minPt = Math.max(file.minPt, Math.min(num(descriptor.widthPt), num(descriptor.heightPt))); file.maxAreaPt2 = Math.max(file.maxAreaPt2, num(descriptor.areaPt2)); }
        const pc = { f: file.id, i: index }; if (num(p.removedAt) > 0) pc.removed = str(p.removedReason, 120) || true;
        mapping.push(pc); seenCounts.set(fileNo, (seenCounts.get(fileNo) || 0) + 1);
      }
      if (!valid || files.some(f => (seenCounts.get(f.legacyFileNo) || 0) % f.pieces || (seenCounts.get(f.legacyFileNo) || 0) / f.pieces > f.qty || !isMetal(f.metal))) continue;
      files.forEach(f => { delete f.legacyFileNo; });
      const ck = `legacy-custom:${lineKey}:${num(event.at)}`, sent = { id: event.data?.decisionId || event.id, at: num(event.at), by: str(event.by, 80).trim(), lines: { [lineKey]: mapping } };
      records[ck] = { ck, rid, at: sent.at, phase: "sent", legacy: true, files, sent, history: [{ phase: "sent", id: sent.id, at: sent.at, by: sent.by }] };
      return;
    }
  }
  await Promise.all(Array.from({ length: Math.min(4, candidates.length) }, async () => { while (next < candidates.length && Date.now() < end) await recover(candidates[next++]); }));
  return { records, truncated: timedOut || next < candidates.length || lines.length > 40 };
}
async function op_customSheetGet(b) {
  if (!Array.isArray(b.keys) && !Array.isArray(b.lineKeys) && !Array.isArray(b.legacyLineKeys)) return { error: "known custom card keys or piece keys required" };
  let asked = [...new Set((Array.isArray(b.keys) ? b.keys : []).filter(customSheetKeyOk))], lines = [...new Set((Array.isArray(b.lineKeys) ? b.lineKeys : []).map(String).filter(lineKeyOk))];
  // COST (Oct 2026): the revision (see CUSTOM_SHEET_LOG): what the page held at ifRev is read again only when a put since touched it
  const revDoc = b.ifRev !== undefined || b.wantRev ? customSheetRevOf(await customSheetRevRef().get().then(x => (x.exists ? x.data() : null))) : null;
  let full = false;
  if (revDoc) {
    const heldKeys = [...new Set((Array.isArray(b.heldKeys) ? b.heldKeys : []).filter(customSheetKeyOk))], heldLines = [...new Set((Array.isArray(b.heldLines) ? b.heldLines : []).map(String).filter(lineKeyOk))];
    const m = /^([0-9a-f]{1,32})\.(\d+)$/.exec(String(b.ifRev == null ? "" : b.ifRev)), n0 = m ? +m[2] : -1;
    const covered = m && m[1] === revDoc.id && n0 <= revDoc.n && (n0 === revDoc.n || revDoc.log.some(e => num(e.n) === n0 + 1));
    if (!covered) { full = true; asked = [...new Set(heldKeys.concat(asked))]; lines = [...new Set(heldLines.concat(lines))]; }
    else if (n0 < revDoc.n) {
      const hk = new Set(heldKeys), hl = new Set(heldLines), touched = revDoc.log.filter(e => num(e.n) > n0 && e && customSheetKeyOk(e.ck) && (hk.has(e.ck) || (Array.isArray(e.lines) && e.lines.some(l => hl.has(String(l)))))).map(e => e.ck);
      asked = [...new Set(asked.concat(touched))];
    }
    if (!asked.length && !lines.length && !(Array.isArray(b.legacyLineKeys) && b.legacyLineKeys.length)) return { records: {}, keys: 0, truncated: false, unchanged: !full, full, rev: revDoc.id + "." + revDoc.n };
  }
  const withRev = o => (revDoc ? Object.assign(o, { rev: revDoc.id + "." + revDoc.n, full }) : o);
  const keys = new Set(asked.slice(0, 1000));
  for (let i = 0; i < Math.min(lines.length, 1000); i += 100) {
    const snaps = await db.getAll(...lines.slice(i, Math.min(i + 100, 1000)).map(customSheetLineRef));
    for (const s of snaps) if (s.exists && customSheetKeyOk(s.data().ck)) keys.add(s.data().ck);
  }
  const records = Object.create(null), budget = answerBudget(), list = [...keys].slice(0, 1000); let read = 0;
  for (let i = 0; i < list.length; i += 50) {
    const snaps = await db.getAll(...list.slice(i, i + 50).map(customSheetRef));
    for (const [j, s] of snaps.entries()) {
      const r = s.exists ? customSheetRow(s.data()) : null;
      if (r && !budget.fits(r)) return withRev({ records, keys: read, truncated: true });
      read++; if (r && r.ck === list[i + j]) records[r.ck] = r;
      if (budget.late()) return withRev({ records, keys: read, truncated: read < list.length || keys.size > 1000 || lines.length > 1000 });
    }
  }
  const legacy = Array.isArray(b.legacyLineKeys) ? await legacyCustomSheets(b.legacyLineKeys, records) : null;
  if (legacy) Object.assign(records, legacy.records);
  return withRev({ records, keys: read, truncated: keys.size > 1000 || asked.length > 1000 || lines.length > 1000, ...(legacy ? { legacyTruncated: legacy.truncated } : {}) });
}

/* how: "print" (the QR label was printed, the default) or "button" (Complete Order, 27 Sep: completed with no label
   printed, so no print is counted). Either records who completed it and when (completedAt/completedBy).
   stamps (Paul, 27 Sep 20:09-20:18): one seal per press, in order: { how: "print" | "button", at, by }. Every seal is
   kept (29 Sep: none is ever dropped; the cap only guards the document's size, far past any order's presses).
   The card shows each as a seal of its own (a print seal or a Complete Order seal). A record from before them has its
   seals read from what it kept (the completion, the first and the last print). */
const legacyStamps = c => {
  if (!c) return [];
  const out = [];
  if (c.how === "button" && c.completedAt) out.push({ how: "button", at: +c.completedAt, by: c.completedBy || "" });
  if (c.printedAt) out.push({ how: "print", at: +c.printedAt, by: c.printedBy || "" });
  if (+c.prints > 1 && c.lastPrintedAt && +c.lastPrintedAt !== +c.printedAt) out.push({ how: "print", at: +c.lastPrintedAt, by: c.lastPrintedBy || "" });
  return out.sort((a, b) => a.at - b.at);
};
async function op_customPut(b) {
  const key = String(b.key || ""); if (!lineKeyOk(key)) return { error: "key (the piece's receipt_transaction) required" };
  const label = b.label && typeof b.label === "object" ? b.label : null, labelJson = label ? JSON.stringify(label) : "";
  const now = Date.now(), ref = col(CUSTOM).doc(key), snap = await ref.get(), cur = snap.exists ? snap.data() : null;
  const button = b.how === "button", who = str(b.by || "operator", 80);
  // a mismatched pair's sticker is a Left and a Right page (the label's `pieces`): the seal on the timeline says so (pairs, 9 Oct)
  const ears = label && Array.isArray(label.pieces) ? label.pieces.filter(p => p && (p.side === "L" || p.side === "R")).length : 0;
  const doc = { key, receiptId: str(b.receiptId, 40), transactionId: str(b.transactionId, 40), sku: str(b.sku, 60), title: str(b.title, 200),
    category: str(b.category, 60), kind: str(b.kind, 40), state: "completed", updatedAtMs: now, updatedAt: FV.serverTimestamp() };
  if (!cur || cur.state !== "completed" || !cur.completedAt) Object.assign(doc, { completedAt: now, completedBy: who, how: button ? "button" : "print" });
  if (!button) {
    Object.assign(doc, { lastPrintedAt: now, lastPrintedBy: who, prints: ((cur && +cur.prints) || 0) + 1 });
    if (!cur || !cur.printedAt) Object.assign(doc, { printedAt: now, printedBy: who });
  }
  if (labelJson && labelJson.length <= 20000) doc.label = labelJson;
  doc.hasLabel = !!(doc.label || (cur && cur.label));
  const prev = cur && Array.isArray(cur.stamps) ? cur.stamps : legacyStamps(cur);
  doc.stamps = prev.concat({ how: button ? "button" : "print", at: now, by: who }).slice(-STAMPS_MAX);
  await ref.set(doc, { merge: true });
  revTouch(b, ["c:" + key]);   // COST (Oct 2026): of what the Library reads, this custom order record alone (its timeline is not read there)
  // the new seal on the order's timeline, as the record keeps it (its time is its id: the same seal is one event)
  await stamp(() => ({ orderId: doc.receiptId || orderOfKey(key), type: button ? "sealCompleted" : "sealPrinted", at: now, by: who, station: "sorter", lineKey: key, transactionId: doc.transactionId || key.split("_")[1] || "",
    text: [doc.sku, button ? "Complete Order" : `print ${doc.prints}`, ears ? "Left + Right" : ""].filter(Boolean).join(" · "), data: { how: button ? "button" : "print", prints: doc.prints || (cur && +cur.prints) || 0, completed: !!doc.completedAt, sku: doc.sku, title: str(doc.title, 120), ...(ears ? { pieces: ears } : {}), ...pressedIn(b) }, id: `${key}-${now}` }), "custom seal");
  return { ok: true, record: customRow(Object.assign({}, cur || {}, doc), false) };
}
const STAMPS_MAX = 2000;
/* ── Send to Review (Paul, 12 Oct 2026): a person puts an ORDER into the Review tab by hand, and takes it out again. One document per
   order, "{receiptId}_review", beside the custom-order records (so it travels in the Review tab's 2 s changes feed and the maps' list,
   with no read of its own, and the sandbox keeps its own copy and a reset clears it). It is NOT a completion and carries no seal or
   stamp: state stays "open", kind "reviewMark"; the mark is review {state "open" | "done", markedAt/By, doneAt/By, how "ok" | "pick",
   sku}. Marking an order already marked (and not resolved) and resolving one not marked change nothing (already: true). A mark made
   again after a resolve starts a new cycle; the earlier one is kept in review.earlier. Never writes Etsy.
   RELHOLD (Paul, 18 Oct 2026: the Review card's "Release Hold" replaces Complete Order; "In the Orders tab, that released order's card shows a large, clearly
   visible Release Hold seal with the date/time and the person who released it"): action "release" keeps WHO released the order from Review and WHEN on the
   same document, release { at, by, how, id, earlier? } (the press's seal: how "releaseHold"), beside its mark and never touching it (a document made for it
   alone has no `review`, so it is no mark: nothing reads it as in Review). It rides the same maps' list and changes feed, so every computer's Orders tab
   draws the seal within seconds and after a reload, with no read of its own. The same press (its id) is written once; an earlier release is kept in
   release.earlier (newest first, at most 10). A mark made later keeps the release. ── */
async function op_reviewMarkPut(b) {
  const rid = String(b.rid != null ? b.rid : b.receiptId == null ? "" : b.receiptId).replace(/\D/g, "").slice(0, 30); if (!rid) return { error: "rid (the order's receipt id) required" };
  const action = b.action === "resolve" ? "resolve" : b.action === "mark" ? "mark" : b.action === "release" ? "release" : b.action === "cancel" ? "cancel" : b.action === "uncancel" ? "uncancel" : b.action === "sheet" ? "sheet" : b.action === "engrave" ? "engrave" : ""; if (!action) return { error: "action must be mark, resolve, release, cancel, uncancel, sheet or engrave" };
  const key = rid + "_review", ref = col(CUSTOM).doc(key), now = Date.now(), who = str(b.by || "operator", 80);
  revTouch(b, ["c:" + key]);   // (FEED: the Review feed's records: this one)
  const snap = await ref.get(), cur = snap.exists ? snap.data() : null, rv = cur && cur.review && typeof cur.review === "object" ? cur.review : null, open = !!rv && rv.state === "open";
  if (action === "release") {   // (RELHOLD: who released the order from Review with Release Hold, and when; the mark, if any, is left as it is)
    const was = cur && cur.release && typeof cur.release === "object" ? cur.release : null, id = str(b.id || "", 120);
    if (was && id && was.id === id) return { ok: true, already: true, record: customRow(cur, false) };
    const at = num(b.at) > 0 && num(b.at) <= now + 60000 ? num(b.at) : now;
    const earlier = was ? [Object.assign({}, was)].concat(Array.isArray(was.earlier) ? was.earlier : []).map(e => { const o = Object.assign({}, e); delete o.earlier; return o; }).slice(0, 10) : [];
    const release = Object.assign({ at, by: who, how: str(b.how || "releaseHold", 20), id: id || `releaseHold:${rid}:${at}` }, b.path ? { path: str(b.path, 20) } : {}, earlier.length ? { earlier } : {});
    const doc = cur ? { release, updatedAtMs: now, updatedAt: FV.serverTimestamp() }
      : { key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false, release, updatedAtMs: now, updatedAt: FV.serverTimestamp() };
    await ref.set(doc, { merge: true });
    return { ok: true, record: customRow(Object.assign({}, cur || {}, doc), false) };
  }
  /* SEALCANCEL (Paul, 20 Oct 2026: every action button leaves its seal, kept on the order until its conclusion): action "cancel" keeps WHO cancelled the order with Cancel Order and WHEN,
     exactly as "release" does: cancel { at, by, how: "cancel", id, earlier? } on the same document (the same press, its id, once; an earlier one in cancel.earlier). "uncancel" (Undo of
     that cancel) marks it undone (cancel.undoneAt / undoneBy: nothing deleted), so it no longer shows; release and the mark are never touched. */
  if (action === "cancel") {
    const was = cur && cur.cancel && typeof cur.cancel === "object" ? cur.cancel : null, id = str(b.id || "", 120);
    if (was && id && was.id === id && !(num(was.undoneAt) > 0)) return { ok: true, already: true, record: customRow(cur, false) };
    const at = num(b.at) > 0 && num(b.at) <= now + 60000 ? num(b.at) : now;
    const earlier = was ? [Object.assign({}, was)].concat(Array.isArray(was.earlier) ? was.earlier : []).map(e => { const o = Object.assign({}, e); delete o.earlier; return o; }).slice(0, 10) : [];
    const cancel = Object.assign({ at, by: who, how: "cancel", id: id || `cancel:${rid}:${at}` }, earlier.length ? { earlier } : {});
    const doc = cur ? { cancel, updatedAtMs: now, updatedAt: FV.serverTimestamp() }
      : { key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false, cancel, updatedAtMs: now, updatedAt: FV.serverTimestamp() };
    await ref.set(doc, { merge: true });
    return { ok: true, record: customRow(Object.assign({}, cur || {}, doc), false) };
  }
  /* SEALSHEET (Paul, 20 Oct 2026): action "sheet" keeps who sent the order's designs to the sheets with Send to Sheet and when, exactly as "release" does: sheet { at, by, how: "sheet", id, earlier? }
     on the same document (the same press, its id, once; an earlier send in sheet.earlier). Written by the page only once the send is through; the mark, the release and the cancel are never touched. */
  if (action === "sheet") {
    const was = cur && cur.sheet && typeof cur.sheet === "object" ? cur.sheet : null, id = str(b.id || "", 120);
    if (was && id && was.id === id) return { ok: true, already: true, record: customRow(cur, false) };
    const at = num(b.at) > 0 && num(b.at) <= now + 60000 ? num(b.at) : now;
    const earlier = was ? [Object.assign({}, was)].concat(Array.isArray(was.earlier) ? was.earlier : []).map(e => { const o = Object.assign({}, e); delete o.earlier; return o; }).slice(0, 10) : [];
    const sheet = Object.assign({ at, by: who, how: "sheet", id: id || `sheet:${rid}:${at}` }, earlier.length ? { earlier } : {});
    const doc = cur ? { sheet, updatedAtMs: now, updatedAt: FV.serverTimestamp() }
      : { key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false, sheet, updatedAtMs: now, updatedAt: FV.serverTimestamp() };
    await ref.set(doc, { merge: true });
    return { ok: true, record: customRow(Object.assign({}, cur || {}, doc), false) };
  }
  /* ENGDONE (Paul, 28 Nov 2026: "Users also need to be able to mark as completed any engraving order. Add a new button at the right of each order card called 'Complete Engraving' which will send the engraving order
     to the 'Approved' sub tab"): action "engrave" keeps who pressed Complete Engraving and when, as "sheet" does: engrave { at, by, how: "engraveComplete", kind: "engrave", id } on the same document, once per order
     (an order already completed writes nothing). The page lists the order under Approved from it; the mark, release, cancel and sheet are never touched. */
  if (action === "engrave") {
    const was = cur && cur.engrave && typeof cur.engrave === "object" && num(cur.engrave.at) > 0 && !(num(cur.engrave.undoneAt) > 0) ? cur.engrave : null;
    if (was) return { ok: true, already: true, record: customRow(cur, false) };
    const at = num(b.at) > 0 && num(b.at) <= now + 60000 ? num(b.at) : now;
    const engrave = { at, by: who, how: "engraveComplete", kind: "engrave", id: str(b.id || "", 120) || `engraveComplete:${rid}:${at}` };
    const doc = cur ? { engrave, updatedAtMs: now, updatedAt: FV.serverTimestamp() }
      : { key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false, engrave, updatedAtMs: now, updatedAt: FV.serverTimestamp() };
    await ref.set(doc, { merge: true });
    return { ok: true, record: customRow(Object.assign({}, cur || {}, doc), false) };
  }
  if (action === "uncancel") {
    const was = cur && cur.cancel && typeof cur.cancel === "object" ? cur.cancel : null, id = str(b.id || "", 120);
    if (!was || num(was.undoneAt) > 0 || (id && was.id !== id)) return { ok: true, already: true, record: cur ? customRow(cur, false) : null };
    const doc = { cancel: Object.assign({}, was, { undoneAt: now, undoneBy: who }), updatedAtMs: now, updatedAt: FV.serverTimestamp() };
    await ref.set(doc, { merge: true });
    return { ok: true, record: customRow(Object.assign({}, cur, doc), false) };
  }
  if (action === "resolve") {
    if (!open) return { ok: true, already: true, record: cur ? customRow(cur, false) : null };
    const review = Object.assign({}, rv, { state: "done", doneAt: now, doneBy: who, how: b.how === "pick" ? "pick" : b.how === "ok" ? "ok" : "other" });
    if (b.sku) review.sku = str(b.sku, 60);
    if (b.rowKey) review.rowKey = str(b.rowKey, 120);
    const doc = { review, updatedAtMs: now, updatedAt: FV.serverTimestamp() };
    await ref.set(doc, { merge: true });
    return { ok: true, record: customRow(Object.assign({}, cur, doc), false) };
  }
  if (open) return { ok: true, already: true, record: customRow(cur, false) };
  const earlier = rv ? [Object.assign({}, rv)].concat(Array.isArray(rv.earlier) ? rv.earlier : []).map(e => { const o = Object.assign({}, e); delete o.earlier; return o; }).slice(0, 10) : [];
  const doc = { key, kind: "reviewMark", category: "Review", receiptId: rid, state: "open", hasLabel: false, review: Object.assign({ state: "open", markedAt: now, markedBy: who }, earlier.length ? { earlier } : {}), ...(cur && cur.release ? { release: cur.release } : {}), ...(cur && cur.cancel ? { cancel: cur.cancel } : {}), ...(cur && cur.sheet ? { sheet: cur.sheet } : {}), ...(cur && cur.engrave ? { engrave: cur.engrave } : {}), updatedAtMs: now, updatedAt: FV.serverTimestamp() };   // (RELHOLD: a mark made after a release keeps it)   // (ENGDONE: and a Complete Engraving)
  await ref.set(doc);
  return { ok: true, record: customRow(doc, false) };
}
/* reviewMarkOpen {rids}: which of these orders are in Review now (open marks), one batch get by key, no query. For a gate that must see the cloud's own answer; the page reads its map and needs none. */
async function op_reviewMarkOpen(b) {
  const ids = [...new Set((Array.isArray(b.rids) ? b.rids : []).map(x => String(x == null ? "" : x).replace(/\D/g, "")).filter(Boolean))].slice(0, 500), out = [];
  for (let i = 0; i < ids.length; i += 100) for (const s of await db.getAll(...ids.slice(i, i + 100).map(r => col(CUSTOM).doc(r + "_review")), { fieldMask: ["review", "receiptId"] })) if (s.exists && s.data().review && s.data().review.state === "open") out.push(String(s.data().receiptId || s.id.replace(/_review$/, "")));
  return { rids: out };
}
// where a Complete Order or a Reopen was pressed (the order window, a Review card: the page says so), for its point on
// the order's timeline (Paul, 29 Sep 02:08)
const pressedIn = b => (b && b.from ? { pressedIn: str(b.from, 40) } : {});
/* Reopen or Undo (Paul, 29 Sep 00:35: "the seals can never ever disappear… even though you can reopen an order, the
   seal must always remain and follow that order forever"). The record is never deleted and its seals never cleared: its
   state becomes "open" (the sorter reads the line as not completed), who and when join its history, and the order's
   timeline gets a note (drawn there as a Reopen point of its own, beside the Complete point it never takes away). A record from before the stamps has its seals written out from what it kept, so a
   later completion cannot take them. One already open is left as it is (a retry records nothing again). */
async function op_customReopen(b) {
  const key = String(b.key || ""); if (!lineKeyOk(key)) return { error: "bad key" };
  revTouch(b, ["c:" + key]);   // COST (Oct 2026): of what the Library reads, this custom order record alone
  const ref = col(CUSTOM).doc(key), snap = await ref.get(); if (!snap.exists) return { ok: true, record: null };
  const cur = snap.data(); if (cur.state === "open") return { ok: true, record: customRow(cur, false) };
  const how = b.how === "undo" ? "undo" : "reopen", who = str(b.by || "operator", 80), now = Date.now();
  const doc = { state: "open", reopenedAt: now, reopenedBy: who, updatedAtMs: now, updatedAt: FV.serverTimestamp(),
    history: (Array.isArray(cur.history) ? cur.history : []).concat(Object.assign({ how, at: now, by: who }, b.from ? { from: str(b.from, 40) } : {})).slice(-STAMPS_MAX) };
  if (!Array.isArray(cur.stamps)) doc.stamps = legacyStamps(cur);
  await ref.set(doc, { merge: true });
  const seals = (doc.stamps || cur.stamps || []).length, what = cur.sku || cur.title || "custom piece";
  await stamp(() => ({ orderId: cur.receiptId || orderOfKey(key), type: "note", at: now, by: who, station: "sorter", lineKey: key, transactionId: cur.transactionId || key.split("_")[1] || "",
    text: `Custom order ${how === "undo" ? "completion undone" : "reopened"} by ${who}: ${str(what, 80)} · back to Open (its ${seals === 1 ? "seal stays" : seals + " seals stay"})`,
    data: { reopened: how, seals, sku: cur.sku || "", ...pressedIn(b) }, id: `customReopen-${key}-${now}` }), "custom reopen");
  return { ok: true, record: customRow(Object.assign({}, cur, doc), false) };
}
/* Is a line a custom order? Claude's kept readings (only those read from exactly what the page has now) and a person's
   decisions (_charmNestCustomRead). A reading is shared by production and the sandbox (the sandbox plays the real orders
   under their real numbers); a person's decision is kept per workspace. A new reading is a customRead job (startAgent). */
async function op_customReadGet(b) { return require("./_charmNestCustomRead").lookup(db, b.items, !!PREFIX); }
async function op_customDecide(b) { return require("./_charmNestCustomRead").decide(db, FV, b, !!PREFIX); }

// the leftover sheets (GC3): recordRemnant is the cut's own writer (inside roseRecordCut's transaction, not an op); remnantList / remnantMark are the repository's two ops
// partial sheets (PS3): the setting (config/charmNestPartials, the sandbox has its own) and the metal's regular piece (Charm_Nest_Rev/partialStats: running sums, read by both, written by production cuts only)
const Remnants = require("./_charmNestRemnants")({db,col,FV,sheetLabel,setLabel,revDoc:()=>PREFIX?null:db.collection("Charm_Nest_Rev").doc("remnants"),
  configRef:()=>db.collection("config").doc(PREFIX?"charmNestPartialsSandbox":"charmNestPartials"),statsRef:()=>db.collection("Charm_Nest_Rev").doc("partialStats"),statsWrite:()=>!PREFIX});
const RoseStock = require("./_charmNestRoseStock")({db,col,FV,Readiness,decisionsOfRun,productionReadiness,stamp,sheetLabel,revTouch,recordRemnant:Remnants.recordRemnant,remnantSync:Remnants.sync,fence:tx=>(FENCE?fenceTx(tx):null)});   // (CLOUDDRIVE P7: roseClaim, rosePlan and roseRecordCut read the cloud call's fence first; nothing for a page's)
Remnants.bind(RoseStock);   // (partialClaim / partialRelease go through the stock's own roseClaim / roseRelease: one source of truth for who holds a partial sheet)
/* ── cancelled orders (Paul, 25 Sep 19:05): an order the operator cancels leaves every screen of the sorter, and one
   record of it is kept here as history. The sorter reads the ids to keep such an order out of every later pull.
   Since 28 Sep (A1 · A6) Etsy's own cancels land in the same record (by "Etsy", source "etsy", etsyStatus), written by
   the inbox's receipts mirror; every writer goes through _orderCancel.js, which also stamps the order's timeline. ── */
const CANCELLED = "Charm_Nest_Cancelled";
const OrderCancel = require("./_orderCancel");
const orderIdOf = v => String(v == null ? "" : v).replace(/\D/g, "").slice(0, 30);
/* source: "sorter" (a person cancelled it, the default) or "etsy" (the sorter saw Etsy had cancelled it; the record then
   says by "Etsy" and the person is kept on the timeline event). etsyStatus: Etsy's word, when known. A record already
   there is never lost: see _orderCancel.js (a person's stays over a later Etsy detection, which only adds etsyStatus). */
async function op_cancelPut(b) {
  const id = orderIdOf(b.orderId); if (!id) return { error: "orderId required" };
  feedTouch(["x:" + id, "o:" + id]);   // (FEED: its cancel record and its timeline; the Library's revision moves for it as before, '*')
  const r = b.record && typeof b.record === "object" ? b.record : {}, who = str(b.by || "operator", 80);
  // at: the moment the person pressed Cancel (the page's clock, within the last day), else now (Paul, 29 Sep 00:26)
  const pressed = num(b.at), now = Date.now(), at = pressed > now - 864e5 && pressed <= now + 6e4 ? Math.min(Math.round(pressed), now) : now;
  const rec = OrderCancel.record({ orderId: id, by: who, why: str(b.why, 400), at, buyer: r.buyer, placedAt: r.placedAt, shipBy: r.shipBy, sheets: r.sheets, lines: r.lines,
    source: b.source === "etsy" ? "etsy" : "sorter", etsyStatus: str(b.etsyStatus || r.etsyStatus, 40) });
  const out = await OrderCancel.put(db, FV, rec, { prefix: PREFIX, person: who, detectedBy: "sorter", eventId: str(b.eventId, 80) });
  return out.error ? out : { ok: true, record: out.record, created: out.created, kept: out.kept };
}
/* What was written since a read (wave 4: the orders check read every record each time, AutoCancel its newest 50 every 2
   minutes): `after` is where the last read stopped, the answer's `cursor` where this one did, `more` that a page is left.
   In the order written, by createdAt (every writer sets it; a cancel made again after a restore sets it anew; its own
   single-field index) and then by id, so a batch of the mirror's, all one createdAt, pages through with nothing skipped.
   Not `at`: an Etsy cancel's `at` is when Etsy changed the receipt, often long before its record is written (the sweep).
   A restore deletes its record, which no read of what was written sees: `total` (a count) with the ids lets the reader
   see the collection hold fewer than it knows, and read the whole set again. `track` on a whole read asks for the cursor
   (the newest written, taken first: a record written meanwhile is read next time) and, with idsOnly, the total. */
const cursorOf = d => { const t = d && (d.data() || {}).createdAt; return t && typeof t.seconds === "number" ? { s: t.seconds, n: t.nanoseconds || 0, id: d.id } : null; };
const countOf = () => col(CANCELLED).count().get().then(s => s.data().count);
async function op_cancelList(b) {
  const n = Math.max(1, Math.min(500, Math.round(num(b.limit)) || 200));
  const tidyRec = d => { const x = d.data(); delete x.createdAt; if (!x.source) x.source = x.by === "Etsy" ? "etsy" : "sorter"; return x; };
  /* FC3b (cost): the placement feed asked this (idsOnly, after) every 2.5 s per open tab: a query and a count() (4 to 7 reads) to learn
     that nothing was written. Every writer of a cancel record raises Charm_Nest_Rev/cancel in its own transaction or batch
     (_orderCancel.bump); a page that sends the counter it saw (ifGen) is answered `unchanged` for ONE read when it has not moved. The
     counter is read BEFORE the records, so a record written in between only makes the next ask read again. `wantGen` asks for it with
     the answer (no ifGen yet). Production only (the sandbox answers in full, as before); a counter that cannot be read is no gen. */
  const gen = b.idsOnly && (b.ifGen != null || b.wantGen) && !PREFIX ? await OrderCancel.gen(db, PREFIX) : null;
  if (b.after !== undefined) {
    const a = b.after && typeof b.after === "object" ? b.after : {}, s0 = Math.round(num(a.s)), n0 = Math.round(num(a.n)), id0 = orderIdOf(a.id);
    if (!(s0 > 0) || !(n0 >= 0 && n0 < 1e9) || !id0) return { error: "bad cursor" };
    if (gen != null && b.ifGen != null && Number(b.ifGen) === gen) return { cursor: { s: s0, n: n0, id: id0 }, more: false, ids: [], unchanged: true, gen };
    let q = col(CANCELLED).orderBy("createdAt").orderBy(docOrder()).startAfter(new admin.firestore.Timestamp(s0, n0), id0).limit(n);
    if (b.idsOnly) q = q.select("orderId", "createdAt");
    const [s, total] = await Promise.all([q.get(), b.idsOnly ? countOf() : null]);
    const out = { cursor: (s.size && cursorOf(s.docs[s.size - 1])) || { s: s0, n: n0, id: id0 }, more: s.size >= n };
    if (gen != null) out.gen = gen;
    return b.idsOnly ? Object.assign(out, { ids: s.docs.map(d => d.id), total }) : Object.assign(out, { list: s.docs.map(tidyRec) });
  }
  const top = b.track ? await col(CANCELLED).orderBy("createdAt", "desc").orderBy(docOrder(), "desc").select("createdAt").limit(1).get() : null;
  const track = top ? { cursor: (top.size && cursorOf(top.docs[0])) || { s: 1, n: 0, id: "0" } } : {};
  // (newest first: past 5000 records, now that Etsy's cancels are kept here too, the oldest are the ones left out, never
  //  the order a person cancelled today, which the orders check must keep out of the pull)
  if (b.idsOnly) {
    const [s, total] = await Promise.all([col(CANCELLED).orderBy("at", "desc").select("orderId").limit(5000).get(), top ? countOf() : null]);
    return Object.assign({ ids: s.docs.map(d => d.id), truncated: s.size >= 5000 }, top ? Object.assign(track, { total }) : {}, gen != null ? { gen } : {});
  }
  let cq=col(CANCELLED).orderBy("at",b.direction==='asc'?'asc':'desc');
  const dates=Activity.bounds(b.range);
  if(dates)cq=cq.where('at','>=',Activity.dayStart(dates[0])).where('at','<',Activity.dayStart(Activity.shift(dates[1],1)));
  const s = await cq.limit(n).get();
  // a record from before `source` was kept reads as a person's (or Etsy's, when it says so)
  return Object.assign({ list: s.docs.map(tidyRec), truncated: s.size >= n }, track);
}
/* The one-off sweep (by hand: POST {op:"cancelSweep", dryRun?}): every receipt the inbox's mirror keeps as cancelled
   (EtsyMail_Receipts, one equality query per status) gets its record, for the cancels older than the mirror's watermark.
   Idempotent; answers more:true and `next` when its time ran out: it is called again with cursor: next until more is
   false, each call going on from where the last stopped. An order that would not write still answers 200: it is listed in
   `failures` and kept in the cancel backlog for the mirror's retry. A page that will not read (tried 3 times) answers
   200 too: ok:false, `readError`, the counts so far, and `next` at that page. Production only. */
async function op_cancelSweep(b) {
  if (PREFIX) return { error: "the sweep fills the real orders' cancel records; in the sandbox use sandboxCancel" };
  return OrderCancel.sweep(db, FV, { dryRun: b.dryRun === true || b.dryRun === 1 || b.dryRun === "1", budgetMs: 7000, cursor: b.cursor, docId: docOrder() });
}
/* The sandbox's pretend Etsy cancel ({orderId, etsyStatus?}): the order is cancelled in the Sandbox_ records exactly as
   the mirror would record Etsy's cancel (by "Etsy", source "etsy"), so the sorter's and the stations' handling of it can
   be tried with no real order touched. What was ordered is read from the inbox's mirror of the order when it has one
   (the sandbox plays real orders under their real numbers), else from `record`. Never writes production. */
async function op_sandboxCancel(b) {
  const id = orderIdOf(b.orderId); if (!id) return { error: "orderId required" };
  feedTouch(["x:" + id]);   // (FEED: the sandbox keeps no cancel counter: this name is how its pages hear of it)
  const snap = await db.collection(OrderCancel.RECEIPTS).doc(id).get().catch(() => null);
  const status = str(b.etsyStatus, 40) || "Canceled", now = Date.now();
  const rec = snap && snap.exists ? Object.assign(OrderCancel.fromReceipt(Object.assign({}, snap.data(), { receipt_id: id, status })), { at: now, etsyAt: now })
    : (r => OrderCancel.record({ orderId: id, source: "etsy", at: now, etsyStatus: status, buyer: r.buyer, placedAt: r.placedAt, shipBy: r.shipBy, sheets: r.sheets, lines: r.lines }))(b.record && typeof b.record === "object" ? b.record : {});
  const out = await OrderCancel.put(db, FV, rec, { prefix: "Sandbox_", person: str(b.by, 80), detectedBy: "sandbox" });
  return out.error ? out : { ok: true, sandbox: true, record: out.record, created: out.created, kept: out.kept };
}
/* What became of a cancelled order's pieces, sheet by sheet ({orderId, fates:[{sheet, fate: "removed"|"cut", text}]}): the
   sorter's AutoCancel and its sheet window write it on the record (the Cancelled tab reads it); see _orderCancel.noteFates. */
// (removals: [{ id, at, where, kind, outcome, by, text, lineKey, station }], see _orderCancel.noteRemovals; by: who)
async function op_cancelFates(b) {
  if (FENCE) await fenceCheck();   // (CLOUDDRIVE P7: its writes are _orderCancel's own, by fixed ids; the cloud's call reads its fence first)
  { const id = orderIdOf(b.orderId); if (id) revTouch(b, ["x:" + id]); }
  const out = await OrderCancel.noteFates(db, b.orderId, b.fates, { prefix: PREFIX, by: str(b.by, 80), removals: Array.isArray(b.removals) ? b.removals : [] });
  if (out && out.ok && !out.missing) await cancelSteps(b);
  return out;
}
/* Each fate on the order's timeline as its own step (cancelStep; Paul, 29 Sep 00:26): "On a cut sheet: set aside (GF
   Sheet 2)", "Still on SS Sheet 3: not taken off yet". A removal is the pieces' own `removed` event (poolEvents), so a
   "removed" fate is written only over a step of that sheet already there (it said "still on", it is off now). Ids are
   the cancel's time and the place (Timeline.stepId): the next check or a retry says how the same step stands now. */
async function cancelSteps(b) {
  const id = orderIdOf(b.orderId), fates = (Array.isArray(b.fates) ? b.fates : []).filter(f => f && f.sheet).slice(0, 30);
  if (!id || !fates.length) return 0;
  let cancelAt = num(b.cancelAt);
  if (!(cancelAt > 1e12)) { try { const s = await col(CANCELLED).doc(id).get(); cancelAt = s.exists ? num(s.data().at) : 0; } catch (_) { cancelAt = 0; } }
  if (!(cancelAt > 1e12)) return 0;
  const TL = require("./_orderTimeline"), ev = f => { const st = TL.cancelStepOf(f); return { orderId: id, type: "cancelStep", at: Date.now(), by: str(f.by || b.by, 80), station: "sorter", device: str(b.device, 40), sheet: str(f.sheet, 80), id: TL.stepId(cancelAt, f.sheet), text: st.text, data: { outcome: st.outcome, done: st.done, sheet: str(f.sheet, 80), cancelAt, note: str(f.text, 160) } }; };
  const off = fates.filter(f => f.fate === "removed"), rest = fates.filter(f => f.fate !== "removed");
  if (off.length) {
    try {
      const refs = off.map(f => { const c = TL.clean(ev(f), { prefix: PREFIX }); return c ? db.collection(PREFIX + TL.COL).doc(c.key) : null; });
      const got = await db.getAll(...refs.filter(Boolean));
      const had = new Set(got.filter(d => d.exists).map(d => d.id));
      off.forEach((f, i) => { if (refs[i] && had.has(refs[i].id)) rest.push(f); });
    } catch (e) { console.warn("[charmNestLibrary] cancel steps not read:", e.message || e); }
  }
  return stamp(() => rest.map(ev), "cancel steps");
}
/* ── the order timeline (_orderTimeline.js): the sorter's own events, and the whole timeline of one order ── */
const Timeline = require("./_orderTimeline");
async function op_timelineAdd(b) { if (FENCE) await fenceCheck(); /* (CLOUDDRIVE P7: timeline ids are fixed; the cloud's call reads its fence first) */ feedOrders(b, [(Array.isArray(b.events) ? b.events : [b.events]).map(e => e && orderIdOf(e.orderId))], "o"); return Timeline.add(db, FV, b.events, { prefix: PREFIX, source: "sorter" }); }   // (FEED: o:<order>, the order windows' name)
/** OURSHIPONLY: { orders: [ids] } -> { shipped: { <id>: { at, by, id } } }: the orders a shipping station marked shipped (never what Etsy says). Read only. */
async function op_shippedByUs(b) { return { shipped: await Timeline.shippedByUs(db, Array.isArray(b.orders) ? b.orders : [], PREFIX) }; }
if (typeof NO_GEN_BUMP !== "undefined" && NO_GEN_BUMP.add) NO_GEN_BUMP.add("shippedByUs");
/** SHIPUNDO: { orderId, by } -> { ok, reversed }: a shipping station's shipped mark taken back (kept on the timeline as a note); the order's windows are told (o:<order>). */
async function op_shipUndo(b) { const by = str(b.by, 80); if (!by) return { error: "who reverses it is required" }; const r = await Timeline.unship(db, b.orderId, by, PREFIX); if (r && r.ok) { feedOrders(b, [[r.orderId]], "o"); try { await Timeline.touchNow(db, FV, [r.orderId], PREFIX); } catch (_) { /* the next write moves it */ } } return r; }
async function op_timelineGet(b) { return Timeline.get(db, b.orderId, { prefix: PREFIX, sandboxed: SANDBOXED, derive: b.derive !== false, ifRev: typeof b.ifRev === "string" && Timeline.REV_TOKEN.test(b.ifRev) ? b.ifRev : "", wantRev: b.wantRev === true, verify: b.verify === true, netMs: +b.netMs || 0 }); }   // recorded + derived from the records already kept (COST, Oct 2026: verify / netMs, the Order_Rev shortcut: see _orderTimeline get)
// (full: each whole record, its lines, fates and removals, for an order read long after it left the pull)
async function op_cancelCheck(b) { return Timeline.cancelCheck(db, b.orderIds || b.orderId, { prefix: PREFIX, full: b.full === true }); }
/* (CLOUDTAKEOFF, cloud plan v2 build step 9; DORMANT): the cloud's take-off ops (_charmNestTakeOffOps.js). cloudTakeOff and takeOffJournal are CLOUD_ONLY; the driver sends them only
   while it carries a run and "takeoff" is in Charm_Nest_Open/drive.cloudSteps. takeOffAsk is refused in words while the cloud does no take-offs. poolTakeOff is not changed (P10). */
const TakeOffOps = require("./_charmNestTakeOffOps")({ db, col, FV, txGetAll, sheetLabel, stamp, poolEvents, noteCancelRemovals, revTouch, feedOrders, isId, isPoolId, MANUAL_STALE_MS, POOL_EVENT_FIELDS,
  fenceTx: tx => (FENCE ? fenceTx(tx) : null), fenceRun: () => (FENCE && FENCE.runId) || null, marked: () => MARKED, prefix: () => PREFIX, setEdit: () => SetEdit, drive: () => driveDoc(),
  sharePut: b => op_sharePut(b), cancelFates: b => op_cancelFates(b), names: { POOL, SHEETS, BACK, SETS, RUNS, SHARE: "Charm_Nest_Shared" } });
SANDBOXED.add(TakeOffOps.COLL); Object.assign(OPS_LATE, TakeOffOps.ops); ["takeOffJournal", "takeOffAsk", "takeOffAck", "takeOffGet"].forEach(op => NO_GEN_BUMP.add(op));
/* Restoring a cancelled order deletes its cancel record; the timeline keeps it first: the cancelRestored event carries the
   record (who cancelled it, when and why), so the cancel still shows. Its id is the cancel's own time: once per cancel.
   The whole record (its lines, fates and removals, which the event's 2 KB may not hold) is kept for good in
   Charm_Nest_Cancelled_History/{id}~{at}, in the same batch as the delete: no restore loses it. */
const CANCEL_HISTORY = "Charm_Nest_Cancelled_History";
async function op_cancelRestore(b) {
  const id = orderIdOf(b.orderId); if (!id) return { error: "orderId required" };
  feedTouch(["x:" + id, "o:" + id]);
  const ref = col(CANCELLED).doc(id);
  let rec = null; try { const s = await ref.get(); rec = s.exists ? s.data() : null; } catch (e) { console.warn("[charmNestLibrary] cancel record not read for the timeline:", e.message || e); }
  if (rec) await stamp(() => { const c = cancelCopy(rec); return { orderId: id, type: "cancelRestored", by: str(b.by, 80) || "operator", station: "sorter", sheet: str((c.sheets || []).join(", "), 80),
    text: `Was cancelled${c.by ? " by " + c.by : ""}${c.why ? ": " + c.why : ""}`, data: { cancelled: c }, id: String(num(c.at) || "record") }; }, "cancel restored");
  const batch = db.batch();
  if (rec) batch.set(col(CANCEL_HISTORY).doc(`${id}~${Math.round(num(rec.at)) || Date.now()}`), Object.assign({}, rec, { restoredAt: Date.now(), restoredBy: str(b.by, 80) || "operator" }));
  batch.delete(ref); OrderCancel.bump(batch, db, FV, PREFIX);   // (FC3b: the cancel counter moves with the delete, in this batch: readers of the cancelled list ask after it, see cancelList)
  Timeline.touch(batch, db, FV, [id], PREFIX);   // (COST, Oct 2026: and the order window's Order_Rev: the restore event above moved it BEFORE the delete)
  await batch.commit(); return { ok: true };
}
/** A cancel record small enough for an event's data (≤ 2 KB): long titles are shortened, then dropped, then lines left out. */
function cancelCopy(r) {
  const x = {}; for (const [k, v] of Object.entries(r || {})) if (k !== "createdAt") x[k] = v && typeof v.toMillis === "function" ? v.toMillis() : v;
  const fits = () => JSON.stringify(x).length <= 1900, lines = () => Array.isArray(x.lines);
  if (!fits()) x.why = str(x.why, 300);
  if (!fits() && lines()) x.lines = x.lines.map(l => Object.assign({}, l, { title: str(l && l.title, 40) }));
  if (!fits() && lines()) x.lines = x.lines.map(l => { const o = Object.assign({}, l); delete o.title; return o; });
  if (!fits() && Array.isArray(x.sheets)) x.sheets = x.sheets.slice(0, 6);
  // (the removals, where and how each went, stay before the lines: the whole record is in Charm_Nest_Cancelled_History)
  if (!fits() && Array.isArray(x.removals)) x.removals = x.removals.map(r => ({ where: str(r && r.where, 60), outcome: str(r && r.outcome, 12), at: num(r && r.at) }));
  if (!fits() && Array.isArray(x.fates)) delete x.fates;
  while (!fits() && lines() && x.lines.length) { x.lines.pop(); x.linesLeftOut = (x.linesLeftOut || 0) + 1; }
  while (!fits() && Array.isArray(x.removals) && x.removals.length) { x.removals.pop(); x.removalsLeftOut = (x.removalsLeftOut || 0) + 1; }
  if (!fits()) for (const k of Object.keys(x)) if (!["orderId", "by", "why", "at", "source", "etsyStatus", "etsyAt"].includes(k)) delete x[k];
  return x;
}
const OPS = { ...RoseStock, ...Remnants.ops, nestDebugGet: op_nestDebugGet, laserDone: op_laserDone, laserDoneList: op_laserDoneList, findSheets: op_findSheets, listingPhotos:op_listingPhotos, getShapeGuidance:op_getShapeGuidance, putShapeGuidance:op_putShapeGuidance, laserStatus:op_laserStatus, archiveEmptySheet: op_archiveEmptySheet, sheetPdf: op_sheetPdf, arrivalRecord: op_arrivalRecord, getOrderDays: op_getOrderDays, startAgent: op_startAgent, getAgent: op_getAgent, customReadGet: op_customReadGet, customDecide: op_customDecide, ping: op_ping, lookupCharms: op_lookupCharms, putCharms: op_putCharms, renameCharm: op_renameCharm, listCharms: op_listCharms, putSheet: op_putSheet, sheetLayoutPatch: op_sheetLayoutPatch, manualClaim: op_manualClaim, listSheets: op_listSheets, getSheet: op_getSheet, getMany: op_getMany, changes: op_changes, getChanges: op_changes, backPreview: op_backPreview, deleteSheet: op_deleteSheet, purgeHistory: op_purgeHistory, restoreSheet: op_restoreSheet, putCalibration: op_putCalibration, getCalibration: op_getCalibration, startJob: op_startJob, getJob: op_getJob, stopJob: op_stopJob,
  masterPutIndex: op_masterPutIndex, masterEditorPut: op_masterEditorPut, masterGet: op_masterGet, masterGetMany: op_masterGetMany, masterList: op_masterList, masterPatch: op_masterPatch, masterPutFile: op_masterPutFile, masterListFiles: op_masterListFiles, masterRemoveFile: op_masterRemoveFile, masterRemoveSku: op_masterRemoveSku, masterRemoveSkus: op_masterRemoveSkus, startMaster: op_startMaster,
  jobList: op_jobList, poolPut: op_poolPut, poolUpdate: op_poolUpdate, poolList: op_poolList, poolGet: op_poolGet, backPut: op_backPut, backInvalidate: op_backInvalidate, backRestore: op_backRestore, backList: op_backList, sandboxPut: op_sandboxPut, sandboxPullOrders: op_sandboxPullOrders, sandboxPullLimitSet: op_sandboxPullLimitSet, sandboxStatus: op_sandboxStatus, sandboxReset: op_sandboxReset, sandboxStream: op_sandboxStream,
  setAllocate: op_setAllocate, setUpdate: op_setUpdate, setGet: op_setGet, setList: op_setList, runPut: op_runPut, runArchive: op_runArchive, runGet: op_runGet, runList: op_runList, history: op_history, releaseGet: op_releaseGet, releasePut: op_releasePut, bridgeLog: op_bridgeLog,
  cancelPut: op_cancelPut, cancelList: op_cancelList, cancelRestore: op_cancelRestore, cancelSweep: op_cancelSweep, sandboxCancel: op_sandboxCancel, cancelFates: op_cancelFates, timelineAdd: op_timelineAdd, timelineGet: op_timelineGet, shippedByUs: op_shippedByUs, shipUndo: op_shipUndo, cancelCheck: op_cancelCheck,
  listingSkus: op_listingSkus, aliasGet: op_aliasGet, aliasPut: op_aliasPut, listingKindPut: op_listingKindPut, noDesignGet: op_noDesignGet, noDesignPut: op_noDesignPut, noDesignDelete: op_noDesignDelete, optionMapGet: op_optionMapGet, optionMapPut: op_optionMapPut,
  customSheetGet: op_customSheetGet, customSheetPut: op_customSheetPut, customGet: op_customGet, customPut: op_customPut, reviewMarkPut: op_reviewMarkPut, reviewMarkOpen: op_reviewMarkOpen, customReopen: op_customReopen, customDelete: op_customReopen };
OPS.customPiecePut = op_customPiecePut;
OPS.customPieceList = op_customPieceList;   // CUSTOMORDERS (Paul, 28 Oct 2026): the custom pieces, so each is listed, found and opened as an order
NO_GEN_BUMP.add("customPieceList");   // CUSTOMPOOL (Paul, 28 Oct 2026): a design sent to a sheet becomes its pool rows; an orderless piece is numbered CUSTOM-<yyyymmdd>-<n>
/* ART EDIT (Paul, 27 Oct 2026): one piece's own artwork, kept beside it (op_artPut above). artPut writes the piece's record, its pool row's artEdit stamp and its sheet's filesOwed;
   artGet and artList only read the documents named (they move no counter). */
/** PREPOOLLIST: the artwork edits kept for pieces not pooled yet: { ids: { "<poolId>[~front]": at } } (one read). */
async function op_artPrepoolList() { const s = await col(ART).doc("_prepool").get(); const ids = s.exists && s.data() && s.data().ids && typeof s.data().ids === "object" ? s.data().ids : {}; return { ids }; }
/* CEAUTOSAVE (Paul, 15 Nov 2026: "ensure that everything in the charm editor gets saved onto the cloud as well ... including when I add images and make any and all sorts of changes inside the charm editor"):
   the Charm Editor's open document is kept in the cloud as a DRAFT while it is being edited, one per piece (Charm_Pool_Art_Draft/{poolId}), last writer wins, the document saying who (by) and when (at).
     artDraftPut { poolId, by, baseAt (the piece's saved art stamp the draft started from), draft (base64 of the gzip of JSON { v: 1, faces }, or the object itself) }
     artDraftGet { poolId, full } → { draft: { poolId, by, at, baseAt, n, gz } | null } (data: the base64 gzip, only with full: true)
     artDraftDrop { poolId, by }
   A draft is NOT a saved edit: no pool row, no artEdit stamp, no sheet and no feed key is touched, nothing is un-approved (it is not in NO_GEN_BUMP's way: all three are listed there). A draft up to
   DRAFT.inline gzipped lives in the record (a record is at most 600 KB); a bigger one is a file in Storage (charmnest/[sandbox/]art-draft/<poolId>-<hash>.json.gz, the one it replaces deleted), up to
   ART_BLOB.gz as the picture's file is. */
const DRAFT = { inline: 440000, json: 12000000 };
/* ENGPROOF, Paul 15 Nov 2026: "check the DESIGN editor autosaves": a draft is keyed by a piece's pool id, or by DESIGN-<design id> / DESIGN-NEW-<person> for the Charm Editor opened on a design. */
const isDraftId = s => isPoolId(s) || /^DESIGN-[A-Za-z0-9_-]{2,72}$/.test(String(s || ""));
const artDraftPath = (poolId, key) => (PREFIX ? "charmnest/sandbox/art-draft/" : "charmnest/art-draft/") + poolId + "-" + key + ".json.gz";
async function op_artDraftPut(b) {
  const poolId = str(b.poolId, 80); if (!isDraftId(poolId)) return { error: "bad pool id", status: 400 };
  const by = str(b.by, 80).trim(); if (!by) return { error: "a draft needs the name of the signed-in person who is editing", status: 400 };
  const zlib = require("zlib"); let gz;
  if (b.draft && typeof b.draft === "object") gz = zlib.gzipSync(Buffer.from(JSON.stringify(b.draft), "utf8"));
  else { const raw = String(b.draft == null ? "" : b.draft).replace(/^data:[a-z]+\/[a-z0-9.+-]+;base64,/i, ""); if (raw.length > Math.ceil(ART_BLOB.gz / 3) * 4 + 8) return { error: `the draft is ${Math.ceil(raw.length * 0.75 / 1e6 * 10) / 10} MB gzipped; one piece keeps at most ${ART_BLOB.gz / 1e6} MB`, status: 400 }; gz = Buffer.from(raw, "base64"); }
  if (!gz.length || gz.length > ART_BLOB.gz) return { error: `a draft is at most ${ART_BLOB.gz / 1e6} MB gzipped`, status: 400 };
  let text, j; try { text = zlib.gunzipSync(gz, { maxOutputLength: DRAFT.json }).toString("utf8"); j = JSON.parse(text); } catch (_) { return { error: `the draft is not a gzip of JSON of at most ${DRAFT.json / 1e6} MB`, status: 400 }; }
  if (!j || typeof j !== "object" || Array.isArray(j) || !j.faces || typeof j.faces !== "object" || Array.isArray(j.faces)) return { error: "the draft is { v: 1, faces: { front, back } }", status: 400 };
  const baseAt = Math.max(0, Math.round(num(b.baseAt))), now = Date.now(), ref = col(ART_DRAFT).doc(poolId), old = await ref.get(), was = old.exists ? old.data() || {} : {};
  const rec = { poolId, by, at: now, baseAt, n: text.length, gz: gz.length, updatedAt: FV.serverTimestamp() };
  if (gz.length <= DRAFT.inline) rec.data = gz.toString("base64");
  else {
    const key = require("crypto").createHash("sha256").update(gz).digest("hex").slice(0, 16), f = await designFile(artDraftPath(poolId, key), gz, "application/octet-stream");
    rec.blob = { key, path: f.path, url: f.url };
  }
  await ref.set(rec);   // (the whole record: a draft replaces the one before it)
  if (was.blob && was.blob.path && (!rec.blob || rec.blob.path !== was.blob.path)) { try { await admin.storage().bucket().file(was.blob.path).delete(); } catch (_) { /* a file already gone */ } }
  return { ok: true, poolId, by, at: now, baseAt, n: rec.n, gz: rec.gz, stored: rec.blob ? "file" : "record" };
}
async function op_artDraftGet(b) {
  const poolId = str(b.poolId, 80); if (!isDraftId(poolId)) return { error: "bad pool id", status: 400 };
  const s = await col(ART_DRAFT).doc(poolId).get(); if (!s.exists) return { draft: null };
  const d = s.data() || {}, out = { poolId, by: str(d.by, 80), at: num(d.at), baseAt: num(d.baseAt), n: num(d.n), gz: num(d.gz) };
  if (b.full === true) {
    if (d.data) out.data = String(d.data);
    else if (d.blob && d.blob.path) { try { const [buf] = await admin.storage().bucket().file(d.blob.path).download(); out.data = buf.toString("base64"); } catch (e) { return { error: "the draft's file could not be read: " + ((e && e.message) || e), status: 500 }; } }
  }
  return { draft: out };
}
async function op_artDraftDrop(b) {
  const poolId = str(b.poolId, 80); if (!isDraftId(poolId)) return { error: "bad pool id", status: 400 };
  const by = str(b.by, 80).trim(); if (!by) return { error: "dropping a draft needs the name of the signed-in person", status: 400 };
  const ref = col(ART_DRAFT).doc(poolId), s = await ref.get(); if (!s.exists) return { ok: true, dropped: false };
  const d = s.data() || {}; await ref.delete();
  if (d.blob && d.blob.path) { try { await admin.storage().bucket().file(d.blob.path).delete(); } catch (_) { /* a file already gone */ } }
  return { ok: true, dropped: true, by: str(d.by, 80), at: num(d.at) };
}
Object.assign(OPS, { artDraftPut: op_artDraftPut, artDraftGet: op_artDraftGet, artDraftDrop: op_artDraftDrop }); NO_GEN_BUMP.add("artDraftPut"); NO_GEN_BUMP.add("artDraftGet"); NO_GEN_BUMP.add("artDraftDrop");
Object.assign(OPS, { artPut: op_artPut, artGet: op_artGet, artList: op_artList, artPrepoolList: op_artPrepoolList }); NO_GEN_BUMP.add("artGet"); NO_GEN_BUMP.add("artList"); NO_GEN_BUMP.add("artPrepoolList");
Object.assign(OPS, { traceSrcPut: op_traceSrcPut, traceSrcGet: op_traceSrcGet }); NO_GEN_BUMP.add("traceSrcPut"); NO_GEN_BUMP.add("traceSrcGet");   // TRACESRC (28 Oct 2026): the picture a traced image was made from, in Storage by its own hash (op_traceSrcPut above); no pool row, sheet or Library record is written
{ const X = require("./_charmNestCloudSetOps")({ db, col, FV, fenceTx, isId, str, num, revTouch, liveParts, RUNS, RUN_LIVE, SHEETS, SETS, O: OrderRules, productionReadiness, Readiness, withFullBacks, splitOfSet }); Object.assign(OPS, X.ops); X.noBump.forEach(op => NO_GEN_BUMP.add(op)); X.sandboxed.forEach(c => SANDBOXED.add(c)); }   // CLOUD STEP 10 (cloud plan v2 build steps 10a/10b, DORMANT: no page sends these; the cloud only from its checkpoint, labels and green-line units): the assembly's and green line's memory, labelsAsk, roseCutAsk, setReadiness, runLinesRetire
/* ── (CLOUDALL S4, Paul 13 Nov 2026: "Small lists ... the activity log" -> every computer's activity lines are kept in the cloud and every computer shows them) ──
   activityPut { rows: [{ t, kind, text }], dev, by }: one document per batch (at most 60 lines), kept three days. activityGet { since }: the batches written after since (at most six hours
   back, 60 batches), oldest first. Neither writes anything a placement answer is made from (NO_GEN_BUMP). */
const ACTIVITY = "Charm_Nest_Activity"; SANDBOXED.add(ACTIVITY);
async function op_activityPut(b) {
  const rows = (Array.isArray(b.rows) ? b.rows : []).slice(0, 60).map(r => ({ t: num(r && r.t) || Date.now(), kind: str(r && r.kind, 30) || "", text: str(r && r.text, 300) || "" })).filter(r => r.text);
  if (!rows.length) return { ok: true, n: 0 };
  const at = Date.now();
  await col(ACTIVITY).add({ at, dev: str(b.dev, 40) || "", by: str(b.by, 80) || "", rows: JSON.stringify(rows), expireAt: new Date(at + 3 * 86400000) });
  return { ok: true, n: rows.length, at };
}
async function op_activityGet(b) {
  const since = Math.max(num(b.since) || 0, Date.now() - 6 * 3600000);
  const q = await col(ACTIVITY).where("at", ">", since).orderBy("at").limit(60).get();
  return { batches: q.docs.map(d => { const x = d.data() || {}; let rows = []; try { rows = JSON.parse(x.rows || "[]"); } catch (_) { rows = []; } return { at: x.at, dev: x.dev || "", by: x.by || "", rows }; }), checkedAt: Date.now() };
}
OPS.activityPut = op_activityPut; OPS.activityGet = op_activityGet; NO_GEN_BUMP.add("activityPut"); NO_GEN_BUMP.add("activityGet");
/* ── (DRIFT, Paul 18 Nov 2026: "Make computers report how far behind the cloud they are ... see in one list which computer is behind") ──
   sheetRevsGet { runId } → { sheets: [{ id, rev, ch, d, cut, fb, set, upd }], at }: the run's sheets, only the few fields a computer needs to know whether the copy it holds is the cloud's (rev = the layout revision, ch = pieces, d = draft, cut = cut or sent,
   fb = file name, set = set id, upd = update time). One read of each sheet of the run, no feed name, nothing written.
   computerReport { dev, by, report } → { ok }: what ONE computer found when it compared its sheets with those: one small document per computer (Charm_Nest_Computers/<dev>, kept seven days); computerList → { computers, at }: every
   computer that reported, newest first, with how long ago. None of them writes anything a placement answer is made from or names a key on the changes feed (NO_GEN_BUMP; nothing calls revTouch), so no computer reads anything because of them. */
const COMPUTERS = "Charm_Nest_Computers";   // (not a sandboxed family: the sandbox neither asks nor reports (charm-nest-drift.js), and the sandbox reset has nothing of it to wipe)
async function op_sheetRevsGet(b) {
  const runId = str(b.runId, 80); if (!isId(runId)) return { error: "bad run" };
  const snap = await col(SHEETS).where("runId", "==", runId).select("layoutRev", "charmCount", "draft", "archived", "roseCutAt", "laserDoneAt", "fileBase", "setId", "updatedAt", "sheetIndex", "setSeq", "page", "solidIncluded").limit(600).get();
  const sheets = [];
  // (SHEETNAMES, Paul 20 Nov 2026: the Gold Filled sheets read other names on Michelle's computer: si / sq / pg / si0 are what a sheet's name is made of (charm-nest-sheet-name.js), so a computer can take them from the record)
  for (const d of snap.docs) { const x = d.data() || {}; if (x.archived) continue; sheets.push({ id: d.id, rev: num(x.layoutRev), ch: num(x.charmCount), d: x.draft ? 1 : 0, cut: num(x.roseCutAt) || num(x.laserDoneAt) ? 1 : 0, fb: str(x.fileBase, 120), set: str(x.setId, 80), upd: ms(x.updatedAt) || 0, si: num(x.sheetIndex) || 0, sq: num(x.setSeq) || 0, pg: num(x.page) || 0, so: x.solidIncluded === false ? 0 : 1 }); }
  return { sheets, at: Date.now() };
}
async function op_computerReport(b) {
  const dev = str(b.dev, 60); if (!/^d[0-9a-z]{4,14}$/.test(dev)) return { error: "bad computer" };
  const r = b.report && typeof b.report === "object" ? b.report : {}, n = v => Math.max(0, Math.min(1000000, Math.round(num(v)))), ids = a => (Array.isArray(a) ? a : []).slice(0, 40).map(x => str(x, 90)).filter(Boolean), at = Date.now();
  const rec = { dev, by: str(b.by, 80), station: str(r.station, 60), role: ["carrier", "follower"].includes(r.role) ? r.role : "none", runId: str(r.runId, 80), build: str(r.build, 80), at,
    checked: n(r.checked), backWaitN: n(r.backWaitN), backWaitMin: n(r.backWaitMin), behindN: n(r.behindN), behind: ids(r.behind), stillN: n(r.stillN), still: ids(r.still), healed: ids(r.healed), unverifiedN: n(r.unverifiedN), missingN: n(r.missingN), extraN: n(r.extraN), inHandN: n(r.inHandN), rebuilt: n(r.rebuilt), misnamedN: n(r.misnamedN), misnamed: ids(r.misnamed), renamed: n(r.renamed),
    mode: ["on", "report", "off"].includes(r.mode) ? r.mode : "on", feed: ["push", "polling"].includes(r.feed) ? r.feed : "", freezeMs: n(r.freezeMs), freezes: n(r.freezes), heapMB: n(r.heapMB), idleS: n(r.idleS), error: str(r.error, 160), note: str(r.note, 100), rv: str(r.rv, 160), cmp: str(r.cmp, 300), screen: str(r.screen, 8000), lines: n(r.lines), keysHash: str(r.keysHash, 40), rvOpen: ids(r.rvOpen), expireAt: new Date(at + 7 * 86400000) };
  if (r.drive != null) rec.drive = str(r.drive, 60);   // (CLOUDDRIVE build step 15: what this page can do for the cloud, charm-nest-drive.js caps(): "Cloud carries" needs "viewer" on every computer seen in a day)
  await col(COMPUTERS).doc(dev).set(rec);
  return { ok: true, at };
}
async function op_computerList() {
  const q = await col(COMPUTERS).limit(60).get(), now = Date.now();
  const computers = q.docs.map(d => { const x = d.data() || {}; delete x.expireAt; return { ...x, ageS: Math.max(0, Math.round((now - (num(x.at) || 0)) / 1000)) }; }).sort((a, b) => a.ageS - b.ageS);
  // (SCREENCHECK, Paul 20 Nov 2026: "you have access to the computers ... look at it yourself"): each computer's screen against the cloud's own Review (Charm_World/review): the same numbers, or which differ
  let cloud = null;
  let lib = null; try { const sm = PREFIX ? null : await db.collection("Charm_World").doc("summary").get(); lib = sm && sm.exists ? (sm.data() || {}).library || null : null; } catch (_) { lib = null; }
  try { const rs = PREFIX ? null : await db.collection("Charm_World").doc("review").get(); const c = rs && rs.exists ? (rs.data() || {}).counts || {} : null;
    if (c) { const chips = (src, custom) => { const o = {}; for (const k of ["customOrder", "needResolution", "blockedSku", "missingSize", "oversize", "fontMissing", "engraveWords", "notRepresentable", "flipFailed", "placement", "heldOrder"]) { const v = k === "customOrder" && custom != null ? custom : src[k]; if (v) o[k] = v; } return o; };
      cloud = { reviewBadge: num(c.reviewOrders), designBadge: c.designOrders == null ? null : num(c.designOrders), open: num(c.openCount), resolved: num(c.resolved), openChips: chips(c, num(c.customOrders)), doneChips: chips(c.resolvedChips || {}, null),
        flow: c.flow || null, engraveOrders: c.engraveOrders == null ? null : num(c.engraveOrders), library: lib ? { sheets: num(lib.sheets), charms: num(lib.charms) } : null }; } } catch (_) { cloud = null; }
  if (cloud) for (const x of computers) {
    let sc = null; try { sc = x.screen ? JSON.parse(x.screen) : null; } catch (_) { sc = null; }
    if (!sc) continue;
    const diff = []; for (const k of ["reviewBadge", "designBadge", "open", "resolved"]) if (sc[k] != null && cloud[k] != null && +sc[k] !== +cloud[k]) diff.push(`${k} ${sc[k]} (cloud ${cloud[k]})`);
    for (const [kind, want] of [["openChips", cloud.openChips], ["doneChips", cloud.doneChips]]) { const have = sc[kind] || {}; for (const k of new Set(Object.keys(want).concat(Object.keys(have)))) if ((+have[k] || 0) !== (+want[k] || 0)) diff.push(`${kind === "openChips" ? "Open" : "Resolved"} ${k} ${+have[k] || 0} (cloud ${+want[k] || 0})`); }
    // (every tab: the rail's steps, the Design & Engrave tab's orders, the Library's totals)
    if (cloud.flow && sc.flow) for (const k of Object.keys(cloud.flow)) if ((+sc.flow[k] || 0) !== (+cloud.flow[k] || 0)) diff.push(`rail ${k} ${+sc.flow[k] || 0} (cloud ${+cloud.flow[k] || 0})`);
    // (the cloud counts the orders whose engraving it holds; an order listed only for a monogram to approve is the custom card's design: the screen says how many, and they are left out here)
    if (cloud.engraveOrders != null && sc.engrave && sc.engrave.orders != null) { const mono = +sc.engrave.monoOnly || 0, eo = +sc.engrave.orders - mono; if (eo !== cloud.engraveOrders) diff.push(`Design & Engrave orders with engraving ${eo} (cloud ${cloud.engraveOrders})${mono ? `, and ${mono} monogram order${mono === 1 ? "" : "s"}` : ""}`); }
    if (cloud.library && sc.library) for (const k of ["sheets", "charms"]) if (sc.library[k] != null && +sc.library[k] !== cloud.library[k]) diff.push(`Library ${k} ${sc.library[k]} (cloud ${cloud.library[k]})`);
    x.screenSame = !diff.length; x.screenDiff = diff.slice(0, 24);
  }
  // (what the cloud does not count itself, the screens are compared with each other: every computer seen in the last 10 minutes, each field that is not the same on all of them)
  try {
    const recent = computers.filter(x => x.ageS < 600 && x.screen).map(x => { let sc = null; try { sc = JSON.parse(x.screen); } catch (_) { sc = null; } return sc ? { x, sc } : null; }).filter(Boolean);
    const flat = (o, pre, out) => { for (const [k, v] of Object.entries(o || {})) { if (v && typeof v === "object" && !Array.isArray(v)) flat(v, pre + k + ".", out); else out[pre + k] = v; } return out; };
    const fl = recent.map(e => flat(e.sc, "", {})), keys = new Set(fl.flatMap(f => Object.keys(f))), apart = [];
    // (what a person happens to be looking at is no difference: the tab shown, how long ago a list was drawn, and the Library's painted list on a computer whose Library was never drawn)
    const skipK = k => /(^|\.)agoS$/.test(k) || k === "painted.tab", drawn = (f, k) => !/^painted\.lib\./.test(k) || +f["painted.lib.n"] > 0;
    for (const k of keys) { if (skipK(k)) continue; const idx = fl.map((f, i) => i).filter(i => drawn(fl[i], k)); if (idx.length < 2) continue; const vals = idx.map(i => (k in fl[i] ? JSON.stringify(fl[i][k]) : "—")); if (new Set(vals).size > 1) apart.push(k + ": " + idx.map((i, j) => `${recent[i].x.by || recent[i].x.dev} ${vals[j]}`).join(" / ")); }
    for (const e of recent) e.x.screensApart = apart.slice(0, 30);
  } catch (_) { /* the comparison with the cloud stands */ }
  return { computers, at: now, cloudScreen: cloud };
}
OPS.sheetRevsGet = op_sheetRevsGet; OPS.computerReport = op_computerReport; OPS.computerList = op_computerList; ["sheetRevsGet", "computerReport", "computerList"].forEach(op => NO_GEN_BUMP.add(op));
/* ETSYSTOP (Paul, 20 Nov 2026: "Once a 429 is reached the application must stop all work related to Etsy" … "a manual reset somewhere in the
   settings … I should be able to select this on my computer and then all the other computers should comply through the cloud"): the shop's one
   Etsy switch (_etsyStop.js, EtsyApi_Config/stop). etsyStopGet → the switch; etsyResume { by } → turns it off for every function, station and computer. */
async function op_etsyStopGet(b) { return { ok: true, ...(await EtsyStop.state(true)), ...(b && b.gate ? { gate: await EtsyStop.recent() } : {}) }; }   // (ETSYGATE: gate: true, the last calls that went to Etsy, when and by which function)
async function op_etsyResume(b) {
  const by = str(b.by, 80) || "someone"; const st = await EtsyStop.resume(by); console.warn(`[charmNestLibrary] Resume Etsy pressed by ${by}`);
  // PHOTOPAUSE (Paul, 20 Nov 2026, "Yes, lift it"): the listing photos' block goes with the Resume (_etsyImageCache.js; the pauses set before it are ignored there too)
  try { await require("./_etsyImageCache").liftBlock(); } catch (e) { console.warn("[charmNestLibrary] the photo block could not be lifted:", e && e.message); }
  return { ok: true, ...st };
}
// (Paul, 20 Nov 2026: "I want you to stop it now. Don't wait."): Stop Etsy, a person's press, turns the same switch on at once, as a 429 does
async function op_etsyStopNow(b) { const by = str(b.by, 80) || "someone"; const st = await EtsyStop.stop({ fn: "Stop Etsy", path: "", detail: `Stopped by ${by} in Settings` }); console.warn(`[charmNestLibrary] Stop Etsy pressed by ${by}`); return { ok: true, ...st }; }
/* KEEPINSET (Paul, 20 Nov 2026: "put the sheets back where it's set and reverse all the damage on all computers" … "Back in the set"): the owner's own exception to the partial-sheet
   rule for ONE sheet that the set still lists: the sheet is a member again (draft false, its set, number and index), and keepInSet makes every rule and every later save keep it there.
   { id, setId, by } → { ok, sheet }. Refused unless the set lists the sheet, the set is not committed, and the sheet is not archived or cut. */
async function op_sheetKeepInSet(b) {
  if (!isId(b.id) || !isId(b.setId)) return { error: "bad sheet or set id" };
  const by = str(b.by, 80).trim(); if (!by) return { error: "Say who made this change", status: 400 };
  revTouch(b, ["s:" + b.id]);
  const out = await db.runTransaction(async tx => {
    const ref = col(SHEETS).doc(b.id), sref = col(SETS).doc(b.setId), [sn, st] = await Promise.all([tx.get(ref), tx.get(sref)]);
    if (!sn.exists) return { error: "There is no such sheet", status: 404 };
    if (!st.exists) return { error: "There is no such set", status: 404 };
    const sh = sn.data(), set = st.data();
    if (sh.archived) return { error: "That sheet was archived", status: 409 };
    if (num(sh.laserDoneAt) > 0) return { error: "That sheet was cut", status: 409 };
    if (!(set.sheetIds || []).includes(b.id)) return { error: "The set does not list this sheet", status: 409 };
    if (SetEdit.committedSet(set)) return { error: "That set was committed", status: 409 };
    const at = Date.now(), patch = { draft: false, setId: b.setId, setSeq: num(set.seq) || sh.setSeq || null, keepInSet: { setId: b.setId, by, at }, updatedAt: FV.serverTimestamp() };
    tx.set(ref, patch, { merge: true });
    return { ok: true, sheet: { id: b.id, draft: false, setId: b.setId, setSeq: patch.setSeq, sheetIndex: sh.sheetIndex || null, keepInSet: patch.keepInSet } };
  });
  return out;
}
OPS.sheetKeepInSet = op_sheetKeepInSet;
OPS.etsyStopGet = op_etsyStopGet; OPS.etsyResume = op_etsyResume; OPS.etsyStopNow = op_etsyStopNow; ["etsyStopGet", "etsyResume", "etsyStopNow"].forEach(op => NO_GEN_BUMP.add(op));
/* ── CLOUDWORLD (Paul, 20 Nov 2026: "Everything that was production related was supposed to be in the cloud ... Only the cloud can decide"; CLOUD-MIGRATION-EXECUTION.md
   phases 1-2). The open order lines, read ONCE by the server (_charmNestWorld.js, built by charmNestWorld-background every 2 minutes and on worldBuild), and the
   Review built from them. Production only for now.
     worldGet { lines?, sinceAt?, cursor? }   the summary (counts, states, the open keys' hash, when), the Review (cards and counts) and the lease; with `lines`,
                                              the line records: all of them (paged, `next`), or those written after sinceAt (the world's own `at`)
     worldBuild { by, sweep? }                build now (a build already running builds again when it ends)                                               ── */
const WORLD_COLL = "Charm_World", WORLD_LINES = "Charm_World_Lines";
async function op_worldGet(b) {
  if (PREFIX) return { error: "the cloud world is production only for now" };
  const [sum, rev, lease] = await db.getAll(db.collection(WORLD_COLL).doc("summary"), db.collection(WORLD_COLL).doc("review"), db.collection(WORLD_COLL).doc("lease"));
  const summary = sum.exists ? Object.assign({}, sum.data()) : null; if (summary) delete summary.sigs;
  const W = require("./_charmNestWorld");
  const out = { summary, review: rev.exists ? W.reviewOf(rev.data()) : null, lease: lease.exists ? (({ state, at, startedAt, endedAt, error, by, again }) => ({ state, at, startedAt, endedAt, error, by, again }))(lease.data()) : null, now: Date.now() };
  if (!b.lines) return out;
  const lines = [], since = num(b.sinceAt);
  // (changes: by the time each record was written, then its id: many records share a build's time, so the cursor is "at|id" and none is skipped)
  const docId = admin.firestore.FieldPath.documentId();
  let q = since > 0 ? db.collection(WORLD_LINES).where("at", ">", since).orderBy("at").orderBy(docId) : db.collection(WORLD_LINES).orderBy(docId);
  if (since <= 0 && b.cursor) q = q.startAfter(str(b.cursor, 80));
  if (since > 0 && b.cursor) { const [ca, ci] = String(b.cursor).split("|"); q = q.startAfter(num(ca), str(ci, 80)); }
  const whole = b.whole === true && PACK, part = whole ? 20000 : 1500, snap = await q.limit(part).get(), cap = whole ? Infinity : Math.max(2000, Math.min(ANSWER_BYTES, num(b.maxBytes) || ANSWER_BYTES));   // (whole: FASTOPEN; maxBytes: a smaller page, for the tests)
  let used = 0, next = null;
  // (next: the last record this answer holds, so the next page starts right after it: none skipped)
  let lastId = null, lastAt = null;
  for (const d of snap.docs) { const x = d.data(), n = String(x.data || "").length + 200; if (lines.length && used + n > cap) { next = since > 0 ? lastAt + "|" + lastId : lastId; break; } lastId = d.id; lastAt = x.at; if (since <= 0 && x.gone) continue; lines.push(W.lineOf(x)); used += n; }
  if (!next && snap.size === part) { const last = snap.docs[snap.docs.length - 1]; next = since > 0 ? last.data().at + "|" + last.id : last.id; }
  return Object.assign(out, { lines, next });
}
async function op_worldBuild(b) {
  if (PREFIX) return { error: "the cloud world is production only for now" };
  const Lease = require("./_charmNestWorldLease"), got = await Lease.dispatch(db, str(b.by, 60) || "page", { sweep: !!b.sweep });
  if (!got.nonce) return { ok: true, queued: true, state: got.state };
  const r = await require("./_charmNestCloudRoute").post("charmNestWorld-background", { nonce: got.nonce }).catch(e => ({ status: 599, e }));
  return { ok: r.status < 400, started: true, status: r.status };
}
const WORLD_TRIGGERS = new Set(["runPut", "runLinesPatch", "runLinesAdd", "runArchive", "runCmdDone", "customPut", "customReopen", "customDecide", "reviewMarkPut", "customSheetPut", "aliasPut", "optionMapPut", "noDesignPut", "noDesignDelete", "cancelPut", "cancelRestore", "setUpdate", "poolTakeOff", "poolUpdate", "masterPatch", "masterPutIndex", "masterRemoveSkus", "listingKindPut", "editSkuEtsy"]);
/** Starts a build of the cloud world now (or marks one to follow the build running): best-effort, at most 1.5 s of the write's time, never its failure. */
async function worldSoon(by) {
  try {
    const Lease = require("./_charmNestWorldLease"), got = await Lease.dispatch(db, "change:" + by, { change: true });
    if (!got || !got.nonce) return;
    await Promise.race([require("./_charmNestCloudRoute").post("charmNestWorld-background", { nonce: got.nonce }).catch(() => null), new Promise(r => setTimeout(r, 1500))]);
  } catch (e) { console.warn("[world] not started after a change:", e && e.message); }
}
/* CLOUDWORLD stage F (Paul, 20 Nov 2026: "the computers are never allowed to store their own information"): before a computer removes what older pages kept in its browser, all of it
   is copied here first. browserBackupPut { dev, by, stamp, part, of, json } → Charm_Browser_Backup/<dev>-<stamp>-<part> (one part ≤ 900 KB of text); answers { ok, part, of }. Never read by a page. */
async function op_browserBackupPut(b) {
  const dev = str(b.dev, 40), stamp = str(b.stamp, 20), part = Math.round(num(b.part)), of = Math.round(num(b.of)), json = typeof b.json === "string" ? b.json : "";
  if (!/^d[0-9a-z]{4,14}$/.test(dev) || !/^\d{6,16}$/.test(stamp) || !(part >= 0 && part < of && of <= 60) || json.length > 900000) return { error: "bad backup part" };
  await db.collection("Charm_Browser_Backup").doc(`${dev}-${stamp}-${part}`).set({ dev, by: str(b.by, 80), stamp: +stamp, part, of, json, bytes: json.length, at: Date.now() });
  return { ok: true, part, of };
}
OPS.browserBackupPut = op_browserBackupPut; NO_GEN_BUMP.add("browserBackupPut");
OPS.worldGet = op_worldGet; OPS.worldBuild = op_worldBuild; ["worldGet", "worldBuild"].forEach(op => NO_GEN_BUMP.add(op));
/* RELEASEHOLD (Paul, 20 Nov 2026: "a Release Hold press on ANY computer releases the hold in the cloud at once ... no more waiting on the computer that carries the run"): releaseAsk, a person's
   press (the hold's marks on the pool rows, the run line's hold, the timeline's 'released' step and frontAt, in the cloud at once), and releaseJobGet: _charmNestHoldRelease.js. Every other computer
   learns of it from the feed (p:<order>, r:<run>) and the world built again (worldSoon, as after runLinesPatch); the computer that carries the run makes the pieces up through its intake. */
{ const HoldRelease = require("./_charmNestHoldRelease").make({ db, FV, col, prefix: () => PREFIX, marked: () => MARKED, fenceTx: tx => fenceTx(tx), liveParts, stamp, revTouch, feedOrders, ops: () => OPS });
  OPS.releaseAsk = HoldRelease.releaseAsk; OPS.releaseJobGet = HoldRelease.releaseJobGet; NO_GEN_BUMP.add("releaseJobGet"); WORLD_TRIGGERS.add("releaseAsk"); }
/* NOCUTSPLIT (Paul, 4 Dec 2026: "a cut sheet should never be able to split an order. This should not be allowed."): the approval for laser cutting (approveGate) and the owner's Override
   refuse a set whose cut would split an order (a piece of one of its orders on a sheet outside it that is not cut, on no sheet, or not made yet): _charmNestSplitGuard.js */
const SplitGuard = require("./_charmNestSplitGuard");
const splitGuard = SplitGuard.create({ db, col, str, isId, readOrderPieces, CANCELLED });
const SPLIT_FIELDS = [...new Set(SLIM_SHEET.concat(["placements", "laserDoneAt", "archived", "runId", "setId", "setSeq", "draft", "solidIncluded", "metal", "metalLabel", "page", "sheetIndex", "fileBase", "folder"]))];
/** NOCUTSPLIT: the order check's own blocks of pieces on NO sheet (orderReadiness, readinessRecords: a piece completed by hand, a line with nothing to cut and the custom orders' records
 *  read as the Order check step reads them), per order, for the uncut sheets of a group: Map(orderId → [block]). */
async function offSheetBlocks(members) {
  const out = new Map(), uncut = (members || []).filter(m => m && !m.archived && !(num(m.laserDoneAt) > 0));
  if (!uncut.length) return out;
  for (const r of await readinessRecords(uncut.map(m => ({ ...m })))) for (const [oid, rd] of Object.entries(r.orderReadiness || {})) {
    if (!rd || rd.ready !== false || !Array.isArray(rd.blocks)) continue;
    for (const b of rd.blocks) if (b && !b.sheetId && !(Array.isArray(b.sheetIds) && b.sheetIds.length)) { const l = out.get(String(oid)) || []; if (!l.some(x => (x.poolId || x.lineKey) === (b.poolId || b.lineKey))) l.push(b); out.set(String(oid), l); }
  }
  return out;
}
/** NOCUTSPLIT: the refusal of an approval whose cut would split an order, or null. setIds: the sets being approved; looseIds: sheets approved in no set. A read that fails is logged and
 *  answers null (the page's own checks and the other rules of this gate still stand). opt.onSheetsOnly (the Approve press, whose readiness seal already turns away a set with a
 *  piece on no sheet): only pieces on other sheets are read; the Override, which skips that seal, reads both. */
async function cutSplitRefusal(setIds, looseIds, opt = {}) {
  try {
    const groups = [];
    for (const id of [...new Set(setIds || [])].filter(isId).slice(0, 20)) {
      const sd = await col(SETS).doc(id).get(); if (!sd.exists) continue;
      const set = sd.data() || {}; if (num(set.laserDoneAt) > 0) continue;
      const ids = [...new Set((set.sheetIds || []).map(String))].filter(isId).slice(0, 300); if (!ids.length) continue;
      const members = []; for (let i = 0; i < ids.length; i += 100) for (const x of await db.getAll(...ids.slice(i, i + 100).map(m => col(SHEETS).doc(m)), { fieldMask: SPLIT_FIELDS })) if (x.exists) members.push({ ...x.data(), id: x.id });
      groups.push({ setId: id, name: set.name || (set.seq ? "Set " + set.seq : "This set"), members });
    }
    const loose = [...new Set(looseIds || [])].filter(isId).slice(0, 40);
    for (let i = 0; i < loose.length; i += 100) for (const x of await db.getAll(...loose.slice(i, i + 100).map(m => col(SHEETS).doc(m)), { fieldMask: SPLIT_FIELDS })) if (x.exists && !x.data().archived) groups.push({ setId: null, name: sheetLabel(x.data()) || "This sheet", members: [{ ...x.data(), id: x.id }] });
    for (const g of groups) {
      const r = await splitGuard.check(g.members, { setId: g.setId || null, offSheet: opt.onSheetsOnly ? null : offSheetBlocks });
      if (r.splits.length) return { error: SplitGuard.splitLine(r.splits, g.name), status: 409, refused: "orderSplit", setId: g.setId, splits: r.splits.slice(0, 40) };
    }
  } catch (e) { console.warn("[charmNestLibrary] NOCUTSPLIT: the orders of the sheets being approved could not be read (the other checks stand):", e && e.message); }
  return null;
}
/* OVERRIDE (Paul, 23 Nov 2026): setOverride, the owner's approval of a set whatever it waits for, with his password (RepoAuth SETTINGS_OPS), every hold of its orders released; setOverrideGet, what it sets aside: _charmNestSetOverride.js */
{ const Override = require("./_charmNestSetOverride")({ db, FV, col, prefix: () => PREFIX, str, isId, Readiness, SetRules: require("../../charm-nest-set-rules.js"), SETS, SHEETS, FIELDS: SLIM_SHEET.concat(["topup", "flowHistory"]), sheetLabel: x => sheetLabel(x), processHistory, processEvent, processRecord,
    readinessRecords, withPlacements, liveParts, withLiveLines, stamp, revTouch, feedOrders, fenceTx: tx => fenceTx(tx), ops: () => OPS, cutSplitRefusal });
  OPS.setOverride = Override.setOverride; OPS.setOverrideGet = Override.setOverrideGet; NO_GEN_BUMP.add("setOverrideGet"); WORLD_TRIGGERS.add("setOverride"); }
/* (S2, Paul 21 Nov 2026: "staff keep FULL use of every input, saved in the cloud, seen on every computer"): Review's Resolved decisions, kept in the cloud (_charmNestReviewSettled.js):
   reviewSettledPut, a person's answer (PRESS), named in the feed (g:review-settled) and read into the cloud world's Review (its settled list: the world is built again soon);
   reviewSettledGet, the list (READ). A viewer (mode "on") writes the decisions answered on it and draws the cloud's list; nothing else changes. */
{ const ReviewSettled = require("./_charmNestReviewSettled")({ db, col, revTouch });
  SANDBOXED.add(ReviewSettled.COLL); Object.assign(OPS, ReviewSettled.ops); NO_GEN_BUMP.add("reviewSettledPut"); NO_GEN_BUMP.add("reviewSettledGet"); WORLD_TRIGGERS.add("reviewSettledPut"); }
/* (RUNCARRIER, Paul 14 Nov 2026: "You must put all this in the cloud ... make sure that all computers have equal access"). The run is carried by ONE computer at a time, any computer: the run record's `carrier` { dev, by, at, since } says which, renewed by that computer every 20 s.
   runCarrier { runId, dev, by, take?, check? }: check only reads; the carrier itself renews it; another computer becomes the carrier when nobody carries it or the carrier has not been
   seen for 90 s (closed, asleep, offline), or when a person there chose to take it over (take). → { ok, mine, alive, carrier } */
async function op_runCarrier(b) {
  const runId = str(b.runId, 80), dev = str(b.dev, 60) || "", by = str(b.by, 80) || ""; if (!isId(runId) || !dev) return { error: "bad run or computer" };
  // (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud" / "Make Firebase and Etsy cheaper without losing any real-time function"): the carrier is kept in a small document of its own (Charm_Nest_Run_Carrier/<run>): renewed every 20 s on the run record, it moved the run's revision every 20 s, and every read of the run by revision answered in full
  const ref = col(CARRIER).doc(runId), now = Date.now(), FRESH = 90000;
  const res = await db.runTransaction(async tx => {
    const d = await tx.get(ref);
    const c0 = (d.exists && d.data().carrier) || null, cloud = !!(c0 && c0.dev === CLOUD_DEV);
    const c = c0, alive = !!(c && c.dev && now - (num(c.at) || 0) < (cloud ? CLOUD_FRESH_MS : FRESH));   // (CLOUDDRIVE: the cloud's carrier, which only the cloud writes, is alive for 180 s)
    if (b.check) return { ok: true, mine: !!(c && c.dev === dev), alive, carrier: c };
    /* (CLOUDDRIVE §1.3, build step 1d; DORMANT: no run is carried by the cloud while the drive is off, and no page sends idle or restoreFromCloud yet)
       · idle (P12): the computer that carries the run says it has nothing in hand (the drain to "on" waits for it): carrier.idleAt.
       · a run the cloud carries is never taken by a beat, a boot or Auto, whatever its age (P8). In standby a person's Resume (restoreFromCloud) takes it back, only while the
         cloud has nothing running (its pass or a task of the run with a fresh beat); until then the answer is handingBack, in words, and the cloud yields when that ends (yieldTo, C6).
         In mode "on" no page takes it. With the drive off (the owner turned the cloud off) a run the cloud carried is taken as any other, when it goes quiet or by a take. */
    if (b.idle === true && c && c.dev === dev && !cloud) { const n = Object.assign({}, c, { at: now, idleAt: now }); delete n.busy; tx.set(ref, { runId, carrier: n, expireAt: new Date(now + 30 * 86400000) }); return { ok: true, mine: true, alive: true, idle: true, carrier: n }; }
    if (cloud && !MARKED) {
      const dv = await tx.get(driveRef()), mode = PREFIX ? "off" : driveModeOf(dv.exists ? dv.data() : null);
      if (mode !== "off") {
        if (mode === "standby" && b.restoreFromCloud === true) {
          const busy = await cloudBusy(tx, runId, now);
          if (busy) { tx.set(ref, { yieldTo: { dev, by, at: now } }, { merge: true }); return { ok: true, mine: false, alive: true, handingBack: true, why: busy, carrier: c }; }
          const n = { dev, by, at: now, since: now, took: { dev: c.dev, by: c.by || "", at: num(c.at) || 0 } };
          tx.set(ref, { runId, carrier: n, expireAt: new Date(now + 30 * 86400000) });
          return { ok: true, mine: true, alive: true, took: true, restored: true, carrier: n };
        }
        return { ok: true, mine: false, alive, carrier: c, cloud: true };
      }
    }
    if (c && c.dev === dev) { const n = carryDrain({ dev, by: by || c.by || "", at: now, since: num(c.since) || now }, c, b, now); tx.set(ref, { runId, carrier: n, expireAt: new Date(now + 30 * 86400000) }); return { ok: true, mine: true, alive: true, carrier: n }; }
    if (alive && !b.take) return { ok: true, mine: false, alive: true, carrier: c };
    // (ONSWITCH: in mode "on" no page ever becomes a run's carrier, whoever carried it before and however long ago: the cloud carries every run; read only where a take would be written)
    if (!MARKED && !PREFIX && !cloud) { const dv = await tx.get(driveRef()); if (driveModeOf(dv.exists ? dv.data() : null) === "on") return { ok: true, mine: false, alive, carrier: c, cloud: true }; }
    const n = { dev, by, at: now, since: now, ...(c && c.dev ? { took: { dev: c.dev, by: c.by || "", at: num(c.at) || 0 } } : {}) };
    tx.set(ref, { runId, carrier: n, expireAt: new Date(now + 30 * 86400000) });
    return { ok: true, mine: true, alive: true, took: alive, carrier: n };
  });
  // (CLOUDDRIVE build steps 8 and 15): the computer is told the drive's mode and a change of mode that waits (the hand-over), from this instance's copy of the switch (read at most every 30 s)
  if (res && res.ok && !PREFIX) { try { const d = await driveDoc(); res.driveMode = driveModeOf(d); if (d && d.pending && d.pending.to) res.drivePending = { to: str(d.pending.to, 20), at: num(d.pending.at) }; } catch (_) { /* told at the next beat */ } }
  // (CMDBEAT, Paul 15 Nov 2026: a combine sent from the computer that follows waited five minutes: the carrying computer looked for requests only when the change feed named the run, and that can be missed): the carrier's own 20 s heartbeat says how many requests wait for it (one small read)
  if (res && res.ok && res.mine && !b.check) { try { const d = await col(CMDS).doc(runId).get(), n = Object.values((d.exists && d.data().cmds) || {}).filter(c => c && c.state === "waiting").length; if (n) res.cmdsWaiting = n; } catch (_) { /* told by the feed, or at the next beat */ } }
  return res;
}
const CARRIER = "Charm_Nest_Run_Carrier"; SANDBOXED.add(CARRIER);
/* (CLOUDDRIVE build step 15, P12; DORMANT: no page sends busy or idle while the drive is off): the carrying computer's beat keeps its idle report (idleAt) and its words of what it
   still does (busy), until it says otherwise; a report that it is busy ends its idle report, so the cloud never takes the run from a computer that started something since */
function carryDrain(n, c, b, now) { if (c.idleAt) n.idleAt = c.idleAt; if (c.busy) n.busy = c.busy; if (typeof b.busy === "string" && b.busy) { n.busy = { why: str(b.busy, 200), at: now }; delete n.idleAt; } return n; }
/* (ONECHECK, Paul 14 Nov 2026: "Build the first row only for now" -> one new-order check for the whole shop instead of one per computer). While a run is open, ONE computer asks Etsy for new orders (they reach every other computer through the cloud run); every computer asked it on its own timer.
   arrivalsLease { dev, by, carrier }: the computer that holds the lease keeps it (renewed at each of its checks); the computer that carries the run takes it; another computer takes it
   when nobody has held it for 25 minutes (closed, asleep, offline: two and a half checks missed). One small document per world. → { ok, mine, holder: { dev, by, at } } */
async function op_arrivalsLease(b) {
  const dev = str(b.dev, 60) || "", by = str(b.by, 80) || ""; if (!dev) return { error: "no computer" };
  const ref = col(CARRIER).doc("_arrivals"), now = Date.now(), FRESH = 25 * 60000;
  return db.runTransaction(async tx => {
    const d = await tx.get(ref), h = (d.exists && d.data().lease) || null, alive = !!(h && h.dev && now - (num(h.at) || 0) < FRESH);
    if (h && h.dev === dev || b.carrier === true || !alive) { const n = { dev, by: by || (h && h.dev === dev ? h.by || "" : ""), at: now }; tx.set(ref, { lease: n, expireAt: new Date(now + 30 * 86400000) }); return { ok: true, mine: true, holder: n }; }
    return { ok: true, mine: false, holder: h };
  });
}
OPS.arrivalsLease = op_arrivalsLease; NO_GEN_BUMP.add("arrivalsLease");
OPS.runCarrier = op_runCarrier; NO_GEN_BUMP.add("runCarrier");
/* (SHEETSANYWHERE, Paul 15 Nov 2026: "I need that full capability to choose partial sheets ... Combine them with other sheets, choose which sheet I want one two or three by dragging them"): a computer that only FOLLOWS the run arranges its sheets by sending a command to the one that carries it.
   runCmdPut { runId, cmd: { type: reorder | consolidate | empty | delete, metal, ids?, sourceId?, targetId?, sheetId? }, by, dev } adds it to ONE document (Charm_Nest_Run_Cmds/<run>, the newest 30 kept) and touches the run's feed key r:<run>;
   runCmdList { runId } -> { cmds } newest first; runCmdDone { runId, id, ok, text, dev } is the carrier's answer. None of them writes anything a placement answer is made from (NO_GEN_BUMP). */
const CMDS = "Charm_Nest_Run_Cmds"; SANDBOXED.add(CMDS);
const CMD_TYPES = new Set(["reorder", "consolidate", "empty", "delete", "repicture", "seat", "renest", "remake", "unkeep", "placewaiting", "customsend", "setrebuild", "pairnow", "leaveset", "sendhome", "remakeline", "keepsync", "release", "skuonce", "hop", "backhome", "restorenest", "rgmerge"]);   /* (RGMERGE, Paul 23 Nov 2026: rgmerge { sheetId: the Rose Gold sheet that empties, targetId: the one of the same set and plate that takes its pieces where they lie }, _charmNestCmdExec.js rgmerge) */   /* (RGRESTORE, Paul 22 Nov 2026: restorenest { sheetId, sourceId: the nest whose layout goes back, fromId: the draft its pieces wait on now, targetId?: the sheet that takes that draft's other pieces }, done by the cloud, _charmNestCmdExec.js restorenest) */   /* (BACKHOME, Paul 22 Nov 2026: an order line made again goes back to the sheet its pieces were taken from) */   /* (ITEM 13, Paul 21 Nov 2026: a sheet hop from a viewer: hop { sourceId, sourceIds?, targetId, ids, poses, free?, layoutBase? }, done by the cloud, _charmNestCmdExec.js hop) */   /* (FOLLOWRELEASE, Paul 18 Nov 2026: "this order was released by a user and then it disappeared ... and reappeared under Review": a Release Hold pressed on a computer that only follows the run is done by the computer that carries it: release { ids: [order id] }) */   /* (REMOTENEST, Paul 15 Nov 2026: "you re-nest it": a draft sheet nested again on the computer that carries the run, asked from another) */   // (ONEGRID, Paul 15 Nov 2026: "move already partially and fully nested sheets onto new nested sheets and all those charms should move over": seat = a nested sheet's pieces onto a physical sheet)
async function op_runCmdPut(b) {
  const runId = str(b.runId, 80), dev = str(b.dev, 60) || "", by = str(b.by, 80) || ""; if (!isId(runId) || !dev) return { error: "bad run or computer" };
  const c = b.cmd && typeof b.cmd === "object" ? b.cmd : null; if (!c || !CMD_TYPES.has(c.type)) return { error: "unknown command" };
  if (c.type === "rgmerge" || (c.metal === "rose" && ["empty", "consolidate", "restorenest"].includes(c.type)))
    return { status: 409, error: "Rose Gold sheets must stay separate" };
  const metal = ["gold10k", "gold14k"].includes(c.metal) ? c.metal : "";
  const args = { metal, ...(Array.isArray(c.ids) ? { ids: c.ids.slice(0, 80).map(x => str(x, 80)).filter(Boolean) } : {}), ...(c.sourceId ? { sourceId: str(c.sourceId, 80) } : {}), ...(c.targetId ? { targetId: str(c.targetId, 80) } : {}), ...(c.sheetId ? { sheetId: str(c.sheetId, 80) } : {}), ...(c.partialId ? { partialId: str(c.partialId, 120) } : {}), ...(c.label ? { label: str(c.label, 160) } : {}), ...(c.type === "consolidate" && c.via === "options" ? { via: "options" } : {}), ...(c.type === "customsend" && c.ck ? { ck: str(c.ck, 300) } : {}), ...(c.type === "setrebuild" && c.setId ? { setId: str(c.setId, 80) } : {}), ...(c.type === "skuonce" && c.sku ? { sku: str(c.sku, 80).toUpperCase() } : {}) };   // (ANYWHERE: skuonce = "Just this order", asked from a computer that follows the run)   // (REMOTESEND: the card whose sent designs the carrier places)
  // MOVESHOW, Paul 15 Nov 2026: "I also don't see any ability to choose which sheet I want to be first which sheet I want to be second for overflow": a seat may carry the physical sheets in the order chosen (partialIds, 8 at most, 80 characters each); partialId stays the first of them
  if (Array.isArray(c.partialIds)) { const pids = c.partialIds.slice(0, 8).map(x => str(x, 80)).filter(Boolean); if (pids.length) { args.partialIds = pids; if (!args.partialId) args.partialId = pids[0]; } }
  /* ITEM 13 (Paul 21 Nov 2026): a sheet hop names where each piece goes on the target (the place it was dropped, or the nearest free place the page's fit test found): 60 pieces at
     most, a pose each { poolId, cxPt, cyPt, angle, wPt?, hPt?, size? }; free: it was put where it was let go, overlapping (MCFREE); layoutBase: the target's layout as the page saw it */
  if (c.type === "hop") {
    const fin = v => Number.isFinite(+v) ? Math.round(+v * 1000) / 1000 : null;
    const poses = (Array.isArray(c.poses) ? c.poses : []).slice(0, 60).map(p => p && typeof p === "object" ? { poolId: str(p.poolId, 120), cxPt: fin(p.cxPt), cyPt: fin(p.cyPt), angle: fin(p.angle), ...(fin(p.wPt) > 0 ? { wPt: fin(p.wPt) } : {}), ...(fin(p.hPt) > 0 ? { hPt: fin(p.hPt) } : {}), ...(p.size != null ? { size: +p.size } : {}), ...(p.sourceScale > 0 ? { sourceScale: +p.sourceScale } : {}) } : null);
    if (!args.targetId || !args.sourceId || !poses.length || poses.some(p => !p || !p.poolId || p.cxPt == null || p.cyPt == null || p.angle == null)) return { error: "a move between sheets names the two sheets and where each piece goes" };
    if (poses.some(p => p.size != null && !(p.size >= 0.8 && p.size <= 1.2))) return { error: "Choose a size between 80% and 120%" };
    for (const k of ["sourceContentBase","targetContentBase","sourceLayoutBase"]) if (Number.isSafeInteger(c[k])) args[k] = c[k];
    args.poses = poses; if (c.free === true) args.free = true; if (c.fill === true) args.fill = true;   /* (fill: GAP G1, Paul 21 Nov 2026, the sheet window's Fill the freed room / Place from a viewer: the pieces go into the freed room where the page planned them) */ if (Number.isFinite(+c.layoutBase) && c.layoutBase !== null) args.layoutBase = +c.layoutBase;
    if (Array.isArray(c.sourceIds)) { const s = c.sourceIds.slice(0, 4).map(x => str(x, 80)).filter(Boolean); if (s.length) args.sourceIds = s; }
  }
  /* RESTORE (Paul, 21 Nov 2026): a Re-nest may carry a saved layout to put back as it was: a pose for each piece, by pool id (150 at most) */
  if (c.type === "renest" && Array.isArray(c.poses)) {
    const fin = v => Number.isFinite(+v) ? Math.round(+v * 100000) / 100000 : null;
    const poses = c.poses.slice(0, 150).map(p => p && typeof p === "object" ? { poolId: str(p.poolId, 120), cxPt: fin(p.cxPt), cyPt: fin(p.cyPt), angle: fin(p.angle), wPt: fin(p.wPt), hPt: fin(p.hPt), scale: fin(p.scale) } : null);
    if (!poses.length || poses.some(p => !p || !p.poolId || p.cxPt == null || p.cyPt == null || p.angle == null)) return { error: "a layout to put back names each piece and where it lies" };
    args.poses = poses;
  }
  /* RGRESTORE (Paul, 22 Nov 2026): a nest's layout put back names the sheet, the nest (sourceId) and the draft its pieces wait on now (fromId); targetId: the sheet that takes the draft's other pieces */
  if (c.type === "restorenest") { if (c.fromId) args.fromId = str(c.fromId, 80); if (!args.sheetId || !args.sourceId || !args.fromId) return { error: "a layout put back names the sheet, the nest whose layout it was and the sheet its pieces are on now" }; }

  if (c.type === "customsend" && !args.ck) return { error: "a send names its card" };
  if (c.type === "seat" && (!args.sheetId || !args.partialId)) return { error: "a seat names the sheet and the physical sheet" };
  const ref = col(CMDS).doc(runId), now = Date.now(), id = "c" + now.toString(36) + Math.random().toString(36).slice(2, 6).padEnd(4, "0");
  const cmd = { id, type: c.type, args, by, dev, at: now, state: "waiting" };
  /* ONEHOLD (Paul, 27 Nov 2026: a Change SKU waited ~3 minutes behind the pass's own work): the kick of a request's own process (its key, Charm_Nest_Cmd_Hold/<id>) was written after the request, and over
     whatever was there (a set without merge): a pass that saw the request in between took it, and the kick then wiped that pass's hold, so two processes did it. It is written now IN the request's own
     transaction (a new document: the request's id is new), so no process can see the request without its kick. Never while the drive is off; never in the sandbox. */
  let kick = null; try { if (NOW_CMDS.has(c.type) && !PREFIX && driveModeOf(await driveDoc()) !== "off") kick = { key: require("crypto").randomBytes(16).toString("hex") }; } catch (_) { kick = null; }
  await db.runTransaction(async tx => {
    const d = await tx.get(ref), cmds = Object.assign({}, (d.exists && d.data().cmds) || {}); cmds[id] = cmd;
    // (CLOUDWORLD stage E, Paul 20 Nov 2026: a request never disappears silently): every request still waiting or running is kept, whatever their number; only the finished ones are trimmed to the newest 30
    const all = Object.values(cmds).sort((x, y) => (num(y.at) || 0) - (num(x.at) || 0)), open = all.filter(k => k.state === "waiting" || k.state === "running").slice(0, 400), done = all.filter(k => k.state !== "waiting" && k.state !== "running").slice(0, 30), out = {}; for (const k of open.concat(done)) out[k.id] = k;
    tx.set(ref, { runId, cmds: out, expireAt: new Date(now + 30 * 86400000) });
    if (kick) tx.set(db.collection(CMD_HOLD).doc(id), { runId, key: kick.key, by: null, at: 0, state: "", kickedAt: now, expireAt: new Date(now + 2 * 86400000) });   // (ONEHOLD)
  });
  revTouch(b, ["r:" + runId]);
  if (kick) await cmdKick(runId, id, kick.key);   // (CMDFAST: done now, in a process of its own)
  return { ok: true, id, cmd };
}
/* CMDFAST: the kinds _charmNestCmdUnit.js NOW_TYPES; its process is started with the request's own key (Charm_Nest_Cmd_Hold/<id>, written with the request by op_runCmdPut); one that could not be started is the pass's, as before. At most 0.9 s of the press */
const NOW_CMDS = new Set(["skuonce", "remakeline", "keepsync", "remake", "backhome", "customsend"]), CMD_HOLD = "Charm_Nest_Cmd_Hold";
async function cmdKick(runId, id, key) {
  try {
    const ref = db.collection(CMD_HOLD).doc(id);
    let answered = false, started = false;
    await Promise.race([require("./_charmNestCloudRoute").post("charmNestDrive-background", { cmd: id, runId, key }).then(r => { answered = true; started = !!(r && r.status >= 200 && r.status < 300); }, () => { answered = true; }), new Promise(r => setTimeout(r, 900))]);
    // (ONEHOLD, 27 Nov 2026: a kick that was refused or failed is the pass's at once; one not answered within 0.9 s may still be starting: its kick mark keeps it for KICK_MS (_charmNestCmdUnit.js), and the
    //  pass does it once that lapses with no process begun. It used to be given to the pass at 0.9 s, and the process that began a moment later found the pass holding it and waited for nothing)
    if (answered && !started) await ref.set({ kickedAt: 0 }, { merge: true }).catch(() => {});
    return started;
  } catch (_) { return false; }
}
async function op_runCmdList(b) {
  const runId = str(b.runId, 80); if (!isId(runId)) return { error: "bad run" };
  const d = await col(CMDS).doc(runId).get();
  return { ok: true, cmds: Object.values((d.exists && d.data().cmds) || {}).sort((x, y) => (num(y.at) || 0) - (num(x.at) || 0)) };
}
async function op_runCmdDone(b) {
  const runId = str(b.runId, 80), id = str(b.id, 40); if (!isId(runId) || !id) return { error: "bad run or command" };
  const ref = col(CMDS).doc(runId), now = Date.now();
  const got = await db.runTransaction(async tx => {
    if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
    const d = await tx.get(ref), cmds = Object.assign({}, (d.exists && d.data().cmds) || {}), c = cmds[id]; if (!c) return false;
    { const k = CmdOps.claimHeld(c, str(b.dev, 60) || "", now); if (k) return { claimedBy: k }; }   // (CLOUDDRIVE P9, build step 13: a request one carrier claimed is answered by that one; no claim exists while the drive is off)
    cmds[id] = Object.assign({}, c, { state: b.ok ? "done" : "failed", text: str(b.text, 400) || "", doneAt: now, doneBy: str(b.dev, 60) || "" }, b.freed ? { freed: str(b.freed, 120) } : {});   // (MOVESHOW, Paul 15 Nov 2026: the physical sheet a move gave back, so the computer that asked can mark its card)
    tx.set(ref, { runId, cmds, expireAt: new Date(now + 30 * 86400000) }); return true;
  });
  if (got && got.claimedBy) return { error: `This request is being done by ${got.claimedBy.dev === CLOUD_DEV ? "the cloud" : got.claimedBy.by || "another computer"}: it answers it`, status: 409, claimed: true };
  revTouch(b, ["r:" + runId]);
  return { ok: true, found: got };
}
/* (ONEGRID, Paul 15 Nov 2026: a request that still waits can be cancelled by the person who sent it; the carrier skips it) runCmdCancel { runId, id, dev } -> state "cancelled" only while the command is still "waiting". */
async function op_runCmdCancel(b) {
  const runId = str(b.runId, 80), id = str(b.id, 40); if (!isId(runId) || !id) return { error: "bad run or command" };
  const ref = col(CMDS).doc(runId), now = Date.now();
  const got = await db.runTransaction(async tx => {
    const d = await tx.get(ref), cmds = Object.assign({}, (d.exists && d.data().cmds) || {}), c = cmds[id]; if (!c) return "missing";
    if (c.state !== "waiting") return c.state;
    cmds[id] = Object.assign({}, c, { state: "cancelled", text: "Cancelled before it started", doneAt: now, doneBy: str(b.dev, 60) || "" });
    tx.set(ref, { runId, cmds, expireAt: new Date(now + 30 * 86400000) }); return "cancelled";
  });
  if (got === "cancelled") revTouch(b, ["r:" + runId]);
  return { ok: true, state: got, cancelled: got === "cancelled" };
}
/* MOVESHOW, Paul 15 Nov 2026: "There was no nice animation no feedback no progress nothing": the carrier says what step a command is at, so the computer that asked can show it.
   runCmdStep { runId, id, dev, text, pct? } only while the command is "waiting" or "running"; it becomes "running" (so it can no longer be cancelled), with step / stepAt. The carrier calls it at most once every 2.5 s. */
async function op_runCmdStep(b) {
  const runId = str(b.runId, 80), id = str(b.id, 40); if (!isId(runId) || !id) return { error: "bad run or command" };
  const ref = col(CMDS).doc(runId), now = Date.now(), text = str(b.text, 160) || "", pct = b.pct != null && Number.isFinite(+b.pct) ? Math.max(0, Math.min(100, Math.round(+b.pct))) : null;
  const got = await db.runTransaction(async tx => {
    if (FENCE) await fenceTx(tx);   // (CLOUDDRIVE P7/C7)
    const d = await tx.get(ref), cmds = Object.assign({}, (d.exists && d.data().cmds) || {}), c = cmds[id]; if (!c) return "missing";
    if (c.state !== "waiting" && c.state !== "running") return c.state;
    if (CmdOps.claimHeld(c, str(b.dev, 60) || "", now)) return "claimed";   // (CLOUDDRIVE P9, build step 13: only the carrier that claimed it says its steps)
    cmds[id] = Object.assign({}, c, { state: "running", step: text, stepAt: now, stepBy: str(b.dev, 60) || "" }, pct == null ? {} : { stepPct: pct });
    tx.set(ref, { runId, cmds, expireAt: new Date(now + 30 * 86400000) }); return "running";
  });
  if (got === "running") revTouch(b, ["r:" + runId]);
  if (got === "claimed") return { error: "Another carrier is doing this request", status: 409, claimed: true };
  return { ok: true, state: got, running: got === "running" };
}
Object.assign(OPS, { runCmdPut: op_runCmdPut, runCmdList: op_runCmdList, runCmdDone: op_runCmdDone, runCmdCancel: op_runCmdCancel, runCmdStep: op_runCmdStep }); ["runCmdPut", "runCmdList", "runCmdDone", "runCmdCancel", "runCmdStep"].forEach(op => NO_GEN_BUMP.add(op));
/* (CLOUDDRIVE build step 13, DORMANT: a person's requests done by the cloud, _charmNestCmdOps.js) runCmdClaim; the cloud's own cmdWorkPut, cmdMovePieces, cmdLeaveSet, cmdSwapLine */
const CmdOps = require("./_charmNestCmdOps"); SANDBOXED.add(CmdOps.WORK);
Object.assign(OPS, CmdOps({ db, FV, col, txGetAll, fenceTx, revTouch, feedOrders, stamp, remnantSync: Remnants.sync })); ["runCmdClaim", "cmdWorkPut"].forEach(op => NO_GEN_BUMP.add(op));
/* (CLOUDTRAY, Paul 14 Nov 2026: "You must put all this in the cloud" -> "Yes, build it"): the Nest rail's dropped files, listed for every computer. trayPut { id: the file's hash, name, path, url, state: tray | assigned | removed, metal, dev, by };
   a file claimed or removed by one computer is never put back in the tray by another that still lists it. trayList: the last three days, newest first (100 at most). */
const TRAY = "Charm_Nest_Tray"; SANDBOXED.add(TRAY);
async function op_trayPut(b) {
  const id = str(b.id, 64); if (!/^[0-9a-f]{16,64}$/.test(id || "")) return { error: "bad tray id" };
  const state = ["tray", "assigned", "removed"].includes(b.state) ? b.state : null; if (!state) return { error: "bad tray state" };
  const ref = col(TRAY).doc(id), now = Date.now(), dev = str(b.dev, 60) || "";
  return db.runTransaction(async tx => {
    const d = await tx.get(ref), old = d.exists ? d.data() : null;
    if (old && old.state !== "tray" && state === "tray" && old.dev !== dev) return { ok: true, kept: old.state };
    revTouch(b, ["g:tray"]);   // (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud" / "Make Firebase and Etsy cheaper without losing any real-time function"): every computer reads the tray when it changed, never every 20 s
    tx.set(ref, { id, name: str(b.name, 200) || (old && old.name) || "file", path: str(b.path, 400) || (old && old.path) || "", url: str(b.url, 1500) || (old && old.url) || "", state, metal: str(b.metal, 20) || null, dev, by: str(b.by, 80) || "", at: now, expireAt: new Date(now + 14 * 86400000) }, { merge: true });
    return { ok: true, state };
  });
}
async function op_trayList(b) {
  const since = Math.max(Date.now() - 3 * 86400000, num(b && b.since) || 0);   // (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud" / "Make Firebase and Etsy cheaper without losing any real-time function"): what changed since the reader's last answer (one read when nothing did)
  const q = await col(TRAY).where("at", ">", since).orderBy("at", "desc").limit(100).get();
  return { items: q.docs.map(d => { const x = d.data() || {}; return { id: x.id, name: x.name, url: x.url, path: x.path, state: x.state, metal: x.metal || null, dev: x.dev || "", by: x.by || "", at: x.at }; }) };
}
OPS.trayPut = op_trayPut; OPS.trayList = op_trayList; NO_GEN_BUMP.add("trayPut"); NO_GEN_BUMP.add("trayList");

/* (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud" / "Make Firebase and Etsy cheaper without losing any real-time function"). THE SHARED STORE: what every computer keeps the same, kept in the cloud: the Sorter's settings, the stock preset, the set-aside notices, the drafts of
   unsent messages, the lists each computer learned for itself, and the like (charm-nest-cloud-share.js). One document per store, named, each field kept with when and where it was
   written, so two computers changing two fields never undo each other (a field: the later write wins; a removed field is kept as removed for 30 days, so every computer removes it).
   sharePut { name, set: { field: value }, del: [field], ifAbsent?, dev, by } writes in one transaction and names g:<name> in the changes feed, so every other computer reads it at once
   and nobody asks on a timer; shareGet { names } reads them (one read each). Values are kept as JSON text (a list of lists is not a Firestore value). Nothing here moves a placement. */
const SHARE = "Charm_Nest_Shared"; SANDBOXED.add(SHARE);
const shareName = v => { const s = str(v, 80); return s && /^[\w\-]{4,80}$/.test(s) ? s : null; };
async function op_shareGet(b) {
  const names = [...new Set((Array.isArray(b.names) ? b.names : []).map(shareName).filter(Boolean))].slice(0, 60); if (!names.length) return { items: {} };
  const docs = await db.getAll(...names.map(n => col(SHARE).doc(n))), items = {};
  docs.forEach((d, i) => { const x = d.exists ? d.data() || {} : null; items[names[i]] = x ? { f: x.f || {}, at: num(x.at) || 0, n: num(x.n) || 0 } : null; });
  return { items };
}
async function op_sharePut(b) {
  const name = shareName(b.name); if (!name) return { error: "bad store name" };
  const set = b.set && typeof b.set === "object" && !Array.isArray(b.set) ? b.set : {}, del = Array.isArray(b.del) ? b.del.map(k => String(k)).filter(k => k && k.length <= 300) : [];
  const fields = Object.keys(set).filter(k => k && k.length <= 300).slice(0, 2000); if (!fields.length && !del.length) return { error: "nothing to write" };
  const dev = str(b.dev, 60) || "", by = str(b.by, 80) || "", ref = col(SHARE).doc(name);
  let wrote = [];
  const out = await db.runTransaction(async tx => {
    const d = await tx.get(ref), old = d.exists ? d.data() || {} : {}, f = Object.assign({}, old.f || {}), now = Date.now(), cut = now - 30 * 86400000;
    wrote = [];
    for (const k of fields) { if (b.ifAbsent && f[k] && !f[k].x) continue; let j; try { j = JSON.stringify(set[k] === undefined ? null : set[k]); } catch (_) { continue; } if (j.length > 400000) return { error: `${name}: ${k} is too large to share` }; f[k] = { j, at: now, dev, by }; wrote.push(k); }
    for (const k of del) { if (!f[k] || f[k].x) continue; f[k] = { x: 1, at: now, dev, by }; wrote.push(k); }
    for (const [k, v] of Object.entries(f)) if (v && v.x && num(v.at) < cut) delete f[k];   // (a field removed a month ago is forgotten)
    if (!wrote.length) return { ok: true, at: num(old.at) || 0, n: num(old.n) || 0, wrote: [] };
    if (Buffer.byteLength(JSON.stringify(f)) > 950000) return { error: `${name} is too large to share as one store` };
    const n = (num(old.n) || 0) + 1; tx.set(ref, { name, f, at: now, n });
    return { ok: true, at: now, n, wrote };
  });
  if (out && out.ok && wrote.length) revTouch(b, ["g:" + name]);
  return out;
}
OPS.shareGet = op_shareGet; OPS.sharePut = op_sharePut; NO_GEN_BUMP.add("shareGet"); NO_GEN_BUMP.add("sharePut");
OPS.runLinesAdd = op_runLinesAdd; NO_GEN_BUMP.add("runLinesAdd"); NO_GEN_BUMP.add("runLinesPatch");   // (CLOUDSHARE, Paul 14 Nov 2026: "Do all of these they all must be in the cloud" / "Make Firebase and Etsy cheaper without losing any real-time function"): lines of the run only: no pool row, no sheet (every computer re-read every piece on screen for each)
   // (CLOUDALL S3, Paul 13 Nov 2026: "New orders. They join the run only on that computer" -> any computer that reads new orders writes them into the cloud run)
OPS.runLinesPatch = op_runLinesPatch;   // (CLOUDALL S2, Paul 13 Nov 2026: "Everything must be on the cloud nothing can be on one computer": an order line changed on any computer (taken off, held, cancelled) is written to the cloud run by that computer)
OPS.engraveSyncPut = op_engraveSyncPut; OPS.engraveSyncGet = op_engraveSyncGet; NO_GEN_BUMP.add("engraveSyncPut"); NO_GEN_BUMP.add("engraveSyncGet");   // ENGRSYNC (13 Nov 2026): a line's engraving work shared by every computer (op_engraveSyncPut above)
OPS.madeThumbPut = op_madeThumbPut;   // THUMBSYNC (28 Oct 2026): a piece's picture as it will be made, kept on its pool row (op_madeThumbPut above); it writes a pool row, so the placement counter moves
/* DESIGN LOG (Paul, 28 Oct 2026: "I need to know when employees are commissioning custom pieces, especially when they don't belong to an order"): designLog {records} keeps one
   record per custom piece sent, and per fix piece with who made the mistake (_designLog.js, Design_Log; charm-nest-design-log.js sends them). One write per record, no read; nothing a placement answer is made from. */
OPS.designLog = b => require("./_designLog").add(db, FV, b.records, { prefix: PREFIX }); NO_GEN_BUMP.add("designLog");
/* ── DESIGNS (Paul, 28 Oct 2026: "this charm editor must have a repository of all opened, modified designed pieces, and this repository must be searchable ... this repository must
   grow with every new update or change to any charm using the charm editor"; "The system must also track which order each design was attached to"; "You need to ensure the sanctity
   of the designed charm. It's exact dimensions and user designed features"): the design library (items 18, 21 and 27; the lead's D6 and D8). charm-nest-designs.js is the ONE rule
   for what a design is (clean: checked whole, as cleanArt checks a piece's edit, refused whole with nothing written), how it is kept (its faces as path strings) and its geometry
   hash (canonical): the page and this file use the same code.
     Charm_Designs/{id}                the LATEST version's fields, what a list shows (no faces); seq: the library's count when it was saved; orders / people: every order and person
                                       any of its versions had (searched by array-contains: no composite index)
     Charm_Designs/{id}/versions/{n}   every version whole (its faces; a very big one in Storage beside it, facesPath, gzip). Never changed, never deleted: every save is a version (D8)
     the count (Charm_Nest_Rev/designs; Sandbox_Order_Rev/_designs in the sandbox) { n, epoch }: raised in the same transaction as each save, so a save's seq is given in the order
                                       the saves commit and a list read `since` a revision ("<epoch>.<n>") misses none; a count begun again (a sandbox reset) has a new epoch
     designPut  { design, thumb?, by }  one transaction: the count, the design's record, its new version. Its picture (thumb, a PNG of at most 96 KB) is kept in Storage named by
                                       the geometry hash (charmnest/designs/thumbs/<hash>.png): the same drawing is the same picture, and a picture that cannot be kept never costs the design
     designList { since | ifRev }       nothing saved since: { unchanged: true } for ONE read (the count); else only the designs saved since. None: the newest first. `next`: the cursor
                { q | by | orderId }    the cloud's own search (one whole word of q, a person, an order: one array-contains each), for designs older than a computer keeps
     designGet  { id, version?, history? }   a version whole (the latest without version: one read more); history: its versions, newest first
   None of them writes a pool row or a sheet (NO_GEN_BUMP); none is in the Library's revision (REV_OPS). ── */
const DESIGNS = "Charm_Designs"; SANDBOXED.add(DESIGNS);
const Designs = require("../../charm-nest-designs.js");
const DESIGN_ID = /^[A-Za-z0-9_-]{4,64}$/, DESIGN_REV = /^([0-9a-z]{4,12})\.(\d{1,12})$/, DESIGN_ORDER = /^(?:\d{4,20}|CUSTOM-\d{8}-\d{1,5})$/, DESIGN_PART = 500;
const DESIGN_ROW = ["name", "version", "thumbUrl", "widthMm", "heightMm", "orderId", "customName", "by", "at", "source", "hash", "orders", "createdBy", "createdAt"];
const DESIGN_HISTORY = ["version", "name", "by", "at", "hash", "thumbUrl", "orderId", "customName", "widthMm", "heightMm", "source"];
const designRevRef = () => (PREFIX ? db.collection(PREFIX + SB_REV_COLL).doc("_designs") : db.collection(REV).doc("designs"));
const designRow = (id, d) => Object.assign({ id }, Object.fromEntries(DESIGN_ROW.filter(k => d[k] !== undefined).map(k => [k, d[k]])));
/** Keeps `buf` at `path` with a download token (the file door's way, charmNestOutput op_put), unless a file is there already: a picture or faces named by their own hash are
    the same bytes. → { path, url } */
const designUrl = (bucket, path, token) => "https://firebasestorage.googleapis.com/v0/b/" + encodeURIComponent(bucket) + "/o/" + encodeURIComponent(path) + "?alt=media&token=" + encodeURIComponent(token);
/** The file at `path` when it is there (with its download token): { path, url }, else null. */
async function designFileAt(path) {
  const bucket = admin.storage().bucket();
  try { const [meta] = await bucket.file(path).getMetadata(); const t = meta && meta.metadata && meta.metadata.firebaseStorageDownloadTokens; return t ? { path, url: designUrl(bucket.name, path, String(t).split(",")[0]) } : null; } catch (_) { return null; }
}
async function designFile(path, buf, contentType) {
  const had = await designFileAt(path); if (had) return had;
  const bucket = admin.storage().bucket(), token = require("crypto").randomUUID();
  await bucket.file(path).save(buf, { resumable: false, contentType, metadata: { cacheControl: "public, max-age=31536000", metadata: { firebaseStorageDownloadTokens: token, uploadedBy: "charm-nest-designs" } } });
  return { path, url: designUrl(bucket.name, path, token) };
}
/* (TQ1, Paul 9 Nov 2026) a design holding a photograph traced at its full detail (a cat at 16 greys on a 10 mm charm: 4.2 MB of path) is more than one function call carries as JSON:
   the page sends it gzipped (designGz: base64 of the gzip of the design's JSON, its faces as a version keeps them, path strings: Designs.encodeFaces), and a version that big is
   answered by designGet with the link to its faces in Storage (facesUrl, read through charmNestAsset) rather than inline: an answer is at most 6 MB. */
const DESIGN_WIRE = { gz: 4200000, inlineGet: 2500000 };
function designOf(b) {
  if (b.designGz == null || b.designGz === "") return b.design;
  const raw = String(b.designGz);
  if (raw.length > Math.ceil(DESIGN_WIRE.gz / 3) * 4 + 8) return { error: `the design is ${Math.ceil(raw.length * 0.75 / 1e5) / 10} MB gzipped; one save carries at most ${DESIGN_WIRE.gz / 1e6} MB` };
  let d; try { d = JSON.parse(require("zlib").gunzipSync(Buffer.from(raw, "base64"), { maxOutputLength: Designs.LIMITS.bytes + 1000000 }).toString("utf8")); } catch (_) { return { error: "the design sent is not a gzip of its JSON" }; }
  if (d && typeof d === "object" && d.facesStored === true) { delete d.facesStored; if (d.faces && typeof d.faces === "object") d.faces = Designs.decodeFaces(d.faces); }
  return d;
}
async function op_designPut(b) {
  const by = str(b.by, 80).trim(); if (!by) return { error: "a design is saved with the name of the signed-in person who made it", status: 400 };
  const sent = designOf(b); if (sent && sent.error && !sent.faces) return { error: sent.error, status: 400 };
  const c = Designs.clean(sent); if (c.error) return { error: c.error, status: 400 };
  const crypto = require("crypto"), d = c.design, hash = Designs.sha256Sync(Designs.canonical(d));
  const id = d.id || "d" + Date.now().toString(36) + crypto.randomBytes(3).toString("hex"), base = PREFIX ? "charmnest/sandbox/designs/" : "charmnest/designs/";
  let thumb = null;
  if (b.thumb != null && b.thumb !== "") {
    const buf = Buffer.from(String(b.thumb).replace(/^data:image\/png;base64,/, ""), "base64");
    if (buf.length < 8 || buf.length > Designs.LIMITS.thumb || buf.readUInt32BE(0) !== 0x89504e47) return { error: `the design's picture is a PNG of at most ${Designs.LIMITS.thumb / 1024} KB`, status: 400 };
    try { thumb = await designFile(base + "thumbs/" + hash + ".png", buf, "image/png"); } catch (e) { console.warn("[charmNestLibrary] designPut: the picture was not kept:", (e && e.message) || e); }
  } else thumb = await designFileAt(base + "thumbs/" + hash + ".png");   // (no picture sent: the same drawing's, when one was kept)
  // a very big design (a traced photograph) keeps its faces in Storage beside its record (a record holds at most 1 MB), named by their own bytes
  let facesPath = null;
  if (c.bytes > Designs.LIMITS.inline) { const text = JSON.stringify(c.stored); facesPath = (await designFile(base + "faces/" + id + "/" + crypto.createHash("sha256").update(text).digest("hex").slice(0, 32) + ".json.gz", require("zlib").gzipSync(text), "application/octet-stream")).path; }
  const ref = col(DESIGNS).doc(id), rv = designRevRef();
  return db.runTransaction(async tx => {
    const [cur, rs] = await txGetAll(tx, [ref, rv]), old = cur.exists ? cur.data() || {} : null, r = rs.exists ? rs.data() || {} : {};
    const epoch = /^[0-9a-z]{4,12}$/.test(String(r.epoch || "")) ? String(r.epoch) : crypto.randomBytes(5).readUIntBE(0, 5).toString(36), n = num(r.n), seq = n + 1;
    const version = num(old && old.version) + 1, at = Math.max(Date.now(), num(old && old.at) + 1);
    const pic = thumb || (old && old.hash === hash && old.thumbUrl ? { url: old.thumbUrl, path: old.thumbPath || null } : null);   // (the same drawing saved again under another name keeps its picture)
    const union = (list, v) => [...new Set((Array.isArray(list) ? list : []).concat(v ? [v] : []))].slice(-50);
    const head = { id, name: d.name, version, seq, thumbUrl: pic ? pic.url : null, thumbPath: pic ? pic.path : null, widthMm: d.widthMm, heightMm: d.heightMm, orderId: d.orderId, customName: d.customName, by, at, source: d.source, hash,
      orders: union(old && old.orders, d.orderId), people: union(old && old.people, by), createdBy: (old && old.createdBy) || by, createdAt: num(old && old.createdAt) || at };
    head.words = Designs.wordsOf(head);
    tx.set(ref.collection("versions").doc(String(version)), { id, version, name: d.name, faces: facesPath ? null : c.stored, facesPath, bytes: c.bytes, ops: c.ops, widthMm: d.widthMm, heightMm: d.heightMm, source: d.source, orderId: d.orderId, customName: d.customName, by, at, hash, thumbUrl: head.thumbUrl, thumbPath: head.thumbPath, createdAt: FV.serverTimestamp() });
    tx.set(ref, Object.assign({}, head, { updatedAt: FV.serverTimestamp() }));
    tx.set(rv, { n: seq, epoch, at });
    return { ok: true, id, version, at, hash, rev: epoch + "." + seq, prev: r.epoch === epoch ? epoch + "." + n : null, row: designRow(id, head) };
  });
}
async function op_designList(b) {
  const limit = Math.min(DESIGN_PART, Math.max(1, Math.floor(num(b.limit)) || 300));
  const by = str(b.by, 80).trim(), orderId = String(b.orderId == null ? "" : b.orderId).trim(), q = Designs.fold(str(b.q, 120));
  if (orderId && !DESIGN_ORDER.test(orderId)) return { error: "orderId is an order number or CUSTOM-<yyyymmdd>-<n>", status: 400 };
  const rowsOf = snap => snap.docs.map(s => designRow(s.id, Object.assign({}, s.data() || {}))), seqOf = snap => num((snap.docs[snap.docs.length - 1].data() || {}).seq);
  if (by || orderId || q) {
    // the cloud's own search: ONE array-contains (an order, a person, or the longest whole word of q), the rest matched in the answer
    const terms = q.split(" ").filter(Boolean), word = terms.join(" ").split(/[^a-z0-9]+/).filter(w => w && w.length <= 32).sort((x, y) => y.length - x.length)[0] || "";
    if (!orderId && !by && !word) return { designs: [], next: null, upTo: null };
    const snap = await (orderId ? col(DESIGNS).where("orders", "array-contains", orderId) : by ? col(DESIGNS).where("people", "array-contains", by) : col(DESIGNS).where("words", "array-contains", word)).limit(DESIGN_PART).select(...DESIGN_ROW, "people", "seq").get();
    const hits = snap.docs.map(s => Object.assign({ id: s.id }, s.data() || {})).filter(x => (!by || (x.people || []).includes(by)) && (!orderId || (x.orders || []).includes(orderId)) && terms.every(t => Designs.hayOf(x).includes(t)));
    hits.sort((x, y) => num(y.seq) - num(x.seq));
    return { designs: hits.slice(0, limit).map(x => designRow(x.id, x)), next: null, upTo: null, truncated: snap.size >= DESIGN_PART || hits.length > limit };
  }
  const cursor = b.cursor != null && b.cursor !== "" && Number.isInteger(+b.cursor) && +b.cursor >= 0 ? +b.cursor : null;
  const sm = DESIGN_REV.exec(typeof b.since === "string" ? b.since : typeof b.ifRev === "string" ? b.ifRev : "");
  const page = async (since, after) => {   // since: the designs saved after that count, oldest first; else the newest first, `after` a cursor
    const snap = await (since != null ? col(DESIGNS).where("seq", ">", Math.max(since, after == null ? 0 : after)).orderBy("seq") : after == null ? col(DESIGNS).orderBy("seq", "desc") : col(DESIGNS).orderBy("seq", "desc").startAfter(after)).limit(limit).select(...DESIGN_ROW, "seq").get();
    return { designs: rowsOf(snap), next: snap.size >= limit ? seqOf(snap) : null };
  };
  if (cursor != null) return Object.assign(await page(sm ? +sm[2] : null, cursor), { upTo: null });   // (a later part: the first part said upTo)
  // the count first (one read): a write landing after it is sent again next time, never missed
  const rs = await designRevRef().get(), r = rs.exists ? rs.data() || {} : {}, epoch = String(r.epoch || ""), n = num(r.n), upTo = epoch ? epoch + "." + n : "0";
  if (sm && epoch && sm[1] === epoch) { if (+sm[2] >= n) return { designs: [], next: null, upTo, unchanged: true }; return Object.assign(await page(+sm[2], null), { upTo }); }
  return Object.assign(await page(null, null), { upTo }, sm ? { reset: true } : {});   // (a revision the count does not know: it began again, a sandbox reset: the page drops what it holds)
}
async function op_designGet(b) {
  const id = str(b.id, 80); if (!DESIGN_ID.test(id)) return { error: "bad design id", status: 400 };
  const ref = col(DESIGNS).doc(id);
  let v = Number.isInteger(+b.version) && +b.version > 0 ? +b.version : 0;
  if (!v) { const s = await ref.get(); v = s.exists ? num((s.data() || {}).version) : 0; if (!v) return { design: null }; }
  const s = await ref.collection("versions").doc(String(v)).get(); if (!s.exists) return { design: null };
  const x = s.data() || {};
  let stored = x.faces, facesUrl = null;
  // (TQ1) a version too big to answer inline: the link to its faces (the page reads and unzips them, CharmNestDesigns.get)
  if (!stored && x.facesPath && num(x.bytes) > DESIGN_WIRE.inlineGet) { const f = await designFileAt(String(x.facesPath)); if (f) facesUrl = f.url; }
  if (!stored && x.facesPath && !facesUrl) { const [buf] = await admin.storage().bucket().file(String(x.facesPath)).download(); stored = JSON.parse(require("zlib").gunzipSync(buf).toString("utf8")); }
  const design = { id, version: v, name: x.name, faces: facesUrl ? null : Designs.decodeFaces(stored || {}), ...(facesUrl ? { facesUrl, facesGz: true } : {}), widthMm: x.widthMm, heightMm: x.heightMm, source: x.source || null, orderId: x.orderId || null, customName: x.customName || null, by: x.by, at: num(x.at), hash: x.hash, thumbUrl: x.thumbUrl || null };
  if (b.history !== true) return { design };
  const h = await ref.collection("versions").orderBy("version", "desc").limit(100).select(...DESIGN_HISTORY).get();
  return { design, history: h.docs.map(d => Object.fromEntries(DESIGN_HISTORY.map(k => [k, (d.data() || {})[k] === undefined ? null : (d.data() || {})[k]]))) };
}
Object.assign(OPS, { designPut: op_designPut, designList: op_designList, designGet: op_designGet }); ["designPut", "designList", "designGet"].forEach(op => NO_GEN_BUMP.add(op));

/* ── sign-in time (Paul, 28 Sep 23:53; plans/sign-in-sessions.md part L): sessionsList {since, until, limit} is the
   sorter's read of Station_Sessions, one document per sign-in, which the stations write through firebaseOrders
   ({session}, station-session.js). Read-only, behind this function's gate. One range on startAt, newest first: its
   single-field index, no composite. Bounded: a span of 62 days at most and 1,000 sessions (`truncated` says more were
   there). A session still open whose heartbeat stopped 15 minutes ago is closed here, when read, at its last heartbeat
   (endReason "closed"); one still beating is `live`, its minutes counted to the server's `now`. The id a PIN login keeps
   can be the PIN itself, so no employee id leaves this op. ── */
const SESSIONS = "Station_Sessions", SESSION_GONE_MS = 15 * 60000, SESSION_SPAN_MS = 62 * 86400000;
function sessionRow(id, d, now) {
  const startAt = ms(d.startAt); if (!(startAt > 0)) return null;
  const lastSeenAt = Math.max(startAt, ms(d.lastSeenAt) || startAt);
  let endAt = ms(d.endAt) || null, endReason = endAt ? str(d.endReason, 20) || null : null, live = false, minutes;
  if (endAt) minutes = Number.isFinite(+d.minutes) && d.minutes !== null && d.minutes !== "" ? +d.minutes : (endAt - startAt) / 60000;
  else if (now - lastSeenAt > SESSION_GONE_MS && !require("./_stationAutoSignout").keptOpen(d, now)) { endAt = lastSeenAt; endReason = "closed"; minutes = (lastSeenAt - startAt) / 60000; }   // (a quiet Laser page inside its limit, or a Welding page before 17:00, is still signed in)
  else { live = true; minutes = (now - startAt) / 60000; }
  const row = { id: str(id, 120), person: require("./_activityKinds").personName(str(d.person, 80)), station: str(d.station, 20),   // (a known person's other spelling, "Anns", is listed as "Anna": the built-in table, no read; the stored session keeps its own) device: str(d.device, 40), computerId: str(d.computerId, 64), computerLabel: str(d.computerLabel, 80),
    startAt, lastSeenAt, endAt, endReason, minutes: Math.max(0, Math.round(minutes * 10) / 10), live };
  // the station's own wording for a sign-out by the rules (Laser "1 hour without input", "5:00 pm · 30 min without input"; Welding "5:00 pm"): a short label for the Sign-ins window's pill
  if (endAt && (endReason === "idle" || endReason === "closing")) row.endPill = require("./_stationAutoSignout").endPill(row.station, endReason);
  return row;
}
/* FC5 (cost): the Sign-ins window asks every 30 s for up to 1,000 sessions of up to 62 days. What began before yesterday's New York midnight is final and is kept
   10 minutes in the instance; what began yesterday or today is kept while the employee data revision says no session started or ended (one tiny document,
   _employeeRev.js; a plain beat is not a change, so at most 2 minutes), and the auto sign-out rules are applied again to the kept rows on every call. */
const SESS_MEMO = new Map(), SESS_PAST_MS = 10 * 60000, SESS_REV_MAX_MS = 60000;
async function sessionSeg(key, a, z, limit, ttlOnly, rev) {
  const hit = SESS_MEMO.get(key), t = Date.now();
  if (hit && (t - hit.at < ttlOnly || (rev && hit.rev === rev && t - hit.at < SESS_REV_MAX_MS))) return hit.p;
  // the server's times are kept as milliseconds or as Firestore times, and one range never matches the other kind: both are read
  const TS = admin.firestore.Timestamp, ranges = [[a, z]];
  if (TS && typeof TS.fromMillis === "function") ranges.push([TS.fromMillis(a), TS.fromMillis(z)]);
  const entry = { at: t, rev: rev || "", p: Promise.all(ranges.map(([x, y]) => db.collection(SESSIONS).where("startAt", ">=", x).where("startAt", "<", y).orderBy("startAt", "desc").limit(limit + 1).get())).then(raw => {
    const seen = new Set(), rows = [];
    for (const snap of raw) for (const d of snap.docs) if (!seen.has(d.id)) { seen.add(d.id); rows.push(Object.assign({ id: d.id }, d.data() || {})); }
    return rows;
  }) };
  SESS_MEMO.set(key, entry);
  entry.p.catch(() => { if (SESS_MEMO.get(key) === entry) SESS_MEMO.delete(key); });
  if (SESS_MEMO.size > 40) for (const [k, e] of SESS_MEMO) if (t - e.at > SESS_PAST_MS) SESS_MEMO.delete(k);
  return entry.p;
}
async function op_sessionsList(b) {
  const now = Date.now();
  const until = Math.min(num(b.until) > 0 ? num(b.until) : now + 60000, now + 86400000);
  const since = Math.max(num(b.since) > 0 ? num(b.since) : until - 7 * 86400000, until - SESSION_SPAN_MS);
  if (!(since < until)) return { error: "since must be before until" };
  const limit = Math.max(1, Math.min(1000, Math.floor(num(b.limit)) || 500));
  const AS = require("./_stationAutoSignout");
  const split = AS.nyMidnightAfter(now - 47 * 3600e3);                 // about yesterday's New York midnight: what began before it is final
  const R = await require("./_employeeRev").read(db, now), rev = R && R.ok ? String(R.ses) : "";
  const segs = [];
  if (since < split) segs.push(sessionSeg(`past|${since}|${Math.min(until, split)}|${limit}`, since, Math.min(until, split), limit, SESS_PAST_MS, ""));
  if (until > split) segs.push(sessionSeg(`live|${Math.max(since, split)}|${limit}`, Math.max(since, split), until, limit, rev ? 0 : 0, rev));
  const lists = await Promise.all(segs);
  // the auto sign-out rules (_stationAutoSignout.js): a session idle for 10 minutes, past 5:00 pm Toronto with no recent input, or whose page died is ended at the person's last input (reason idle or closing).
  // They run on the clock: applied again, on a copy, to the rows kept, on every call (no read; a write only when a session now ends)
  const copies = lists.map(l => l.map(x => Object.assign({}, x)));
  for (const c of copies) await AS.settle({ db, prefix: "", now }, c);
  const seen = new Set(), rows = [];
  for (const c of copies) for (const d of c) if (!seen.has(d.id)) { seen.add(d.id); const r = sessionRow(d.id, d, now); if (r) rows.push(r); }
  rows.sort((x, y) => y.startAt - x.startAt || (x.id < y.id ? -1 : x.id > y.id ? 1 : 0));
  return { sessions: rows.slice(0, limit), truncated: rows.length > limit, since, until, now, goneAfterMs: SESSION_GONE_MS };
}
OPS.sessionsList = op_sessionsList;

/* ── laserSheetLast {by}: that person's newest standing sheet completion of the last 26 hours (_laserSheetTime.js). The Sorter page asks it to know the PREVIOUS
   completion of the person after a reload or on another computer, so its own figure for the next sheet counts from it (the server decides the stored figure itself). Read only. ── */
OPS.laserSheetLast = async b => {
  const by = str(b.by, 80).trim();
  if (!by) return { error: "Say whose clock" };
  const now = Date.now();
  return { ok: true, now, last: await require("./_laserSheetTime").lastFor(db, PREFIX, by, now) };
};

/* ── The Library's moves (charm-nest-flow.js, window.LibraryFlow; Paul, 3 Oct: drag a sheet or a set between In progress,
   Laser cutting and Completed, forwards and backwards). Where a sheet or set stands is read from its records, never stored:
   completed = laserDoneAt, Laser cutting = every check passed, In progress = the rest. What a move can do itself is
   written by the ops that already own it (laserDone: marking, process seals, op_laserStatus' recordProcessReadiness);
   the only new fact is a person's HOLD (`laserHold` on a sheet: {at, by, note}), which takes a ready sheet back to In
   progress without touching one approval, seal or cut record (Readiness.sheet: a held sheet is not included).
   · flowState  {sheetIds, setIds, move?}   read only: laserStatus' records and sets, each set's own record, and whether each run is open.
     With `move` ({kind, id, to:{set|newSet}, together?}) for a move into or out of a set it also answers the cardinal rule of a Set
     of Sheets (charm-nest-shared-orders.js: sheets that share a multi-piece order are always in ONE set): `shared`, the orders such a
     move would split (each with its pieces, the sheets on each side and any sheet that cannot change set, with the reason), and `group`,
     the sheets that must travel together. · sharedOrders {kind, id, to, together?}   the same answer alone (read only).
     flowApply has no membership step (hold / release / seal never change a sheet's set), so it has nothing to refuse for the rule;
     the writes that do change membership are the page's putSheet / setUpdate, and setUpdate refuses to record a set complete while a
     sheet that shares one of its multi-piece orders is outside it (the list of orders and sheets in the answer). A move whose plan
     the cloud says splits an order is refused by the page at commit, which plans again from these records first.
   · flowApply  {steps:[{type:"hold"|"release", sheetIds, note}], expect?, by}   all steps in ONE transaction: every sheet is read first and
     checked against `expect` ({sheetId:{held:bool}}, what the plan saw), so a sheet changed since the plan was made refuses the
     whole call and nothing is written. A repeat finds the sheets as asked and writes nothing (idempotent). Each change adds an
     entry to the sheet's flowHistory (append only, newest 100) and a note on each of its orders' timelines.
   · flowApply  {steps:[{type:"seal", kind:"sheet"|"set", id}], by}   records the readiness seal by the person, exactly as laserStatus
     does for the active view (recordProcessReadiness: only when the group is ready and has none yet; history is never replaced).
   · A set advances as ONE (round 7): flowState also answers `gates` ({setId: {ready, reason, blockers, toApprove}}, Readiness.setGate over
     each set of several sheets), and flowApply REFUSES (409, nothing written, `blockers` and `setId` in the answer) a release or a seal
     for a sheet of such a set while any sheet of it is not ready to be approved; a hold, a step that only restores what a failed move
     changed (`restore: true`) and a sheet in no set or in a set of one are as before. ── */
async function op_flowState(b) {
  const sheetIds = [...new Set((b.sheetIds || []).filter(isId))].slice(0, 300), askedSets = [...new Set((b.setIds || []).filter(isId))].slice(0, 100);
  const status = await op_laserStatus({ sheetIds, setIds: askedSets, recordSeals: false });
  const ids = [...new Set(askedSets.concat((status.sets || []).map(x => x.setId)))].filter(isId).slice(0, 200), docs = [];
  for (let i = 0; i < ids.length; i += 100) for (const d of await db.getAll(...ids.slice(i, i + 100).map(id => col(SETS).doc(id)))) {
    if (!d.exists) continue;
    const x = d.data();
    docs.push({ setId: d.id, seq: num(x.seq) || null, day: x.day || null, name: x.name || null, runId: x.runId || null, status: x.status || null, committedAt: ms(x.committedAt) || num(x.committedAt) || null, sheetIds: x.sheetIds || [], materials: x.materials || [], laserDoneAt: num(x.laserDoneAt) || null, laserDoneBy: x.laserDoneBy || null, processReady: !!x.processReady, processSeals: Readiness.processStamps(x), laserOverride: overrideOf(x) });
  }
  const runIds = [...new Set((status.sheets || []).map(x => x.runId).concat(docs.map(x => x.runId)).filter(isId))].slice(0, 100), runs = {};
  // one batch asking only for `status` (a run record is a big document; the page asks every few seconds): same answer, one round trip
  if (runIds.length) for (const r of await db.getAll(...runIds.map(id => col(RUNS).doc(id)), { fieldMask: ["status"] })) runs[r.id] = { exists: r.exists, open: r.exists && !["complete", "abandoned"].includes(String((r.data() || {}).status || "")) };
  // the cardinal rule of a Set of Sheets (below): for a move into a set, the orders it would split, read from the records
  const mv = b.move && typeof b.move === "object" ? b.move : null;
  const shared = mv && mv.to && (mv.to.set || mv.to.newSet || mv.to.leave) ? await sharedAnswer(mv) : null;
  // (SETFIX B) a sheet moved into a set: the set as it would be after the move (the sheet, the sheets dropped on, and the partners that come with it), judged by the owner's rules
  let rules = null;
  if (mv && mv.kind !== "set" && mv.to && isId(mv.to.set) && isId(mv.id)) {
    const g = shared && shared.group, fixed = new Set(((g && g.fixed) || []).map(f => f.sheetId));
    const mates = ((g && g.members) || []).filter(m => m && m.id && !m.setId && !fixed.has(m.id)).map(m => m.id);
    rules = await joinRulesFor(String(mv.to.set), [str(mv.id, 80)].concat((Array.isArray(mv.also) ? mv.also : []).slice(0, 4), mates));
  }
  // a set of several sheets advances as one: its gate (Readiness.setGate) from these same records, so the page can say why none of it is approved
  const gates = {};
  for (const x of docs) if ((x.sheetIds || []).length > 1) { const g = Readiness.setGate({ ...x, name: x.name || (x.seq ? "Set " + x.seq : "") }, (status.sheets || []).filter(r => r.setId === x.setId)); gates[x.setId] = { ready: g.ready, reason: g.reason, blockers: g.blockers, toApprove: g.toApprove }; }
  return { sheets: status.sheets || [], sets: status.sets || [], setDocs: docs, runs, gates, checkedAt: Date.now(), ...(shared ? { shared: shared.shared, group: shared.group } : {}), ...(rules ? { rules } : {}) };
}
/* ── The cardinal rule of a Set of Sheets (Paul, 5 Oct 2026; charm-nest-shared-orders.js, window.SharedOrders, which this
   file shares): every sheet that shares a multi-piece order with another is in the SAME set. Read only here: the sheets that
   hold pieces of the moving sheets' orders (one query by order for each step outwards, a few steps at most), their sets for
   the reasons a sheet cannot change set (cut, completed, set committed), and the core's answer. `to` is {set} or {newSet}. ── */
const SharedRule = require("../../charm-nest-shared-orders.js").core;
const SetRepair = require("../../charm-nest-set-repair.js");      // (SETREPAIR, Paul 17 Oct 2026) the owner's set rules, read by CharmNestSetInvariants.check: a set that breaks them is never approved
const SHARED_FIELDS = ["id", "sheetId", "metal", "metalLabel", "page", "sheetIndex", "setId", "draft", "solidIncluded", "poolIds", "orders", "archived", "runId", "laserDoneAt", "roseCutAt", "fileBase", "pieceSides", "releaseFull", "placedCount"];   // (pieceSides: a record that says which side each piece is, when two bodies of a mismatched pair share an id)
const sharedOrdersOf = d => [...new Set((Array.isArray(d.orders) ? d.orders.map(String) : []).concat((Array.isArray(d.poolIds) ? d.poolIds : []).map(orderOfKey)).filter(x => /^\d{1,30}$/.test(x)))];
/** The sheets that share orders with `seedIds`, outwards (a sheet that shares with a sheet that shares): { sheets: [core sheets], more: true when a cap cut it short }. */
async function sharedSheets(seedIds, { rounds = 4, cap = 500 } = {}) {
  const docs = new Map(), seenOrders = new Set();
  const take = (id, data) => { if (data && !data.archived && !docs.has(id)) { docs.set(id, { ...data, id }); return true; } return false; };
  let frontier = [];
  const ids = [...new Set(seedIds.filter(isId))].slice(0, 300);
  for (let i = 0; i < ids.length; i += 100) for (const d of await db.getAll(...ids.slice(i, i + 100).map(id => col(SHEETS).doc(id)), { fieldMask: SHARED_FIELDS })) if (d.exists && take(d.id, d.data())) frontier.push(docs.get(d.id));
  let more = false;
  for (let round = 0; round < rounds && frontier.length; round++) {
    const orders = [];
    for (const d of frontier) for (const o of sharedOrdersOf(d)) if (!seenOrders.has(o)) { seenOrders.add(o); orders.push(o); }
    frontier = [];
    for (let i = 0; i < orders.length; i += 30) {
      const snap = await col(SHEETS).where("orders", "array-contains-any", orders.slice(i, i + 30)).select(...SHARED_FIELDS).get();
      for (const d of snap.docs) if (take(d.id, d.data())) frontier.push(docs.get(d.id));
    }
    if (docs.size > cap) { more = true; break; }
  }
  if (frontier.length && !more) more = true;       // (the last step found sheets whose own orders were not followed)
  const setIds = [...new Set([...docs.values()].filter(d => d.setId && !d.draft && d.solidIncluded !== false).map(d => String(d.setId)).filter(isId))], sets = new Map();
  for (let i = 0; i < setIds.length; i += 100) for (const d of await db.getAll(...setIds.slice(i, i + 100).map(id => col(SETS).doc(id)), { fieldMask: ["setId", "seq", "day", "name", "status", "committedAt", "laserDoneAt", "processReady"] })) if (d.exists) sets.set(d.id, d.data());
  const sheets = [...docs.values()].map(d => SharedRule.sheetOf(d, { label: sheetLabel(d), fixed: SharedRule.fixedWhy(d, SharedRule.effectiveSet(d) ? sets.get(String(d.setId)) : null) })).filter(Boolean);
  return { sheets, more, docs: [...docs.values()], setDocs: [...sets].map(([id, s]) => ({ ...s, setId: id })) };
}
async function sharedAnswer(move) {
  const kind = move.kind === "set" ? "set" : "sheet", id = str(move.id, 80), to = move.to || {};
  const dest = to.newSet ? "new" : isId(to.set) ? String(to.set) : null;
  let seeds = [id];
  if (kind === "set") { if (!isId(id)) return { shared: [], group: { ids: [], labels: [], orders: [], fixed: [] } }; const s = await col(SETS).doc(id).get(); seeds = s.exists ? (s.data().sheetIds || []).map(String) : []; }
  else if (!isId(id)) return { shared: [], group: { ids: [id], labels: [], orders: [], fixed: [] } };
  const { sheets, more } = await sharedSheets(seeds), by = new Map(sheets.map(s => [s.id, s]));
  let moving = kind === "set" ? seeds : [id];
  if (move.together && kind === "sheet") moving = SharedRule.groupOf(sheets, id).ids;
  const items = SharedRule.between(sheets, moving, kind === "set" && !dest ? id : dest);
  const g = kind === "sheet" ? SharedRule.groupOf(sheets, id) : { ids: moving, orders: [] };
  return { shared: items, group: { ids: g.ids, labels: g.ids.map(i => (by.get(i) || {}).label || i), members: g.ids.map(i => ({ id: i, label: (by.get(i) || {}).label || i, setId: (by.get(i) || {}).setId || null, metal: (by.get(i) || {}).metal || "" })), orders: g.orders, fixed: g.ids.filter(i => by.get(i) && by.get(i).fixed).map(i => ({ sheetId: i, sheetLabel: by.get(i).label, why: by.get(i).fixed })), ...(more ? { more: true } : {}) } };
}
/** The orders of a set's sheets that also have pieces on a sheet outside it that COULD still join it (not cut, not in a committed set). */
async function splitOfSet(setId, memberIds) {
  const { sheets, setDocs } = await sharedSheets(memberIds);
  let items = SharedRule.between(sheets, memberIds, setId);
  // (Paul, 26 Oct 2026: an order a Rose Gold / 10K / 14K sheet shares with GF / SS sheets outside its ONE set is a known split, never a reason to refuse the set: the page's Gate.cardinalSplit reads the same)
  if (typeof SharedRule.greenHomes === "function") {
    const docOf = sid => setDocs.find(s => String(s.setId) === sid);
    // (the set it cannot leave: the laser cut it, or its set is approved for laser cutting or committed; a recorded green-line cut alone pins nothing, Paul 26 Oct 2026)
    const homes = SharedRule.greenHomes(sheets, { rank: sid => { const d = docOf(sid); return d ? [String(d.day || ""), +d.seq || 0] : ["~", Infinity]; }, open: sid => { const d = docOf(sid); return !d || !SetRepair.exempt(d); },
      fixed: s => { if (!s.setId) return null; const d = docOf(String(s.setId)); return s.laserDone || (d && (SetRepair.exempt(d) || d.processReady || +d.laserDoneAt > 0)) ? String(s.setId) : null; } });
    items = SharedRule.realPartners(sheets, items, setId, homes);
  }
  const by = new Map(sheets.map(s => [s.id, s]));
  return items.filter(it => it.thereIds.some(i => by.get(i) && !by.get(i).fixed));
}
async function op_sharedOrders(b) {
  const to = b.to && typeof b.to === "object" ? b.to : {};
  return { ok: true, ...(await sharedAnswer({ kind: b.kind, id: b.id, to, together: !!b.together })) };
}
/* ── A set advances as ONE (Paul, 5 Oct 2026, round 7: "you cannot have a green approved button on a single sheet that is part of a set
   where the other sheets are not ready yet"). Readiness.setGate (charm-nest-readiness.js) is the one truth the page's buttons read:
   every sheet of a set of several ready to be approved (the lone button's hard test), or none is. This is its server twin: an
   approving step (a hold lifted, a ready seal) for a sheet of such a set is REFUSED, and nothing is written, while any sheet of
   the set is not, so a stale page cannot approve half a set. A set of one sheet and a sheet in no set are as before; so are the
   steps that go the other way (a hold) and a step that restores what a failed move had changed (`restore: true`). ── */
async function setGatesFor(setIds, known) {
  const ids = [...new Set((setIds || []).filter(isId))].slice(0, 50), out = new Map();
  for (let i = 0; i < ids.length; i += 100) for (const d of await db.getAll(...ids.slice(i, i + 100).map(id => col(SETS).doc(id)))) {
    if (!d.exists) continue;
    const doc = { setId: d.id, ...d.data() }, members = [...new Set((doc.sheetIds || []).filter(isId))];
    if (!members.length) continue;   // (audit, 25 Oct 2026: a set of ONE sheet is gated too: an uncommitted set needs a completed GF and a completed SS sheet, R1; Readiness.setGate also reads that sheet's own test)
    const sheets = new Map((known || []).filter(x => x.setId === d.id).map(x => [x.id, x])), missing = members.filter(m => !sheets.has(m));
    for (let j = 0; j < missing.length; j += 100) for (const r of await db.getAll(...missing.slice(j, j + 100).map(m => col(SHEETS).doc(m)), { fieldMask: SLIM_SHEET.concat(["placements"]) })) if (r.exists && !r.data().archived) sheets.set(r.id, { ...r.data(), id: r.id });
    const records = await readinessRecords([...sheets.values()]);
    // (SETREPAIR) and the owner's rules: a set that breaks them is never approved, however ready its sheets are (null for a right set and for every committed / completed / replaced one)
    out.set(d.id, { set: doc, gate: Readiness.setGate({ ...doc, name: doc.name || (doc.seq ? "Set " + doc.seq : "") }, records), breaks: (await ruleBreaksFor([d.id])).get(d.id) || null });
  }
  return out;
}
/** (SETREPAIR, Paul 17 Oct 2026: "I want you to fix it once and for all.") The sets among `setIds` that break the owner's rules (charm-nest-set-invariants.js check, read through
 *  charm-nest-set-repair.js diagnose): Map setId -> { name, line, short, items }. An UNCOMMITTED set of several sheets only: a set committed to the station, completed or replaced is never
 *  judged (SetRules.exempt). The check needs every sheet an order chain runs through, members and the sheets outside the set that share an order with them (sharedSheets), and reads
 *  the Rose Gold / 10K / 14K sheets' back-engraving report. It runs only where something is approved (this gate), never on a polled read. A read that fails does not stop the shop:
 *  the page's own button is grey for the same set, and the failure is logged. */
async function ruleBreaksFor(setIds) {
  const out = new Map(), ids = [...new Set((setIds || []).filter(isId))].slice(0, 20);
  for (const setId of ids) {
    try {
      const sd = await col(SETS).doc(setId).get(); if (!sd.exists) continue;
      const doc = { ...sd.data(), setId }, members = [...new Set((doc.sheetIds || []).filter(isId))].slice(0, 300);
      if (!members.length || SetRepair.exempt(doc)) continue;
      const { docs, setDocs } = await sharedSheets(members);
      const rows = docs.map(d => ({ ...d, id: d.id }));
      // the back-engraving report of a gold-family member (the green-line rule reads it): the readiness records of those sheets alone
      const gold = rows.filter(r => members.includes(r.id) && CutLine.cuts(r.metal));
      if (gold.length) {
        const full = []; for (let i = 0; i < gold.length; i += 100) for (const d of await db.getAll(...gold.slice(i, i + 100).map(r => col(SHEETS).doc(r.id)), { fieldMask: SLIM_SHEET.concat(["placements"]) })) if (d.exists && !d.data().archived) full.push({ ...d.data(), id: d.id });
        for (const r of await readinessRecords(full)) { const at = rows.findIndex(x => x.id === r.id); if (at >= 0) rows[at] = { ...rows[at], laser: r.laser }; }
      }
      const diag = SetRepair.diagnose([doc].concat(setDocs.filter(s => s.setId !== setId)), rows, {});
      if (diag.bySet[setId]) out.set(setId, diag.bySet[setId]);
      else {   // (audit, 25 Oct 2026, R10 / R15: a set with a partner still to add (an uncut Rose Gold / 10K / 14K sheet, a partial sheet) cannot be approved: the checker's canApprove. The page's button
               //  is grey for it (cardinalWait); the server approved it, so a stale or second screen could)
        const partners = ((diag.result && diag.result.partners) || []).filter(p => p.set === setId);
        if (partners.length) {
          const name = doc.name || (doc.seq ? "Set " + doc.seq : "This set"), names = [...new Set(partners.map(p => p.name))];
          // (Paul, 26 Oct 2026: a 10K / 14K sheet is never cut or approved by itself: the set waits for a person to approve it and cut its green line, said in the page's own words, SetRules.goldWaitWords)
          const solidUncut = p => { const r = rows.find(x => x.id === p.sheet); return !!r && isSolid(r.metal) && !r.roseCutAt && !(num(r.laserDoneAt) > 0); };
          const words = partners.map(p => `${p.name}: ${solidUncut(p) ? "approve it and cut its green line (Approve & cut green line, on the set's card in the Library)" : (p.reasons || [])[0] || "add that sheet to this set"}`).join("; ");
          out.set(setId, { setId, name, items: partners.map(p => ({ rule: "partner", ruleNo: 10, sheets: [p.sheet], names: [p.name], message: (p.reasons || []).join("; ") })), line: `${name} shares orders with a sheet that is not in it yet (${words})`, short: `waits for ${names.join(", ")}`, rules: [10], sheets: partners.map(p => p.sheet), names });
        }
      }
    } catch (e) { console.warn("[charmNestLibrary] the rules of set", setId, "could not be read (the page's button is grey for it all the same):", e && e.message); }
  }
  return out;
}
/** (SETFIX B, Paul 17 Oct 2026: "a sheet someone drags into a formed set can make that set unapprovable".) What putting the sheets `joinIds` into the set `setId` would do to the owner's rules:
 *  charm-nest-set-repair.js joinCheck (the set after the move judged by CharmNestSetInvariants.check against the set before; only a FORMED, uncommitted set is judged), read from the records:
 *  the set, its sheets and every sheet an order chain runs through (sharedSheets). opts.rules: only those rules; opts.overlay: {sheetId: fields this very save writes}.
 *  -> { ok, setId, label, detail, rules, sheets, lines }. A read that fails answers ok and is logged: the page's own plan and the approval gate still stand. */
const JOIN_RULES_AT_WRITE = ["partial"];   // (MINFLOOR, Paul 20 Nov 2026: a set bigger than the minimum is never refused)      // (at the write itself only the rules a saved record always answers: the run's own assembly is never refused for a record still on its way)
const JOIN_OVERLAY = ["metal", "releaseFull", "poolIds", "orders", "placedCount", "density"];
async function joinRulesFor(setId, joinIds, opts = {}) {
  const ok = { ok: true, setId };
  try {
    const ids = [...new Set((joinIds || []).map(x => str(x, 80)).filter(isId))].slice(0, 20);
    if (!isId(setId) || !ids.length) return ok;
    const sd = await col(SETS).doc(setId).get(); if (!sd.exists) return ok;
    const doc = { ...sd.data(), setId };
    if (SetRepair.exempt(doc)) return ok;
    const members = [...new Set((doc.sheetIds || []).filter(isId))].slice(0, 300);
    const { docs, setDocs } = await sharedSheets(members.concat(ids));
    const over = opts.overlay || {}, rows = docs.map(d => { const o = over[d.id]; return o ? { ...d, ...Object.fromEntries(JOIN_OVERLAY.filter(k => Object.prototype.hasOwnProperty.call(o, k)).map(k => [k, o[k]])), id: d.id } : { ...d, id: d.id }; });
    return { ...SetRepair.joinCheck(doc, ids, rows, setDocs.filter(s => s.setId !== setId), opts.rules ? { rules: opts.rules } : {}), setId };
  } catch (e) { console.warn("[charmNestLibrary] the rules of set", setId, "could not be read for a move into it (the page's plan and the approval gate stand):", e && e.message); return ok; }
}
/** The plain refusal of a write that would make a set break the owner's rules (SETFIX B). */
const joinRefusal = r => ({ error: `${r.label}. ${r.detail}`.trim(), status: 409, setId: r.setId, rule: (r.items && r.items[0] && r.items[0].rule) || "", rules: r.rules || [], refused: "setRules" });
/** null when every approving step in `steps` may go ahead, else the refusal ({error, status:409, blockers, set}). */
async function approveGate(steps) {
  const sheetIds = new Set(), setIds = new Set();
  for (const x of steps) {
    if (!x || x.restore === true || x.joined === true) continue;      // (a restoring step, or a hold lifted because the sheet is in a set again: neither approves anything)
    if (x.type === "release") for (const i of (x.sheetIds || [])) sheetIds.add(str(i, 80));
    else if (x.type === "seal") (x.kind === "set" ? setIds : sheetIds).add(str(x.id, 80));
  }
  const ask = [...sheetIds].filter(isId), asked = new Map();
  for (let i = 0; i < ask.length; i += 100) for (const d of await db.getAll(...ask.slice(i, i + 100).map(id => col(SHEETS).doc(id)), { fieldMask: ["setId", "draft", "solidIncluded", "archived", "orders", "poolIds", "laserDoneAt", "processSeals"] })) {
    const x = d.exists ? d.data() : null;
    if (x) asked.set(d.id, x);
    if (x && !x.archived && x.setId && !x.draft && x.solidIncluded !== false) setIds.add(String(x.setId));
  }
  // an order in Review holds its sheet (and so its set): nothing approves while it sits on the sheet, whatever the page says
  {
    const sets = [...setIds].filter(isId), more = new Set();
    for (let i = 0; i < sets.length; i += 100) for (const d of await db.getAll(...sets.slice(i, i + 100).map(id => col(SETS).doc(id)), { fieldMask: ["sheetIds"] })) if (d.exists) for (const m of d.data().sheetIds || []) if (isId(m) && !asked.has(String(m))) more.add(String(m));
    const rest = [...more], got = [];
    for (let i = 0; i < rest.length; i += 100) for (const d of await db.getAll(...rest.slice(i, i + 100).map(id => col(SHEETS).doc(id)), { fieldMask: ["orders", "poolIds", "laserDoneAt", "archived", "processSeals"] })) if (d.exists) asked.set(d.id, d.data());
    for (const [id, x] of asked) if (x && !x.archived && !(num(x.laserDoneAt) > 0) && !Readiness.completedBefore(x)) got.push({ id, orders: Readiness.orderIds({ ...x, id }) });
    const reviewing = await openReviews(got.flatMap(g => g.orders));
    for (const g of got) { const rid = g.orders.find(r => reviewing.has(r)); if (rid) return { error: `Order ${rid} is in Review, so the sheet it is on cannot go on until it is resolved in the Review tab`, status: 409, orderId: rid, sheetId: g.id }; }
  }
  // NOCUTSPLIT (Paul, 4 Dec 2026): a cut never splits an order: the sets being approved, and a sheet approved in no set, with every live piece of their orders in them (or cut already)
  { const loose = [...asked].filter(([, x]) => x && !x.archived && !(num(x.laserDoneAt) > 0) && !(x.setId && !x.draft && x.solidIncluded !== false)).map(([id]) => id).filter(id => sheetIds.has(id));
    // (a piece on NO sheet is the order check's: the readiness seal below already records nothing for that set. What it lets through is a piece on ANOTHER sheet, not cut, outside it)
    const split = await cutSplitRefusal([...setIds], loose, { onSheetsOnly: true }); if (split) return split; }
  for (const [id, { set, gate, breaks: b }] of await setGatesFor([...setIds], null)) {
    // a set that breaks the owner's rules is never approved (SETREPAIR): the plain line of the rules it breaks, and the way out, the one press that puts it right (SETFIX A, Paul 17 Oct 2026:
    // "Cut RG Sheet 16" for a sheet whose green line is not cut, else "Rebuild this set correctly", on its card)
    if (b) return { error: `${b.line}, so it cannot be approved for laser cutting. ${(b.remedy && b.remedy.server) || 'Press "Rebuild this set correctly" on its card in the Library'}`, status: 409, setId: id, breaks: b.items, ...(b.remedy ? { remedy: b.remedy } : {}), blockers: [{ sheetId: "", sheetLabel: b.name, step: "nesting", why: b.short, text: `${b.name} · ${b.short}`, rule: "setBreaks" }] };
    if (!gate.ready) return { error: `${gate.setLabel === "This set" ? "This set" : gate.setLabel} is approved together, so every sheet of it must be ready first: ${gate.reason}`, status: 409, blockers: gate.blockers, setId: id };
  }
  return null;
}
/* ── Adding a sheet to, and taking a sheet out of, a set that is already committed (Paul, 7 Oct 2026, Library):
     "The User should be able to add/remove individual sheets from a set of sheets even in the Laser cutting process as long as
      A. there are NO shared pieces from a multi-piece order on that particular sheet shared with other sheets in the same Set,
      B. the sheet has NOT been marked by the user as completed (Laser cut)."
   charm-nest-set-edit.js is the ONE rule (SetEdit.verifyMoves), read here inside the transaction from the sheets, their sets and the
   sheets that share an order with them, and by the page's plan from the same records. What the edit writes:
   · each sheet that moves: its membership fields (draft, setId, setSeq, sheetIndex, solidIncluded, label, fileBase) and a flowHistory entry;
     a sheet taken out is also HELD back from Laser cutting (laserHold, as a person's hold is), so the open run does not pull it into
     its next set by itself; a sheet put in has the hold this edit made lifted (a person's own hold stays). Never a seal, a stamp, an
     approval or a cut record: those are not touched, so they stay on the sheet for good.
   · each set it changes: sheetIds, materials, the order lines of the copies on the moved sheets, the label list, `labels` emptied
     (the old labels PDF and manifest no longer describe the set until the page has remade them: setFiles), `committed` without the
     orders that left with their only sheet (listed in `committedOut` with who and when), `setEdit` {at, by} and a flowHistory entry.
     The rest of the set stays committed, keeps its seals and its place; a set whose remaining sheets are all cut is completed with the
     time and name of the last cut (nobody is marked as having cut anything).
   · one note on the timeline of each order of each moved sheet.
   Pool rows and the Design Station's archive records are not rewritten (a piece's place is read from the saved sheets, getOrderPieces).
   putSheet and setUpdate leave this membership alone for a page that still holds the old one. ── */
const SetEdit = require("../../charm-nest-set-edit.js");
const JOINED_NOTE = "Put back in a set";
// (releaseFull, placedCount: charm-nest-set-rules.js reads them, to tell a Completed sheet from one that is still filling)
const EDIT_SHEET = SHARED_FIELDS.concat(["shippedOut","roseDestination","cutApproved", "laserDoneBy", "laserHold", "flowHistory", "fileBase", "folder", "setSeq", "label", "releaseFull", "placedCount", "density"]);
const EDIT_MEMBER = SHARED_FIELDS.concat(["shippedOut","roseDestination","laserDoneBy", "releaseFull", "placedCount", "density"]);
const isSolid = m => m === "gold10k" || m === "gold14k";
/** What the pieces of the shared orders in a refusal ARE, from their pool rows (side, form, sku), as SharedOrders' `meta`: key -> {side, form, sku}. At most 24 rows, read inside the
 *  caller's transaction before it writes; null when there is nothing to read. */
async function pieceMeta(tx, items) {
  const ids = [...new Set((items || []).flatMap(i => (i.pieces || []).map(p => str(p && p.key, 80))).filter(isPoolId))].slice(0, 24);
  if (!ids.length) return null;
  const map = new Map();
  for (const d of await txGetAll(tx, ids.map(id => col(POOL).doc(id)), ["side", "form", "sku", "bodyIndex"])) if (d.exists) { const x = d.data(); map.set(d.id, { side: x.side === "L" || x.side === "R" ? x.side : null, form: x.form || "", sku: x.sku || "", bodyIndex: x.bodyIndex != null && Number.isFinite(+x.bodyIndex) ? +x.bodyIndex : null }); }
  return map.size ? (k => map.get(String(k)) || null) : null;
}
/** RETIRED (Paul, 27 Oct 2026): a 10K, 14K or Rose Gold sheet joins a set by its approval like any sheet, and its set waits for its back engravings (SetEdit.engravingGap is always null).
 *  Nothing is read for it any more; the plan's `engravings` stays empty. */
async function joinEngravings() { return {}; }
async function applySetMembers(step, by, device, via) {
  const moves = [], seen = new Set();
  for (const m of (Array.isArray(step.moves) ? step.moves : []).slice(0, 12)) {
    const id = str(m && m.sheetId, 80), to = m && m.to ? str(m.to, 80) : null;
    if (!isId(id) || (m && m.to && !isId(to))) return { error: "bad sheet or set id", status: 400 };
    if (!seen.has(id)) { seen.add(id); moves.push({ id, to, pulled: !!(m && m.pulled), run: !!(m && m.run && !to), cut: !!(m && m.cut === true && to) }); }
  }
  // the runs this page holds open (Paul, 10 Oct: a sheet of the set the open run is still making may be taken out from the screen that holds that run)
  const owned = [...new Set((Array.isArray(step.owned) ? step.owned : []).map(x => str(x, 80)).filter(isId))].slice(0, 10);
  if (!moves.length) return { error: "no sheet to move", status: 400 };
  const expect = step.expect && typeof step.expect === "object" ? step.expect : {};
  // the sheets that share an order with a moving sheet (found now, read again inside the transaction)
  const near = (await sharedSheets(moves.map(m => m.id))).sheets.map(s => s.id).filter(id => !seen.has(id)).slice(0, 400);
  const engravings = await joinEngravings(moves);
  // (SETFIX B, Paul 17 Oct 2026) a move into a FORMED set that is not committed (a committed set's edit is SetEdit's rule, below): refused when the set would then break the owner's rules
  // (OWNEROVERRIDE, Paul 20 Nov 2026: "These are my fucking rules … you override them when I tell you"): the owner's own change of a set's sheets goes through whatever the set rules say;
  //  it is written in the set's and the sheets' history, and the sheets carry ownerSet so no page's later save puts them back where they were
  const override = step.override === true;
  if (!override) for (const to of [...new Set(moves.filter(m => m.to).map(m => m.to))]) {
    const r = await joinRulesFor(to, moves.filter(m => m.to === to).map(m => m.id), { rules: JOIN_RULES_AT_WRITE });
    if (!r.ok) return joinRefusal(r);
  }
  const at = Date.now();
  // (G3, Paul 21 Nov 2026: in mode "on" the cloud makes every open set, so "its run is open on another screen" is never true: a page's move of such a set's sheets is the cloud's request
  //  (charm-nest-flow.js asks it: roseCutAsk include / exclude), and a page that still sends it here is told so in those words)
  const cloudCarries = !PREFIX && driveModeOf(await driveDoc()) === "on";
  const res = await db.runTransaction(async tx => {
    const rec = new Map(), setDoc = new Map();
    const readSheets = async (list, mask) => { for (let i = 0; i < list.length; i += 100) for (const d of await txGetAll(tx, list.slice(i, i + 100).map(id => col(SHEETS).doc(id)), mask)) rec.set(d.id, d.exists ? { ...d.data(), id: d.id } : null); };
    await readSheets(moves.map(m => m.id), EDIT_SHEET);
    for (const m of moves) { if (!rec.get(m.id)) return { error: "There is no such sheet", status: 404 }; if (rec.get(m.id).archived) return { error: "That sheet was repacked into other sheets: it is no longer in the Library", status: 409 }; }
    const setIds = [...new Set(moves.flatMap(m => [SetEdit.inSetOf(rec.get(m.id)), m.to]).filter(Boolean))];
    for (const d of await txGetAll(tx, setIds.map(id => col(SETS).doc(id)))) setDoc.set(d.id, d.exists ? { ...d.data(), setId: d.id } : null);
    const memberIds = [...new Set([...setDoc.values()].flatMap(d => (d && Array.isArray(d.sheetIds) ? d.sheetIds : []).map(String)).filter(isId))].filter(id => !rec.has(id)).slice(0, 300);
    await readSheets(memberIds, EDIT_MEMBER);
    // a set that is not committed is made by its run: is that run open? (one small read of each run's status, only for such a set)
    const runs = {}, runIds = [...new Set([...setDoc.values()].filter(d => d && !SetEdit.committedSet(d) && isId(d.runId)).map(d => String(d.runId)))].slice(0, 20);
    if (runIds.length) for (const r of await txGetAll(tx, runIds.map(id => col(RUNS).doc(id)), ["status"])) runs[r.id] = { open: r.exists && !["complete", "abandoned"].includes(String((r.data() || {}).status || "")) };
    await readSheets(near.filter(id => !rec.has(id)), SHARED_FIELDS);
    for (const m of moves) { const e = expect[m.id]; if (e && typeof e === "object" && Object.prototype.hasOwnProperty.call(e, "setId") && (e.setId || null) !== (SetEdit.inSetOf(rec.get(m.id)) || null)) return { error: "The sheet changed since this move was planned: nothing was changed. Try the move again", status: 409 }; }
    const sets = {}; for (const [id, d] of setDoc) sets[id] = { doc: d, members: d ? (Array.isArray(d.sheetIds) ? d.sheetIds : []).map(i => rec.get(String(i))).filter(r => r && !r.archived) : [] };
    for(const [id,{doc,members}] of Object.entries(sets)){
      const incoming=moves.filter(m=>m.to===id && !doc?.sheetIds?.includes(m.id)).map(m=>rec.get(m.id));
      if(!incoming.length)continue;
      const error=require("../../charm-nest-place").roseJoinWait(doc,members,incoming);
      if(error)return {error,status:409,refused:"roseMembership"};
    }
    const verify = meta => SetEdit.verifyMoves({ moves: moves.map(m => ({ id: m.id, to: m.to, cut: m.cut })), recs: Object.fromEntries(moves.map(m => [m.id, rec.get(m.id)])), sets, others: [...rec.values()].filter(Boolean), runs, owned, engravings, ...(cloudCarries ? { cloud: true } : {}), ...(meta ? { meta } : {}) });
    let v = verify();
    // a refusal for shared orders says WHAT the pieces are (a left and a right earring, two earrings, n discs): one small read of at most 24 pool rows, only here (never on a move that goes through)
    if (!v.ok && v.shared && v.shared.length) { const meta = await pieceMeta(tx, v.shared); if (meta) v = verify(meta); }
    if (!v.ok && !override) return { error: SetEdit.sayWhy(v), status: 409, reasons: v.reasons, shared: v.shared };
    if (v.noop) return { ok: true, noop: true, changed: [], at };
    // the pieces' SKUs, for the order lines of the sheets that join (one small read of their pool rows)
    const joinIds = moves.filter(m => m.to && SetEdit.inSetOf(rec.get(m.id)) !== m.to).map(m => m.id), skus = {}, sides = {};
    const pools = [...new Set(joinIds.flatMap(id => (rec.get(id).poolIds || []).map(String)))].filter(k => /^\d{1,30}_\d{1,30}_\d{1,4}$/.test(k)).slice(0, 600);
    for (let i = 0; i < pools.length; i += 100) for (const d of await txGetAll(tx, pools.slice(i, i + 100).map(id => col(POOL).doc(id)), ["sku", "side"])) if (d.exists) { if (d.data().sku) skus[d.id] = String(d.data().sku); if (d.data().side === "L" || d.data().side === "R") sides[d.id] = d.data().side; }
    // ── every read is made: the writes follow ──
    const process = [], membership = { sheets: [], sets: [] }, changed = [], setPatch = new Map(), leaveOf = new Map(), joinOf = new Map(), doneSets = [];
    const setWord = id => SetEdit.setWord(setDoc.get(id) || {});
    for (const m of moves) {
      const r = rec.get(m.id), from = SetEdit.inSetOf(r);
      if (from === m.to) continue;
      // (a run-mode leave is the open run's own business: its assembly changes the set, this transaction only checks the rule and writes the hold)
      if (from && !m.run) (leaveOf.get(from) || leaveOf.set(from, []).get(from)).push(r);
      if (m.to) (joinOf.get(m.to) || joinOf.set(m.to, []).get(m.to)).push(Object.assign({}, r));
    }
    for (const id of new Set([...leaveOf.keys(), ...joinOf.keys()])) {
      const S = sets[id], leave = leaveOf.get(id) || [], join = joinOf.get(id) || [];
      // the number a sheet gets in the set it joins, counting the sheets that joined before it in this call
      const taken = S.members.filter(x => !leave.some(l => l.id === x.id));
      // a number the set has given out stays given out: the numbers of every sheet it holds now (the ones leaving too) and the highest it ever gave (its `sheetNos`) are never given again,
      // and the page in the run is never a number (charm-nest-sheet-name.js). A sheet returning to the set it left takes its own number again when it is free.
      let nos = SheetName.raise(S.doc.sheetNos, S.members);
      for (const j of join) { j.sheetIndex = SetEdit.indexFor(j, taken, nos, n => OrderRules.sheetName(j.metal, S.doc.day, S.doc.seq, n)); j.fileBase = OrderRules.sheetName(j.metal, S.doc.day, S.doc.seq, j.sheetIndex); j.label = null; j.draft = false; j.setId = id; nos = SheetName.raise(nos, [j]); taken.push(j); }
      const after = SetEdit.setAfter(S.doc, { leave, join, members: S.members, skus, sides, by, at });
      const stay = S.members.filter(x => !leave.some(l => l.id === x.id)).concat(join);
      const patch = { sheetIds: after.sheetIds, materials: after.materials, orders: after.orders, labelFiles: after.labelFiles, labels: null, setEdit: { at, by }, setRev: setRevOf(S.doc) + 1, updatedAt: FV.serverTimestamp() };   // (FRESHWRITE: a person's set edit moves the set's revision: a look planned before it is planned again)
      if (Object.keys(nos).length) patch.sheetNos = nos;
      if (after.committed) patch.committed = after.committed;
      if (after.committedOut) patch.committedOut = after.committedOut;
      const entry = { id: `edit-${at}-${id}`, at, by, type: "setEdit", out: leave.map(l => l.id), in: join.map(j => j.id), note: [leave.length ? `${leave.map(l => sheetLabel(l)).join(", ")} taken out` : "", join.length ? `${join.map(j => sheetLabel(j)).join(", ")} added` : ""].filter(Boolean).join("; ") };
      patch.flowHistory = (Array.isArray(S.doc.flowHistory) ? S.doc.flowHistory : []).concat([entry]).slice(-100);
      // the set's remaining sheets are all cut: the set is completed (with the last cut's time and name: nobody is marked here)
      if (!(num(S.doc.laserDoneAt) > 0) && !join.length && stay.length && stay.every(x => num(x.laserDoneAt) > 0)) {
        const last = stay.reduce((a, b) => (num(b.laserDoneAt) > num(a.laserDoneAt) ? b : a));
        patch.laserDoneAt = num(last.laserDoneAt); patch.laserDoneBy = last.laserDoneBy || null; patch.current = false; doneSets.push(id);   // (current: CURRENT_MARK)
        process.push(processRecord("set", id, { ...S.doc, laserDoneAt: patch.laserDoneAt, laserDoneBy: patch.laserDoneBy }));
      }
      setPatch.set(id, patch);
      membership.sets.push({ setId: id, patch: { sheetIds: patch.sheetIds, materials: patch.materials, orders: patch.orders, labelFiles: patch.labelFiles, labels: null, setEdit: patch.setEdit, ...(patch.sheetNos ? { sheetNos: patch.sheetNos } : {}), ...(patch.committed ? { committed: patch.committed } : {}), ...(patch.committedOut ? { committedOut: patch.committedOut } : {}), ...(patch.laserDoneAt ? { laserDoneAt: patch.laserDoneAt, laserDoneBy: patch.laserDoneBy } : {}) } });
    }
    for (const m of moves) {
      const r = rec.get(m.id), from = SetEdit.inSetOf(r);
      if (from === m.to) continue;
      const solid = isSolid(r.metal), isHeld = num(r.laserHold && r.laserHold.at) > 0, history = Array.isArray(r.flowHistory) ? r.flowHistory.slice() : [];
      let view, hold;
      if (!m.to) {
        const note = `Taken out of ${setWord(from)}`;
        // releaseFull stays as it is (Paul, 10 Oct): a full sheet taken out of a set is still a Completed sheet (charm-nest-set-rules.js); the hold and the "taken out" record
        // keep the open run from putting it into another set by itself. A run-mode leave carries ONLY the hold and the record: the open run's own assembly changes the sheet's set.
        view = m.run ? {} : { draft: true, setId: null, setSeq: null, sheetIndex: null, label: null, solidIncluded: solid ? false : null };
        history.push({ id: `setLeave-${at}-${m.id}`, at, by, type: "setLeave", note, setId: from, laserDoneAt: num(r.laserDoneAt) || null });
        if (!isHeld) { hold = { at, by, note }; view.laserHold = hold; process.push({ kind: "sheet", id: m.id, patch: { laserHold: hold } }); }
      } else {
        const T = setDoc.get(m.to), J = joinOf.get(m.to).find(j => j.id === m.id), idx = J.sheetIndex, fileBase = J.fileBase;
        view = { draft: false, setId: m.to, setSeq: num(T.seq) || null, sheetIndex: idx, label: null, fileBase, folder: fileBase, solidIncluded: solid ? (m.pulled ? null : true) : null, ...(m.cut ? { cutApproved: true } : {}) };
        history.push({ id: `setJoin-${at}-${m.id}`, at, by, type: "setJoin", note: `Put in ${setWord(m.to)}`, setId: m.to, fromSetId: from, laserDoneAt: num(r.laserDoneAt) || null });
        if (isHeld && /^Taken out of /.test(str(r.laserHold.note, 200))) { view.laserHold = null; hold = FV.delete(); history.push({ id: `release-${at}-${m.id}`, at, by, type: "release", note: `Put in ${setWord(m.to)}`, setId: m.to, laserDoneAt: null }); process.push({ kind: "sheet", id: m.id, patch: { laserHold: null } }); }
      }
      // (current: COST Oct 2026 — a sheet moved into or out of a set may be current again, CURRENT_MARK; one that is not is cleared by the next read)
      const patch = { ...view, flowHistory: history.slice(-100), current: true, updatedAt: FV.serverTimestamp() };
      if (hold !== undefined) patch.laserHold = hold; else delete patch.laserHold;
      if (override) { patch.ownerSet = { setId: m.to || null, from: from || null, by, at }; if (!m.to) patch.keepInSet = null; }
      tx.set(col(SHEETS).doc(m.id), patch, { merge: true });
      membership.sheets.push({ id: m.id, patch: view, ...(!m.to && from ? { fromSetId: from } : {}), ...(m.run ? { run: true } : {}) });
      changed.push({ id: m.id, to: m.to, from, d: Object.assign({}, r, view), was: r });
    }
    for (const [id, patch] of setPatch) tx.update(col(SETS).doc(id), patch);
    return { ok: true, at, changed, process, membership, doneSets };
  });
  if (res.error) return res;
  if (res.doneSets && res.doneSets.length) DONE_TOUCH = true;
  const events = (res.changed || []).flatMap(c => {
    const sheet = sheetLabel(c.to ? c.d : c.was), os = SetEdit.orderIdsOf(c.d).slice(0, 300), word = id => setLabel(id) || "its set", kind = c.to ? "setJoin" : "setLeave";
    return os.map(orderId => ({ orderId, type: "note", at: res.at, by, station: "laser", device, sheetId: c.id, sheet, setId: c.to || c.from || "", text: c.to ? `put in ${word(c.to)} · ${sheet}` : `taken out of ${word(c.from)} · ${sheet}`, data: { flow: kind, signedIn: true, via: via || undefined, from: c.from || undefined, to: c.to || undefined }, id: `flow-${kind}-${c.id}-${res.at}` }));
  });
  if (events.length) await stamp(() => events, "set edit");
  return { ok: true, applied: (res.changed || []).map(c => ({ id: c.id, type: "setMember", to: c.to })), process: res.process || [], added: [], membership: res.membership || { sheets: [], sets: [] }, setDone: res.doneSets || [], noop: !!res.noop, at: res.at };
}
/** The page's rebuilt set files (the labels PDF, the manifest, set.json and the label list) for a committed set: written only for the
    sheets the set has now. Nothing else of the set is touched. */
async function applySetFiles(step, by) {
  const setId = str(step.setId, 80); if (!isId(setId)) return { error: "bad set id", status: 400 };
  const file = f => ({ path: str(f && f.path, 400) || null, url: str(f && f.url, 2000) || null, sheet: str(f && f.sheet, 160) || null, sheetId: str(f && f.sheetId, 80) || null, part: num(f && f.part) || 1, parts: num(f && f.parts) || 1, orders: (Array.isArray(f && f.orders) ? f.orders : []).map(x => str(x, 40)).slice(0, 500), payload: f && f.payload ? str(f.payload, 4000) : null, metal: f && f.metal ? str(f.metal, 24) : null, ecc: f && f.ecc ? str(f.ecc, 4) : null, label: f && f.label ? str(f.label, 400) : null });
  const link = x => (x && x.url ? { path: str(x.path, 400) || null, url: str(x.url, 2000) } : null);
  const r = await db.runTransaction(async tx => {
    const ref = col(SETS).doc(setId), s = await tx.get(ref); if (!s.exists) return { error: "There is no such set", status: 404 };
    const d = s.data(); if (!SetEdit.committedSet(d)) return { error: "A set's files are remade here only after it was committed", status: 409 };
    // (FRESHWRITE, 27 Nov 2026: the cloud's labels unit says the set revision its files were made from: a set edited since keeps its own lists, and the files are made again from it)
    if (typeof step.setBase === "number" && Number.isFinite(step.setBase) && step.setBase !== setRevOf(d)) return { error: `${str(d.name, 80) || "The set"} was changed since its files were made: nothing was overwritten, they are made again`, status: 409, conflict: true, setRev: setRevOf(d) };
    const own = new Set((d.sheetIds || []).map(String)), patch = { updatedAt: FV.serverTimestamp(), setRev: setRevOf(d) + 1 };
    if (Array.isArray(step.labelFiles)) patch.labelFiles = step.labelFiles.filter(f => f && own.has(str(f.sheetId, 80))).map(file).slice(0, 600);
    if (step.labels && typeof step.labels === "object") {
      const L = step.labels, pdf = link(L.pdf), manifest = link(L.manifest), json = link(L.json);
      patch.labels = { ...(pdf ? { pdf } : {}), ...(manifest ? { manifest } : {}), ...(json ? { json } : {}), files: (Array.isArray(L.files) ? L.files : []).filter(f => f && f.url).map(f => ({ path: str(f.path, 400) || null, url: str(f.url, 2000), sheet: str(f.sheet, 160) || null })).slice(0, 600) };
    }
    patch.setEdit = Object.assign({}, d.setEdit || {}, { filesAt: Date.now(), filesBy: by });
    tx.update(ref, patch);
    return { ok: true, setRev: patch.setRev };
  });
  return r.error ? r : { ok: true, applied: [{ id: setId, type: "setFiles" }], process: [], added: [], at: Date.now(), setRev: r.setRev };
}
async function op_flowApply(b) {
  const by = str(b.by, 80).trim();
  if (!by) return { error: "Say who made this change", status: 400 };
  const steps = (Array.isArray(b.steps) ? b.steps : []).slice(0, 12);
  if (!steps.length) return { error: "no step to apply", status: 400 };
  const process = [], added = [], applied = [];
  const holds = steps.filter(x => x && (x.type === "hold" || x.type === "release")), seals = steps.filter(x => x && x.type === "seal");
  const members = steps.filter(x => x && x.type === "setMember"), setFiles = steps.filter(x => x && x.type === "setFiles");
  if (holds.length + seals.length + members.length + setFiles.length !== steps.length) return { error: "unknown step", status: 400 };
  // a change of a committed set's sheets (Paul, 7 Oct) is applied on its own: its steps never mix with a hold or a seal
  if (members.length || setFiles.length) {
    if (holds.length || seals.length || members.length > 1 || setFiles.length > 1) return { error: "a set edit is applied on its own", status: 400 };
    const device0 = str(b.device, 40).replace(/[^\w.-]/g, ""), via0 = str(b.via, 24).replace(/[^\w .-]/g, "").trim();
    const edited = members.length ? await applySetMembers(members[0], by, device0, via0) : null;
    if (edited && edited.error) return edited;
    const filed = setFiles.length ? await applySetFiles(setFiles[0], by) : null;
    if (filed && filed.error) return edited ? { ...filed, applied: edited.applied, membership: edited.membership, process: edited.process, partial: true } : filed;
    return { ...(edited || filed), applied: [].concat(edited ? edited.applied : [], filed ? filed.applied : []), process: edited ? edited.process : [], ...(edited ? { membership: edited.membership, setDone: edited.setDone } : {}) };
  }
  const device = str(b.device, 40).replace(/[^\w.-]/g, ""), via = str(b.via, 24).replace(/[^\w .-]/g, "").trim();
  const refused = await approveGate(steps); if (refused) return refused;     // (a set advances as one: nothing is written for half of it)
  let events = [];
  if (holds.length) {
    // (a release with `joined`: the hold "Taken out of Set N" lifted because the sheet is in a set again; it lifts only that hold, never a person's own)
    const at = Date.now(), want = new Map(holds.map(x => [x.type + ":" + (x.type === "release" && x.joined === true ? JOINED_NOTE : str(x.note, 200)), [...new Set((x.sheetIds || []).filter(isId))].slice(0, 300)]));
    const ids = [...new Set([...want.values()].flat())];
    if (!ids.length) return { error: "no sheet to change", status: 400 };
    const expect = b.expect && typeof b.expect === "object" ? b.expect : {};
    const res = await db.runTransaction(async tx => {
      const facts = new Map();
      for (let i = 0; i < ids.length; i += 100) for (const d of await tx.getAll(...ids.slice(i, i + 100).map(id => col(SHEETS).doc(id)))) facts.set(d.id, d.exists ? d.data() : null);
      const isHeld = d => num(d && d.laserHold && d.laserHold.at) > 0;
      for (const id of ids) {
        const f = facts.get(id);
        if (!f) return { error: "There is no such sheet", status: 404 };
        if (f.archived) return { error: "That sheet was repacked into other sheets: it is no longer in the Library", status: 409 };
        const e = expect[id];
        if (e && typeof e.held === "boolean" && e.held !== isHeld(f)) return { error: "The sheet changed since this move was planned: nothing was changed. Try the move again", status: 409 };
      }
      const changed = [];
      for (const [k, list] of want) {
        const type = k.slice(0, k.indexOf(":")), note = k.slice(k.indexOf(":") + 1);
        for (const id of list) {
          const f = facts.get(id);
          if ((type === "hold") === isHeld(f)) continue;                      // already as asked: a repeat writes nothing
          if (type === "release" && note === JOINED_NOTE && !/^Taken out of /.test(str(f.laserHold && f.laserHold.note, 200))) continue;     // (a person's own hold is theirs)
          const entry = { id: `${type}-${at}-${id}`, at, by, type, note: note || null, setId: f.setId || null, laserDoneAt: num(f.laserDoneAt) || null };
          const history = (Array.isArray(f.flowHistory) ? f.flowHistory : []).concat([entry]).slice(-100);
          if (type === "hold" && f.laserOverride && isId(f.setId)) tx.set(col(SETS).doc(f.setId), { laserOverride: FV.delete() }, { merge: true });   // (OVERRIDE: moved back to In progress, the set is judged as any other again)
          tx.set(col(SHEETS).doc(id), { ...(type === "hold" && f.laserOverride ? { laserOverride: FV.delete() } : {}), laserHold: type === "hold" ? { at, by, note: note || null } : FV.delete(), flowHistory: history, updatedAt: FV.serverTimestamp() }, { merge: true });
          facts.set(id, { ...f, laserHold: type === "hold" ? { at, by, note } : null, flowHistory: history });
          changed.push({ id, type, d: f, note });
          process.push({ kind: "sheet", id, patch: { laserHold: type === "hold" ? { at, by, note: note || null } : null } });
        }
      }
      return { ok: true, changed, at };
    });
    if (res.error) return res;
    for (const c of res.changed) applied.push({ id: c.id, type: c.type });
    // one note on each order of each sheet that changed (the id carries the time, so a retry of the same call writes it once)
    events = res.changed.flatMap(c => {
      const sheet = sheetLabel(c.d), orders = [...new Set((Array.isArray(c.d.orders) && c.d.orders.length ? c.d.orders : (Array.isArray(c.d.poolIds) ? c.d.poolIds : []).map(orderOfKey)).filter(Boolean).map(String))].slice(0, 300);
      return orders.map(orderId => ({ orderId, type: "note", at: res.at, by, station: "laser", device, sheetId: c.id, sheet, setId: c.d.setId || "", text: c.type === "hold" ? `held back from Laser cutting · ${sheet}` : c.note === JOINED_NOTE ? `hold lifted, back in a set · ${sheet}` : `released to Laser cutting · ${sheet}`, data: { flow: c.type, signedIn: true, via: via || undefined }, id: `flow-${c.type}-${c.id}-${res.at}` }));
    });
  }
  for (const x of seals) {
    const kind = x.kind === "set" ? "set" : "sheet", id = str(x.id, 80);
    if (!isId(id)) return { error: "bad sheet or set id", status: 400 };
    const r = await recordProcessReadiness(kind, id, by);
    process.push(...r.records); added.push(...r.added); applied.push({ id, type: "seal", kind });
  }
  if (events.length) await stamp(() => events, "library move");
  return { ok: true, applied, process, added, at: Date.now() };
}
OPS.flowState = op_flowState;
OPS.flowApply = op_flowApply;
OPS.sharedOrders = op_sharedOrders;
OPS.getOrderPieces = op_getOrderPieces;   // where each piece of an order is (OrderPieces); read only
OPS.customSaveGet = op_customSaveGet;   // a custom design saved to the repository: the order's save record; read only
OPS.customSavePending = op_customSavePending; OPS.customSaveIntent = op_customSaveIntent;   // KEEP: no repository token (they write nothing in the repository)
OPS.keepOverrideUndo = body => CustomSave.undoOverride({ db, FV }, body);   // KEEPUNDO: puts back what one recorded save changed (its audit record names every write); refuses when anything changed since
OPS.customSaveCommit = op_customSaveCommit;   // ... and its write (repo upload token; refused in the sandbox)
OPS.customSaveRepair = b => require("./_charmNestCustomRepair").repair({ db, FV, bucket: admin.storage().bucket(), etsySku: require("./_charmNestEtsySku").ops.customEtsySkuWrite }, b); NO_GEN_BUMP.add("customSaveRepair");   // KEEP R1-R9: the repair of saved designs (orphan files, records vs entries vs aliases vs files, a stuck Etsy note, intent litter, optional Etsy steps); free below, an upload token to remove files younger than an hour
OPS.customSkuCheck = b => require("./_charmNestSkuCheck").check(db, b); NO_GEN_BUMP.add("customSkuCheck");   // SKUGEN: which proposed SKU for a saved custom design nobody holds; reads only, so it does not raise the placement counter
OPS.customEtsySkuWrite = require("./_charmNestEtsySku").ops.customEtsySkuWrite; NO_GEN_BUMP.add("customEtsySkuWrite");   // ETSYSKU: {rid} the last step of saving a custom design (CONTRACT section 5): the SKU on Etsy. Never in the sandbox, no token (the saved record decides). It writes Etsy and its own records, nothing a placement answer is made from, so it does not raise the placement counter
Object.assign(OPS, OPS_LATE);
OPS.listingEtsySkuWrite = require("./_charmNestEtsyLink").ops.listingEtsySkuWrite; NO_GEN_BUMP.add("listingEtsySkuWrite");   // SWANSKU: {listingId, sku, by} the master charm's own SKU on an existing Etsy listing (Paul, 12 Oct 2026). A repo "modify" op (the password gate, _charmNestRepoAuth.js LIBRARY), never in the sandbox; reads the live inventory first, before-copy, one PUT. Writes Etsy and its own record, nothing a placement answer is made from
/* EDITSKU (Paul, 26 Oct 2026: "When a user updates the SKU the matching etsy listing must also be immediately auto updated in real-time", without the Charm Repo's password). The order window's Edit SKU:
   {listingId, sku, onlySku, by}: the same careful write as listingEtsySkuWrite (the master holds exactly that SKU, the live listing read first, a safety copy before the one PUT, the body checked field by
   field, Etsy's echo compared; never twice, never an undo), scoped to the products that carry the line's Etsy SKU (onlySku), every other product as read. No password: a signed-in person's edit of one
   line's SKU to a charm that is in the repo. The zodiac fence holds for it too. "Etsy must also be written from the sand box!" (Paul, 26 Oct 2026): the sandbox's Edit SKU writes the real
   listing too (the sandbox's orders are the shop's own listings), so the sandbox mark is not passed on; the write and its record are the shop's, never Sandbox_ ones. */
OPS.editSkuEtsy = body => { const b = Object.assign({}, body && typeof body === "object" ? body : {}); delete b.sandbox; if (typeof b.onlySku !== "string" || !b.onlySku.trim()) return Promise.resolve({ ok: false, state: "failed", reason: "bad-request", text: "the piece's Etsy SKU is needed", retry: false }); return OPS.listingEtsySkuWrite(b); }; NO_GEN_BUMP.add("editSkuEtsy");   // (only the listing named: one listing's inventory is read and written, never another listing with the same SKU)
Object.assign(OPS, require("./_charmNestEtsyZodiac").ops); ["zodiacListingPrepare", "zodiacListingWrite", "zodiacListingReconcile", "zodiacListingStatus"].forEach(op => NO_GEN_BUMP.add(op));   // ZODWRITE (12 Oct 2026), DORMANT: the Etsy ZODIAC SIGN drop-down write (plans/zodiac-1012/ZODWRITE-findings.md). Prepare / write / reconcile are behind the repo password door (_charmNestRepoAuth.js LIBRARY, need "modify"), write also needs the typed words; the status only reads. Never in the sandbox; none raises the placement counter

/** FEED: the names an op's one bumpRev carries. An op of REV_OPS that named nothing is '*' (as before); one that may move a placement (the placement counter
    moves for it) and named no order is p:*, so no placement is ever missed. An empty list moves nothing. failed: the op threw (what it named may be part of it). */
const FEED_OP_NAMES = { aliasPut: ["a:aliases"], optionMapPut: ["a:options"], noDesignPut: ["a:nodesign"], noDesignDelete: ["a:nodesign"], cancelSweep: ["x:*"],
  masterPutIndex: ["m:index"], masterEditorPut: ["m:index"], masterPatch: ["m:index"], masterPutFile: ["m:index"], masterRemoveSkus: ["m:index"], masterRemoveSku: ["m:index"], masterRemoveFile: ["m:index"], customSaveCommit: ["m:index", "a:aliases"], keepOverrideUndo: ["m:index", "a:aliases"] };
function feedKeys(body, failed) {
  const op = body.op, named = body[REV_TOUCHED], keys = new Set(FEED_TOUCHED);
  for (const k of FEED_OP_NAMES[op] || []) keys.add(k);
  if (REV_OPS.has(op) && (failed || !named)) keys.add("*");
  for (const k of named || []) keys.add(k);
  if (!NO_GEN_BUMP.has(op) && !(PLACE_QUIET && !failed) && ![...keys].some(k => k === "*" || k[0] === "p")) keys.add("p:*");
  return [...keys];
}
/** FEED: what the op named, in a response header, so the page that wrote tells the other tabs of its computer at once (charm-nest-sync-worker.js wrote):
    at most 40 names; more is each kind's wildcard. */
function feedHeader(keys, counts) {
  const list = [...new Set(keys.map(String))], named = (list.length <= 40 ? list : [...new Set(list.map(k => (k === "*" ? "*" : k[0] + ":*")))]).join(",").slice(0, 3000);
  // (and each shard's count after them, "lib=12,p=40": the tabs that heard them skip the same names when the feed brings them, a write at that count or before)
  return counts && Object.keys(counts).length ? named + ";" + Object.entries(counts).map(([k, n]) => k + "=" + n).join(",") : named;
}
/* ══ CLOUDDRIVE (cloud plan v2 §1.2-1.5, build steps 1b-1d and 2): the cloud carries the run. DORMANT: with Charm_Nest_Open/drive absent or in mode "off" nothing here
   writes, dispatches or refuses anything, and every page and cron gets today's answers. What it adds:
     · the drive switch, read at most every 30 s per instance (driveDoc), never in the sandbox;
     · exports.call: the cloud's own in-process call of this handler, marked with a private Symbol no HTTP request can carry, serialised (PREFIX and the feed's
       names are module state), with the reserved name dev "cloud", a mid made from the unit and the body (a replay is written once, a refusal is never kept), and
       only the ops of _charmNestOpClass.js CLOUD_OPS (none calls Etsy; the world build and the agent are denied);
     · the fence: a cloud call's every write reads its lease (nonce, running) and the run's carrier (dev "cloud") first, in the write's own transaction;
     · driveSoon: a press the cloud acts on kicks the cloud driver (never while the drive is off), as worldSoon kicks the world build;
     · ops driveGet and runControl (the run's Stop / Resume / Next / Commit / Abandon presses for the cloud, and the owner's "Cloud carries"). ══ */
const DRIVE_COLL = "Charm_Nest_Open", DRIVE_ID = "drive", DRIVE_LEASE = ["Charm_Nest_Drive", "lease"], DRIVE_STATE = ["Charm_Nest_Drive", "state"];
const driveRef = () => db.collection(DRIVE_COLL).doc(DRIVE_ID);   // (production only: the sandbox never reads or writes the switch)
const driveModeOf = d => (d && (d.mode === "standby" || d.mode === "on") ? d.mode : "off");
let DRIVE_SEEN = null;   // { at, d }: this instance's copy of the switch
/** The drive switch as this instance last read it, read again when older than maxAgeMs (a read that fails keeps the last copy; never read: off). */
async function driveDoc(maxAgeMs = 30000) {
  if (DRIVE_SEEN && Date.now() - DRIVE_SEEN.at < maxAgeMs && Date.now() >= DRIVE_SEEN.at) return DRIVE_SEEN.d;
  try { const s = await driveRef().get(); DRIVE_SEEN = { at: Date.now(), d: s.exists ? s.data() || {} : null }; }
  catch (e) { console.warn("[charmNestLibrary] the drive switch was not read:", e && e.message); return DRIVE_SEEN ? DRIVE_SEEN.d : null; }
  return DRIVE_SEEN.d;
}
/** "cloud" for the cloud's own call, else the drive's mode ("off" in the sandbox). */
async function cloudMode() { if (MARKED) return "cloud"; if (PREFIX) return "off"; return driveModeOf(await driveDoc()); }
const docAt = p => { const seg = String(p).split("/").filter(Boolean); let r = db.collection(seg[0]).doc(seg[1]); for (let i = 2; i + 1 < seg.length; i += 2) r = r.collection(seg[i]).doc(seg[i + 1]); return r; };
class FencedError extends Error { constructor(why) { super(why); this.name = "FencedError"; this.fenced = true; this.status = 409; } }
/** The fence (P7, C7): the first read of a cloud call's write transaction. Nothing on a page's call (FENCE is set only by exports.call). */
async function fenceTx(tx) {
  const F = FENCE; if (!F) return;
  const lease = await tx.get(docAt(F.path)), L = lease.exists ? lease.data() || {} : {};
  if (L.nonce !== F.nonce) throw new FencedError("fenced: another pass of the cloud holds the lease now; this write was not made");
  if (L.state !== "running") throw new FencedError("fenced: this pass of the cloud has ended; this write was not made");
  if (F.runId) {
    const cs = await tx.get(db.collection("Charm_Nest_Run_Carrier").doc(F.runId)), c = cs.exists ? (cs.data() || {}).carrier : null;
    if (!c || c.dev !== CLOUD_DEV) throw new FencedError(`fenced: ${(c && c.by) || "a computer"} carries this run now; the cloud's write was not made`);
  }
}
/** The fence read on its own (before a Storage write, or an op whose writes are made by another module). */
async function fenceCheck() { if (FENCE) await db.runTransaction(tx => fenceTx(tx)); }
/** A batch for a cloud call: each commit is one transaction that reads the fence first (at most 400 writes, as the callers' batches). */
function fencedBatch() {
  const ops = [];
  return { set(ref, d, o) { ops.push(tx => tx.set(ref, d, o || {})); }, update(ref, d) { ops.push(tx => tx.update(ref, d)); }, delete(ref) { ops.push(tx => tx.delete(ref)); },
    async commit() { await db.runTransaction(async tx => { await fenceTx(tx); for (const f of ops) f(tx); }); } };
}
/** What the cloud is still doing on this run (its pass, a task of the run with a fresh beat), in words; "" when nothing. Read inside the caller's transaction. */
async function cloudBusy(tx, runId, now) {
  const BEAT = 5 * 60000, fresh = d => d && d.state === "running" && now - (num(d.beatAt) || num(d.startedAt) || 0) < BEAT;
  const lease = await tx.get(db.collection(DRIVE_LEASE[0]).doc(DRIVE_LEASE[1])), L = lease.exists ? lease.data() : null;
  const jobs = await tx.get(db.collection(JOBS).where("runId", "==", runId)), fin = await tx.get(db.collection("Charm_Nest_Finish").where("runId", "==", runId)), asked = await tx.get(db.collection("Charm_Nest_Cmd_Hold").where("runId", "==", runId));
  const task = [...jobs.docs, ...fin.docs, ...asked.docs].map(d => d.data()).find(fresh);
  if (task) return `the cloud is finishing ${str(task.sheetName || task.fileBase || task.sheetId || "a sheet", 80)}`;
  { const eng = await tx.get(db.collection("Charm_Engrave_Files").where("runId", "==", runId).where("state", "==", "working")), t = eng.docs.map(d => d.data()).find(d => now - (num(d.beatAt) || 0) < BEAT);   // (build step 11: an approved engraving's file being written)
    if (t) return `the cloud is saving the engraving file of order ${str(String(t.lineKey || "").split("_")[0], 30)}`; }
  if (fresh(L)) return "the cloud is in the middle of a step: it hands the run back when the step ends";
  return "";
}
/* driveSoon (§1.2): a copy of worldSoon for the cloud driver. Never while the drive is off or absent (P7), never for the cloud's own calls (they never kick it again),
   never in the sandbox. Best-effort and bounded: at most 1.5 s of the press's time, never its failure. */
const DRIVE_TRIGGERS = new Set(["setOverride", "runControl", "runCmdPut", "runCmdCancel", "releaseAsk", "engraveApprove", "takeOffAsk", "takeOffAck", "labelsAsk", "roseCutAsk", "nestStart", "finishSheet", "cancelPut", "cancelRestore", "sheetLayoutPatch", "artPut", "customDecide", "customSheetPut", "reviewMarkPut", "aliasPut", "optionMapPut", "noDesignPut", "runLinesPatch"]);
async function driveSoon(by) {   // (the handler calls it only for a page's own press: never for the cloud's call, never in the sandbox)
  try {
    if (driveModeOf(await driveDoc()) === "off") return { skipped: true, off: true };
    /* NIGHTSLEEP (11 Dec 2026): a world build's, a task's end or a gap fill's call (routineBy) does not wake a sleeping driver (the hour's pass takes it up); a person's press always
       does, and keeps it awake a while (person: personAt) */
    const Drive = require("./_charmNestDrive"), routine = Drive.routineBy(by);
    const Lease = require("./_charmNestLease"), got = await Lease.dispatch(db, db.collection(DRIVE_LEASE[0]).doc(DRIVE_LEASE[1]), "soon:" + str(by, 40), { heartbeat: true, person: !routine, skipIf: routine ? Drive.sleeping : null });
    if (got && got.skipped) return { skipped: true, night: true };
    if (!got || !got.nonce) return { queued: true };
    await Promise.race([require("./_charmNestCloudRoute").post("charmNestDrive-background", { nonce: got.nonce }).catch(() => null), new Promise(r => setTimeout(r, 1500))]);
    return { dispatched: true };
  } catch (e) { console.warn("[drive] not kicked after a change:", e && e.message); return { error: true }; }
}
/* Mode "on" (C1, §1.4): the cloud carries every run, so a page's production op is its work and is refused in words (a 409 with words and no retry flag: the outbox takes it as
   final). putSheet from a page is refused only when it carries what the cloud writes; flowApply only for its relabel and set-files steps; a production write from a page built
   before the cloud carried every run (no cv) is refused with the reload words. In "off" and "standby" (and in the sandbox) nothing is refused here. */
const PAGE_SHEET_REFUSED = ["placements", "charms", "poolIds", "outputs", "label", "verification", "saving", "filesOwed", "artOwed", "cutCheck", "setId", "setSeq", "sheetIndex", "draft", "releaseFull"];
const filesSteps = b => b.op === "flowApply" && (Array.isArray(b.steps) ? b.steps : []).some(x => x && (x.type === "setFiles" || x.type === "relabel" || x.relabel));
/* (CLOUDDRIVE C1, build step 14): a page's press that carries no cv was sent by a page built before pages became viewers. Only a page's own request is judged (its computer's name,
   charm-nest-run-follow.js dev(): "d" and 4 to 14 letters or digits); a function or a cron of the site that calls this handler names no such computer and is never refused for it. */
const PAGE_DEV = /^d[0-9a-z]{4,14}$/;
/* (VIEWAPPROVE, Paul 21 Nov 2026, Michelle's None / Front / Back choice refused with "The cloud carries every run now: poolUpdate ...": "Why is this happening?"): a person's own decision on a
   face (None, Front, Back, Both, cut plain, a face opened again) is a press, not the run's work. Taken from a page in mode "on": a poolUpdate whose patch is ONLY a face's engrave flag and who
   decided it (nothing of a piece's state, sheet, set or files), and backInvalidate (that face's approved back withdrawn: its record and the sheet's back list, nothing else). */
const ENGRAVE_DECISION = { engrave: "boolean", engraveFront: "boolean", engraveSkippedBy: "string", engraveFrontSkippedBy: "string" };
const engraveDecision = b => {
  if (b.op === "backInvalidate") return true;
  // (VIEWAPPROVE 2, Paul 21 Nov 2026: "check if anything else is restricted from other computers"): the order's timeline, what a person did on it (an approval, a note, a hold, words
  //  changed), is history, not the run's work: a viewer runs no loop of its own, so what it records is a person's; every event keeps its own id, kept once
  if (b.op === "timelineAdd") return true;
  if (b.op !== "poolUpdate") return false;
  const p = b.patch; if (!p || typeof p !== "object" || Array.isArray(p)) return false;
  const keys = Object.keys(p); return keys.length > 0 && keys.every(k => Object.prototype.hasOwnProperty.call(ENGRAVE_DECISION, k) && typeof p[k] === ENGRAVE_DECISION[k]);
};
const oldPagePress = b => (b.cv == null || b.cv === "") && PAGE_DEV.test(String(b.dev || "")) && OpClass.classOf(b.op) !== "READ" && !MID_READ.test(String(b.op || ""));
async function modeOnRefusal(b) {
  const op = b.op, cls = OpClass.classOf(op);
  // (only a production op, a set's files sent through flowApply, or a press from a page older than build step 14 reads the switch at all: a press from a current page costs no
  //  read, whatever the mode)
  if (cls !== "PRODUCTION" && !filesSteps(b) && !oldPagePress(b)) return null;
  if (driveModeOf(await driveDoc()) !== "on") return null;
  const words = what => ({ error: `The cloud carries every run now: ${what} is the cloud's work, not this computer's. Nothing was changed`, status: 409, cloudCarries: true });
  if (b.cv == null || b.cv === "") return { error: "This page is an old version: it reloads, then you can do this again. Nothing was changed", status: 409, cloudCarries: true, reload: true };
  if (op === "putSheet") { const s = b.sheet && typeof b.sheet === "object" ? b.sheet : {}, hit = PAGE_SHEET_REFUSED.filter(k => Object.prototype.hasOwnProperty.call(s, k)); return hit.length ? Object.assign(words("a sheet's pieces, files, labels and set"), { fields: hit }) : null; }
  if (op === "flowApply") return (Array.isArray(b.steps) ? b.steps : []).some(x => x && (x.type === "setFiles" || x.type === "relabel" || x.relabel)) ? words("a set's labels and files") : null;
  if (engraveDecision(b)) return null;   // (VIEWAPPROVE: a person's choice on a face, above)
  return cls === "PRODUCTION" ? words(op) : null;
}
/** driveGet: the switch, the driver's state and its lease (no nonce), for Settings and the run banner. Read only. */
async function op_driveGet() {
  if (PREFIX) return { ok: true, sandbox: true, drive: null };
  const [dv, st, ls] = await db.getAll(driveRef(), db.collection(DRIVE_STATE[0]).doc(DRIVE_STATE[1]), db.collection(DRIVE_LEASE[0]).doc(DRIVE_LEASE[1]));
  const d = dv.exists ? dv.data() || {} : null, l = ls.exists ? ls.data() || {} : null;
  return { ok: true, drive: d, mode: driveModeOf(d), state: st.exists ? st.data() : null, lease: l ? (({ state, at, by, startedAt, beatAt, endedAt, again, error }) => ({ state, at, by, startedAt, beatAt, endedAt, again, error }))(l) : null, now: Date.now() };
}
/* runControl { runId, action, by, dev } (§1.5): the run's presses for the cloud, kept on the run record's `control` { seq, <action>: { seq, at, by, dev }, ack } (only this op writes it).
   action stop | resume | next | commit | abandon | start: a person's press; ack { seq } (the cloud's own call only): the cloud has done every press up to seq.
   action cloud { to: "on" | "standby" } (P12): the owner's "Cloud carries" (or the way back): only drive.pending is written; the cloud flips the mode when the drain allows it.
   Dormant: no page sends it yet, and the cloud acts on nothing while the drive is off. */
const CONTROL_ACTIONS = new Set(["start", "stop", "resume", "next", "commit", "abandon"]);
async function op_runControl(b) {
  const action = str(b.action, 20), by = str(b.by, 80) || "", dev = str(b.dev, 60) || "", now = Date.now();
  if (PREFIX) return { error: "the cloud driver is production only", status: 400 };
  if (action === "cloud") {
    const to = b.to === "standby" ? "standby" : "on";
    const out = await db.runTransaction(async tx => {
      const dv = await tx.get(driveRef()), d = dv.exists ? dv.data() || {} : null, mode = driveModeOf(d);
      if (to === "on" && mode !== "standby") return { error: "The cloud carries every run only from standby", status: 409, mode };
      if (to === "standby" && mode !== "on") return { error: "The cloud is not carrying every run", status: 409, mode };
      const pending = { to, at: now, by };
      tx.set(driveRef(), { pending, by, at: now }, { merge: true });
      return { ok: true, pending };
    });
    DRIVE_SEEN = null;
    return out;
  }
  const runId = str(b.runId, 80); if (!isId(runId)) return { error: "bad run id" };
  if (action === "ack") {
    if (!MARKED) return { error: "only the cloud acknowledges a press", status: 403 };
    const seq = Math.max(0, Math.round(num(b.seq)));
    await db.runTransaction(async tx => {
      if (FENCE) await fenceTx(tx);
      const rs = await tx.get(col(RUNS).doc(runId)); if (!rs.exists) return;
      const ctl = Object.assign({ seq: 0 }, rs.data().control || {}); if (num(ctl.ack) >= seq) return;
      ctl.ack = Math.min(seq, num(ctl.seq)); tx.set(col(RUNS).doc(runId), { control: ctl, updatedAt: FV.serverTimestamp() }, { merge: true });
    });
    return { ok: true, runId, ack: seq };
  }
  if (!CONTROL_ACTIONS.has(action)) return { error: "unknown control action", status: 400 };
  const out = await db.runTransaction(async tx => {
    const rs = await tx.get(col(RUNS).doc(runId)); if (!rs.exists) return { error: "that run is not in the cloud", status: 404 };
    const ctl = Object.assign({ seq: 0 }, rs.data().control || {}), seq = num(ctl.seq) + 1;
    ctl.seq = seq; ctl[action] = { seq, at: now, by, dev };
    tx.set(col(RUNS).doc(runId), { control: ctl, updatedAt: FV.serverTimestamp() }, { merge: true });
    return { ok: true, runId, action, seq };
  });
  if (out && out.ok) revTouch(b, ["r:" + runId]);
  return out;
}
OPS.driveGet = op_driveGet; OPS.runControl = op_runControl; ["driveGet", "runControl"].forEach(op => NO_GEN_BUMP.add(op));
/* nestStart { sheetId, fresh?, auto?, why } (build step 6, DORMANT): the cloud's nest of a sheet, one job per sheet and revision, made once (_charmNestNest.js). A page's press is
   refused in words while the drive is off and for a run the cloud does not carry; the cloud's own ask (the driver's nest step) is fenced on its lease and the run's carrier. */
const NestLane = require("./_charmNestNest");
OPS.nestStart = b => NestLane.start({ db, FV, PREFIX, MARKED, fenceTx: tx => (FENCE ? fenceTx(tx) : null), driveMode: async () => driveModeOf(await driveDoc()), revTouch: keys => revTouch(b, keys), atOnce: require("./_charmNestDrive").liveCloud() /* (NEXTATONCE: the live cloud's next nest starts at once; a test's waits for its driver) */ }, b);
NO_GEN_BUMP.add("nestStart");
/* readMany { reads: [{ op, … }] } (PERSONFIRST, 23 Nov 2026; the cloud's own calls only): several reads in one call, side by side. A cloud process's calls go one at a time (call(), below), so the seven reads of one
   line's reading were seven waits. Reads of the cloud's own list only, each with the same body rules as when it is sent alone. */
OPS.readMany = async b => {
  if (!MARKED) return { error: "only the cloud reads several things in one call", status: 403 };
  return { answers: await Promise.all((Array.isArray(b.reads) ? b.reads : []).slice(0, 12).map(async r => { const op = r && r.op; if (op === "readMany" || !OpClass.READ.has(op) || !OpClass.isCloudOp(op) || !OPS[op]) return { error: "not a cloud read" }; const q = Object.assign({}, r); if (OpClass.CLOUD_BODY[op]) OpClass.CLOUD_BODY[op](q); delete q.sandbox; delete q.passcode; return OPS[op](q); })) };
};
NO_GEN_BUMP.add("readMany");
/* placeOnSheet (CLOUDDRIVE §1.4, build step 5; P4, P5; CLOUD_ONLY: the handler refuses it on every page's request, in every mode): the cloud puts one line's pieces of one metal on ONE
   sheet record in ONE transaction, fenced on its lease (_charmNestPlaceOp.js: SETSHUT, a piece on exactly one sheet, the revisions it read, its own order's late pieces only on a closed sheet). */
const PlaceOp = require("./_charmNestPlaceOp")({ db, col, FV, txGetAll, Placement, isPoolId, isId, orderOfKey, SHEETS, SETS, POOL, RUNS, SHEET_DOC_BYTES, BACK, Faces, sheetBack: x => sheetBack(x), recKeyOf: x => recKeyOf(x), fenceTx: tx => fenceTx(tx),
  revTouch: (b, k) => revTouch(b, k), feedOrders: (b, l) => feedOrders(b, l), marked: () => MARKED, fenced: () => !!FENCE, sandbox: () => !!PREFIX });
OPS.placeOnSheet = b => PlaceOp.placeOnSheet(b); REV_OPS.add("placeOnSheet");
OPS.relinkBacks = b => PlaceOp.relinkBacks(b); REV_OPS.add("relinkBacks");
/* (CLOUDDRIVE build step 7a, DORMANT while the drive is off): the one sheet writer's ops, finishSheet (a press), finishGet (a read) and finishClaim (the cloud's own, fenced): _charmNestFinishOps.js */
require("./_charmNestFinishOps").install({ OPS, NO_GEN_BUMP, SANDBOXED, db, col, FV, fenceTx, revTouch, driveDoc: () => driveDoc(), driveModeOf, marked: () => MARKED, fenced: () => !!FENCE, prefix: () => PREFIX, str, num, isId });
/* (CLOUDDRIVE build steps 8 and 15, _charmNestStandby.js): the owner's control in Settings, beside the Etsy section. driveStatus: what Settings shows (the mode, who carries the
   open run, a change that waits or was refused, what the cloud does and what "Cloud carries" still needs). driveSet { mode: off | standby | on, runMode, cloudSteps }:
   admin-locked like the other Settings buttons (_charmNestRepoAuth SETTINGS_OPS). What the cloud has really built is read from the driver itself (defaultSteps, defaultLanes). */
{ const Standby = require("./_charmNestStandby"), built = () => { const D = require("./_charmNestDrive"); return { steps: D.defaultSteps(), lanes: D.defaultLanes() }; };
  OPS.driveStatus = () => Standby.status(db, Object.assign({ sandbox: !!PREFIX }, built()));
  OPS.driveSet = b => Standby.setMode(db, b, Object.assign({ sandbox: !!PREFIX, forget: () => { DRIVE_SEEN = null; } }, built()));
  ["driveStatus", "driveSet"].forEach(op => NO_GEN_BUMP.add(op)); DRIVE_TRIGGERS.add("driveSet"); }
Object.assign(OPS, require("./_charmEngraveOps")({ db, col, FV, str, num, isId, isPoolId, ENGR, ENGR_LINE, ENGR_MAX, prefix: () => PREFIX, driveDoc, driveModeOf, feedOrders, engraveKick: async (engrave, key) => {   // (APPROVENOW: true when its worker was started)
  let started = false;
  try {
    await Promise.race([require("./_charmNestCloudRoute").post("charmNestDrive-background", { engrave, key }).catch(() => null), new Promise(r => setTimeout(r, 800))]).then(r => { started = !!(r && r.status >= 200 && r.status < 300); }); } catch (_) { /* the pass writes it */ } return started; } })); ["engraveApprove", "engraveFilesGet"].forEach(op => NO_GEN_BUMP.add(op)); SANDBOXED.add("Charm_Engrave_Files");   // CLOUDDRIVE build step 11 (DORMANT: refused, `local`, while the drive is off): a person's Approve for the cloud's back-file task, and what those tasks say
/* engraveIntentStart (CLOUDDRIVE build step 11, C3 / E5; CLOUD_ONLY: refused on every page's request in every mode): the cloud's paid reading of a line's engraving words, for the classify
   unit (_charmEngraveClassify.js) when the rules cannot settle a line. op_startAgent with the mode forced to "engraveIntent" (charmEngrave-background → _charmNestAgent: Claude only, a text
   question). The question keeps only the fields that reading reads, all from the line's records (the order's words, the design, the slots and chains): never a picture, never an Etsy address.
   The cloud's call carries its mid, so the same question sent again by the same unit is answered with the same job, never started twice. */
const INTENT_FIELDS = ["order", "sku", "title", "form", "quantity", "engravable", "personalization", "buyerMessage", "staffNote", "messages", "slots", "pieceLengths"];
OPS.engraveIntentStart = async b => {
  const p = b && b.payload && typeof b.payload === "object" && !Array.isArray(b.payload) ? b.payload : null; if (!p) return { error: "payload required" };
  const payload = {}; for (const k of INTENT_FIELDS) if (p[k] !== undefined) payload[k] = p[k];
  return op_startAgent({ mode: "engraveIntent", payload, sourceName: "cloud classify" });
};
NO_GEN_BUMP.add("engraveIntentStart");
/* (ITEM 10, Paul 21 Nov 2026: the Charm Editor's "Done" on a Custom piece, and its Undo, refused on every viewer: "The cloud carries every run now: poolUpdate…"): a person's press, done here
   at once in mode "on" (_charmNestCustomDone.js): the custom piece off every sheet that lists it, in one transaction with its rows (as the cloud's own take-off edits a sheet), or nothing */
OPS.customDone = require("./_charmNestCustomDone")({ db, col, FV, txGetAll, isId, isPoolId, MANUAL_STALE_MS, stamp, poolEvents, revTouch, feedOrders, setEdit: () => SetEdit, prefix: () => PREFIX,
  driveMode: async () => driveModeOf(await driveDoc()), names: { POOL, SHEETS, BACK, SETS, RUNS },
  drive: async () => driveDoc(), cmdPut: body => op_runCmdPut(body) }).ops.customDone;   // (G7: an Undo of Done puts the piece back where it was, or asks the run to place it: placewaiting)
DRIVE_TRIGGERS.add("customDone");   // (the sheet it left owes its files and its nest: the driver is told now)
/* SHEETLIVE stage 4 (Paul, 27 Nov 2026: "Make sure that all the automatic connections and changes that the system can make on behalf of the user are correctly wired in to this new one live copy ... Everything has to be wired perfectly and update immediately"): rosePlan (_charmNestRoseStock.js) writes the sheet's green line (rosePlanJson, rosePlanHash, its stock and revision) and named nothing but the default p:*: the sheet itself is named now,
   s:<sheet>, once its plan is written, so every view of the sheet (the Library card, the sheet window, the Nest card) draws its line within seconds. Nothing else about it changes. */
{ const plan = OPS.rosePlan; if (typeof plan === "function") OPS.rosePlan = async b => { const out = await plan(b); if (b && isId(b.sheetId)) revTouch(b, ["s:" + b.sheetId]); return out; }; }
/* (CLOUDDRIVE build step 12, hard-parts §2; DORMANT): the commit journal (Charm_Nest_Commits/<runId>~<setId>: the cloud's memory of sending a set to the Design Station,
   written first; _charmNestCommitOps.js) and the set's completion check asked before it. Only the cloud's commit unit writes a journal; a person's Undo of one is commitUndoAsk. */
SANDBOXED.add("Charm_Nest_Commits"); Object.assign(OPS, require("./_charmNestCommitOps")({ db, col, fenceTx, isId, str, num, fenceNonce: () => (FENCE ? FENCE.nonce : null) }), { setCommitCheck: op_setCommitCheck }); ["commitJournal", "commitGet", "commitUndoAsk", "setCommitCheck"].forEach(op => NO_GEN_BUMP.add(op)); DRIVE_TRIGGERS.add("commitUndoAsk");
/* The cloud's call (§1.4). body: { op, ...fields } of an op in CLOUD_OPS. o.unit: the unit's own key (any text: the mid is a hash of it and of the body, so it always fits the
   ledger's form, and a body re-read with a new base is a new mid); o.fence: { path, nonce, runId } the lease every write of the call is fenced on. Answers the op's answer
   with its HTTP status ({ status, ... }); a write the fence refused is { status: 409, fenced: true }; an op not on the list is { status: 403, error: "not a cloud op" }. */
const MARK = Symbol("charmNestCloudCall");
let CALLS = Promise.resolve();
const stableText = v => (v === null || typeof v !== "object" ? JSON.stringify(v === undefined ? null : v) : Array.isArray(v) ? "[" + v.map(stableText).join(",") + "]" : "{" + Object.keys(v).filter(k => v[k] !== undefined).sort().map(k => JSON.stringify(k) + ":" + stableText(v[k])).join(",") + "}");
function cloudMid(unit, body) { const b = Object.assign({}, body); delete b.mid; delete b.by; delete b.dev; return "cloud:" + require("crypto").createHash("sha256").update(String(unit) + "|" + stableText(b)).digest("hex").slice(0, 24); }
const cloudReads = (op, b) => OpClass.READ.has(op) || MID_READ.test(op) || (op === "runOpen" && b.only === "get");
function call(body, o = {}) {
  const run = async () => {
    const b = Object.assign({}, body && typeof body === "object" ? body : {}), op = b.op;
    if (!OpClass.isCloudOp(op)) return { status: 403, error: "not a cloud op", op: typeof op === "string" ? op.slice(0, 60) : null };
    if (OpClass.CLOUD_BODY[op]) OpClass.CLOUD_BODY[op](b);
    // (ITEM 4, Paul 21 Nov 2026: a person's Cut Sheet done by the cloud is recorded with THAT person's name, as the page's press recorded it: roseRecordCut keeps the by its ask named)
    const pressBy = op === "roseRecordCut" && typeof b.by === "string" && b.by.trim() ? str(b.by, 80) : "";
    delete b.sandbox; delete b.passcode; b.dev = CLOUD_DEV; b.by = pressBy || "Cloud";
    if (cloudReads(op, b)) delete b.mid;
    else {
      if (typeof o.unit !== "string" || !o.unit) throw new Error(`the cloud's ${op} names no unit: a write is never sent without its mid`);
      b.mid = cloudMid(o.unit, b);
      if (!Mutations.MID_FORM.test(b.mid)) throw new Error("the cloud's mid does not fit the ledger's form");
    }
    const event = { httpMethod: "POST", headers: { "x-edit-passcode": process.env.EDIT_PASSCODE || "" }, body: JSON.stringify(b) };
    Object.defineProperty(event, MARK, { value: true, enumerable: false });
    FENCE = o.fence && o.fence.path && o.fence.nonce ? { path: String(o.fence.path), nonce: String(o.fence.nonce), runId: o.fence.runId ? String(o.fence.runId) : null } : null;
    try {
      const res = await exports.handler(event); let out = {};
      try { out = JSON.parse(res.body || "{}"); } catch (_) { out = {}; }
      return Object.assign({}, out && typeof out === "object" && !Array.isArray(out) ? out : { value: out }, { status: res.statusCode });
    } finally { FENCE = null; }
  };
  const p = CALLS.then(run, run); CALLS = p.catch(() => {}); return p;
}
/** The cloud's ops (E5): one function per op of CLOUD_OPS, each a call(); never Lib.ops. ctx: { fence, unit } given to every call (a call's own o wins). */
function cloudOps(ctx = {}) {
  const out = {};
  for (const op of OpClass.CLOUD_OPS) out[op] = (body = {}, o = {}) => call(Object.assign({}, body, { op }), Object.assign({}, ctx, o));
  return Object.freeze(out);
}
exports.call = call;
exports.cloudOps = cloudOps;
exports.worldSoon = by => worldSoon("cloud:" + by);   // (ENGLIST, 30 Nov 2026: the drive's pass, when its word reading gave a line its first engraving job)
exports.driveSoon = by => driveSoon(by);   // (charmNestWorld-background after a build, a worker when its task ends: production; never while the drive is off)
exports._driveForget = () => { DRIVE_SEEN = null; };   // (tests: the switch read again at once)
exports.ops = OPS;   // the connections check runs the same queries the app runs
exports.engApprovedByBack = engApprovedByBack;   // (ENGLABEL; tests: tests/charm-nest/eng-label.cjs)
exports.feedStats = feedStats;   // (FEED: bumpRev's counts, for the contention test)
/** CLOUDWORLD: the world was built again (charmNestWorld-background.js): every page that follows w:world reads it. Production only. */
exports.worldBump = async () => { PREFIX = ""; FEED_TOUCHED = new Set(); return feedBump(["w:world"]); };
/* SHEETLIVE stage 4 (Paul, 27 Nov 2026: "Make sure that all the automatic connections and changes that the system can make on behalf of the user are correctly wired in to this new one live copy ... Everything has to be wired perfectly and update immediately"): a write made OUTSIDE this handler that changes what a sheet shows (a nest slot's end written on the sheet's nestJob, _charmNestNestSlot.js) names it on the
   changes feed at once, as every op does after its writes (feedBump: the shards, then the push counter the pages listen to): production only (the slots write production's records), best-effort and
   bounded (never the slot's work), queued behind the cloud's own in-process calls so no request's names mix with it. Only names of the feed's form are taken. */
exports.feedNames = keys => {
  const list = [...new Set((Array.isArray(keys) ? keys : []).map(String).filter(k => FEED_KEY.test(k)))]; if (!list.length) return Promise.resolve(null);
  const run = async () => { PREFIX = ""; FEED_TOUCHED = new Set(); return feedBump(list); };
  const p = CALLS.then(run, run); CALLS = p.catch(() => {}); return p;
};
/* FASTOPEN (Paul, 23 Nov 2026: "nowhere in the application is the system allowed to make the user wait"): an answer of a megabyte or more goes out compressed by this function, so the lists a page opens with (the SKU list, the order
   lines, the run's sheets) are ONE answer (`whole`) and not parts read one after the other: the platform carries 6 MB, and 10 MB of SKU list is 1.6 MB compressed. A caller that takes no gzip has its parts, as before. */
const pack = res => (!PACK || !res || typeof res.body !== "string" || res.body.length < 1000000 ? res : Object.assign({}, res, { headers: Object.assign({}, res.headers, { "Content-Encoding": "gzip", Vary: "Accept-Encoding" }), body: require("zlib").gzipSync(res.body, { level: 4 }).toString("base64"), isBase64Encoded: true }));
const PAGE_READS = new Set("optionMapGet aliasGet noDesignGet customGet reviewSettledGet cancelList customSheetGet getOrderDays customPieceList driveGet runList runGet shareGet trayList activityGet sandboxStatus".split(" "));
exports.handler = async event => { const was = admin.meterTag ? admin.meterTag() : ""; try { const res = await (Feed && Feed.scope ? Feed.scope(() => answer(event)) : answer(event)); return pack(res); } finally { if (admin.meterTag) admin.meterTag(was); } };   // (READMETER: the op's reads are counted under its name; an in-process call gives the tag back; SHAREDLOOK: one request, one scope)
async function answer(event) {
  PACK = event[MARK] !== true && /\bgzip\b/.test(String((event.headers && (event.headers["accept-encoding"] || event.headers["Accept-Encoding"])) || ""));
  if (event.httpMethod === "OPTIONS") return { statusCode: 204, headers: require("./_charmNestAuth").CORS, body: "" };
  // SAL1: Etsy's order.paid webhook (no passcode: Etsy signs it instead; _etsyOrderWebhook.js verifies the signature before anything is read or written)
  if ((event.queryStringParameters || {}).hook === "etsy-order") return require("./_etsyOrderWebhook").handle(event, { db, OrderDays, bump: async () => { PREFIX = ""; FEED_TOUCHED = new Set(); return feedBump(["d:orderdays"]); } });
  const body = event.httpMethod === "GET" ? Object.assign({}, event.queryStringParameters || {}) : parseBody(event);
  if (event[MARK] !== true && (body.whole === true || body.op === "reads")) PACK = true;   // (the edge rewrites Accept-Encoding, so a browser's gzip was never seen here and the SKU list went out in four parts, 23 Nov 2026: `whole` and `reads` are asked by the pages only, which all take gzip)
  const denied = gate(event, body); if (denied) return denied;
  // (CLOUDDRIVE §1.3-1.4, C1/E5): the cloud's own call carries a private mark no HTTP request can carry; the name "cloud" is the cloud's alone (no page sends it), and the cloud may send
  //  only the ops of its list (none of them calls Etsy). Every other request goes on as before.
  const marked = !!(event && event[MARK] === true);
  if (!marked) FENCE = null;
  if (!marked && body.dev === CLOUD_DEV) return json(403, { error: "\"cloud\" is the cloud's own name: a computer never sends it. Nothing was changed", reserved: true });
  if (marked && !OpClass.isCloudOp(body.op)) return json(403, { error: "not a cloud op", op: typeof body.op === "string" ? body.op.slice(0, 60) : null });
  // (Paul, 9 Oct 2026: Anna and Ana_M are one person. Whoever the sorter says is on duty, a new record keeps the one login name, Ana_M: _activityKinds.js loginName; no read, nothing stored is changed)
  if (typeof body.by === "string") { try { body.by = require("./_activityKinds").loginName(body.by); } catch (_) {} }
  PREFIX = body.sandbox === true || body.sandbox === 1 || body.sandbox === "1" ? "Sandbox_" : "";
  MARKED = marked;
  try { if (admin.meterTag) admin.meterTag((marked ? "cloud:" : "") + String(body.op || "-")); } catch (_) {}   // (READMETER)
  DONE_TOUCH = false; FEED_TOUCHED = new Set(); PLACE_QUIET = false;
  // the Charm Repo's password door (_charmNestRepoAuth.js; plans/repo-protect-1011): its own ops (unlock, the Alert, the download link), then the
  // token every upload / delete / modify of the repository needs. This is the HTTP door only: code that calls OPS in-process is not asked.
  const RepoAuth = require("./_charmNestRepoAuth");
  if (RepoAuth.owns(body.op)) return RepoAuth.handle(db, event, body);
  /* reads { reads: [{ op, … }] } (FASTOPEN, 23 Nov 2026): the small reads a page asks for at the same moment, in one request, side by side: fifteen of them at a page's start each woke a function of its own, 4 s each.
     Each is answered as if sent alone ({ status, body }); a read that is not on the list is refused alone. Reads only, never a write, never the cloud's own. */
  if (body.op === "reads") {
    const reads = Array.isArray(body.reads) ? body.reads : [];
    // Full sheets can include refreshed links. Bound parallel work to the
    // six records the restore screen already asks for together.
    const sheets = reads.length <= 6 && reads.every(r => r && r.op === "getSheet" && !r.pieces);
    const answers = await Promise.all(reads.slice(0, 24).map(async r => {
      const op = r && typeof r.op === "string" ? r.op : "";
      if ((!sheets && !PAGE_READS.has(op)) || !Object.prototype.hasOwnProperty.call(OPS, op)) return { status: 400, body: { error: "not one of the reads", alone: true } };
      const q = Object.assign({}, r); delete q.mid; if (PREFIX) q.sandbox = true; else delete q.sandbox;
      try { const out = await OPS[op](q); return { status: out && out.error ? out.status || 400 : 200, body: out }; } catch (e) { return { status: 500, body: { error: (e && e.message) || String(e) } }; }
    }));
    return json(200, { answers });
  }
  // (an op is an OWN name of OPS, a string: "constructor", "toString" or "__proto__" belong to the object, and used to answer 200 with the body or a 500)
  const fn = typeof body.op === "string" && Object.prototype.hasOwnProperty.call(OPS, body.op) ? OPS[body.op] : null;
  if (!fn) return json(400, { error: "unknown op", ops: Object.keys(OPS) });
  if (!marked && OpClass.CLOUD_ONLY.has(body.op)) return json(403, { error: "only the cloud sends " + body.op, cloudOnly: true });   // (C1: in every mode)
  { const need = RepoAuth.requirement("charmNestLibrary", body.op, body); if (need) { const no = await RepoAuth.authorize(db, need, body, event); if (no) return json(no.status, no.body); } }
  // ZODGO (13 Oct 2026): an op that writes a listing's Etsy inventory (listingEtsySkuWrite) is refused for a listing whose ZODIAC SIGN drop-down was sent or may have landed: one Firestore read after the password door, nothing sent; see _charmNestEtsyZodiac.js "THE FENCE"
  { const fenced = await require("./_charmNestEtsyZodiac").fenceFor(body.op, body); if (fenced) return json(200, fenced); }
  // (CLOUDDRIVE C1, build step 1d; DORMANT until the drive is "on"): while the cloud carries every run, a page's production op is refused in words before anything is kept or written
  if (!marked && !PREFIX && (OpClass.PRODUCTION.has(body.op) || filesSteps(body) || oldPagePress(body))) { const no = await modeOnRefusal(body); if (no) return json(409, no); }
  // (CLOUDDRIVE C7: a fenced cloud call reads its fence before anything, so a pass that lost its lease gets not even a replayed answer; its writes read it again in their own transaction)
  if (marked && FENCE) { try { await fenceCheck(); } catch (e) { if (e && e.fenced) return json(409, { error: e.message, fenced: true }); throw e; } }
  // OUTBOX (Paul, 28 Oct 2026: "nothing he presses may wait for the cloud"): a press the page sent from its outbox carries its mutation id; sent again (the page closed
  // mid-request, the network dropped), it is written once and the first answer comes back (_charmNestMutations.js). A write without one goes as before.
  const ledger = typeof body.mid === "string" && !MID_READ.test(body.op) ? await Mutations.begin(db, PREFIX, body.mid, { op: body.op, by: body.by, Timestamp: admin.firestore.Timestamp }) : null;
  if (ledger && ledger.replay) { const res = json(ledger.replay.status, Object.assign({}, ledger.replay.out, { replayed: true })), fh = ledger.replay.out && ledger.replay.out.feed; if (fh) res.headers = Object.assign({}, res.headers, { "X-CN-Feed": String(fh), "Access-Control-Expose-Headers": "X-CN-Feed" }); return res; }
  if (ledger && ledger.busy) return json(409, { error: "This change is being written already: it is sent again in a moment", inFlight: true, retry: true });
  try {
    const out = await fn(body), checked = body.op === "purgeHistory" && !!out && out.check === true, quiet = checked || sbQuiet(body.op, out);   // (checked: the purge's question first, which deleted and wrote nothing: no counter moves for it)
    if (!quiet && !PLACE_QUIET) await bumpPlacementGen(body.op);   // (after the op's writes have landed, before the answer: whoever sees the answer then reads the new gen)
    if (!checked && (DONE_TOUCH || DONE_BUMP_OPS.has(body.op))) await bumpDoneRev(body.op);
    // the Library's revision moves after a write it reads (see readRev: the readers' one-document question); after an error too, a write may have landed before it
    // (COST, Oct 2026: naming what the op wrote, when it says: revTouch; an op that wrote nothing the Library reads moves nothing)
    // (FEED, 28 Oct 2026: and what the changes feed names, one bumpRev per op with all of it: feedKeys)
    const named = quiet ? [] : feedKeys(body, false);
    const counts = named.length ? await feedBump(named) : null;   // (FEED: best-effort and bounded, never the person's write)
    // (CLOUDWORLD stage D, Paul 20 Nov 2026: every computer shows the change at once): a write the cloud world is read from builds it again now (at most one build every 30 s; a build running builds again when it ends)
    // (CLOUDDRIVE E1: the cloud's own writes never start a world build and never kick the driver again; the world is built by its own */2 cron. A page's press the cloud acts on
    //  kicks the driver, never while the drive is off: driveSoon)
    if (!PREFIX && !marked && WORLD_TRIGGERS.has(body.op) && !(out && out.error)) await worldSoon(body.op);
    if (!PREFIX && !marked && DRIVE_TRIGGERS.has(body.op) && !(out && out.error)) await driveSoon(body.op);
    const status = out && out.error ? (out.status || 400) : 200;
    // (OUTBOX: an answer to a press from the outbox is kept with its names, so a resend's replayed answer tells the feed the same: X-CN-Feed below)
    if (ledger && out && typeof out === "object" && !Array.isArray(out)) { out.mid = body.mid; if (named.length) out.feed = feedHeader(named, counts); }
    // (CLOUDDRIVE P6: a refusal of the cloud's call is never kept: the unit reads again and sends a new body, or the same one later, and it runs again)
    if (marked && status >= 400) await Mutations.drop(ledger); else await Mutations.end(ledger, status, out);
    const res = json(status, out);
    if (named.length) res.headers = Object.assign({}, res.headers, { "X-CN-Feed": feedHeader(named, counts), "Access-Control-Expose-Headers": "X-CN-Feed" });   // (FEED: what it named, for the other tabs of the computer that wrote)
    return res;
  } catch (e) {
    // A protected contour rejects the transaction before any change lands. Do not trigger a
    // global refresh, retry a permanent refusal as an outage, or hide other exceptions.
    if (e && e.code === "CN_PROTECTED_LAYOUT") {
      await Mutations.drop(ledger);
      return json(409, { error: e.message, refused: "protectedLayout" });
    }
    await bumpPlacementGen(body.op);   // (a failed op may have written some of what it meant to)
    if (DONE_TOUCH || DONE_BUMP_OPS.has(body.op)) await bumpDoneRev(body.op);
    if (!(marked && e && e.fenced)) console.error("[charmNestLibrary]", body.op, e);
    await feedBump(feedKeys(body, true));
    await Mutations.drop(ledger);   // (OUTBOX: a press that threw keeps nothing: sent again, it runs again)
    if (marked && e && e.fenced) return json(409, { error: e.message, fenced: true });   // (CLOUDDRIVE C7: another pass holds the lease, or a computer carries the run: this pass stops)
    return json(500, { error: e.message || String(e) });
  }
};
