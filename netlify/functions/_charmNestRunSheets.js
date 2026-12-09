/*  netlify/functions/_charmNestRunSheets.js — CHANGEDONLY (Paul, 6 Dec 2026: "Look into why my costs are skyrocket … minimize this drastically without losing any of the real time
 *  functionality"). The month's Firestore bill was two thirds data sent out (724 GB, $122 of $185), and over half of that was the cloud driver reading every sheet record of the run, whole
 *  (~63 KB each: the layouts), up to three times a pass, every minute (READMETER, Ops_Read_Meter: drive:intake|Charm_Nest_Sheets 35 GB in 11 hours of 5 Dec).
 *
 *  The run's sheets, exactly as `collection(SHEETS).where("runId", "==", runId).get()` gives them (DocumentSnapshots, in the same order), but read in two parts:
 *   1. the query with one tiny field (select): every sheet of the run, each with its update time (Firestore stamps it on every write, whatever writes it);
 *   2. the whole record only for a sheet whose update time is not the one this function instance already holds (getAll).
 *  A sheet nobody wrote since the last look is not sent again: the copy is in this function's own memory (a warm server instance; nothing is kept on any computer, nothing in the
 *  browser), and it is the record Firestore holds now, because its update time says so. A cold instance, or a snapshot without an update time, reads everything as before.
 *  The number of documents counted as read is the same; the bytes sent are the changed sheets only.                                                                           */
"use strict";
/*  CHANGEFEED (9 Dec 2026): once the write stamps are trusted (_charmNestFeed.js), even the first part goes: the instance asks Firestore only what was written or deleted since its
 *  last look, and the members' count, a few reads instead of one per record of the run. The same records, in the same order. Without the stamps: the two parts below, as before. */
const Feed = require("./_charmNestFeed");
const SHEETS = "Charm_Nest_Sheets";
const MAX_KEPT = 4000;   // (records held by one instance; past that the memory starts again: a run has a few hundred)
const BY_DB = global.__charmNestRunSheets || (global.__charmNestRunSheets = new WeakMap());   // db → Map `${coll}/${id}` → { t: update time, snap } (one db in production; one per test)
const keptOf = db => { let m = BY_DB.get(db); if (!m) { m = new Map(); BY_DB.set(db, m); } return m; };
const stamp = ts => (ts && typeof ts.seconds === "number" ? `${ts.seconds}.${String(ts.nanoseconds || 0).padStart(9, "0")}` : "");
const stats = { asked: 0, kept: 0, read: 0 };

/** The run's records of this collection (default Charm_Nest_Sheets) as DocumentSnapshots, the query's order. Each .data() is a fresh object: a caller may change what it gets. */
async function docsOfRun(db, runId, coll = SHEETS) {
  if (await Feed.on(db)) return Feed.docsWhere(db, coll, [["runId", runId]]);   // (CHANGEFEED)
  const KEPT = keptOf(db);
  const q = await db.collection(coll).where("runId", "==", runId).select("runId").get();
  if (q.docs.some(d => !stamp(d.updateTime))) return (await db.collection(coll).where("runId", "==", runId).get()).docs;   // (no update time to compare: whole, as before)
  let want = [];
  for (const d of q.docs) { const k = coll + "/" + d.id, c = KEPT.get(k); if (!(c && c.t === stamp(d.updateTime))) want.push(d.ref); }
  if (want.length && KEPT.size + want.length > MAX_KEPT) { KEPT.clear(); want = q.docs.map(d => d.ref); }   // (full: start again, and read them all)
  stats.asked += q.size; stats.read += want.length; stats.kept += q.size - want.length;
  for (let i = 0; i < want.length; i += 100) for (const s of await db.getAll(...want.slice(i, i + 100))) if (s.exists) KEPT.set(coll + "/" + s.id, { t: stamp(s.updateTime), snap: s });
  const out = [];
  for (const d of q.docs) { const c = KEPT.get(coll + "/" + d.id); if (c) out.push(c.snap); }
  return out;
}
/** The same as plain records: { id, ...data } each. */
async function recordsOfRun(db, runId, coll = SHEETS) { return (await docsOfRun(db, runId, coll)).map(d => Object.assign({ id: d.id }, d.data() || {})); }

/** These records by id (getAll's answer: existing ones only, in the order asked), the same two parts: their update times first (a field mask of one tiny field), whole only when changed. */
async function docsByIds(db, ids, coll = SHEETS) {
  const KEPT = keptOf(db), list = [...new Set((ids || []).map(String).filter(Boolean))], out = [];
  if (list.length && (await Feed.on(db))) return (await Feed.docsByIds(db, coll, list)).filter(d => d && d.exists);   // (CHANGEFEED)
  for (let i = 0; i < list.length; i += 100) {
    const refs = list.slice(i, i + 100).map(id => db.collection(coll).doc(id));
    const heads = (await db.getAll(...refs, { fieldMask: ["runId"] })).filter(d => d.exists);
    if (heads.some(d => !stamp(d.updateTime))) { out.push(...(await db.getAll(...refs)).filter(d => d.exists)); continue; }
    const want = heads.filter(d => { const c = KEPT.get(coll + "/" + d.id); return !(c && c.t === stamp(d.updateTime)); }).map(d => d.ref);
    stats.asked += heads.length; stats.read += want.length; stats.kept += heads.length - want.length;
    if (want.length && KEPT.size + want.length > MAX_KEPT) { KEPT.clear(); out.push(...(await db.getAll(...refs)).filter(d => d.exists)); continue; }
    if (want.length) for (const s of await db.getAll(...want)) if (s.exists) KEPT.set(coll + "/" + s.id, { t: stamp(s.updateTime), snap: s });
    for (const d of heads) { const c = KEPT.get(coll + "/" + d.id); if (c) out.push(c.snap); }
  }
  return out;
}

module.exports = { docsOfRun, recordsOfRun, docsByIds, stats, _keptOf: keptOf };
