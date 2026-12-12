/*  netlify/functions/_writeStamp.js — CHANGEFEED, part 1 of 2: every write stamps the time it landed (Paul, 9 Dec 2026: "I need to cut that bill in half … with
 *  marginal effects on how it functions and how real time it is"; "why are we moving so much data back-and-forth … we're not moving large files").
 *
 *  The bill is the number of documents read (11.35 M a day, CA$9.65) and the bytes they carry (52 GiB, CA$10.40), and nearly all of it is the same small documents read again:
 *  the cloud driver reads the run's sheets and sets at every pass, every open page's Library reads every sheet, set and run it shows, the world build reads every open order every
 *  2 minutes. Most of those reads find nothing changed. Firestore cannot be asked "which documents changed since then" by its own update time, so each write now carries that time
 *  in a field of its own, `_u`, set by Firestore itself (a server timestamp: the instant the write landed, the same clock the readers' read times come from). A reader holding a
 *  copy then asks `where("_u", ">", <its last read time>)` and gets only what changed (_charmNestFeed.js, part 2).
 *
 *  Stamped here, for every function at once: firebaseAdmin.js installs this, and every Firestore write of the Admin SDK goes through one place, WriteBatch._commit (a single
 *  write, a batch and a transaction alike: DocumentReference.set / update / create / delete and Transaction.set / … build a WriteBatch and commit it). Each write to a document
 *  of a collection in COLLS gets one more field transform (`_u` = REQUEST_TIME) as it is sent: the app's own data object is never touched, nothing is added to the batch for a
 *  set / update / create, and the answer is the same. A delete cannot carry a field, so it leaves a small marker in the same commit, Ops_Gone_<collection>/<id> { c, id, _u }
 *  (atomic with the delete; the commit's answer is trimmed back to the writes the caller made). Reading: `_u` is taken out of every snapshot's data(), so no page, answer or
 *  comparison ever sees it (snapshot.get("_u") still reads it, for the readers).
 *
 *  Safe by construction: anything unexpected (another library version, an op of another shape) leaves the write exactly as it was, unstamped; the readers then find nothing to
 *  trust and read as before (they also re-check every copy they hold against Firestore every 10 minutes). WRITE_STAMP=off in the environment turns it off.            */
"use strict";
const FIELD = "_u";
const GONE = "Ops_Gone_";
const SANDBOX = "Sandbox_";
/* The collections the readers keep copies of (Charm Sorter only). A collection is added here only when every writer of it is a function that loads firebaseAdmin.js (browsers
   write Brites_Orders, messages, ListingGen_Realtime and the push channel only, never these). */
const MAX_WRITES = 500;   // (Firestore's writes in one commit: markers that would not fit go in a commit of their own, right after)
const COLLS = ["Charm_Nest_Sheets", "Charm_Nest_Sets", "Charm_Nest_Runs", "Charm_Pool", "Charm_Nest_Run_Lines", "Charm_Custom_Orders", "Charm_World_Lines", "Charm_Nest_Finish"];
const BASE = new Set(COLLS);

/** The collection a top-level document path belongs to when its writes are stamped ("Charm_Nest_Sheets/abc" → "Charm_Nest_Sheets"; the sandbox's own copy too), else null. */
function stampedColl(docPath) {
  const seg = String(docPath || "").split("/");
  if (seg.length !== 2 || !seg[0] || !seg[1]) return null;
  const c = seg[0], bare = c.startsWith(GONE) ? c.slice(GONE.length) : c, base = bare.startsWith(SANDBOX) ? bare.slice(SANDBOX.length) : bare;
  return BASE.has(base) ? c : null;
}
const isGone = c => String(c || "").startsWith(GONE);

/** Install on the Firestore namespace (admin.firestore). Returns the process-wide state { ok, stamped, gone, errors, why }. Installing twice is a no-op. */
function install(F, opts = {}) {
  if (global.__writeStamp) return global.__writeStamp;
  const S = global.__writeStamp = { ok: false, stamped: 0, gone: 0, errors: 0, why: "", epochTried: false, wrote: {} };   // (wrote: SHAREDLOOK, the commits this process began per stamped collection: a reader never shares a look begun before its own write)
  try {
    if (String(process.env.WRITE_STAMP || "").toLowerCase() === "off") { S.why = "WRITE_STAMP=off"; return S; }
    const WB = F && F.WriteBatch, DS = F && F.DocumentSnapshot;
    if (!WB || !WB.prototype || typeof WB.prototype._commit !== "function" || typeof WB.prototype.set !== "function") { S.why = "this Firestore library has no WriteBatch._commit"; return S; }
    if (!DS || !DS.prototype || typeof DS.prototype.data !== "function") { S.why = "this Firestore library has no DocumentSnapshot.data"; return S; }

    /* one op of a batch: its write gets the `_u` transform when it is built (WriteBatch keeps { docPath, op }, op() building the write that is sent) */
    const stampOp = o => {
      const inner = o.op;
      const op = function () {
        const w = inner.apply(this, arguments);
        try { if (w && w.update) { const t = Array.isArray(w.updateTransforms) ? w.updateTransforms : (w.updateTransforms = []); if (!t.some(x => x && x.fieldPath === FIELD)) t.push({ fieldPath: FIELD, setToServerValue: "REQUEST_TIME" }); } }
        catch (_) { /* the write goes as it was */ }
        return w;
      };
      op.__u = true; o.op = op; o.__u = true;
    };

    const orig = WB.prototype._commit;
    /* markers that did not fit in the delete's own commit: written at once after it lands (a reader that looks in between reads that one document once more; its count
       check and the 10-minute check are there besides) */
    const markLater = (fs, list) => {
      const out = [];
      for (let i = 0; i < list.length; i += MAX_WRITES - 100) { const b = fs.batch(); for (const [coll, id] of list.slice(i, i + MAX_WRITES - 100)) b.set(fs.collection(GONE + coll).doc(id), { c: coll, id }); out.push(b.commit()); }
      return Promise.all(out).then(() => { S.gone += list.length; }, () => { S.errors++; });
    };
    const _commit = function (commitOptions) {
      let n0 = -1, stamped = 0, later = null, touched = null;
      try {
        const ops = this._ops;
        if (Array.isArray(ops)) {
          n0 = ops.length; const gone = [];
          for (let i = 0; i < n0; i++) {
            const o = ops[i]; if (!o || o.__u || typeof o.op !== "function") continue;
            const coll = stampedColl(o.docPath); if (!coll) continue;
            S.wrote[coll] = (S.wrote[coll] || 0) + 1; (touched || (touched = new Set())).add(coll);
            let probe = null; try { probe = o.op(); } catch (_) { continue; }   // (the write as _commit will build it: a delete or an update)
            if (probe && probe.delete && !isGone(coll)) { o.__u = true; gone.push([coll, String(o.docPath).split("/")[1]]); continue; }
            if (probe && probe.update) { stampOp(o); stamped++; }
          }
          if (gone.length && n0 + gone.length > MAX_WRITES && this._firestore && typeof this._firestore.batch === "function") later = gone;
          else if (gone.length && this._firestore && typeof this._firestore.collection === "function") {
            for (const [coll, id] of gone) this.set(this._firestore.collection(GONE + coll).doc(id), { c: coll, id });
            for (let i = n0; i < ops.length; i++) { const o = ops[i]; if (o && !o.__u && typeof o.op === "function" && stampedColl(o.docPath)) stampOp(o); }
            S.gone += gone.length;
          }
          S.stamped += stamped;
        }
      } catch (e) { S.errors++; }
      const p = orig.call(this, commitOptions);
      if (n0 < 0 || !p || typeof p.then !== "function") return p;
      const landed = () => { if (touched) for (const c of touched) S.wrote[c] = (S.wrote[c] || 0) + 1; };   // (SHAREDLOOK: counted when it begins and again when it has landed or failed)
      if (touched && p && typeof p.then === "function") p.then(landed, landed);
      return p.then(resp => {
        try {
          if (resp && Array.isArray(resp.writeResults) && resp.writeResults.length > n0) resp.writeResults = resp.writeResults.slice(0, n0);   // (the caller's writes only)
          if (stamped && !S.epochTried && this._firestore) { S.epochTried = true; epoch(this._firestore); }
        } catch (_) { /* never in the way of a write */ }
        if (later) { try { return markLater(this._firestore, later).then(() => resp); } catch (_) { S.errors++; } }
        return resp;
      });
    };
    _commit.__u = true; WB.prototype._commit = _commit;

    const od = DS.prototype.data;
    const data = function () {
      const d = od.apply(this, arguments);
      if (d && typeof d === "object" && Object.prototype.hasOwnProperty.call(d, FIELD)) delete d[FIELD];
      return d;
    };
    data.__u = true; DS.prototype.data = data;
    S.ok = true;
  } catch (e) { S.ok = false; S.why = "install failed: " + ((e && e.message) || e); }
  return S;

  /* The first stamped write anywhere leaves Ops_Feed/epoch (created once, never changed): a reader trusts the stamps only once that record is older than every function that
     could still be running code from before them (20 minutes: a background function runs 15 at most). One create per cold start; it fails harmlessly once the record exists. */
  function epoch(fs) {
    try { fs.collection("Ops_Feed").doc("epoch").create({ at: Date.now(), by: String(opts.by || process.env.AWS_LAMBDA_FUNCTION_NAME || "local").slice(0, 80) }).catch(() => null); }
    catch (_) { /* no epoch: the readers keep reading as before */ }
  }
}

module.exports = { install, stampedColl, FIELD, GONE, COLLS };
