/*  netlify/functions/_charmNestFinish.js — THE ONE SHEET WRITER (cloud plan v2 build step 7a; designs.json "Finishing a sheet"). It does in the cloud what one page's finishNest
 *  and persistSheet do (charm-nest-1.html :6397, :6827): a sheet's files (.ai, labelled proof, nest report, preview picture), its checks (geometry, every layer of the written
 *  file re-rendered, the exact cut-line check), the automatic overlap fixes, the files in Storage and the record that names them. Run by charmNestSheet-background.js, one task
 *  per sheet (Charm_Nest_Finish/<sheetId>, its own lease: _charmNestLease, heartbeat on), started only by the cloud driver (finishSheet with start, the files lane:
 *  _charmNestFinishLane.js). DORMANT: the task's lease refuses to begin while Charm_Nest_Open/drive is absent or "off", while "files" is not in drive.cloudSteps, and (standby)
 *  while the cloud does not carry the sheet's run; nothing is then read or written.
 *
 *  THE RULE (P1): files may lag the record, and say so through filesOwed; they never lead it. Every file is made and checked in a work folder of its own
 *  (charmnest/_work/finish/<sheetId>/<jobId>/); the record is written first (one putSheet carrying the placements, with layoutBase and contentBase: layoutRev goes up by exactly
 *  one for the job); the claim (finishClaim, fenced) then checks nothing moved since (layoutRev, contentRev, filesJob); only then are the final paths written, keeping their
 *  download tokens; filesOwed is cleared last, by compare-and-clear (a newer owed mark stays, P2). A change landing at any point ends the job "superseded" with no final path
 *  touched; the files stay owed and the driver asks again.
 *
 *  STEPS, with a cursor in the task document (job.step; the work state in the work folder's state.json), each saved before the next, so an invocation past its budget, a crash
 *  or a takeover goes on from the last saved step (a replayed write is the ledger's: the cloud's mid):
 *    S0 claim     the sheet read; laser-cut, gone or a recorded green-line cut: nothing to write. The job: a finished nest's result (Charm_Nest_Jobs/<nestJobId>, its base must be
 *                 the record's layoutRev) or the record's own layout (filesOwed: a hand move, an artwork edit, a take-off, "Write files again"). finishClaim begin takes the sheet
 *                 (filesJob). A nest that changed nothing (its layout key is the record's) only brings the record's state up to date and clears filesOwed (finishNest's shortcut).
 *    S1 pieces    the sheet's pieces made again from the library (_charmNestFinishHost.js makePieces; once per invocation, nothing stored); a nest result is applied as finishNest
 *                 applies it (pieces that left meanwhile, keepOrdersWhole, the 2.9 % write scale, custom pieces at 100 %)
 *    S2 write     sheetSpec, CharmNestPDF.buildSheet: the .ai and the labelled proof, into the work folder
 *    S3 geometry  CharmNestSolver.verify on the node silhouettes (the page's geomCheck)
 *    S4 render    every charm layer of the written .ai re-rendered alone (_charmNestFinishRender.js renderCheck); the layers' areas kept in the work folder by layerSig
 *    S5 fixes     OVERLAPFIX (finish-core overlapRound / applyOverlapFixes, at most three rounds, each back to S2) then EXACTOVERLAP (finish-core exactFix, at every write but a
 *                 cut green-line sheet; what it changes is checked again: S3, S4)
 *    S6 verdict   OVNOHOLD's verification, CharmNestCustomPool.checkWritten, finish-core buildReport, the preview (resvg)
 *    S7 save      the record (one putSheet with layoutBase), finishClaim files, the four files to their final paths (tokens kept), the final putSheet (filesOwed compare-and-clear,
 *                 filesJob cleared), sheetPdf for a final sheet, putCalibration (as persistSheet). A nest's record also carries finishNest's after-nest marks (build step 7b, C4:
 *                 finish-core sheetFull and topupSettle: releaseFull and the gap fill; intakeOptimized / intakeFinalized; the turn still waiting, feedWait); a released sheet stays
 *                 released (RELEASEMARK); a draft is named `${TAG}_working_${id}` (finish-core sheetFileBase), and an existing file name is never changed
 *    S8 after     (build step 7b) what the nest turned away goes on: finish-core overflowPlan; the next sheet chosen by charm-nest-place.js nextSheet, or a new draft, takes it in ONE
 *                 transaction (finishOverflow) and is asked to nest once (nestStart); feedOn's waiting turn asks this sheet's next nest once (finish-core feedNext); an oldest order that
 *                 cannot fit on an empty sheet is cut in two when it can be (rechunkStalled) and otherwise stops the run with those words (problemStop, read by the nest step)
 *  MEMBERSHIP (P4, NOPARTIALSET / SETSHUT / KEEPINSET): the writer never sends draft, setId, setSeq, sheetIndex or solidIncluded; putSheet leaves membership alone without them.
 *  What membershipOf (finish-core, with SETSHUT's held rule and KEEPINSET through CharmNestSetRules.isPartial) says the sheet's membership should be is worked out at S7 and,
 *  when it differs from the record's (a partial sheet its set does not list), only noted on the task (membership) for the assembly unit: the writer changes no set.
 *  Every write goes through Lib.call (the cloud's in-process call), fenced on this task's nonce and the run's carrier. No Etsy, no world build, no network but its own kick.  */
"use strict";
const crypto = require("crypto");
const zlib = require("zlib");
const Lease = require("./_charmNestLease");
const { nestEnded } = require("./_charmNestFinishOps");

const FINISH = "Charm_Nest_Finish", SHEETS = "Charm_Nest_Sheets", SETS = "Charm_Nest_Sets", JOBS = "Charm_Nest_Jobs", OPEN = "Charm_Nest_Open", CARRIER = "Charm_Nest_Run_Carrier";
const BUDGET_MS = 12 * 60000, TAIL_MS = 90000, RENEW_MS = 20000, WORK = "charmnest/_work/finish";
const STEPS = ["S0", "S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8"];
const ENDED = new Set(["done", "superseded", "failed", "skipped", "waiting"]);
const num = v => (Number.isFinite(+v) ? +v : 0);
/** ONCEWHOLE: the pieces a nest's keepOrdersWhole took off (lifted, a pair's or order's mates, the order's pieces left behind): they fitted, they went on to keep the order whole and oldest first. */
const liftedOf = r => { const w = r && r.ordersWhole; return w ? ["lifted", "mates", "wholeMates", "behind"].flatMap(k => (Array.isArray(w[k]) ? w[k] : [])).map(String) : []; };
/* STUCKDIRTY (Paul, 22 Nov 2026: "I have an error in this set": Set 2 formed at 17:17 without GF Draft 1, gold-s19-mwpqrju5, which shares order 4240577089 with SS Sheet 1). Its write of 21 Nov
   21:44 carried releaseFull AND dirty (a piece, KEY2, left it while it was nested: layoutOf's `gone`). A sheet released full is never nested again for a change (_charmNestNest.js owedNest, OWNNEST:
   only its own unplaced pieces owe it a nest, and they still do), so nobody ever cleared that mark: the cloud's set assembly read the sheet as "still being nested or saved" for good
   (charm-nest-orders.js sheetRelease, charm-nest-assembly-core.js cannotJoin), it never joined the set its shared orders are in, and Rebuild called it busy. Three 10K drafts were stuck the same
   way. The layout written with the release mark, verified and saved, IS the sheet: a sheet released full is written not dirty. → the dirty mark the record write carries */
const dirtyAfter = (sheet, rec) => !!(sheet && sheet.dirty) && !(sheet.releaseFull === true || (sheet.releaseFull === undefined && !!(rec && rec.releaseFull)));
const sha =(s, n) => crypto.createHash("sha256").update(String(s)).digest("hex").slice(0, n || 24);
const newToken = () => (crypto.randomUUID ? crypto.randomUUID() : crypto.randomBytes(16).toString("hex"));
const urlOf = (bucket, path, token) => "https://firebasestorage.googleapis.com/v0/b/" + encodeURIComponent(bucket.name) + "/o/" + encodeURIComponent(path) + "?alt=media&token=" + encodeURIComponent(token);
const torontoDay = t => { try { return new Intl.DateTimeFormat("en-CA", { timeZone: "America/Toronto", year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date(t)); } catch (_) { return new Date(t).toISOString().slice(0, 10); } };
class Stop extends Error { constructor(kind, why) { super(why); this.kind = kind; } }   // (the job ends here: kind superseded | failed | skipped | waiting)
class Fenced extends Error { constructor(why) { super(why || "fenced"); this.fenced = true; } }
class Handed extends Error { constructor(why) { super(why || "handed back"); this.handed = true; } }

/* ── the lease's check (begin and every renew, in its transaction): the drive's mode, the files lane, and (standby) the run carried by the cloud, whose carrier it keeps alive (C6) ── */
async function carries(db, tx, d) {
  const dv = await tx.get(db.collection(OPEN).doc("drive")), drive = dv.exists ? dv.data() || {} : null, mode = drive && (drive.mode === "standby" || drive.mode === "on") ? drive.mode : "off";
  if (mode === "off") return { ok: false, why: "the drive is off: the cloud writes no sheet files" };
  if (!(Array.isArray(drive.cloudSteps) && drive.cloudSteps.map(String).includes("files"))) return { ok: false, why: "the files lane is not the cloud's" };
  const runId = d && d.runId;
  if (!runId) return mode === "on" ? { ok: true } : { ok: false, why: "this sheet belongs to no run the cloud carries" };
  const cref = db.collection(CARRIER).doc(String(runId)), cs = await tx.get(cref), c = cs.exists ? (cs.data() || {}).carrier : null;
  if (!c || c.dev !== "cloud") return { ok: false, why: `${(c && c.by) || "a computer"} carries the sheet's run` };
  return { ok: true, writes: [[cref, { carrier: Object.assign({}, c, { at: Date.now() }) }, { merge: true }]] };
}

/* ── the work folder ── */
const workDir = (sheetId, jobId) => `${WORK}/${sheetId}/${jobId}`;
async function putWork(bucket, path, data, type) {
  const buf = Buffer.isBuffer(data) ? data : Buffer.from(data), meta = { resumable: false, contentType: type || "application/octet-stream", metadata: { cacheControl: "no-store", metadata: { uploadedBy: "charmNestSheet-background" } } };
  for (let n = 0; ; n++) {   // (SAVEPACE: a save refused for its rate is sent again)
    try { return await bucket.file(path).save(buf, meta); }
    catch (e) { if (n >= 4 || !(["429", "503"].includes(String(e && e.code)) || /rate limit/i.test(String(e && e.message)))) throw e; await new Promise(r => setTimeout(r, 1200 * (n + 1))); }
  }
}
async function getWork(bucket, path) { try { const [b] = await bucket.file(path).download(); return b; } catch (e) { if (e && (e.code === 404 || e.code === "404")) return null; throw e; } }
async function dropWork(bucket, dir) { try { await bucket.deleteFiles({ prefix: dir + "/" }); } catch (_) { /* a lifecycle rule takes what is left */ } }
/** The token already on an object (never rotated: every link to the path stays valid; charmNestOutput.js existingToken). */
async function existingToken(file) { try { const [meta] = await file.getMetadata(); const t = meta && meta.metadata && meta.metadata.firebaseStorageDownloadTokens; return t ? String(t).split(",")[0] : null; } catch (_) { return null; } }

/** One run of the writer for one sheet: as many steps as its budget allows. env: { db, Lib: { call }, bucket, sheetId, nonce, budgetMs?, renewMs?, log? }
 *  → { ok, again?, ended?, outcome?, why?, steps } (again: the job goes on in the next invocation; ended: the job ended, done or not). */
async function run(env) {
  const { db, bucket, sheetId, nonce } = env, log = env.log || (() => {});
  const taskRef = db.collection(FINISH).doc(String(sheetId)), t0 = Date.now(), budgetEnd = t0 + (env.budgetMs || BUDGET_MS);
  const out = { ok: true, sheetId, steps: [] };
  const began = await Lease.begin(db, taskRef, nonce, { heartbeat: true, check: (tx, d) => carries(db, tx, d) });
  if (!began) return { ok: false, skipped: "not this task's turn" };
  if (began.refused) { await Lease.end(db, taskRef, nonce, { refused: began.why }).catch(() => {}); return { ok: false, refused: began.why }; }
  let lost = false, handed = null;
  const timer = setInterval(() => { Lease.renew(db, taskRef, nonce, { check: (tx, d) => carries(db, tx, d) }).then(r => { if (r && r.lost) lost = true; else if (!r || !r.ok) handed = (r && r.why) || "the cloud no longer writes this sheet"; }).catch(() => {}); }, env.renewMs || RENEW_MS);
  if (timer && typeof timer.unref === "function") timer.unref();
  const live = () => { if (lost) throw new Fenced("another writer holds this sheet's task"); if (handed) throw new Handed(handed); };
  const snap = await taskRef.get(), task = snap.exists ? snap.data() || {} : {};
  const saveTask = async patch => {
    live();
    const clean = JSON.parse(JSON.stringify(Object.assign({}, patch, { stepAt: Date.now() })));   // (Firestore takes no undefined: what is undefined is left out, as a page's JSON leaves it out)
    const r = await Lease.renew(db, taskRef, nonce, { patch: clean, check: (tx, d) => carries(db, tx, d) });
    if (!r || !r.ok) { if (r && r.lost) throw new Fenced("the task's lease was lost"); throw new Handed((r && r.why) || "the cloud no longer writes this sheet"); }
    Object.assign(task, patch);
  };
  // (C7: before a Storage write, the nonce is read again; a writer that lost its task writes nothing more)
  const nonceHeld = async () => { live(); const [s] = await db.getAll(taskRef, { fieldMask: ["nonce", "state"] }); const d = s && s.exists ? s.data() || {} : {}; if (d.nonce !== nonce || d.state !== "running") { lost = true; throw new Fenced("another writer holds this sheet's task"); } };
  const fence = { path: FINISH + "/" + sheetId, nonce, runId: task.runId || null };
  const X = { env, db, bucket, sheetId, task, log, live, saveTask, nonceHeld, budgetEnd, notes: [],
    call: async (body, unit) => { live(); const r = await env.Lib.call(body, { unit: `finish|${sheetId}|${(task.job && task.job.jobId) || "-"}|${unit}`, fence }); if (r && r.fenced) { lost = true; throw new Fenced(r.error); } return r; },
    read: body => env.Lib.call(body, {}) };
  try {
    for (;;) {
      live();
      const job = task.job && !ENDED.has(task.job.step) ? task.job : null, step = job ? job.step : "S0";
      if (Date.now() > budgetEnd - TAIL_MS) { out.again = true; break; }
      out.steps.push(step);
      const next = await STEP[step](X);
      if (next === "end") { out.ended = true; out.outcome = task.lastDone && task.lastDone.outcome; out.why = task.lastDone && task.lastDone.why; break; }
      if (next === "more") { out.again = true; break; }
      await saveTask({ job: Object.assign({}, task.job, { step: next, steps: (task.job.steps || []).concat([{ step: next, at: Date.now() }]).slice(-40) }) });
    }
  } catch (e) {
    if (e instanceof Stop) { await endJob(X, e.kind, e.message).catch(err => log("[finish] the job's end was not saved: " + (err && err.message))); out.ended = true; out.outcome = e.kind; out.why = e.message; }
    else if (e && e.fenced) { out.ok = false; out.fenced = true; out.why = e.message; clearInterval(timer); return out; }   // (another writer holds the task: nothing more is written, not even the lease's end)
    else if (e && e.handed) { out.ok = false; out.handed = true; out.why = e.message; }
    else {
      out.ok = false; out.error = String((e && e.message) || e).slice(0, 300); log("[finish] " + sheetId + ": " + out.error);
      // (an error is tried again from the saved step, three times in all; then the job ends failed, in words, and the files stay owed)
      if (task.job && !ENDED.has(task.job.step)) {
        const n = num(task.job.errors) + 1;
        if (n >= 3) { await endJob(X, "failed", out.error).catch(() => {}); out.ended = true; out.outcome = "failed"; out.why = out.error; }
        else { task.job.errors = n; await saveTask({ job: task.job }).catch(() => {}); out.again = true; }
      }
    }
  }
  clearInterval(timer);
  const ended = await Lease.end(db, taskRef, nonce, { steps: out.steps, outcome: out.outcome || null, again: !!out.again }, out.error || null).catch(() => ({ again: false }));
  // (asked again while it ran: another job is wanted; or the job itself goes on)
  if (ended && ended.again && out.ended) out.again = true;
  return out;
}

/** The job ends (done or not): the sheet given back (finishClaim end, when it still names this job), the work folder dropped, lastDone kept for the driver's lane. */
async function endJob(X, kind, why) {
  const job = X.task.job || {}, now = Date.now();
  if (job.jobId && kind !== "done") { try { await X.call({ op: "finishClaim", id: X.sheetId, jobId: job.jobId, stage: "end" }, "end"); } catch (e) { if (e && e.fenced) throw e; } }
  if (job.jobId) await dropWork(X.bucket, workDir(X.sheetId, job.jobId));
  // (the nest it was for is not asked for again, unless the job only waited for it; the base it saw lets the driver's lane leave a sheet alone until it changes)
  const seen = X.seen || {}, wantNest = X.task.want && X.task.want.nestJobId ? String(X.task.want.nestJobId) : null;
  /* NESTKEPT (Paul, 23 Nov 2026): a job for no nest (a take-off, a hand move, "Write files again") keeps the name of the last nest taken. It wrote null over it, so the driver's lane read that old nest as never written
     and asked for it again after every such job (the Nov 22 Rose Gold sheet: owed, nest, owed, nest, 26 jobs), each ask marking the sheet owed. forNest: what this job was for (a nest, or the sheet's owed files) */
  const mine = job.nestJobId || wantNest, was = X.task.lastDone && X.task.lastDone.nestJobId ? String(X.task.lastDone.nestJobId) : null;
  const lastDone = { jobId: job.jobId || null, nestJobId: mine ? (kind === "waiting" ? null : mine) : was, forNest: !!mine, outcome: kind, why: String(why || "").slice(0, 400), at: now,
    base: job.base || (seen.layoutRev != null ? { layoutRev: seen.layoutRev, contentRev: seen.contentRev } : null), owedAt: num(job.owedAt) || num(seen.owedAt), wantAt: num(job.wantAt) || num(X.task.want && X.task.want.at), picture: num(X.task.want && X.task.want.picture),
    written: job.written || null, key: job.key || null, membership: job.membership || null, notes: (X.notes || []).slice(-12) };
  await X.saveTask({ job: null, lastDone, step: kind, outcome: kind, why: lastDone.why });
}

/* ════ the steps ════ */
const STEP = {};

/* OLDROUND (11 Dec 2026, GF Draft 65: 64 pieces placed and saved at 12:09; a round begun before that one, still running beside it, ended 77 seconds later and was written over it: 22 pieces lost their places):
   a nest is written only on the sheet it read. Why this one is out of date, "" when it is not: another nest's layout was written on the sheet after this one read it (the revision it wrote is past this one's
   base); or the sheet has placed pieces this nest says nothing of (neither placed, nor turned away, nor taken off to keep an order whole). Pieces that only joined the sheet meanwhile change nothing. */
function outdated(rec, j, result, task, id) {
  const ld = (task && task.lastDone) || {};
  if (!j || j.cloud !== true || j.layoutBase == null) return "";
  if (ld.outcome === "done" && ld.forNest === true && ld.nestJobId && String(ld.nestJobId) !== String(id) && ld.written && num(ld.written.layoutRev) > num(j.layoutBase)) return `the nest ${ld.nestJobId} was written on it`;
  if (!["gold", "silver"].includes(rec.metal)) return "";
  const w = result.ordersWhole || {}, said = new Set([...(result.placements || []).map(p => p && p.id), ...(result.rejects || []), ...(w.lifted || []), ...(w.mates || []), ...(w.wholeMates || [])].map(String));
  const live = new Set((rec.charms || []).filter(c => c && !c.excluded).map(c => String(c.id))), lost = (rec.placements || []).filter(p => p && live.has(String(p.id)) && !said.has(String(p.id)));
  return lost.length ? `${lost.length} piece(s) were placed on it` : "";
}

/** S0: the job — what is written (a finished nest, or the record as it stands), and the sheet taken for it (finishClaim begin). */
STEP.S0 = async X => {
  const { db, task } = X, want = task.want || {}; let rec = await readSheet(db, X.sheetId);
  if (rec && !rec.archived && !(num(rec.laserDoneAt) > 0)) rec = await seatChanged(X, rec);
  if (rec) X.seen = { layoutRev: num(rec.layoutRev), contentRev: num(rec.contentRev), owedAt: num(rec.filesOwed) };
  if (!rec || rec.archived) throw new Stop("skipped", "The sheet is no longer in the Library: no files were written");
  if (num(rec.laserDoneAt) > 0) throw new Stop("skipped", `${rec.fileBase || "This sheet"} has been cut on the laser: its files are not written again`);
  // (WANTWHOLE: an ask that names a nest is for that nest, whatever an older ask for the picture left on it)
  if (num(want.picture) > 0 && !want.nestJobId && !(num(rec.filesOwed) > 0)) { await pictureOnly(X, rec); throw new Stop("skipped", "its picture was drawn again: its shipped pieces are marked; its files were not touched"); }   // (SHIPPEDSTAYS)
  // (a Rose Gold, 10K or 14K sheet whose green-line cut is recorded is never laid out by a nest: what it owes is its files as the record has its pieces now (one was taken off, one was made again in its place), every
  //  other piece where it lies; its line, its physical sheet and its leftover are not touched)
  // what the sheet's own files show, against its layout now (NOREWRITE, FILESCURRENT below); a piece whose own drawing changed in the Charm Editor (CESAVE: artOwed) is a change of it
  const art = num(rec.artOwed) > 0;
  // Only reuse an artifact when its report describes this exact layout. Read once,
  // and only for an otherwise eligible shortcut. A missing report proves nothing.
  let checked;
  const filesNow = () => checked || (checked = (async () => {
    const different = { report: null, changed: true };
    // An interrupted writer can have copied the report but not the PNG yet.
    if (rec.saving || art || rec.verification?.ok !== true || !rec.outputs?.ai?.url || !rec.outputs?.preview?.url || !rec.outputs?.report?.path) return different;
    let report;
    try {
      const [bytes] = await X.bucket.file(rec.outputs.report.path).download();
      report = JSON.parse(bytes.toString("utf8"));
    } catch (_) { return different; }
    const rows = report?.placements, now = rec.placements || [];
    if (!Array.isArray(rows) || !now.length || rows.length !== now.length || report.verification?.ok === false ||
        (report.sheetId && report.sheetId !== rec.id) || (report.metal && report.metal !== rec.metal)) return different;
    const saved = new Map(rows.map(p => [p?.id, p])), chars = new Map((rec.charms || []).map(c => [c.id, c]));
    if (saved.size !== now.length) return different;
    for (const p of now) {
      const q = saved.get(p?.id), hash = chars.get(p?.id)?.hash || p?.hash;
      if (!p?.id || !q || !saved.delete(p.id) || (hash && q.hash !== hash) ||
          (/~ae[0-9a-z]+$/.test(String(hash || "")) && !(num(report.frontInSheet) >= 1))) return different;
      for (const field of ["cxPt", "cyPt", "angle", "scale"]) {
        const a = p[field], b = q[field];
        if (!Number.isFinite(a) || !Number.isFinite(b) || (field === "scale" && !(a > 0 && b > 0))) return different;
        // Reports store centres to three decimals, the scale at full precision.
        if (Math.abs(a - b) > (field === "scale" ? 1e-5 : field === "angle" ? 1e-7 : 0.000500001)) return different;
      }
    }
    return { report, changed: false };
  })());
  const filesCurrent = async () => {
    // Even a metadata-only acknowledgement can promote an old preview. Fence
    // it against both versions and the writer, just like the full layout save.
    const result = await X.call({
      op: "putSheet", sheet: { id:X.sheetId, filesOwed:null, outputs:rec.outputs },
      layoutBase:num(rec.layoutRev), contentBase:num(rec.contentRev),
      filesOwedBase:num(rec.filesOwed), filesJobBase:rec.filesJob?.jobId || null
    }, `files-current|${num(rec.layoutRev)}|${num(rec.contentRev)}|${num(rec.filesOwed)}`);
    if (!result || result.status >= 400 || result.filesOwedKept)
      throw new Stop("superseded", result?.error || "The drawing was requested again while it was being checked");
    X.notes.push("Its files already show the saved layout and its picture is current");
  };
  if (rec.roseCutAt && !(await filesNow()).changed) {
    // (OWEDCUT: a mark only the ask for its nest made, on files that show its layout exactly, comes off; a person's, or an artwork edit's, stays)
    const ld = task.lastDone || {}, owed = num(rec.filesOwed), ownAsk = owed > 0 && ((want.nestJobId && num(want.at) === owed) || (ld.nestJobId && ld.forNest !== false && num(ld.wantAt) === owed));
    if ((ownAsk || (owed > 0 && num(rec.takenOffAt) > num(rec.roseCutAt))) && rec.outputs && rec.outputs.preview && rec.outputs.preview.url) await filesCurrent();
    throw new Stop("skipped", `${rec.fileBase || "This sheet"}'s green-line cut is recorded and its files show its layout: nothing is written again`);
  }
  let nest = null;
  // (RETAKE, _charmNestFinishLane.js: the lane asks for a nest already taken to be taken again, once: an ask older than the task's last end is spent)
  const retake = want.retake === true && num(want.at) > num(task.lastDone && task.lastDone.at);
  if (!rec.roseCutAt && want.nestJobId && (retake || !(task.lastDone && task.lastDone.nestJobId === String(want.nestJobId)))) {
    const js = await db.collection(JOBS).doc(String(want.nestJobId)).get(), j = js.exists ? js.data() || {} : null;
    const st = j ? String(j.status || j.state || "") : "";
    if (j && !nestEnded(st)) throw new Stop("waiting", `the nest ${want.nestJobId} has not ended: its files wait for it`);
    const result = j && st === "done" && (!retake || require("./_charmNestFinishLane").keepsLayout(rec, j)) ? j.result || j.best || null : null;
    if (result && Array.isArray(result.placements)) {
      const base = j.layoutRev != null ? num(j.layoutRev) : j.input && j.input.layoutRev != null ? num(j.input.layoutRev) : null;
      if (base != null && base !== num(rec.layoutRev)) throw new Stop("superseded", `the nest ${want.nestJobId} was made for layout ${base}; the sheet is at ${num(rec.layoutRev)} now: it is not written`);
      const old = outdated(rec, j, result, task, want.nestJobId);   // (OLDROUND)
      if (old) throw new Stop("superseded", `the nest ${want.nestJobId} read the sheet before ${old}: it is not written`);
      nest = { jobId: String(want.nestJobId), result, appendOnly: j.appendOnly != null ? !!j.appendOnly : result.appendOnly != null ? !!result.appendOnly : j.input && j.input.appendOnly != null ? !!j.input.appendOnly : null,   // (ONCEWHOLE: the cloud's pick says it in its result)
        intakePhase: j.auto && String(j.mode || "auto") !== "fresh" ? "fill" : null };   // (build step 7b: the cloud's own ask of a nest is the page's live intake, its quick gap fill: phase "fill")
    }
  }
  /* NOREWRITE (Paul, 21 Nov 2026: "There are no rewrites allowed"; "Even new pieces are not allowed to rewrite"): with no new nest there is nothing new to add, so nothing is written:
     the sheet and its files stay exactly as they are (this is the path that wrote GF Draft 2, SS Draft 1 and four drafts with 0 placed: it saved its work from a blank copy) */
  /* (Paul, 21 Nov 2026: "Users can also be allowed to remove not only add pieces"): with no new nest the sheet is written only when its pieces changed since its files were written
     (a person or a cancellation took a piece off, or a person moved one): the files then show exactly that change. A sheet whose pieces are as its files show is never written again. */
  if (!nest) {
    const { report, changed } = await filesNow();
    /* FILESCURRENT (Paul, 21 Nov 2026: "implement all of the updates"): the files already show the sheet's layout exactly, so nothing is owed and its picture stands for the layout
       as it is: the owed mark comes off and the picture's version is the layout's (putSheet stamps previewRev when the save carries the picture). Only those two labels change:
       nothing is written to the files, nothing is nested (the files lane's own check could not see it: this skip comes before the job records the sheet's version) */
    if (report && !changed && rec.outputs && rec.outputs.preview && rec.outputs.preview.url && (num(rec.filesOwed) > 0 || num(rec.previewRev) < num(rec.layoutRev))) await filesCurrent();
    if (!changed) throw new Stop("skipped", "No new nest and no piece added, removed, moved or drawn anew since its files were written: the sheet and its files stay exactly as they are");
  }
  if (!nest && !art && !(num(rec.filesOwed) > 0)) throw new Stop("skipped", "Nothing is owed: the sheet's files stand as they are");
  if (!(rec.placements || []).length && !(nest && nest.result.placements.length)) throw new Stop("skipped", "The sheet places no piece: there is nothing to write");
  const jobId = "fin-" + sha([X.sheetId, num(rec.layoutRev), num(rec.contentRev), nest ? nest.jobId : "", num(want.at)].join("|"), 20);
  X.task.job = { jobId, step: "S0", steps: [], startedAt: Date.now(), nestJobId: nest ? nest.jobId : null, appendOnly: nest ? nest.appendOnly : null, intakePhase: nest ? nest.intakePhase : null, wantAt: num(want.at), reason: want.reason || null};
  const c = await X.call({ op: "finishClaim", id: X.sheetId, jobId, stage: "begin", layoutBase: num(rec.layoutRev), contentBase: num(rec.contentRev), nestJobId: nest ? nest.jobId : null }, "begin");
  if (!c || c.status >= 400 || !c.ok) {
    if (c && c.busy) throw new Stop("waiting", c.error || "the sheet is busy");
    throw new Stop(c && c.conflict ? "superseded" : c && c.status === 404 ? "skipped" : "failed", (c && c.error) || "the sheet could not be taken for its files");
  }
  X.task.job.base = { layoutRev: num(c.layoutRev), contentRev: num(c.contentRev) };
  X.task.job.owedAt = num(c.filesOwed);
  // (finishNest's shortcut: a nest that changed nothing (its layout key is the record's, and the record has its files and checks): only its state is brought up to date)
  if (nest && !art && ["gold", "silver"].includes(rec.metal) && nest.result.endedBy !== "stopped" && rec.verification?.ok === true) {
    const FC = require("../../charm-nest-finish-core.js"), byId = new Map((rec.charms || []).map(ch => [ch.id, ch]));
    const keyOf = placements => FC.layoutKey({ sheetId: rec.id, placements }, byId);
    const current = new Map((rec.placements || []).map(p => [p.id, p.scale]));
    if (keyOf(nest.result.placements.map(p => ({ ...p, scale: current.get(p.id) || p.scale }))) === keyOf(rec.placements || []) && !(await filesNow()).changed) {
      X.task.job.shortcut = true;
      await X.saveTask({ job: X.task.job, step: "S7", outcome: null });
      const rejects = (nest.result.rejects || []).map(String).filter(id => byId.has(id)), status = rejects.length ? "partial" : "complete";
      // (build step 7b: the shortcut keeps finishNest's after-nest marks too (releaseFull, the gap fill, the intake marks), and what the nest turned away is moved on at S8)
      const FN = require("../../charm-nest-nest-plan.js"), sh0 = { sheetId: rec.id, metal: rec.metal, charms: rec.charms || [], placements: rec.placements || [], rejects, verification: rec.verification, topup: rec.topup ? JSON.parse(JSON.stringify(rec.topup)) : null,
        nestInitial: (rec.placements || []).slice(), feedWait: (nest.result.feedWait || []).map(String), roseProtected: !!rec.roseProtectedJson, intakePhase: nest.intakePhase || undefined, runId: rec.runId };
      const marks = await afterNestMarks(X, sh0, Object.assign({}, nest.result, { rejects }), (rec.charms || []).filter(ch => ch && !ch.excluded), { FC, NP: FN, rec, S: await require("./_charmNestFinishHost").settings(db) });
      const fw = (nest.result.feedWait || []).map(String).filter(id => byId.has(id) && !(rec.placements || []).some(p => String(p.id) === id));
      const fin = await X.call({ op: "putSheet", sheet: Object.assign({ id: X.sheetId, status, endedBy: nest.result.endedBy || "kept", trials: num(nest.result.trials), rejects, feedWait: fw.length ? fw : null, saving: false, filesOwed: null, filesJob: null, dirty: false, outputs: rec.outputs }, marks), layoutBase: num(c.layoutRev), contentBase: num(c.contentRev), filesOwedBase: num(c.filesOwed), filesJobBase: jobId }, "shortcut");
      if (!fin || fin.status >= 400) throw new Stop("superseded", (fin && fin.error) || "the sheet changed: its state was not written");
      X.task.job.written = { layoutRev: num(c.layoutRev), contentRev: num(c.contentRev) };
      X.notes.push(fin.filesOwedKept ? "the files were asked for again meanwhile" : "no room for the new pieces: the layout and its files stand as they are");
      X.task.job.doneWhy = "the layout and its saved files stand as they are";
      return "S8";
    }
  }
  X.nest = nest;
  await X.saveTask({ job: X.task.job, step: "S1", outcome: null, why: null, runs: num(X.task.runs) + 1 });
  return "S1";
};

/* CESAVE (Paul, 23 Nov 2026: "those changes should be reflective on the original charm on the original sheet, and the only reason a charm would be removed and not placed back on original sheet, as if the update to the charm
   made the charm not fit in the original place on the sheet"): the pieces whose cut line a person changed in the Charm Editor (the sheet's cutCheck), seated before the sheet is written by the one seat search every change of a
   piece has (_charmNestSeatNow.js); a line that fits nowhere on the sheet goes whole to the next draft of its colour. Nothing else moves and nothing is nested here. → the record as it is then */
/* (SHIPPEDSTAYS, Paul 24 Nov 2026) The sheet's picture drawn again from its record, alone: the pieces made again from the library lie where the record has them; its .ai, proof, report and layout are not written. */
async function pictureOnly(X, rec) {
  const owedAt = num(rec.pictureOwed), path = rec.outputs && rec.outputs.preview && rec.outputs.preview.path;
  if (!path || !(rec.placements || []).length) { await X.call({ op: "putSheet", sheet: { id: X.sheetId, pictureOwed: null } }, `picture-none|${owedAt}`); return; }
  X.Host = X.Host || require("./_charmNestFinishHost"); X.Render = X.Render || require("./_charmNestFinishRender"); require("./_charmNestPdf").withCanvas({ backend: process.env.CHARM_NEST_CANVAS || "auto" });
  X.rec = rec; X.S = X.S || await X.Host.settings(X.db);
  const pace = (() => { let at = Date.now(); return async () => { await new Promise(r => setImmediate(r)); if (Date.now() - at > 5000) { X.live(); at = Date.now(); } }; })();
  const made = await X.Host.makePieces({ db: X.db, bucket: X.bucket, rec, S: X.S, read: X.read, log: X.log, pace }), have = new Set(made.charms.map(c => String(c.id)));
  const lost = (rec.placements || []).filter(p => p && !have.has(String(p.id))).length;
  if (made.missing.length || lost) throw new Stop("failed", `${rec.fileBase || rec.id}: ${made.missing.length || lost} piece(s) could not be made again: its picture stays as it was`);
  const sh = sheetOf(X, made.charms), st = (X.st = X.Host.stockFor(rec.metal, sh, X.S));
  const backPool = rec.backPool || [];   // (FRONTPIC: the record holds the sheet's saved engravings, its saved fronts drawn on their charms as the .ai has them; sheetOf's copy holds none)
  await X.Render.previewFonts(backPool);
  const png = X.Render.previewPng(Object.assign({}, sh, { id: rec.id, placements: rec.placements, rosePlanJson: rec.rosePlanJson || null, roseProtectedJson: rec.roseProtectedJson || null, shippedOut: rec.shippedOut || null, backPool }), st, await stockHistory(X, rec));
  if (!png) throw new Stop("failed", `${rec.fileBase || rec.id}: its picture could not be drawn`);
  const now = await readSheetFields(X.db, X.sheetId, ["archived", "laserDoneAt", "layoutRev", "outputs", "pictureOwed"]);   // (READTRIM: the fields read here and sent back below)
  if (!now || now.archived || num(now.laserDoneAt) > 0 || num(now.layoutRev) !== num(rec.layoutRev)) throw new Stop("superseded", "the sheet changed while its picture was drawn: it is drawn again");
  await X.nonceHeld();
  await X.bucket.file(path).save(png, { resumable: false, contentType: "image/png", metadata: { cacheControl: "public, max-age=31536000", metadata: { firebaseStorageDownloadTokens: (await existingToken(X.bucket.file(path))) || newToken(), uploadedBy: "charmNestSheet-background" } } });
  // (one more piece shipped while it was drawn: it stays owed, and is drawn again)
  await X.call({ op: "putSheet", sheet: Object.assign({ id: X.sheetId, outputs: now.outputs }, num(now.pictureOwed) === owedAt ? { pictureOwed: null } : {}) }, `picture|${owedAt}|${num(rec.layoutRev)}`);
}
/** (RGHISTORY) The physical sheet of a Rose Gold / 10K / 14K sheet: its record and its last cuts; null for a sheet of none. */
async function stockHistory(X, rec) {
  if (!rec || !rec.roseStockId) return null;
  try { const ref = X.db.collection("Charm_Nest_Rose_Stock").doc(String(rec.roseStockId)), st0 = await ref.get(); if (!st0.exists) return null; const cq = await ref.collection("cuts").orderBy("revision", "desc").limit(8).get(); return { stock: st0.data() || {}, cuts: cq.docs.map(d => d.data() || {}) }; } catch (e) { return null; }
}
async function seatChanged(X, rec) {
  for (let t = 0; t < 4 && rec && Object.keys(rec.cutCheck || {}).length; t++) {
    const Seat = require("./_charmNestSeatNow"), P = require("./_charmNestPlacement"), checked = Object.fromEntries(Object.entries(rec.cutCheck).map(([k, v]) => [k, num(v && v.at)])), lineOf = c => String((c && c.poolId) || "").replace(/_\d+$/, ""), same = (p, q) => p.cxPt === +q.cxPt && p.cyPt === +q.cyPt && p.angle === (+q.angle || 0) && num(p.scale) === num(q.scale);
    const poseOf = new Map((rec.placements || []).map(p => [String(p.id), p])), keys = [...new Set((rec.charms || []).filter(c => c && !c.excluded && checked[String(c.poolId)] != null && poseOf.has(String(c.id))).map(lineOf))], seats = [], off = [], said = [];
    let view = Object.assign({}, rec, { charms: (rec.charms || []).map(c => (c && keys.includes(lineOf(c)) && checked[String(c.poolId)] != null ? P.fullSize(Object.assign({}, c, c.manual && c.manual.fit === "inplace" ? { pinned: null } : {})) : c)) });
    for (const lineKey of keys) {
      const all = view.charms.filter(c => lineOf(c) === lineKey), charms = all.filter(c => !c.excluded && poseOf.has(String(c.id)));
      if (!all.length) continue;   // (WHOLEMOVE: the line already left with another line of its order)
      const got = await Seat.seat({ db: X.db, bucket: X.bucket, rec: view, lineKey, charms, rows: [], changed: new Set(Object.keys(checked)), say: X.log, inPlace: true });   // (INPLACE, Paul 28 Nov 2026: a Charm Editor change stays in its place, as large as the place allows)
      const by = (rec.cutCheck[(charms.find(c => checked[String(c.poolId)] != null) || {}).poolId] || {}).by || "a person", at = Math.max(...charms.map(c => checked[String(c.poolId)] || 0));
      if (got.poses) { const at2 = new Map(got.poses.map(p => [String(p.id), p])), off2 = got.poses.filter(p => checked[String(p.poolId)] != null || !same(p, poseOf.get(String(p.id)))); seats.push(...off2); view = Object.assign({}, view, { placements: view.placements.map(p => (at2.has(String(p.id)) ? Object.assign({}, p, at2.get(String(p.id))) : p)) });
        said.push({ lineKey, by, at, size: Math.min(1, ...got.poses.map(p => num(p.size) || 1)), here: off2.every(p => { const w = poseOf.get(String(p.id)); return Math.hypot(p.cxPt - w.cxPt, p.cyPt - w.cyPt) < 0.01; }) }); }
      else {
        /* WHOLEMOVE (Paul, 4 Dec 2026: "any order whether it's Custom or not that if it has several pieces on it and not all of those pieces fit on a given sheet then all of those pieces for a
           given order need to be put on the next sheet in line"): the order's other pieces on this sheet go with the line, custom or not; a protected green-line piece or one a person pinned stays */
        const orderOfC = c => String((c && c.order) || String((c && c.poolId) || "").split("_")[0] || "").split("/")[0], rid = orderOfC(all[0]) || lineKey.split("_")[0];
        let prot = new Set(); try { const g = rec.roseProtectedJson ? JSON.parse(rec.roseProtectedJson) : null; prot = new Set(((g && g.placements) || []).map(p => String(p.id))); } catch (_) { prot = new Set(); }
        const mates = view.charms.filter(c => c && !c.excluded && lineOf(c) !== lineKey && orderOfC(c) === rid && poseOf.has(String(c.id)) && !prot.has(String(c.id)) && !(c.pinned && !c.arrivalPin) && (c.chunk || null) === (all[0].chunk || null));
        const ids = all.concat(mates).map(c => String(c.id)), gone = new Set(ids);
        off.push(...ids); said.push({ lineKey, by, at, off: true, mates: mates.length });
        view = Object.assign({}, view, { charms: view.charms.filter(c => !gone.has(String(c.id))), placements: view.placements.filter(p => !gone.has(String(p.id))) });
      }
    }
    const r = await X.call({ op: "finishSeat", id: X.sheetId, layoutBase: num(rec.layoutRev), checked, seats, off }, `seat|${num(rec.layoutRev)}|${sha(JSON.stringify([checked, seats, off]), 12)}`);
    if (r && r.conflict) { rec = await readSheet(X.db, X.sheetId); continue; }
    if (!r || !r.ok) throw new Error((r && r.error) || "the changed piece was not seated");
    const name = P.labelOf(rec) || "its sheet", base = num(rec.layoutRev); let to = "the next draft";
    rec = await readSheet(X.db, X.sheetId);
    if (off.length) { const m = await moveOn(X, rec, rec.charms.filter(c => c && off.includes(String(c.id))), "its new shape did not fit", "seat"); if (m && m.ok && m.moved) to = m.queued ? m.to.name : P.labelOf(await readSheet(X.db, m.to.sheetId)) || to; rec = await readSheet(X.db, X.sheetId); }
    await X.call({ op: "timelineAdd", events: said.map(z => ({ orderId: z.lineKey.split("_")[0], type: z.off ? "moved" : "note", id: `${z.lineKey}.ceseat.${z.at}`, at: Date.now(), by: z.by, station: "sorter", sheetId: X.sheetId, sheet: String(z.off ? to : name).slice(0, 80), lineKey: z.lineKey,
      text: `Charm Editor save · ${z.off ? `moved to ${to}: its new shape did not fit${z.mates ? `; the order's ${z.mates} other piece(s) on the sheet went with it` : ""}` : `on ${name}, ${z.here ? "in its place" : "in free room of the sheet"}${z.size < 1 ? `, resized to ${Math.round(z.size * 100)}% to fit` : ""}`}` })) }, `seat-tl|${base}|${Object.values(checked).join(",")}`).catch(e => { if (e && e.fenced) throw e; });
  }
  return rec;
}
/** Pieces a sheet turned away go on to the next sheet in line (charm-nest-place.js nextSheet: NOSPREAD, PAIR / PAIR2, ONEFILL / PAIRFIX), or a new draft, in one transaction; that sheet nests them at once. */
const FILL_NEXT = 60, FILL_MIN = 12, MOVE_MAX = 120;   // (FILLNEXT: about a sheet's worth; WHOLEORDERS: one move's pieces, so the drafts nest side by side; finishOverflow takes 300 at most)
async function moveOn(X, rec, moving, why, unit) {
  const Nest = require("./_charmNestNest"), NP = require("../../charm-nest-nest-plan.js"), Place = require("../../charm-nest-place.js"), S = await Nest.readSettings(X.db);
  const world = await require("./_charmNestPlaceUnit").readWorld({ db: X.db, runId: rec.runId, read: X.read });
  const rs = await X.db.collection("Charm_Nest_Runs").doc(String(rec.runId)).get(), run = Object.assign({ runId: rec.runId }, rs.exists ? rs.data() || {} : {});
  const mk = () => Place.recordHost({ run, records: world.records, sets: world.sets, settings: world.settings, preset: world.preset, partial: world.partial });
  const choose = (H, list) => { const me = H.views().find(v => v.sheetId === rec.id) || H.refresh(rec), of = new Set(list.map(c => String(c.id))), mv = (me.charms || []).filter(c => of.has(String(c.id)));
    return H.rules.nextSheet(me, mv.length ? mv : list, { orderKey: NP.orderKey, admitted: (p, units) => Nest.planEnv(S).nospreadAdmitted(p, units) }); };
  let H = mk(), next = null;
  /* (WHOLEORDERS, 11 Dec 2026: the cut at 300 pieces left one order on two sheets, and 300 pieces passed a draft with 31 on it. A long Gold Filled / Sterling Silver line moves on by whole orders, oldest
     first: an order that already has pieces on a later open draft joins them there; then FILLNEXT, FILL_NEXT pieces at most to the next sheet in line that takes them; only the rest, MOVE_MAX pieces
     at most in one write, opens a new draft. What one move leaves, S8's next one takes) */
  const fast = ["gold", "silver"].includes(rec.metal), ord = c => String((c && c.order) || "").split("/")[0], O = require("../../charm-nest-orders.js");
  const upTo = (list, max) => { const by = new Map(), out = []; for (const c of list.slice().sort((a, b) => NP.orderRank(a, O) - NP.orderRank(b, O))) { const k = ord(c) || String(c.id); if (!by.has(k)) by.set(k, []); by.get(k).push(c); }
    for (const u of by.values()) { if (out.length && out.length + u.length > max) break; out.push(...u); } return out; };
  const home = fast && moving.length > 1 ? (() => { const mine = new Map(); for (const c of moving) { const k = ord(c); if (k) { if (!mine.has(k)) mine.set(k, []); mine.get(k).push(c); } }
    const onMe = new Set((rec.placements || []).map(p => p && String(p.id))); for (const c of rec.charms || []) if (c && onMe.has(String(c.id))) mine.delete(ord(c));   // (an order with a piece placed on this sheet is this sheet's own)
    for (const v of H.views()) { if (v.metal !== rec.metal || v._new || v.sheetId === rec.id || num(v.page) <= num(rec.page) || !v.draft || v.setId || H.closed(v)) continue;
      const here = new Set((v.charms || []).map(ord)), part = [...mine].filter(([k]) => here.has(k)).flatMap(x => x[1]); if (part.length) return { v, part }; }
    return null; })() : null;
  if (home && home.part.length < moving.length) { next = home.v; moving = home.part; }
  else {
    if (fast && moving.length > MOVE_MAX) moving = upTo(moving, MOVE_MAX);
    next = choose(H, moving);
    if (fast && moving.length > FILL_MIN) {
      /* (FILLNEXT, order by order: one order tied to another silver sheet kept a whole line off the half-empty draft, PAIR2 judging all of them together. Each order is judged by itself, oldest first; those the
         draft may take go to it. What already waits on a sheet counts: no sheet is sent more than about a sheet's worth, so the drafts fill side by side) */
      const real = v => !!v && !v._new && !!v.sheetId, waits = v => { const on = new Set((v.placements || []).map(p => p && String(p.id))); return (v.charms || []).filter(c => c && !c.excluded && !on.has(String(c.id))).length; };
      const H2 = mk(), me2 = H2.views().find(v => v.sheetId === rec.id) || H2.refresh(rec), env = Nest.planEnv(S), by = new Map(), want = new Set(moving.map(c => String(c.id)));
      const line = (me2.charms || []).filter(c => want.has(String(c.id))), skip = new Set(line), crowded = new Map(H2.views().map(v => [v, waits(v)]));
      for (const c of line.slice().sort((a, b) => NP.orderRank(a, O) - NP.orderRank(b, O))) { const k = ord(c) || String(c.id); if (!by.has(k)) by.set(k, []); by.get(k).push(c); }
      let target = null; const part = [];
      for (const u of by.values()) {
        const full = target ? crowded.get(target) + part.length + u.length > FILL_NEXT : false; if (full) { if (FILL_NEXT - crowded.get(target) - part.length < 2) break; continue; }
        const oids = [...new Set(u.map(ord).filter(Boolean))];
        const v = H2.rules.nextSheet(me2, u, { orderKey: NP.orderKey, admitted: (p, units) => env.nospreadAdmitted(p, units), shut: x => H2.closed(x) || (crowded.get(x) || 0) > FILL_NEXT - FILL_MIN });
        if (!real(v) || v === me2 || (target && v !== target) || (crowded.get(v) || 0) + part.length + u.length > FILL_NEXT || H2.closed(v) || !H2.rules.lineFits(v, oids, run, { skip })) continue;
        target = v; part.push(...u);
      }
      if (target && part.length >= FILL_MIN) { H = H2; next = target; moving = part; }
      else if (real(next) && (moving.length > FILL_NEXT || waits(next) + moving.length > FILL_NEXT)) {
        /* (SPAREFIRST, 11 Dec 2026: GF Draft 67's last 45 pieces went onto GF Draft 65, where 56 already waited, while GF Draft 66, half empty, stood still: the line looks past the last sheet only at the
           oldest one still filling. What would be stacked on a crowded sheet goes to an open draft less than half filled that keeps the pairing rules, else to a new draft) */
        const filled = v => { const on = new Set((v.placements || []).map(q => q && String(q.id))); return num(v.usablePt2) > 0 ? (v.charms || []).filter(c => c && on.has(String(c.id))).reduce((n, c) => n + num(c.areaPt2), 0) / num(v.usablePt2) : 1; };
        const spare = H2.views().filter(v => real(v) && v.metal === rec.metal && v.sheetId !== rec.id && v.draft && !v.setId && !v.problem && (!v.runId || v.runId === rec.runId) && (v.placements || []).length && !H2.closed(v)
          && waits(v) <= FILL_NEXT - FILL_MIN && filled(v) < 0.5).sort((x, y) => waits(x) - waits(y) || num(x.page) - num(y.page));
        let took = null;
        for (const v of spare) {
          const p2 = [];
          for (const u of by.values()) { const k = NP.orderKey(u[0]), oids = [...new Set(u.map(ord).filter(Boolean))];
            if (waits(v) + p2.length + u.length <= FILL_NEXT && H2.rules.lineFits(v, oids, run, { skip }) && env.nospreadAdmitted(v, new Map([[k, u]])).has(k)) p2.push(...u); }
          if (p2.length >= FILL_MIN) { took = { v, p2 }; break; }
        }
        if (took) { H = H2; next = took.v; moving = took.p2; }
        else if (moving.length > FILL_NEXT || waits(next) >= FILL_NEXT) next = null;   // (a new draft)
      }
    }
  }
  const ids = new Set(moving.map(c => String(c.id)));
  const fresh = () => ({ create: { metal: rec.metal, page: next && next._new ? next.page : Math.max(0, ...H.views().filter(v => v.metal === rec.metal).map(v => num(v.page))) + 1, day: run.day || null, greenLeftover: next && next._new ? next.greenLeftover || null : null } });
  const body = { op: "finishOverflow", id: rec.id, runId: rec.runId, layoutBase: num(rec.layoutRev), contentBase: num(rec.contentRev), pieceIds: [...ids], why,
    to: !next || next._new || !next.sheetId ? fresh() : { sheetId: next.sheetId, layoutBase: num(next.layoutRev), contentBase: num(next.contentRev) } };
  let r = await X.call(body, unit || "overflow");
  // (the sheet chosen changed or shut meanwhile: a new draft takes them, as the page opens one when the next sheet is shut or busy)
  if (r && r.status === 409 && r.conflict && body.to.sheetId && !/changed since its pieces were turned away/.test(String(r.error || ""))) r = await X.call(Object.assign({}, body, { to: fresh() }), (unit || "overflow") + "-new");
  if (r && r.ok && r.moved && !r.queued) { const n = await X.call({ op: "nestStart", sheetId: r.to.sheetId, auto: true, why: `${r.moved} piece(s) moved on from ${rec.fileBase || rec.metalLabel || rec.id}` }, (unit || "nest") + "-next"); if (!n || n.status >= 400) X.notes.push("the next sheet's nest was not asked: " + ((n && n.error) || "no answer")); }
  else if (r && r.status >= 400) X.notes.push("what was turned away was not moved on: " + (r.error || r.status));
  return r;
}
/** S1: the pieces (made again from the library) and the work state: the layout to write, from the nest's result or the record. */
STEP.S1 = async X => {
  await ready(X, { fresh: true });
  return "S2";
};
/** S2: the .ai and the labelled proof, into the work folder. */
STEP.S2 = async X => {
  await ready(X);
  const { sh, W, byId, st, P, FC } = X;
  const spec = FC.sheetSpec(sh, byId, st, W.result, X.specHost);
  const ai = await P.buildSheet(spec);
  sh.placements.forEach((p, i) => { p.layerName = spec.placements[i].layerName; p.layerSig = spec.placements[i].layerSig; p.name = (byId.get(p.id) || {}).name; });
  const labelled = await P.buildSheet(Object.assign({}, spec, { labelled: true, placements: spec.placements.map(p => Object.assign({}, p)) }));
  X.ai = Buffer.from(ai); X.labelled = Buffer.from(labelled); X.specBase = spec;
  await X.nonceHeld();
  await putWork(X.bucket, X.dir + "/sheet.ai", X.ai, "application/illustrator");
  await putWork(X.bucket, X.dir + "/labelled.pdf", X.labelled, "application/pdf");
  W.writes = num(W.writes) + 1;
  await saveW(X);
  return "S3";
};
/** S3: the geometry check (the page's geomCheck: CharmNestSolver.verify on the pieces' silhouettes). */
STEP.S3 = async X => {
  await ready(X);
  const g = geomCheck(X, false);
  X.W.geom = strip(g);
  await saveW(X);
  return "S4";
};
/** S4: the written file re-rendered, layer by layer. */
STEP.S4 = async X => {
  await ready(X, { files: true });
  const r = await renderCheck(X);
  X.W.render = strip(r); X.render = r;
  await saveAreas(X);
  await saveW(X);
  return "S5";
};
/** S5: OVERLAPFIX (at most three rounds, each written and checked again), then EXACTOVERLAP (what it changes is checked again). */
STEP.S5 = async X => {
  await ready(X, { files: true });
  const { W, sh, FC } = X;
  W.ovf = W.ovf || { round: 0, done: false, touched: [], before: null };
  if (!W.ovf.done) {
    const F = require("../../charm-nest-overlap-fix.js"), geom = W.geom, render = X.render || (X.render = await renderCheck(X));
    if (!sh.roseCutAt && F && typeof F.plan === "function" && W.ovf.round < 3 && render && FC.overlapOnly(render, geom) && render.areas && render.page) {
      const res = render.res || verifyRes(X), job = X.buildJob(sh), locked = new Set(((job.protectedRose && job.protectedRose.placements) || []).map(p => p.id));
      for (const id of FC.exchangeHeld(sh, X.byId, W.result)) locked.add(id);
      for (const p of sh.nestInitial || []) locked.add(p.id);   // (NOREWRITE: a piece already placed is never nudged or shrunk)
      const kept = new Set((sh.nestInitial || []).map(p => p.id)), saved = new Map((sh.nestInitial || []).map(p => [p.id, p]));
      if (!W.ovf.before) W.ovf.before = sh.placements.map(p => ({ id: p.id, cxPt: p.cxPt, cyPt: p.cyPt, scale: p.scale || 1 }));
      const gm = geomCheck(X, true);
      const step = FC.overlapRound(sh, { F, render, gm, res, byId: X.byId, locked, kept, isFrozen: c => X.CustomPool.isFrozen(c) });
      if (step.error) { X.notes.push("overlap fix could not plan: " + step.error.message); W.ovf.done = true; }
      else if (!step.plan || !step.plan.fixes || !step.plan.fixes.length) { X.notes.push("overlap fix: no nudge or shrink within the limits clears it" + (step.plan && step.plan.why ? ` (${step.plan.why})` : "")); W.ovf.done = true; }
      else {
        const done = new Map(); FC.applyOverlapFixes(step.plan, step.byLayer, saved, done, res);
        W.ovf.touched = [...new Set(W.ovf.touched.concat([...done.keys()]))]; W.ovf.round++;
        syncW(X); await saveW(X);
        return "S2";   // (the file again, and both checks again)
      }
    } else W.ovf.done = true;
    if (W.ovf.touched.length) {
      const before = new Map((W.ovf.before || []).map(b => [b.id, b])), done = new Map(sh.placements.filter(p => W.ovf.touched.includes(p.id)).map(p => [p.id, p]));
      const moved = FC.overlapMoved(done, before, X.byId), r = X.render || {};
      sh.overlapFix = W.overlapFix = { at: Date.now(), rounds: W.ovf.round, ok: !!(r.ok && W.geom && W.geom.ok), charms: moved };
      X.notes.push(`overlap fixed automatically: ${moved.map(m => `${m.name} ${m.shrinkPct > 0 ? `${m.shrinkPct}% smaller and ` : ""}moved ${m.movedPt} pt`).join("; ")}`);
    }
    syncW(X); await saveW(X);
  }
  // EXACTOVERLAP (EXACTALWAYS: every write; a green-line sheet only before its line is cut)
  const greenLine = ["rose", "gold10k", "gold14k"].includes(sh.metal);
  if (!W.exactDone && (greenLine ? !sh.roseCutAt : true)) {
    W.exactDone = true;
    try {
      const xf = await FC.exactFix(sh, { byId: X.byId, st: X.st, result: W.result, aiBytes: new Uint8Array(X.ai), labelledBytes: new Uint8Array(X.labelled) }, X.exactHost);
      W.exactOverlap = sh.exactOverlap || null;
      if (xf && xf.changed) {
        X.ai = Buffer.from(xf.aiBytes); X.labelled = Buffer.from(xf.labelledBytes); X.specBase = xf.specBase;
        sh.placements.forEach((p, i) => { p.layerSig = xf.specBase.placements[i].layerSig; });
        await X.nonceHeld();
        await putWork(X.bucket, X.dir + "/sheet.ai", X.ai, "application/illustrator");
        await putWork(X.bucket, X.dir + "/labelled.pdf", X.labelled, "application/pdf");
        W.recheck = true; syncW(X); await saveW(X);
        return "S3";   // (both checks again on what it changed; S5 then finds both passes done)
      }
    } catch (e) { X.notes.push("exact overlap check could not run: " + e.message); W.exactOverlap = sh.exactOverlap = { at: Date.now(), ok: false, error: String(e.message || e) }; }
    syncW(X); await saveW(X);
  }
  return "S6";
};
/** S6: the verdict (OVNOHOLD), the custom pieces read back, the report and the preview. */
STEP.S6 = async X => {
  await ready(X, { files: true });
  const { W, sh, FC } = X, geom = W.geom || { ok: false, error: "the geometry check did not run" }, render = W.render || null;
  const onlyOverlapLeft = (r, g) => !!r && !!g && !r.error && !g.error && !r.outsidePx && !r.cornerPx && !(r.emptyLayers || []).length && !g.outsidePx && !g.cornerPx && !g.removedPx && !g.protectedMoved;
  const overlapLeft = !(geom.ok && render && render.ok) && onlyOverlapLeft(render, geom), exactLeft = !!(sh.exactOverlap && sh.exactOverlap.ok === false && !sh.exactOverlap.error);
  sh.verification = W.verification = { geom, render, ok: (geom.ok && !!(render && render.ok)) || overlapLeft, overlapLeft: overlapLeft || exactLeft, minGapPt: geom.minGapPt, minEdgePt: geom.minEdgePt, exact: sh.exactOverlap || null };
  // (CUSTOMPOOL: a custom design sent at its exact size is read back from the written file; one written at another size or with other parts stops the save, loudly)
  const spec = X.specBase || FC.sheetSpec(sh, X.byId, X.st, W.result, X.specHost);
  const cp = await X.CustomPool.checkWritten(sh, new Uint8Array(X.ai), spec);
  if (cp && !cp.ok) throw new Stop("failed", cp.why || "a custom piece is not written as designed");
  const items = sh.charms.filter(c => !c.excluded);
  const report = FC.buildReport(sh, W.result, items, { stockFor: (m, s) => X.Host.stockFor(m, s, X.S), labelOf: m => X.Host.labelOf(m), shapeSignature: its => X.Host.shapeSignature(its, X.S), now: () => Date.now() });
  // (RGHISTORY: a sheet on a Rose Gold / 10K / 14K stock is drawn on that stock's history: its record and its last cuts, read as the page's roseGet reads them)
  const hist = await stockHistory(X, X.rec);
  const backPool = (X.rec || sh).backPool || [];   // (FRONTPIC: the record holds the sheet's saved engravings, its saved fronts drawn on their charms as the .ai has them; sheetOf's copy holds none)
  await X.Render.previewFonts(backPool);
  const png = X.Render.previewPng(Object.assign({}, sh, { id: X.rec ? X.rec.id : sh.id, roseCutAt: X.rec ? X.rec.roseCutAt : sh.roseCutAt, laserDoneAt: X.rec ? X.rec.laserDoneAt : sh.laserDoneAt, rosePlanJson: X.rec ? X.rec.rosePlanJson : null, roseProtectedJson: X.rec?.roseProtectedJson || null, shippedOut: X.rec ? X.rec.shippedOut : null, backPool }), X.st, hist);
  await X.nonceHeld();
  await putWork(X.bucket, X.dir + "/report.json", JSON.stringify(report, null, 1), "application/json");
  if (png) await putWork(X.bucket, X.dir + "/preview.png", png, "image/png");
  W.preview = !!png; W.allPlaced = (sh.rejects || []).length === 0; W.totalMs = sh.totalMs = Date.now() - num(X.task.job && X.task.job.startedAt);
  await saveW(X);
  return "S7";
};
/** S7: the record, the claim, the files, the record completed (each part saved before the next: W.save). */
STEP.S7 = async X => {
  await ready(X);
  const { W, sh, FC, bucket } = X, job = X.task.job, rec = X.rec;
  W.save = W.save || { phase: "record" };
  const names = await pathsOf(X), files = [["ai", "sheet.ai", `${names.base}/${names.name}.ai`, "application/illustrator"], ["labelled", "labelled.pdf", `${names.base}/${names.name}_labelled.pdf`, "application/pdf"],
    ["report", "report.json", `${names.base}/${names.name}_nest-report.json`, "application/json"], ...(W.preview ? [["preview", "preview.png", `${names.base}/preview.png`, "image/png"]] : [])];
  if (!W.save.tokens) { W.save.tokens = {}; for (const [k, , path] of files) W.save.tokens[k] = (await existingToken(bucket.file(path))) || newToken(); W.save.paths = Object.fromEntries(files.map(([k, , path]) => [k, path])); await saveW(X); }
  const outputs = { ai: null, pdf: null, labelled: null, report: null, preview: null };
  for (const [k] of files) outputs[k] = { path: W.save.paths[k], url: urlOf(bucket, W.save.paths[k], W.save.tokens[k]) };
  // (membership, P4: worked out with membershipOf and SETSHUT's held rule / KEEPINSET, never sent: the assembly unit acts on a difference)
  if (!job.membership) job.membership = await membershipCheck(X);
  if (W.save.phase === "record") {
    const reportJson = await getWork(bucket, X.dir + "/report.json"); if (!reportJson) throw new Error("the report is not in the work folder: it is made again");
    sh.outputs = { report: JSON.parse(reportJson.toString("utf8")) };
    const member = { draft: !!rec.draft, setId: rec.setId || null, setSeq: rec.setSeq || null, sheetIndex: rec.sheetIndex || null };
    const full = FC.record(sh, { items: sh.charms.filter(c => !c.excluded), byId: X.byId, day: names.day, name: names.name, member, shapes: new Map(), sheetName: () => rec.metalLabel || X.Host.labelOf(rec.metal), sourceOf: () => null }, null);
    // Keep the previous preview and its revision together until the copy succeeds.
    const staged = { ...outputs };
    if (W.preview) delete staged.preview;
    const sheet = { id: X.sheetId, metal: rec.metal, runId: rec.runId || null, saving: true, dirty: !!W.dirty, outputs: staged };
    for (const k of WRITER_FIELDS) if (full[k] !== undefined) sheet[k] = full[k];
    sheet.status = W.allPlaced && sh.verification.ok ? "complete" : "partial";
    if (!rec.fileBase) { sheet.fileBase = names.name; sheet.folder = names.name; sheet.day = names.day; }   // (a sheet with no file name yet takes the one its files are written under; an existing one is never changed)
    // (build step 7b, C4: a nest's write carries finishNest's after-nest marks: releaseFull (sheetFull, then the gap fill), the gap fill's state, intakeOptimized / intakeFinalized, and the later
    //  orders still waiting their turn (feedWait); a sheet released full stays released (RELEASEMARK); a sheet the oldest order stopped is let go of that stop once it places pieces again)
    if (job.nestJobId) {
      const items = sh.charms.filter(c => !c.excluded), placedIds = new Set(sh.placements.map(p => String(p.id)));
      Object.assign(sheet, await afterNestMarks(X, Object.assign(sh, { intakePhase: job.intakePhase || undefined, topup: rec.topup ? JSON.parse(JSON.stringify(rec.topup)) : null }), Object.assign({}, W.result, { rejects: (W.result && W.result.rejects) || sh.rejects }), items));
      const fw = ((W.result && W.result.feedWait) || []).map(String).filter(id => X.byId.has(id) && !placedIds.has(id));
      sheet.feedWait = fw.length ? fw : null;
    }
    sheet.dirty = dirtyAfter(sheet, rec);   // (STUCKDIRTY: a sheet released full is never left "being nested")
    if (rec.problemStop && sh.placements.length) { sheet.problem = null; sheet.problemStop = null; }
    const ans = await X.call(Object.assign({ op: "putSheet", sheet, layoutBase: job.base.layoutRev, contentBase: job.base.contentRev, filesJobBase: job.jobId }, typeof W.pinKey === "string" && W.pinKey ? { pinsBase: W.pinKey } : {}), "record");
    /* G8: a person pinned or unpinned a charm of the sheet after this layout was made (putSheet pinMoved): nothing was written; the layout is made again from the record as it is
       now (S1: the pins merged again), three times at most, then the job ends superseded and the files stay owed. */
    if (ans && ans.pinMoved) {
      if (num(job.pinRedo) >= 3) throw new Stop("superseded", ans.error || "a charm was pinned while the sheet's files were made: they are made again");
      job.pinRedo = num(job.pinRedo) + 1; X.notes.push("a charm was pinned or unpinned while the files were made: the layout is made again holding it");
      X.rec = null; X.sh = null; X.W = null; X.byId = null; X.ai = null; X.labelled = null; X.areas = null; X.specBase = null;
      await X.saveTask({ job });
      return "S1";
    }
    if (!ans || ans.status >= 400 || !ans.ok) {
      if (ans && (ans.conflict || ans.status === 409)) throw new Stop("superseded", (ans && ans.error) || "the sheet changed since its files were made: they are not written");
      throw new Stop("failed", (ans && ans.error) || "the sheet's record was not written");
    }
    job.written = { layoutRev: num(ans.layoutRev), contentRev: job.base.contentRev + 1 };   // (the record carried the placements: putSheet raised layoutRev once and contentRev once)
    job.key = FC.layoutKey(sh, X.byId);
    W.save.phase = "claim"; await saveW(X); await X.saveTask({ job });
  }
  if (W.save.phase === "claim") {
    const c = await X.call({ op: "finishClaim", id: X.sheetId, jobId: job.jobId, stage: "files", layoutRev: job.written.layoutRev, contentRev: job.written.contentRev }, "claim");
    if (!c || c.status >= 400 || !c.ok) throw new Stop("superseded", (c && c.error) || "the sheet changed since its record was written: its files are not written");
    job.owedAt = num(c.owedAt); W.save.phase = "copy"; await saveW(X); await X.saveTask({ job });
  }
  if (W.save.phase === "copy") {
    // (each final file written in ONE save that carries its kept token, as op_put does: a link already stored never stops working, not even for a moment)
    for (const [k, work, , type] of files) {
      const path = W.save.paths[k]; // resume at the same destinations the record names
      const buf = await getWork(bucket, X.dir + "/" + work); if (!buf) throw new Error(`${work} is not in the work folder: the job writes it again`);
      await X.nonceHeld();
      await bucket.file(path).save(buf, { resumable: false, contentType: type, metadata: { cacheControl: "public, max-age=31536000", metadata: { firebaseStorageDownloadTokens: W.save.tokens[k], uploadedBy: "charmNestSheet-background" } } });
    }
    W.save.phase = "final"; await saveW(X);
  }
  if (W.save.phase === "final") {
    // Publish the image in the existing fenced completion write. Reusing the
    // path/token is safe only if the browser learns the version AFTER the upload.
    const completed = { id: X.sheetId, saving: false, filesOwed: null, artOwed: null, filesJob: null };
    if (W.preview) completed.outputs = { preview: outputs.preview };
    const fin = await X.call({ op: "putSheet", sheet: completed, contentBase: job.written.contentRev, filesOwedBase: job.owedAt, layoutBase: job.written.layoutRev, filesJobBase: job.jobId }, "final");
    if (!fin || fin.status >= 400 || !fin.ok) {
      // The files were copied but completion lost its claim. Do not publish a preview version for a newer layout.
      throw new Stop("superseded", (fin && fin.error) || "the sheet changed as its files were written: they stay owed");
    }
    if (fin.filesOwedKept) X.notes.push("the files were asked for again while they were written: they stay owed");
    W.save.phase = "after"; await saveW(X);
  }
  if (W.save.phase === "after") {
    // a final sheet's .pdf, copied from its .ai in the bucket (persistSheet: released full or its intake finished); it never fails the save
    if (rec.releaseFull || rec.intakeFinalized) { const r = await X.call({ op: "sheetPdf", id: X.sheetId }, "pdf").catch(e => { if (e && e.fenced) throw e; return null; }); if (!r || r.status >= 400) X.notes.push("sheet .pdf not made yet: " + ((r && r.error) || "no answer")); }
    // the calibration row: only a sheet that filled teaches the fill estimate (full for release, or one that turned a charm away)
    try {
      const rep = JSON.parse(((await getWork(bucket, X.dir + "/report.json")) || Buffer.from("{}")).toString("utf8")), cal = rep.calibration || {};
      if (cal.density > 0 && cal.count > 0 && (rec.releaseFull || cal.placedAll === false)) { const r = await X.call({ op: "putCalibration", row: Object.assign({ sheetId: X.sheetId, metal: rec.metal, clearancePt: +X.S.settings.clearancePt }, cal) }, "calibration"); if (!r || r.status >= 400) X.notes.push("calibration not recorded: " + ((r && r.error) || "no answer")); }
    } catch (e) { if (e && e.fenced) throw e; X.notes.push("calibration not recorded: " + e.message); }
  }
  job.doneWhy = `written: ${files.map(f => f[2].split("/").pop()).join(", ")}`;
  return "S8";
};

/** S8 (build step 7b, C4): once the files are written, what finishNest did after its save: (b) what the nest turned away goes on to the next sheet (overflowToNextSheet), (c) the later
 *  orders waiting their turn get it (feedOn), (d) the oldest order that cannot fit on an empty sheet is cut in two, or stops the run with those words. Each write is the writer's own
 *  fenced call under this job's unit, so a replay is written once. Only a nest's write moves pieces on: a sheet written as it stands keeps what it has. */
/* NOBLOCK (11 Dec 2026: a Gold Filled draft stood still with 495 pieces waiting): a nest tries one order (ONEPIECE), the oldest waiting. One that has no room AND cannot move on was tried again by every nest, and since nothing
   changed on the sheet its next nest was the very same ask, so every order behind it stopped for good. Such an order goes last in line (rec.feedLast: charm ids): the nest tries the others first
   (_charmNestNestSlot.js), and the ask is a new one (_charmNestNest.js inputKeyOf). Nothing else of the sheet changes. → how many pieces were put last (0: none, or they were last already) */
async function lastInLine(X, rec, moving) {
  const now = await readSheet(X.db, X.sheetId); if (!now || num(now.layoutRev) !== num(rec.layoutRev) || num(now.contentRev) !== num(rec.contentRev)) return 0;
  const placed = new Set((now.placements || []).map(p => p && String(p.id))), here = new Set((now.charms || []).filter(c => c && !c.excluded && !placed.has(String(c.id))).map(c => String(c.id)));
  const had = (Array.isArray(now.feedLast) ? now.feedLast : []).map(String).filter(id => here.has(id)), stuck = moving.map(c => String(c.id)).filter(id => here.has(id) && !had.includes(id));
  if (!stuck.length) return 0;
  const r = await X.call({ op: "putSheet", sheet: { id: rec.id, feedLast: had.concat(stuck).slice(-200) }, contentBase: num(rec.contentRev) }, "feed-last");
  if (!r || r.status >= 400) { X.notes.push("the pieces that could not move on were not put last in line: " + ((r && r.error) || "no answer")); return 0; }
  return stuck.length;
}

STEP.S8 = async X => {
  const { db } = X, job = X.task.job, end = async why => { await endJob(X, "done", [job.doneWhy || "written", why].filter(Boolean).join(" · ")); return "end"; };
  if (!job.nestJobId) {
    // (mcWriteStandalone's last step: a sheet its set lists, written again after a change by hand, an artwork edit or a take-off, says its set changed after it was released, as the page's
    //  Review.inPlaceRefile says it; RELEASEMARK: only a set that lists the sheet)
    const r0 = await readSheetFields(db, X.sheetId, ["setId", "draft", "archived", "laserDoneAt", "setSeq", "fileBase", "metalLabel"]);   // (READTRIM: the fields read below)
    if (r0 && r0.setId && !r0.draft && !r0.archived && !(num(r0.laserDoneAt) > 0)) {
      let listed = false; try { const [ss] = await db.getAll(db.collection(SETS).doc(String(r0.setId)), { fieldMask: ["sheetIds"] }); listed = !!ss && ss.exists && ((ss.data() || {}).sheetIds || []).includes(r0.id); } catch (_) { listed = false; }   // (READTRIM: of the set, only its sheetIds)
      if (listed) {
        const set = `Set ${r0.setSeq || ""}`.trim(), nm = r0.fileBase || r0.metalLabel || r0.id;
        const r = await X.call({ op: "putSheet", sheet: { id: r0.id, releasedChange: { setId: r0.setId, set, at: Date.now(), by: "Cloud", orders: [], word: `${set} changed after it was released: ${nm} — its files are written again` } } }, "released-change");
        if (!r || r.status >= 400) X.notes.push("its set was not told it changed: " + ((r && r.error) || "no answer"));
      }
    }
    return end("");
  }
  const rec = await readSheet(db, X.sheetId);
  if (!rec || rec.archived || num(rec.laserDoneAt) > 0 || rec.roseCutAt || !rec.runId || rec.endedBy === "stopped") return end("");
  if (job.written && (num(rec.layoutRev) !== num(job.written.layoutRev) || num(rec.contentRev) !== num(job.written.contentRev))) return end("the sheet changed after its files were written: what it turned away waits for its next nest");
  const Nest = require("./_charmNestNest"), NP = require("../../charm-nest-nest-plan.js"), FC = require("../../charm-nest-finish-core.js"), O = require("../../charm-nest-orders.js");
  const S = await Nest.readSettings(db), view = Object.assign({}, rec, { sheetId: rec.id }), name = rec.fileBase || rec.metalLabel || rec.id, said = [];
  const env = { maxFill: +S.settings.maxFill || 0.8, orderKey: NP.orderKey, orderRank: c => NP.orderRank(c, O), inflatedArea: c => Nest.inflatedArea(S, c), usablePt2: Nest.usableArea(S, view), groupOf: Nest.groupOf,
    NS: S.settings.nospread !== "off" ? require("../../charm-nest-nospread.js") : null, topupRoom: v => Nest.topupRoom(v, false) };
  const feed = FC.feedNext(view, env);
  const rejects = new Set((rec.rejects || []).map(r => String(r && typeof r === "object" ? r.id : r))); for (const id of feed.pass || []) rejects.add(String(id));
  const plan = FC.overflowPlan(Object.assign({}, view, { rejects: [...rejects] }), env);
  if (plan.kind === "stop") {
    // (d) the oldest order cannot fit on an empty sheet at these settings: its pieces stay on the sheet, and the run stops with those words (the nest step reads problemStop once; after a Resume the sheet is held)
    const r = await X.call({ op: "putSheet", sheet: { id: rec.id, problem: plan.why, problemStop: { at: Date.now(), why: plan.why, by: "cloud" }, status: "partial" } }, "stop");
    if (!r || r.status >= 400) X.notes.push("the stop was not recorded on the sheet: " + ((r && r.error) || "no answer"));
    return end(plan.why);
  }
  if (plan.kind === "rechunk") {
    // (NOSPREAD: the oldest unit is cut in two and the sheet nests again, in order)
    const charms = (rec.charms || []).map(c => (c && plan.chunks[String(c.id)] ? Object.assign({}, c, { chunk: plan.chunks[String(c.id)] }) : c));
    const r = await X.call({ op: "putSheet", sheet: { id: rec.id, charms, rejects: [], problem: null, status: "ready", dirty: true, appendOnly: false, intakeAppend: false }, layoutBase: num(rec.layoutRev), contentBase: num(rec.contentRev) }, "rechunk");
    if (r && r.ok && r.status < 400) { const n = await X.call({ op: "nestStart", sheetId: rec.id, auto: true, why: plan.words }, "rechunk-nest"); if (!n || n.status >= 400) X.notes.push("its nest was not asked: " + ((n && n.error) || "no answer")); said.push(plan.words); }
    else X.notes.push("the order was not cut: " + ((r && r.error) || "no answer"));
    return end(said.join(" · "));
  }
  if (plan.kind === "move") {
    let r = await moveOn(X, rec, plan.moving, `turned away by ${name}'s nest`);   // (b)
    if (r && r.ok && r.moved) said.push(`${r.moved} piece(s) moved on to ${r.to.name || "a new draft"}`);
    else if (r && !r.conflict && feed.act === "nest") { const n = await lastInLine(X, rec, plan.moving); if (n) said.push(`${n} piece(s) that could not move on wait last in line`); }
    /* ALLMOVE (11 Dec 2026: 196 of 496 pieces stayed on a full Gold Filled draft): one move takes 300 pieces at most (finishOverflow); what is left of the line follows in the next ones, each a write of its own */
    const wanted = new Set(plan.moving.map(c => String(c.id)));
    for (let k = 2; k <= 16 && r && r.ok && r.moved; k++) {
      const now = await readSheet(db, X.sheetId), on = new Set(((now && now.placements) || []).map(p => p && String(p.id))), rest = ((now && now.charms) || []).filter(c => c && !c.excluded && wanted.has(String(c.id)) && !on.has(String(c.id)));
      if (!rest.length || rest.length >= wanted.size) break;
      const r2 = await moveOn(X, now, rest, `turned away by ${name}'s nest`, `overflow-${k}`);
      if (r2 && r2.ok && r2.moved) said.push(`${r2.moved} more to ${r2.to.name || "a new draft"}`); r = r2 && r2.ok && r2.moved ? r2 : null;
    }
  }
  // (c) feedOn: the later orders waiting their turn on this sheet get it, once
  if (feed.act === "nest" || feed.act === "pass+nest") {
    const n = await X.call({ op: "nestStart", sheetId: rec.id, auto: true, why: `${name}: the next orders waiting their turn` }, "feed");
    if (n && n.status < 400) said.push("its next orders take their turn"); else X.notes.push("its next turn was not asked: " + ((n && n.error) || "no answer"));
  }
  return end(said.join(" · "));
};

/** finishNest's after-nest marks on a nest's write (build step 7b, C4): releaseFull (finish-core sheetFull, then topupSettle: the gap fill), the gap fill's state, intakeOptimized /
 *  intakeFinalized. A sheet released full stays released whatever the nest says (RELEASEMARK: only a person reopens it, and putSheet keeps the mark too). The gap fill waits for later
 *  orders only on the open Auto run (live). → the record's fields */
async function afterNestMarks(X, sh, result, items, o = {}) {
  const FC = o.FC || X.FC, NP = o.NP || X.NP, rec = o.rec || X.rec, S = o.S || X.S, Nest = require("./_charmNestNest"), O = require("../../charm-nest-orders.js");
  let run = null; if (rec.runId) { try { const [rs] = await X.db.getAll(X.db.collection("Charm_Nest_Runs").doc(String(rec.runId)), { fieldMask: ["mode", "status"] }); run = rs && rs.exists ? rs.data() || {} : null; } catch (_) { run = null; } }   // (READTRIM, 9 Dec 2026: the run is read here for its mode and status only, not its whole record, ~250 KB)
  const live = !!run && run.mode === "auto" && !["complete", "abandoned", "archived"].includes(String(run.status || ""));
  // (NOSPREAD's turn-away (sh._nsCheck / _nsPassed) counts only in the one extra nest the page's nospreadSettle asks after a quiet stretch; a write here is never that nest, so it is not read)
  sh._nsCheck = false;
  const env = { maxFill: +S.settings.maxFill || 0.8, orderKey: NP.orderKey, orderRank: c => NP.orderRank(c, O), inflatedArea: c => Nest.inflatedArea(S, c), live, manual: !!run && run.mode === "manual", topupOff: S.settings.topup === "off",
    now: () => Date.now(), log: (s, w) => X.notes.push(w) };
  // (FULLAFTER5, Paul 21 Nov 2026: "the same rule for all percentage sheets … all partial draft sheets only and moving forward": a DRAFT is full once 5 different orders in a row had no
  //  room on it, at any fill, or when it reaches the fill line; a new piece seated starts the count again. A sheet already marked full stays full: none is reopened)
  const missRun = rec.draft ? FC.noRoomRunOf(sh, result, rec.placements || [], items, rec.noRoomRun, env) : [];
  const fiveMissed = rec.metal !== "rose" && !!rec.draft && missRun.length >= FC.FULL_AFTER_ORDERS && (sh.placements || []).length > 0 && !!(sh.verification && sh.verification.ok);
  /* FIVEWINS (Paul, 22 Nov 2026: "out of those four completed sheets there can't be at least one set"; GF Draft 3, SS Draft 1 and SS Draft 2 had 9, 19 and 15 orders in a row with no room and
     were not full): the gap fill (topupSettle: the next 35 orders try a sheet past the fill line first) kept a draft open whatever FULLAFTER5 said. Five different orders in a row with no
     room make a draft full now, at any fill: no gap fill is started for it, and one under way is closed with that reason. */
  if (fiveMissed && sh.topup && !sh.topup.closedAt) Object.assign(sh.topup, { closedAt: Date.now(), density: +(+result.density || 0).toFixed(4), why: `${missRun.length} different orders in a row had no room on it` });
  const full = fiveMissed || FC.topupSettle(sh, result, FC.sheetFull(Object.assign(sh, { draft: !!rec.draft }), result, items, env), env) || !!rec.releaseFull;
  return Object.assign({ releaseFull: !!full, topup: sh.topup || null, noRoomRun: missRun.length ? missRun : null }, sh.releaseWhy ? { releaseWhy: sh.releaseWhy } : {}, fiveMissed && !rec.releaseFull ? { releaseWhy: `${missRun.length} different orders in a row had no room on it` } : {}, FC.intakeMarks(sh, result, items));
}
/* The fields of finish-core's record() the writer sends (persistSheet's record, less what is not the writer's: membership (P4), the sheet's name, day and folder once it has one,
   its pieces' list, orders and listings (they change only with its pieces), its label, backs, release marks (build step 7b) and the page's own marks). */
const WRITER_FIELDS = ["status", "endedBy", "trials", "searchMetrics", "elapsedMs", "totalMs", "stock", "params", "density", "freePt2", "usablePt2", "pocket", "charmCount", "placedCount", "rejectCount", "verification", "placements", "rejects", "names"];

/* ════ the context an invocation builds once ════ */
/** The modules, the record, the settings, the pieces and the work state; o.fresh: S1 (the layout made from the nest or the record), o.files: the written files read back. */
async function ready(X, o = {}) {
  if (!X.FC) {
    X.Host = require("./_charmNestFinishHost"); X.Render = require("./_charmNestFinishRender");
    const pdf = require("./_charmNestPdf"); pdf.withCanvas({ backend: process.env.CHARM_NEST_CANVAS || "auto" }); X.P = pdf.CharmNestPDF;
    X.FC = require("../../charm-nest-finish-core.js"); X.NP = require("../../charm-nest-nest-plan.js"); X.Solver = require("./_charmNestSolver"); X.O = require("../../charm-nest-orders.js");
    X.CustomPool = require("../../charm-nest-custom-pool.js"); X.Vector = require("../../charm-nest-vector.js"); X.Export = require("../../charm-nest-export.js");
    let Rose = null; try { Rose = require("../../charm-nest-rose.js"); } catch (_) { Rose = null; } X.Rose = Rose;
  }
  if (!X.rec) X.rec = await readSheet(X.db, X.sheetId);
  if (!X.rec) throw new Stop("skipped", "The sheet is no longer in the Library");
  if (!X.S) X.S = await X.Host.settings(X.db);
  const job = X.task.job; X.dir = workDir(X.sheetId, job.jobId);
  if (!X.sh) {
    const pace = (() => { let at = Date.now(); return async () => { await new Promise(r => setImmediate(r)); if (Date.now() - at > 5000) { X.live(); at = Date.now(); } }; })();
    const made = await X.Host.makePieces({ db: X.db, bucket: X.bucket, rec: X.rec, S: X.S, read: X.read, log: X.log, pace });
    if (made.missing.length) throw new Stop("failed", `${made.missing.length === 1 ? "A piece" : made.missing.length + " pieces"} of ${X.rec.fileBase || X.sheetId} could not be made again from the library: ${made.missing.slice(0, 4).join("; ")}${made.missing.length > 4 ? "…" : ""}`);
    if ((made.waiting || []).length) X.notes.push(`${made.waiting.length === 1 ? "A piece waits" : made.waiting.length + " pieces wait"} on the sheet, not placed, for a person: ${made.waiting.slice(0, 4).join("; ")}${made.waiting.length > 4 ? "…" : ""}; every other piece goes on`);   // (ONEBAD)
    X.sources = made.sources; X.byId = new Map(made.charms.map(c => [c.id, c]));
    X.sh = sheetOf(X, made.charms);
    // (a Rose Gold / 10K / 14K sheet's stock: its size and the shape left of it, which the geometry check and the corners read; the page's sh.roseStock)
    if (X.rec.roseStockId && !X.rec.roseCutAt /* (the outline left after its own cut is not what its pieces lie on) */) { try { const rs = await X.db.collection("Charm_Nest_Rose_Stock").doc(String(X.rec.roseStockId)).get(), d = rs.exists ? rs.data() || {} : null; if (d && +d.wPt > 0 && +d.hPt > 0) X.sh.roseStock = { id: rs.id, revision: d.revision || 0, profileJson: d.profileJson || null, wPt: +d.wPt, hPt: +d.hPt }; } catch (_) { /* its record's own size stands */ } }
    X.st = X.Host.stockFor(X.rec.metal, X.sh, X.S);
    X.specHost = { sourceOf: id => X.sources[id], labelOf: m => X.Host.labelOf(m), charmScale: X.Host.CHARM_SCALE };
    X.buildJob = s => X.NP.buildJob(s, { settings: X.S.settings, stockFor: (m, z) => X.Host.stockFor(m, z, X.S), cornerPt: z => X.Host.cornerPtSetting(z, X.S), angleSet: () => angleSet(X.S), carefulAngles: X.NP.CAREFUL_ANGLES,
      nestItems: z => (z.charms || []).filter(c => !c.excluded), orderRank: c => X.NP.orderRank(c, X.O), Solver: X.Solver, Rose: X.Rose, cores: 4 });
    X.exactHost = { lockIds: s => (s.nestInitial || []).map(p => p.id) /* NOREWRITE */, buildJob: s => X.buildJob(s), insetFor: s => X.Host.insetFor(s, X.S), isFrozen: c => X.CustomPool.isFrozen(c), Vector: X.Vector, Export: X.Export, PDF: X.P,
      sheetSpec: (s, byId, st, result) => X.FC.sheetSpec(s, byId, st, result, X.specHost), buildSheet: spec => X.P.buildSheet(spec), progress: () => {}, log: (s, msg) => { (s.log || (s.log = [])).push(msg); X.notes.push(msg); }, agent: (who, kind, text) => X.notes.push(text), now: () => Date.now() };
    // the work state: made at S1, read back from the work folder after it
    const saved = o.fresh ? null : await getWork(X.bucket, X.dir + "/state.json");
    if (saved) X.W = JSON.parse(saved.toString("utf8"));
    else if (o.fresh || job.step === "S1" || job.step === "S2") { X.W = await layoutOf(X); applyW(X); await saveW(X); }   // (NOBLANK, Paul 21 Nov 2026: the pieces are copied onto the sheet BEFORE the work notes are saved: saved from the blank copy, every write without a nest wrote 0 placed)
    else throw new Error("the job's work state is not in the work folder: the job starts again");
    applyW(X);
  }
  if (o.files && !X.ai) {
    const [ai, labelled] = await Promise.all([getWork(X.bucket, X.dir + "/sheet.ai"), getWork(X.bucket, X.dir + "/labelled.pdf")]);
    if (!ai || !labelled) throw new Error("the written files are not in the work folder: they are written again");
    X.ai = ai; X.labelled = labelled;
  }
  if (o.files && !X.areas) X.areas = await loadAreas(X);
}
const angleSet = S => { const st = [2, 5, 10].includes(+S.settings.angleStep) ? +S.settings.angleStep : 10; const a = []; for (let d = 0; d < 360; d += st) a.push(d); return a; };
const verifyRes = X => +X.S.settings.verifyRes || 6;
async function readSheet(db, id) { const s = await db.collection(SHEETS).doc(String(id)).get(); return s.exists ? Object.assign({ id: s.id }, s.data()) : null; }
/** (READTRIM, 9 Dec 2026: a sheet record is 25-60 KB, mostly its placements and charms) readSheet for the named fields only: { id, ...those fields }, or null when it is gone. */
async function readSheetFields(db, id, fields) { const [s] = await db.getAll(db.collection(SHEETS).doc(String(id)), { fieldMask: fields }); return s && s.exists ? Object.assign({ id: s.id }, s.data()) : null; }

/** The sheet as finish-core reads a page's sheet, made from its record and its pieces. */
function sheetOf(X, charms) {
  const rec = X.rec; let roseProtected = null, roseStock = null;
  // (the page's sh.roseProtected, as it reads it from a saved sheet: charm-nest-rose-ui.js, the record's roseProtectedJson)
  try { roseProtected = rec.roseProtectedJson ? JSON.parse(rec.roseProtectedJson) : null; } catch (_) { roseProtected = null; }
  if (rec.roseStock && rec.roseStock.wPt) roseStock = rec.roseStock;
  return { sheetId: rec.id, metal: rec.metal, runId: rec.runId || null, charms, placements: [], rejects: [], nestInitial: null, roseProtected, roseStock, recordStock: rec.stock || null,
    roseCutAt: rec.roseCutAt || null, laserDoneAt: rec.laserDoneAt || null, topup: rec.topup || null, appendOnly: false, page: rec.page || 1, seq: rec.setSeq || null, setId: rec.setId || null, draft: !!rec.draft,
    sheetIndex: rec.sheetIndex || null, fileBase: rec.fileBase || null, releaseFull: !!rec.releaseFull, intakeFinalized: !!rec.intakeFinalized, intakeOptimized: !!rec.intakeOptimized, intakeOptimizedCount: rec.intakeOptimizedCount || 0,
    keepInSet: rec.keepInSet || null, ownerSet: rec.ownerSet || null, cardStartedAt: rec.cardStartedAt || null, draftOrder: rec.draftOrder, missRearranged: !!rec.missRearranged, backPool: [], backOutputs: null, label: null,
    bestRevision: num(rec.bestRevision), bestHistory: [], log: [], dirty: false, status: "finishing" };
}
/** S1's layout: the nest's result applied as finishNest applies it, or the record's layout as it stands. → the work state W. */
async function layoutOf(X) {
  const rec = X.rec, job = X.task.job, sh = X.sh, byId = X.byId, NP = X.NP, num0 = v => num(v);
  const norm = p => ({ id: String(p.id), cxPt: +p.cxPt, cyPt: +p.cyPt, angle: +p.angle || 0, scale: +p.scale > 0 ? +p.scale : 1, wPt: num0(p.wPt), hPt: num0(p.hPt), ...(+p.fixScale > 0 && +p.fixScale < 1 ? { fixScale: +p.fixScale } : {}) });
  let nest = X.nest || null;
  if (!nest && job.nestJobId) { const js = await X.db.collection(JOBS).doc(job.nestJobId).get(), j = js.exists ? js.data() || {} : null, r = j && j.status === "done" && !j.stopRequested ? (j.result || j.best) : null; /* NOSTOPWIPE (Paul, 21 Nov 2026: GF Draft 2 wiped at 19:18:51): a nest that was stopped or did not finish never lays out the sheet */ if (r && Array.isArray(r.placements)) nest = { jobId: job.nestJobId, result: r, appendOnly: job.appendOnly }; }
  if (!nest) {
    // (the record as it stands: written again with the pieces where they lie, writeAsPlaced / mcWriteStandalone)
    /* NOWIPE (Paul, 21 Nov 2026: GF Draft 2 at 18:45 and SS Draft 1 at 19:03 were written with 0 placed): a placed piece the writer could not match to a piece it made again is never
       dropped from the layout: the writer stops and the sheet stays exactly as it is */
    { const listed = new Set((rec.charms || []).filter(c => c && !c.excluded).map(c => String(c.id))), lost = (rec.placements || []).filter(p => p && listed.has(String(p.id)) && !byId.has(String(p.id)));
      if (lost.length) throw new Stop("failed", `${rec.fileBase || rec.id}: ${lost.length} placed piece(s) could not be matched to the pieces made again; its layout is kept as it is and no file was written`); }
    const placements = (rec.placements || []).filter(p => p && byId.has(String(p.id))).map(norm), rejects = (rec.rejects || []).map(r => String(r && r.id != null ? r.id : r)).filter(id => byId.has(id));
    return { placements, rejects, nestInitial: placements.map(p => Object.assign({}, p)), dirty: false,
      result: { params: rec.params || {}, endedBy: "kept", trials: num0(rec.trials), elapsedMs: num0(rec.elapsedMs), density: num0(rec.density), usablePt2: num0(rec.usablePt2), freePt2: num0(rec.freePt2), placedPt2: Math.max(0, num0(rec.usablePt2) - num0(rec.freePt2)), pocket: rec.pocket || null, metrics: rec.searchMetrics || null } };
  }
  const r = nest.result;
  let placements = (r.placements || []).map(norm), rejects = (r.rejects || []).map(String);
  // (a piece taken off the sheet while it was nested is not written: its place stays free and the sheet is arranged again)
  const gone = placements.filter(p => !byId.has(p.id)).length + rejects.filter(id => !byId.has(id)).length;
  placements = placements.filter(p => byId.has(p.id)); rejects = rejects.filter(id => byId.has(id));
  if (gone) X.notes.push(`${gone === 1 ? "A piece" : gone + " pieces"} left the sheet while it was nested; the sheet is arranged again next`);
  sh.placements = placements; sh.rejects = rejects; sh.nestInitial = (rec.placements || []).filter(p => p && byId.has(String(p.id))).map(norm);
  /* ONCEWHOLE (Paul, 22 Nov 2026: "I need to know why it marked this sheet as full"; RG Sheet 1, 21:16-21:18): a remade BULLSEYE, twice its old size, had no room on the sheet. The nest's
     own pick kept the orders whole and oldest first knowing the sheet's 29 pieces were saved where they lay (appendOnly: lifted none); the writer then ran the rule AGAIN on a sheet it made
     with appendOnly false, and lifted the 11 saved pieces of the 9 orders younger than the BULLSEYE's. They went to a new draft, were counted as 9 more orders with no room ("12 different
     orders in a row"), and the sheet was released full and cut with their room empty. Now the rule runs once: not again when the nest's pick ran it (result.ordersWhole.done); for a nest
     that did not (an older job), with the sheet's saved layout held as the nest held it (the job's appendOnly, else the record's). What it lifts is said in the result (lifted): it fitted. */
  const pickWhole = !!(r.ordersWhole && r.ordersWhole.done), lifted = pickWhole ? liftedOf(r) : [];
  if (!pickWhole) {
    const wasAppend = sh.appendOnly; sh.appendOnly = nest.appendOnly === true || (nest.appendOnly == null && rec.appendOnly === true);
    try { const w = NP.keepOrdersWhole(sh, byId, new Set(r.pocketFilled || []), { orderKey: NP.orderKey, orderRank: c => NP.orderRank(c, X.O), groupOf: c => (c && c.groupKey && +c.groupSize > 1 ? String(c.groupKey) : null), agent: (who, kind, text) => X.notes.push(text) });
      lifted.push(...liftedOf({ ordersWhole: { lifted: (w.lifted || []).map(p => p.id), mates: (w.mates || []).map(p => p.id), wholeMates: (w.wholeMates || []).map(p => p.id), behind: w.behind || [] } })); }
    catch (e) { X.notes.push("orders kept whole: " + e.message); }
    finally { sh.appendOnly = wasAppend; }
  }
  /* G8 (Paul 21 Nov 2026): a charm a person pinned while the sheet was nested (sheetPinPatch moves no revision, so the nest never saw it) stays exactly where it is pinned: the
     record's pins as they are now are merged into the nest's layout (_charmNestNest.js pinMerge); a piece the nest put where the pin stands makes room and is nested again around
     it (the sheet's next nest: it is left unplaced, not turned away). The record's write says which pins this layout holds (pinsBase): one pressed after it is never written over. */
  const Nest = require("./_charmNestNest"), pinKey = Nest.pinKeyOf(rec.charms);
  const pm = Nest.pinMerge({ placements: sh.placements, rejects: sh.rejects, recCharms: rec.charms, recPlacements: rec.placements, has: id => byId.has(id), clearancePt: +X.S.settings.clearancePt || 0,
    sizeOf: id => { const c = byId.get(id); return c ? { w: +c.widthPt || 0, h: +c.heightPt || 0 } : null; } });
  if (pm.held.length) {
    sh.placements = pm.placements; sh.rejects = pm.rejects;
    X.notes.push(`${pm.held.length === 1 ? "A charm" : pm.held.length + " charms"} pinned while the sheet was nested ${pm.held.length === 1 ? "stays" : "stay"} where ${pm.held.length === 1 ? "it is" : "they are"} pinned${pm.lifted.length ? `; ${pm.lifted.length} piece(s) make room and are nested again around ${pm.held.length === 1 ? "it" : "them"}` : ""}`);
  }
  const pinned = new Set(pm.held);
  // (the 2.9 % shrink of every charm written, about its own centre; a piece already on the sheet keeps the size it was written at when the nest appended (appendOnly), a protected Rose Gold one its own; a
  //  piece resized by hand at that size; a custom design at 100 %)
  const was = new Map((rec.placements || []).map(p => [String(p.id), p])), prot = new Map(((sh.roseProtected && sh.roseProtected.placements) || []).map(p => [String(p.id), +p.scale]));
  const same = (a, b) => !!b && Math.abs(a.cxPt - +b.cxPt) < 1e-3 && Math.abs(a.cyPt - +b.cyPt) < 1e-3 && Math.abs(a.angle - (+b.angle || 0)) < 1e-6;
  for (const p of sh.placements) {
    const c = byId.get(p.id), w = was.get(p.id), m = NP.manualSize(c), keep = prot.get(p.id) || ((nest.appendOnly === true || (nest.appendOnly == null && same(p, w))) && w && +w.scale > 0 ? +w.scale : 0);
    p.scale = keep || (m !== 1 ? +(X.Host.CHARM_SCALE * m).toFixed(5) : X.Host.CHARM_SCALE); delete p.fixScale;
    if (pinned.has(p.id) && w && +w.scale > 0) p.scale = +w.scale;   // (G8: a charm held where it is pinned keeps the size it is written at there)
  }
  X.CustomPool.holdSize(sh.placements, byId, sh);
  const ids = new Set(sh.placements.map(p => p.id));
  sh.nestInitial = sh.placements.filter(p => was.has(p.id)).map(p => Object.assign({}, p));   // (the saved layout as this write holds it: the checks and the fixes keep it where it lies)
  return { placements: sh.placements, rejects: sh.rejects.filter(id => !ids.has(id)), nestInitial: sh.nestInitial, dirty: gone > 0 || pm.lifted.length > 0, pinKey,
    result: { params: r.params || {}, endedBy: r.endedBy || "complete", trials: num0(r.trials), elapsedMs: num0(r.elapsedMs), density: num0(r.density), usablePt2: num0(r.usablePt2), freePt2: num0(r.freePt2), placedPt2: num0(r.placedPt2), pocket: r.pocket || null, metrics: r.metrics || null, pocketFilled: r.pocketFilled || [],
      lifted: [...new Set(lifted.map(String))],   // (ONCEWHOLE: pieces taken off to keep orders whole and oldest first: they fitted, so they are no "no room" (finish-core noRoomRunOf))
      // (build step 7b: what sheetFull and topupSettle read of a nest's result, and the later orders it left waiting their turn, feedWait)
      ...(Array.isArray(r.missedEarly) && r.missedEarly.length ? { missedEarly: r.missedEarly.map(String) } : {}),   // (BACKLOG)
      rejects: (r.rejects || []).map(String), feedWait: (r.feedWait || []).map(String), ...(r.smallRoom === false || r.smallRoom === true ? { smallRoom: r.smallRoom } : {}), ...(r.timedOut ? { timedOut: true, noRoom: (r.noRoom || []).map(String), capped: (r.capped || []).map(String) } : {}) } };
}
/** The work state onto the sheet (placements, rejects, saved layout, the checks so far). */
function applyW(X) {
  const { sh, W } = X;
  sh.placements = (W.placements || []).map(p => Object.assign({}, p)); sh.rejects = (W.rejects || []).slice(); sh.nestInitial = W.nestInitial ? W.nestInitial.map(p => Object.assign({}, p)) : null;
  sh.dirty = !!W.dirty; sh.exactOverlap = W.exactOverlap || null; sh.overlapFix = W.overlapFix || null; sh.verification = W.verification || null;
  const r = W.result || {};
  sh.endedBy = r.endedBy; sh.trials = r.trials; sh.solveParams = r.params || {}; sh.density = r.density; sh.elapsedMs = r.elapsedMs; sh.searchMetrics = r.metrics || null;
  sh.liveInfo = { freePt2: num(r.freePt2), usablePt2: num(r.usablePt2), placedPt2: num(r.placedPt2), pocket: r.pocket || null, placed: sh.placements.length, total: sh.charms.length };
  sh.totalMs = W.totalMs != null ? W.totalMs : Date.now() - num(X.task.job && X.task.job.startedAt);   // (fixed at S6: a record written again after a crash is the same body, and the ledger answers it once)
}
/** The sheet's placements back into the work state (after a fix moved or shrank some). */
function syncW(X) { X.W.placements = X.sh.placements.map(p => Object.assign({}, p)); if (X.sh.nestInitial) X.W.nestInitial = X.sh.nestInitial.map(p => Object.assign({}, p)); }
/* SAVEPACE (11 Dec 2026: "exceeded the rate limit for object mutation operations": a fast step saved state.json twice in a second, Google takes one save a second of one object, and the sheet's
   write began again): the saves of this file are a little over a second apart, and one Google refuses for its rate, or could not take just then, is sent again (putWork). */
async function saveW(X) {
  syncW(X); const wait = num(X.savedWAt) + 1100 - Date.now(); if (num(X.savedWAt) > 0 && wait > 0) await new Promise(r => setTimeout(r, Math.min(1100, X.env && X.env.fastSave ? 0 : wait)));
  await X.nonceHeld(); await putWork(X.bucket, X.dir + "/state.json", JSON.stringify(X.W), "application/json"); X.savedWAt = Date.now();
}
async function saveAreas(X) {
  if (!X.areas) return;
  const out = {}; for (const [k, a] of X.areas) out[k] = X.Render.packArea(a);
  await X.nonceHeld(); await putWork(X.bucket, X.dir + "/areas.json.gz", zlib.gzipSync(Buffer.from(JSON.stringify(out))), "application/gzip");
}
async function loadAreas(X) {
  const m = new Map(), b = await getWork(X.bucket, X.dir + "/areas.json.gz"); if (!b) return m;
  try { const o = JSON.parse(zlib.gunzipSync(b).toString("utf8")); for (const [k, v] of Object.entries(o)) m.set(k, X.Render.unpackArea(v)); } catch (_) { /* rendered again */ }
  return m;
}
/** What a check answers, without its masks and areas (the record and the work state keep it small). */
function strip(r) { if (!r) return r; const o = Object.assign({}, r); delete o.masks; delete o.areas; delete o.page; return JSON.parse(JSON.stringify(o)); }

/** The geometry check (the page's geomCheck: its worker's CharmNestSolver.verify), with the masks the overlap fix plans on when asked. */
function geomCheck(X, masks) {
  try { return X.Solver.verify(X.buildJob(X.sh), X.sh.placements, verifyRes(X), undefined, masks ? { masks: true } : undefined); }
  catch (e) { return { ok: false, error: String((e && e.message) || e), overlapPx: 0, outsidePx: 0, overlappingPairs: [] }; }
}
/** The render check (the page's renderCheck, node as the rasteriser): each layer's area kept by its layerSig across rounds and invocations. */
async function renderCheck(X) {
  const sh = X.sh, st = X.st, clr = +X.S.settings.clearancePt || 0;
  let corners = []; try { corners = X.Solver.cornerTriangles ? X.Solver.cornerTriangles(X.Host.cornerSheet(sh, st, X.S)) : []; } catch (_) { corners = []; }
  X.areas = X.areas || new Map();
  try {
    return await X.Render.renderCheck(new Uint8Array(X.ai), { wPt: st.wPt, hPt: st.hPt, insetPt: X.Host.insetFor(sh, X.S), res: verifyRes(X), erodePt: clr < 0 ? Math.round(-clr / 2 * 2) / 2 : 0, corners,
      layerSigs: new Map(sh.placements.map(p => [p.layerName, p.layerSig])), cache: X.areas, pace: async () => { await new Promise(r => setImmediate(r)); X.live(); } });
  } catch (e) { if (e && (e.fenced || e.handed)) throw e; X.areas = new Map(); return { ok: false, error: String((e && e.message) || e) }; }
}

/** Where the files go (persistSheet's rule: a sheet in a set under its set's folder, by the SET's day (NAMECLASH); one outside a set keeps the folder it was first saved in;
 *  a new one under charmnest/sheets/<day>/). A name another sheet of a set already has stops the job (it would write over that sheet's files). */
async function pathsOf(X) {
  if (X.paths) return X.paths;
  const rec = X.rec, O = X.O, tag = X.Host.METAL_TAG[rec.metal] || String(rec.metal || "").toUpperCase();
  let set = null; if (rec.setId) { try { const [s] = await X.db.getAll(X.db.collection(SETS).doc(String(rec.setId)), { fieldMask: ["sheetIds", "day"] }); set = s && s.exists ? s.data() || {} : null; } catch (_) { set = null; } }   // (READTRIM: of the set, the two fields read below)
  // (RELEASEMARK, Paul 20 Nov 2026: GF Draft 1 and 2, drafts that named Set 5, had their files under Set 5's folder although Set 5 never listed them): a sheet is filed under its set only when it is
  //  in it (not a draft) and the set's record lists it; every other sheet is filed as a sheet of its own day
  const filed = !!rec.setId && !rec.draft && !!set && (set.sheetIds || []).includes(rec.id);
  const setDay = (filed && set.day) || rec.day || torontoDay(Date.now());
  // (build step 7b: finish-core sheetFileBase, the page's rule: a draft, or a sheet owed its number, is `${TAG}_working_${id}`; an existing file name is never changed)
  const name = rec.fileBase || X.FC.sheetFileBase({ metal: rec.metal, sheetId: rec.id, draft: !!rec.draft, numberOwed: !!rec.numberOwed, setDay, seq: rec.setSeq || 1, sheetIndex: rec.sheetIndex, page: rec.page }, { tag: () => tag, sheetName: O.sheetName, today: () => setDay });
  const aiPath = rec.outputs && rec.outputs.ai && rec.outputs.ai.path, folder = aiPath ? aiPath.replace(/\/[^/]+$/, "") : "";
  const kept = !filed && /^charmnest\/sheets\/\d{4}-\d{2}-\d{2}\//.test(folder) && folder.endsWith("/" + name) ? folder : null;
  const base = filed ? `${O.setFolder(setDay, rec.setSeq)}/${name}` : kept || `charmnest/sheets/${rec.day || setDay}/${name}`;
  if (filed) {
    const q = await X.db.collection(SHEETS).where("fileBase", "==", name).where("archived", "==", false).limit(5).get();
    const other = q.docs.find(d => d.id !== rec.id && (d.data() || {}).setId && !(d.data() || {}).draft);
    if (other) throw new Stop("failed", `${name} is also the name of another sheet of a set (${other.id}): writing it would write over that sheet's files. It was not written; the assembly renames it`);
  }
  return (X.paths = { base, name, day: filed ? setDay : rec.day || setDay });
}
/** membershipOf (finish-core: NOPARTIALSET, with SETSHUT's held rule; KEEPINSET through CharmNestSetRules.isPartial) on the record, with the run's sets. Never sent (P4): a difference
 *  is kept on the task for the assembly unit to act on. → { own, wanted, differs, why } */
async function membershipCheck(X) {
  const rec = X.rec, SetRules = require("../../charm-nest-set-rules.js");
  let sets = []; if (rec.runId) { try { const q = await X.db.collection(SETS).where("runId", "==", rec.runId).select("sheetIds").get();   /* (READTRIM: membershipOf reads a set's id and sheetIds only, charm-nest-finish-core.js) */ sets = q.docs.map(d => Object.assign({ setId: d.id }, d.data())); } catch (_) { sets = []; } }
  const shm = Object.assign({}, rec, { sheetId: rec.id, seq: rec.setSeq, placements: X.sh.placements });
  const wanted = X.FC.membershipOf(shm, { SetRules, setsOfRun: () => sets, modern: () => true }), own = { draft: !!rec.draft, setId: rec.setId || null, setSeq: rec.setSeq || null, sheetIndex: rec.sheetIndex || null };
  const differs = wanted.draft !== own.draft || (wanted.setId || null) !== own.setId;
  return { own, wanted, differs, why: differs ? "NOPARTIALSET: a partial sheet its set does not list is a draft; the writer changes no membership (P4): the assembly unit drafts it" : null, at: Date.now() };
}

module.exports = { run, carries, STEPS, STEP, WRITER_FIELDS, workDir, FINISH, BUDGET_MS, afterNestMarks, pathsOf, layoutOf, sheetOf, liftedOf, dirtyAfter, outdated };
