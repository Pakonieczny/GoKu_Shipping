/*  netlify/functions/_charmNestFinishLane.js — the cloud driver's "files" lane (cloud plan v2 build step 7a; section 1.6 step 6, 2.2 lane "files"): which sheets of the run the
 *  cloud's one sheet writer (charmNestSheet-background.js, _charmNestFinish.js) is started for, and the cron's look at it. Light on purpose: the driver loads this, never the writer.
 *  DORMANT: the driver calls it only while it carries the run and "files" is in Charm_Nest_Open/drive.cloudSteps; with the drive off nothing here runs.
 *
 *    driveUnit({ db, runId, sheets, call, log })   one look at the run's sheets (the driver's own read of them): a sheet whose nest ended and was not written yet (its record's
 *        nestJob, a Charm_Nest_Jobs document "done" with its result), a sheet owed its files (filesOwed: a move by hand, an artwork edit, a take-off, a person's "Write files again"),
 *        and a job its writer left mid-way (stopped, or its task's lease went stale) each get finishSheet { start } through the driver's own fenced call: the op marks the files owed,
 *        and starts the writer on the task's lease. At most MAX_START a look; a sheet whose writer is at work is left alone; a job that ended failed or skipped on exactly the sheet
 *        as it is now is not asked again until the sheet changes (no loop).
 *    tickWhy(db, runId)   the cron's reason to start a driver pass: a writer's task that went quiet (its lease stale, or a job left mid-way with no writer).                   */
"use strict";
const Lease = require("./_charmNestLease");
const FINISH = "Charm_Nest_Finish", JOBS = "Charm_Nest_Jobs", MAX_START = 6, REASK_MS = 30 * 60000, JAM_MS = 5 * 60000;
const ENDED = new Set(["done", "superseded", "failed", "skipped", "waiting"]);
const num = v => (Number.isFinite(+v) ? +v : 0);
const midway = t => !!(t && t.job && t.job.step && !ENDED.has(t.job.step));

/** The id of a nest of this sheet that ended with a result and that its writer has not taken yet; null when none. */
async function finishedNest(db, s, t) {
  /* OWEDCUT (Paul, 23 Nov 2026: the Rose Gold Nov 22 sheet stood "files owed" with its three files written): the layout of a sheet whose green-line cut is recorded is never written from a nest (the writer's first step
     refuses it), so its old nest is never asked for: that very ask marked the sheet owed again a minute after its files were written, was skipped, and left the mark for good. */
  if (num(s && s.roseCutAt) > 0) return null;
  const nj = s && s.nestJob && typeof s.nestJob === "object" ? s.nestJob : null, id = nj ? String(nj.jobId || nj.id || "") : "";
  if (!/^[\w\-~]{4,120}$/.test(id)) return null;
  if (t && ((t.lastDone && t.lastDone.nestJobId === id) || (t.job && t.job.nestJobId === id))) return null;
  const st = String(nj.state || nj.status || "");
  if (["running", "queued", "dispatched", "nesting", "pending"].includes(st)) return null;
  const j = await db.collection(JOBS).doc(id).get(), d = j.exists ? j.data() || {} : null;
  return d && String(d.status || d.state || "") === "done" && (d.result || d.best) ? id : null;
}

/* RETAKE (11 Dec 2026): a nest its writer is done with is taken again, as a nest that just ended is, when what it left can be put right:
     unwritten  the writer only drew the sheet's picture in its place (WANTWHOLE, _charmNestFinishOps.js): a layout with more of the sheet's pieces was made and never written;
     jammed     a Gold Filled / Sterling Silver draft whose nest turned pieces away that are still on it, with other orders waiting behind them: nothing on it changed, so no nest of it is ever asked
                again. Its writer moves them on, or puts them last in line, and asks the next nest (S8); asked again after five minutes at the soonest.
     sendOn     (SENDON, Paul 11 Dec 2026, GF_Dec.05.26_Set-1_Sheet-1: order 4261734745's custom Chihuahua, drawn a week after the order, came home to its full sheet of a set; its nest found no room,
                kept the layout and turned the whole order away to the next draft (NODROP, WHOLEMOVE), and that nest was never written: the Chihuahua stood on the sheet unplaced, its order
                split, and nothing asked again) a nest whose turned-away pieces are still on the sheet: taken again at once after a picture-only run, else after half an hour (no loop: once
                written, the sheet is at new revisions and no longer the one the nest read).
   Only a nest of the sheet exactly as it is now, and one that keeps every piece the sheet has placed, or says where it goes: turned away to go on with its order (keepsLayout). → the nest's id, or null */
const idOf = r => String(r && typeof r === "object" ? r.id : r);
/** The pieces a nest's result turns away to go on to the next sheet: the ones it had no room for, and the placed ones that go on with their order (keep the order whole). */
const turnedAway = r => new Set([...(Array.isArray(r && r.rejects) ? r.rejects : []).map(idOf), ...["lifted", "mates", "wholeMates"].flatMap(k => (r && r.ordersWhole && Array.isArray(r.ordersWhole[k]) ? r.ordersWhole[k] : []).map(idOf))]);
const keepsLayout = (s, j) => {
  const r = j && (j.result || j.best); if (!s || !r || !Array.isArray(r.placements) || num(j.layoutBase) !== num(s.layoutRev) || num(j.contentBase) !== num(s.contentRev)) return false;
  const on = new Set(r.placements.map(p => p && String(p.id))), away = turnedAway(r); return (s.placements || []).every(p => !p || on.has(String(p.id)) || away.has(String(p.id)));
};
async function retakeNest(db, s, t, now) {
  const ld = t && t.lastDone, nj = s && s.nestJob && typeof s.nestJob === "object" ? s.nestJob : null, id = nj ? String(nj.jobId || nj.id || "") : "";
  if (!ld || !id || ld.nestJobId !== id || midway(t) || num(s.roseCutAt) > 0 || num(s.laserDoneAt) > 0) return null;
  const placed = new Set((s.placements || []).map(p => p && String(p.id))), open = new Set((s.charms || []).filter(c => c && !c.excluded && !placed.has(String(c.id))).map(c => String(c.id)));
  if (!open.size || !placed.size) return null;
  const unwritten = ld.outcome === "skipped" && /^its picture was drawn again/.test(String(ld.why || ""));
  const jammed = !!s.draft && !s.releaseFull && !s.problem && s.endedBy !== "stopped" && ["gold", "silver"].includes(s.metal) && now - num(ld.at) > JAM_MS && (s.rejects || []).some(r => open.has(idOf(r))) && (s.feedWait || []).some(x => open.has(String(x)));
  const stale = ld.outcome !== "done" && now - num(ld.at) > REASK_MS;   // (SENDON: a run that did not write it, half an hour ago or more)
  if (!unwritten && !jammed && !stale) return null;
  const js = await db.collection(JOBS).doc(id).get(), j = js.exists ? js.data() || {} : null;
  if (!j || String(j.status || j.state || "") !== "done" || !keepsLayout(s, j)) return null;
  const r = j.result || j.best, away = turnedAway(r), here = new Set((s.charms || []).filter(c => c && !c.excluded).map(c => String(c.id))), noted = new Set((s.rejects || []).map(idOf));
  // (SENDON: never written: a piece it turned away is still placed here, or still here and not in the record's turned-away list, which its write would have put there)
  const sendOn = [...away].some(x => placed.has(x) || (here.has(x) && !noted.has(x)));
  if (!unwritten && !jammed && !sendOn) return null;   // (a run that only ended long ago asks again for SENDON alone)
  return jammed || sendOn || r.placements.length > placed.size ? id : null;
}

async function driveUnit(ctx) {
  const { db, runId } = ctx, now = Date.now(), say = ctx.log || (() => {});
  const sheets = (ctx.sheets || []).filter(s => s && s.id && !s.archived && !(num(s.laserDoneAt) > 0));
  if (!sheets.length || !runId) return { started: 0, asked: [] };
  const q = await db.collection(FINISH).where("runId", "==", runId).get(), tasks = new Map(q.docs.map(d => [d.id, d.data() || {}]));
  let started = 0; const asked = [];
  for (const s of sheets) {
    if (started >= MAX_START) break;
    const t = tasks.get(s.id) || null;
    if (t && Lease.held(t, now)) continue;   // (its writer is at work, or was just started)
    const nest = await finishedNest(db, s, t), owed = num(s.filesOwed) > 0 || num(s.artOwed) > 0, going = midway(t);   // (TWOEDITS: a front edit the sheet's files do not show yet is owed, whatever the other mark says)
    const ld = t && t.lastDone, picture = !owed && !nest && !going && num(s.pictureOwed) > 0;
    const again = owed || nest || going ? null : await retakeNest(db, s, t, now);
    if (again) {
      const r = await ctx.call({ op: "finishSheet", id: s.id, start: true, reason: "nest", nestJobId: again, retake: true }, ["files", runId, s.id, "retake", again, num(s.layoutRev), num(s.contentRev), num(ld && ld.at)].join("|"));
      if (r && r.status < 400 && r.ok) { started++; asked.push(s.id); say(`[drive] files: ${s.fileBase || s.id}: its last nest is taken again`); } else if (r && r.status >= 400) say(`[drive] files: ${s.fileBase || s.id}: ${r.error || r.status}`);
      continue;
    }
    if (!owed && !nest && !going && !picture) continue;
    /* (SHIPPEDSTAYS: the sheet's picture alone is drawn again, its shipped pieces grey with a red outline; its files are not touched. One that could not be drawn is asked again after half an hour) */
    if (picture) {
      if (ld && num(ld.picture) === num(s.pictureOwed) && now - num(ld.at) < REASK_MS) continue;
      const r = await ctx.call({ op: "finishSheet", id: s.id, start: true, reason: "picture", picture: true }, ["picture", runId, s.id, num(s.pictureOwed), num(s.layoutRev), t ? t.nonce || "" : "", Math.floor(now / REASK_MS)].join("|"));
      if (r && r.status < 400 && r.ok) { started++; asked.push(s.id); } else if (r && r.status >= 400) say(`[drive] picture: ${s.fileBase || s.id}: ${r.error || r.status}`);
      continue;
    }
    // (a job that ended failed, skipped or waiting for its nest on exactly this sheet as it is now is not asked again until the sheet, its owed mark or its nest changes: no loop)
    if (!nest && !going && ld && ["failed", "skipped", "waiting"].includes(ld.outcome) && ld.base && num(ld.base.layoutRev) === num(s.layoutRev) && num(ld.base.contentRev) === num(s.contentRev) && num(ld.owedAt) === num(s.filesOwed)) {
      /* FILESCURRENT (Paul, 21 Nov 2026: "implement all of the updates"): the writer skipped because the sheet's files already show its layout exactly (NOREWRITE: no piece added,
         removed or moved since they were written). Then nothing is owed and the picture stands for the layout as it is: the owed mark comes off and the picture's version is the
         layout's (putSheet stamps previewRev when the save carries the picture). Nothing is written to the files, nothing is nested. Only the record's two labels change. */
      if (ld.outcome === "skipped" && /^No new nest and no piece added, removed or moved/.test(String(ld.why || "")) && !(num(s.artOwed) > 0) && (owed || num(s.previewRev) < num(s.layoutRev)) && s.outputs && s.outputs.preview && s.outputs.preview.url) {
        const r = await ctx.call({ op: "putSheet", sheet: { id: s.id, filesOwed: null, outputs: s.outputs }, contentBase: num(s.contentRev), layoutBase: num(s.layoutRev), filesOwedBase: num(s.filesOwed) }, ["filescurrent", runId, s.id, num(s.layoutRev), num(s.contentRev), num(s.filesOwed)].join("|"));
        if (r && r.status < 400 && r.ok) say(`[drive] files: ${s.fileBase || s.id}: its files already show its layout: the owed mark is off and its picture is current`);
        continue;
      }
      /* OWEDAGAIN (Paul, 23 Nov 2026): an owed sheet is always asked again. A job that ended for a NEST (forNest; before this, the nest it names) said nothing of the files the sheet owes: asked at once as owed, once.
         Any other end is asked again after half an hour (a file or a drawing that was missing can be there by then); never in a loop, and never a nest. */
      const forNest = ld.forNest === undefined ? !!ld.nestJobId : ld.forNest === true;
      if (!(owed && ((ld.outcome === "skipped" && forNest) || now - num(ld.at) > REASK_MS))) continue;
    }
    const reason = nest ? "nest" : going ? "resume" : "owed";
    // (the unit names what the sheet and its task are now: the same look at the same sheet is written once (the ledger); a sheet that changed, or a task dispatched since, is a new one)
    const unit = ["files", runId, s.id, reason, nest || "", num(s.layoutRev), num(s.contentRev), num(s.filesOwed), going ? t.job.jobId : "", t ? t.nonce || "" : ""].join("|");
    const r = await ctx.call(Object.assign({ op: "finishSheet", id: s.id, start: true, reason }, nest ? { nestJobId: nest } : {}), unit);
    if (r && r.status < 400 && r.ok) { started++; asked.push(s.id); }
    else if (r && r.status >= 400) say(`[drive] files: ${s.fileBase || s.id}: ${r.error || r.status}`);
  }
  return { started, asked };
}

async function tickWhy(db, runId, now) {
  if (!runId) return null;
  now = now || Date.now();
  /* TICKLEAN (Paul, 8 Dec 2026: the bill; READMETER 7 Dec: the minute's tick read 194k task records a day, 0.8 GB, whole): only the fields the two checks below read */
  const q = await db.collection(FINISH).where("runId", "==", runId).select("nonce", "state", "at", "startedAt", "heartbeat", "beatAt", "job").get();
  return q.docs.some(d => { const t = d.data() || {}; return Lease.stale(t, now) || (midway(t) && !Lease.held(t, now)); }) ? "a sheet's files task went quiet" : null;
}

module.exports = { driveUnit, tickWhy, finishedNest, retakeNest, keepsLayout, MAX_START, REASK_MS, JAM_MS };
