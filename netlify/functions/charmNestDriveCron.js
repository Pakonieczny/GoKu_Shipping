/*  netlify/functions/charmNestDriveCron.js — every minute, with no page open: the cloud driver's safety net (cloud plan v2 §1.1, build step 2). DORMANT: with
 *  Charm_Nest_Open/drive absent or in mode "off" it reads that one document and nothing else. In "standby" or "on" it keeps the cloud's carrier of the run alive (its
 *  only write) and starts a pass of the driver (charmNestDrive-background.js) when something is to be done. It only dispatches; it never starts a world build.
 *  Declared here and in netlify.toml, like every other cron.                                                                                                    */
"use strict";
global.__firestoreRest = true;   // (GZIPWIRE, _firestoreWire.js: this function reads Firestore over gzipped REST; set before anything loads firebaseAdmin.js)
exports.handler = async function () {
  try {
    const admin = require("./firebaseAdmin"), db = admin.firestore(), Drive = require("./_charmNestDrive");
    const out = await Drive.tick({ db, kick: Drive.kick });
    if (!out.off && !out.dispatched && Date.now() < Date.parse("2026-12-16T05:30:00Z") &&
        process.env.SITE_ID === "a66782c3-88dd-424a-adf4-1c17d252983a") {
      try { await undoDraftLine(db, admin); } catch (e) { console.error("[undo-draft-line]", e.message); }
    }
    if (!out.off) console.log("[drive] tick", JSON.stringify({ why: out.why, dispatched: out.dispatched, queued: !!out.queued, kept: !!out.kept, reads: out.reads }));
    return { statusCode: 200, body: JSON.stringify({ ok: true, off: !!out.off, dispatched: !!out.dispatched }) };
  } catch (e) {
    console.error("[charmNestDriveCron] failed:", e && e.message);
    return { statusCode: 500, body: JSON.stringify({ ok: false, error: String((e && e.message) || e).slice(0, 160) }) };
  }
};
exports.config = { schedule: "* * * * *" };

// One-time owner-requested undo of the uncut draft line drawn by Codex.
// Scheduled worker only. No request parameters, no re-nesting or stock changes.
async function undoDraftLine(db, admin) {
  const id = "d-e761d77a23a45e7b";
  const sheet = db.collection("Charm_Nest_Sheets").doc(id);
  const changed = await db.runTransaction(async tx => {
    const snap = await tx.get(sheet);
    if (!snap.exists || snap.updateTime.seconds !== 1797393820 || snap.updateTime.nanoseconds !== 557739000) return false;
    const s = snap.data();
    if (s.metal !== "rose" || !s.draft || s.archived || s.setId || s.roseCutAt || s.laserDoneAt ||
        s.rosePlanJson || s.rosePlanHash || s.roseFingerprint || s.roseReopened || s.roseRedraw || s.roseLinkCut ||
        s.saving || s.dirty || s.manualEdit || s.filesOwed || s.releaseFull || s.roseRevision !== 0 ||
        s.roseStockId !== "rgs-3ba0e079-d63e-4e49-8719-007d73b1383a" || s.layoutRev !== 31 || s.contentRev !== 31 ||
        s.placements?.length !== 23 || s.charms?.length !== 23 || new Set(s.charms.map(c => c.order)).size !== 14 ||
        !s.roseProtectedJson || require("node:crypto").createHash("sha256").update(s.roseProtectedJson).digest("hex") !==
          "44e02fa7191d2396818781d3636cd65beff47f7c1ea8b61cef24a8f8a3c88f91") return false;
    const ask = (await tx.get(db.collection("Charm_Nest_Cut_Asks").doc(id))).data();
    if (!ask || ask.kind !== "line" || ask.state !== "done" || ask.seq !== 1 || ask.at !== 1797392397991 ||
        ask.doneAt !== 1797392549568 || ask.by !== "Codex (owner-authorized RG recovery)") return false;
    const lease = (await tx.get(db.collection("Charm_Nest_Drive").doc("lease"))).data();
    if (!lease || lease.state !== "done") return false;
    tx.update(sheet, { roseProtectedJson: null,
      roseReopened: { at: Date.now(), by: "Codex - owner requested undo of Dec 15 draft line", lines: 1, cut: false },
      updatedAt: admin.firestore.FieldValue.serverTimestamp() });
    return true;
  });
  if (changed) await require("./charmNestLibrary").feedNames(["s:" + id]);
}
