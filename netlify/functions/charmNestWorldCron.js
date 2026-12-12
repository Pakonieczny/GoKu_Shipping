/*  netlify/functions/charmNestWorldCron.js — every 6 minutes by day (WORLDGAP; it fires every 2), with no page open: the cloud world is built again (charmNestWorld-background.js,
 *  _charmNestWorld.js). It only takes the lease and starts the background build; a build still running is left alone (it starts the next one
 *  itself when it ends). Declared here and in netlify.toml, like every other cron.                                                              */
"use strict";
global.__firestoreRest = true;   // (GZIPWIRE, _firestoreWire.js: this function reads Firestore over gzipped REST; set before anything loads firebaseAdmin.js)
const WORLD_GAP_MIN = 6;   // (WORLDGAP: the routine build by day, in minutes)
/** WORLDGAP: whether the routine build skips this minute (only the live cloud skips, as the night rule: a test runs the same at any minute). */
function gapNow(t) {
  if (!require("./_charmNestDrive").liveCloud()) return false;
  return new Date(t).getUTCMinutes() % WORLD_GAP_MIN >= 2;
}
exports.handler = async function () {
  try {
    // (NIGHTQUIET, Paul 25 Nov 2026, and NIGHTSLEEP, 11 Dec 2026: 7 PM (NIGHT7PM; it was 9 PM) to 6:15 AM in Toronto, nobody works: the world is built once an hour, on the hour (it was every 15 minutes);
    //  a person's change still builds it at once, charmNestLibrary worldSoon; from 6:15 every 2 minutes again, so it is ready by 6:30)
    if (require("./_charmNestDrive").nightNow(Date.now()) && new Date(Date.now()).getUTCMinutes() > 1) return { statusCode: 200, body: JSON.stringify({ ok: true, skipped: "night" }) };
    // (WORLDGAP, Paul 11 Dec 2026, the bill: by day the routine build is every 6 minutes, not every 2 (this cron still fires every 2, netlify.toml unchanged: it goes on at :00, :06,
    //  :12 …); a person's change still builds it at once (worldSoon), and a build asked for while one runs still starts again at its end)
    if (gapNow(Date.now())) return { statusCode: 200, body: JSON.stringify({ ok: true, skipped: "gap" }) };
    const admin = require("./firebaseAdmin"), db = admin.firestore(), Lease = require("./_charmNestWorldLease");
    const got = await Lease.dispatch(db, "cron");
    if (!got.nonce) return { statusCode: 200, body: JSON.stringify({ ok: true, skipped: got.state || "busy" }) };
    const r = await require("./_charmNestCloudRoute").post("charmNestWorld-background", { nonce: got.nonce });   // (CLOUDRUN)
    return { statusCode: 200, body: JSON.stringify({ ok: r.status < 400, dispatched: r.status }) };
  } catch (e) {
    console.error("[charmNestWorldCron] failed:", e && e.message);
    return { statusCode: 500, body: JSON.stringify({ ok: false, error: String((e && e.message) || e).slice(0, 160) }) };
  }
};
exports.gapNow = gapNow;
exports.config = { schedule: "*/2 * * * *" };
