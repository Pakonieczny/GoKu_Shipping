/* SAVEAPPROVES (Paul, 28 Nov 2026, order 4238855149, Set-1 2026-11-24 refused for the laser twice: "Order 4238855149 Approved, but its front file is not saved yet"; "When a person presses the Save blue button
   inside the charm editor that is the equivalent of an approval. You do not ask the user to approve it again after that the Save blue button does the same thing as an approval. It updates everything it puts the
   engraving everywhere"). Node only, offline: node tests/charm-nest/rt1128-saveapproves.cjs [another charm-nest-bridge.js, to run the same checks on it]
   The page's own code (charm-nest-bridge.js: revokeBacks, artChanged, charmEditApprove) sliced out and run in a vm; stand-ins: the cloud (every request counted), the jobs, the approval (approve: who, which face).
     A · the 4238855149 case, as the live records show it: two handwriting fronts (art only, words offered) approved by Michelle_R, then their art saved again in the Charm Editor on this computer:
         the old file is withdrawn (backInvalidate) and the face is NOT left "written": it waits for its approval, and the Save gives it at once (approve, by the person who saved), with no press
     B · a words face (the calendar's "SEPTEMBER") approved, its art changed by a Save: withdrawn, fitted again, then approved by the saver once its words are placed again
     C · the same edit read from the cloud on ANOTHER computer (since: the edit's time): no second withdrawal from there (the saving computer's new approval would be taken back), the page's own state follows
     D · a face with nothing to approve (no words yet) is not approved by the Save; the back of the piece, untouched, is left alone */
'use strict';
const fs = require('fs'), path = require('path'), vm = require('vm');
const FILE = process.argv[2] ? path.resolve(process.argv[2]) : path.join(__dirname, '..', '..', 'charm-nest-bridge.js'), src = fs.readFileSync(FILE, 'utf8');
let passed = 0, failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 600))); if (cond) passed++; else failed++; };
const cut = (a, b) => { const i = src.indexOf(a); if (i < 0) return null; const j = src.indexOf(b, i); return j < 0 ? null : src.slice(i, j); };
const REVOKE = cut('  function revokeBacks(job, why', '  function invalidate(row, why)');
const ART = cut('  function artChanged(poolId, face, why, since) {', '  artChanged._again = new Map();');
const SAVEAPP = cut('  function charmEditApprove(poolId, by) {', '  /* EDITDESIGN');
ok('0 the page\'s code is there: revokeBacks, artChanged' + (SAVEAPP ? ', charmEditApprove' : ' (no charmEditApprove in this copy)'), !!REVOKE && !!ART, { REVOKE: !!REVOKE, ART: !!ART, SAVEAPP: !!SAVEAPP });

function world() {
  const calls = [], approvals = [], ctx = {
    console, setTimeout, clearTimeout, Promise, Map, Set, Date, JSON, Object, Array, String, Number, Math,
    window: {}, B: { run: null }, CNEngravingSeals: { keep: j => (j.engravingSeals || []).slice() },
    allSheets: () => [], faceOf: j => (j.face === 'front' ? 'front' : 'back'), isFront: j => j.face === 'front', unplacedPre: () => false, refreshBacks: () => {}, scheduleBackOutputs: () => {},
    employeeName: () => 'Michelle_R', api: async (fn, body) => { calls.push(body); return { ok: true }; }, backQueue: Promise.resolve(), RunCtl: { stopIfRunning() {} }, toast() {},
    items: () => ctx.__items, decidedBusy: () => false, faceHasEditorArt: j => !!j.editorArt, wordsOffered: j => !!j.editorArt, artOnlyPlacement: j => !!(j.fit && j.fit.artOnly),
    holdDrawing() {}, keepPlace() {}, toWords(j, why) { j.state = 'words'; j.reason = why; }, Review: { remove() {} }, Session: { schedule() {} }, render() {}, Orders: { render() {} },
    jobsOfPiece: pid => { const out = {}; for (const j of ctx.__items.values()) if (j.copies.includes(pid)) out[j.face === 'front' ? 'front' : 'back'] = j; return out; },
    approve: async (j, by) => { approvals.push({ key: j.key, by, state: j.state }); j.state = 'written'; j.approvedBy = by; j.approvedAt = Date.now(); },
  };
  ctx.__items = new Map(); ctx.calls = calls; ctx.approvals = approvals;
  vm.createContext(ctx);
  vm.runInContext((REVOKE || '') + '\n' + (ART || '') + '\nartChanged._again = new Map();\n' + (SAVEAPP || 'function charmEditApprove(){}') + '\nthis.__f = { revokeBacks, artChanged, charmEditApprove };', ctx);
  return ctx;
}
const sleep = ms => new Promise(r => setTimeout(r, ms));
const job = (key, face, extra) => Object.assign({ key, face, copies: [key.split('~')[0]], state: 'written', approvedBy: 'Michelle_R', approvedAt: 1795600896000, backs: [{ poolId: key.split('~')[0] }], stagedBacks: [], engravingSeals: [{ how: 'engraveApproved', at: 1795600896000, by: 'Michelle_R' }], row: { order: { receiptId: '4238855149' }, engrave: { state: 'written', approved: true } }, editSheet: null }, extra || {});

(async () => {
  if (!REVOKE || !ART) { console.log(`\n${passed} passed, ${failed + 1} failed`); process.exit(1); }
  /* A */
  {
    const w = world(), P1 = '4238855149_5305127641_1', P2 = '4238855149_5305127641_2';
    for (const p of [P1, P2]) w.__items.set(p + '~front', job(p + '~front', 'front', { editorArt: true, fit: { artOnly: true } }));
    for (const p of [P1, P2]) { w.__f.artChanged(p, 'front'); }
    await sleep(30);
    const inv = w.calls.filter(c => c.op === 'backInvalidate');
    ok('A the Save\'s art edit withdraws each front\'s old file once (backInvalidate, face front)', inv.length === 2 && inv.every(c => c.face === 'front'), inv);
    const st = [...w.__items.values()].map(j => j.state);
    ok('A the faces are not left "written" with their file withdrawn: they wait for their approval', st.every(s => s === 'review'), st);
    for (const p of [P1, P2]) w.__f.charmEditApprove(p, 'Michelle_R');
    await sleep(60);
    ok('A the Save approves both fronts at once, in the name of the person who saved, with no press', w.approvals.length === 2 && w.approvals.every(a => a.by === 'Michelle_R' && /~front$/.test(a.key)), w.approvals);
    ok('A both fronts are approved again', [...w.__items.values()].every(j => j.state === 'written' && j.approvedBy === 'Michelle_R'), [...w.__items.values()].map(j => [j.state, j.approvedBy]));
  }
  /* B */
  {
    const w = world(), P = '4290000131_42900001311_1';
    w.__items.set(P + '~front', job(P + '~front', 'front', { text: 'SEPTEMBER', fit: { size: 5.3 }, view: {}, mask: {} }));
    w.__items.set(P, job(P, 'back', { text: '12:11 P.M.', fit: { size: 4 }, view: {}, mask: {} }));
    w.__f.artChanged(P, 'front'); await sleep(30);
    const f = w.__items.get(P + '~front');
    ok('B the words face is sent to be fitted again on the new art (ready), its file withdrawn', f.state === 'ready' && w.calls.filter(c => c.op === 'backInvalidate').length === 1, [f.state, w.calls]);
    w.__f.charmEditApprove(P, 'Paul_K');
    await sleep(100);
    ok('B nothing is approved while its words are being placed again', w.approvals.length === 0, w.approvals);
    f.state = 'review'; f.fit = { size: 5.3 };   // (the fit lands)
    await sleep(400);
    ok('B once placed, the front is approved by the saver (Paul_K); the back, untouched, is not approved again', w.approvals.length === 1 && w.approvals[0].key === P + '~front' && w.approvals[0].by === 'Paul_K', w.approvals);
    ok('B the back keeps its approval', w.__items.get(P).state === 'written' && w.__items.get(P).approvedBy === 'Michelle_R', w.__items.get(P));
  }
  /* C */
  {
    const w = world(), P = '4238855149_5305127641_1';
    w.__items.set(P + '~front', job(P + '~front', 'front', { editorArt: true, fit: { artOnly: true } }));
    w.__f.artChanged(P, 'front', undefined, 1795601058000);   // (the edit read from the cloud: made at 02:24:18, after the 02:21:36 approval)
    await sleep(30);
    ok('C an edit read from another computer withdraws nothing on the cloud from here', w.calls.filter(c => c.op === 'backInvalidate').length === 0, w.calls);
    ok('C this page\'s own copy follows: the face waits for the approval the saving computer gives', w.__items.get(P + '~front').state === 'review', w.__items.get(P + '~front').state);
  }
  /* D */
  {
    const w = world(), P = '4299999999_1_1';
    w.__items.set(P + '~front', job(P + '~front', 'front', { state: 'words', approvedAt: null, approvedBy: null }));
    w.__f.charmEditApprove(P, 'Paul_K');
    await sleep(60);
    ok('D a face with no words yet is not approved by the Save', w.approvals.length === 0, w.approvals);
  }
  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed ? 1 : 0);
})();
