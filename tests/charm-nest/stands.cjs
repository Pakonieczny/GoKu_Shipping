/* STANDS (Paul, 4 Dec 2026, order 4248686254 BEADY BUTTON on GF_Nov.27.26_Set-1_Sheet-1: its back "My wee button" approved by Michelle_R on Nov 30, its artwork changed in the Charm Editor on
   Dec 1; the edit withdrew the approved file (backInvalidate: "This charm's back changed since the words were approved — fit the words again"), nobody approved it again, the order still read
   "Approved", and the sheet was cut and downloaded with no back for it: "if somebody changes the engraving, but never presses the approved button then the prior approval still stands. Nothing
   should be reversed until the user presses the approve button to formalize the new changes").
   Node only, offline: the page's own code (charm-nest-bridge.js revokeBacks, artChanged) sliced out and run in a vm, as rt1128-saveapproves.cjs does; and the page's sources.
     S1  an approved back whose art is changed: nothing is sent to withdraw it (no backInvalidate), no sheet loses its file, the face is fitted again with Approve lit, and the approval stands
         (job.standing holds the approved file; the order's line still says approved)
     S2  the same edit read from the cloud on another computer (since): the approval stands there too
     S3  a person's own withdrawal (revokeBacks) ends a standing approval and withdraws it in the cloud, as ever
     S4  a face approved with no file yet (nothing saved to keep) goes back to be approved, as before
     S5  the page's sources: the sheet's list of backs keeps the standing file (sheetBacks), a new approval replaces it (job.standing cleared where the new record lands), the Library's view of the
         sheet reads it approved */
'use strict';
const fs = require('fs'), path = require('path'), vm = require('vm');
const src = fs.readFileSync(path.join(__dirname, '..', '..', 'charm-nest-bridge.js'), 'utf8');
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 800))); if (!cond) failed++; };
const cut = (a, b) => { const i = src.indexOf(a); if (i < 0) return null; const j = src.indexOf(b, i); return j < 0 ? null : src.slice(i, j); };
const REVOKE = cut('  function revokeBacks(job, why', '  function invalidate(row, why)'), ART = cut('  function artChanged(poolId, face, why, since) {', '  artChanged._again = new Map();');
const P = '4248686254_5311706707_1', SHEET = 'd-29f20ca4af6d742e';
function world() {
  const calls = [], sheets = [{ sheetId: SHEET, backPool: [] }], ctx = {
    console, setTimeout, clearTimeout, Promise, Map, Set, Date, JSON, Object, Array, String, Number, Math,
    window: {}, B: { run: null }, CNEngravingSeals: { keep: j => (j.engravingSeals || []).slice() },
    allSheets: () => sheets, faceOf: j => (j.face === 'front' ? 'front' : 'back'), isFront: j => j.face === 'front', unplacedPre: () => false, refreshBacks: () => {}, scheduleBackOutputs: () => {},
    employeeName: () => 'Ana_M', api: async (fn, body) => { calls.push(body); return { ok: true }; }, backQueue: Promise.resolve(), RunCtl: { stopIfRunning() {} }, toast() {},
    items: () => ctx.__items, decidedBusy: () => false, faceHasEditorArt: () => false, wordsOffered: () => false, artOnlyPlacement: () => false,
    holdDrawing() {}, keepPlace() {}, toWords(j, why) { j.state = 'words'; j.reason = why; }, Review: { remove() {} }, Session: { schedule() {} }, render() {}, Orders: { render() {} }
  };
  ctx.__items = new Map(); ctx.calls = calls; ctx.sheets = sheets;
  vm.createContext(ctx);
  vm.runInContext(REVOKE + '\n' + ART + '\nartChanged._again = new Map();\nthis.__f = { revokeBacks, artChanged };', ctx);
  return ctx;
}
const rec = () => ({ poolId: P, approvedAt: 1796108474000, approvedBy: 'Michelle_R', text: 'My wee button', outputs: { ai: { path: 'charmnest/backs/x.ai' } } });
const job = extra => Object.assign({ key: P, face: 'back', copies: [P], state: 'written', approvedBy: 'Michelle_R', approvedAt: 1796108474000, backs: [rec()], stagedBacks: [], engravingSeals: [{ how: 'engraveApproved' }],
  text: 'My wee button', fit: { size: 4 }, view: {}, mask: {}, row: { order: { receiptId: '4248686254' }, engrave: { state: 'written', approved: true } } }, extra || {});
const sleep = ms => new Promise(r => setTimeout(r, ms));

(async () => {
  ok('0 the page\'s code is there', !!REVOKE && !!ART);
  if (!REVOKE || !ART) process.exit(1);
  /* S1 */
  {
    const w = world(), j = job(); w.sheets[0].backPool.push(rec()); w.__items.set(P, j);
    const n = w.__f.artChanged(P, 'back'); await sleep(20);
    ok('S1 nothing is sent to withdraw the approved back (no backInvalidate)', !w.calls.some(c => c.op === 'backInvalidate'), w.calls);
    ok('S1 the sheet keeps its approved file', w.sheets[0].backPool.length === 1 && w.sheets[0].backPool[0].approvedAt === 1796108474000, w.sheets[0].backPool);
    ok('S1 the face is fitted again with Approve lit (state ready, the new placement waits for Approve)', n === 1 && j.state === 'ready' && j.approvedAt == null, { n, state: j.state, approvedAt: j.approvedAt });
    ok('S1 the approval stands: job.standing holds the approved file, signed as approved', !!j.standing && j.standing.backs.length === 1 && j.standing.backs[0].text === 'My wee button' && j.standing.approvedBy === 'Michelle_R', j.standing);
    ok('S1 the order\'s line still says approved (with the reason the new changes wait)', j.row.engrave.approved === true && j.row.engrave.state === 'written' && /changed since the words were approved/.test(j.row.engrave.reason), j.row.engrave);
    ok('S1 the job no longer lists the old file as its own (the new approval will add its own)', (j.backs || []).length === 0, j.backs);
  }
  /* S2 */
  {
    const w = world(), j = job(); w.__items.set(P, j);
    w.__f.artChanged(P, 'back', undefined, 1796141646928); await sleep(20);
    ok('S2 an edit read from the cloud (another computer\'s): the approval stands there too, nothing withdrawn', !!j.standing && !w.calls.some(c => c.op === 'backInvalidate') && j.row.engrave.approved === true, { standing: !!j.standing, calls: w.calls });
  }
  /* S3 */
  {
    const w = world(), j = job(); w.sheets[0].backPool.push(rec()); w.__items.set(P, j);
    w.__f.artChanged(P, 'back'); await sleep(10);
    w.__f.revokeBacks(j, 'withdrawn by a person'); await sleep(20);
    ok('S3 a person\'s own withdrawal ends the standing approval and withdraws it in the cloud', j.standing === null && w.calls.filter(c => c.op === 'backInvalidate').length === 1 && w.sheets[0].backPool.length === 0, { standing: j.standing, calls: w.calls, pool: w.sheets[0].backPool });
  }
  /* S4 */
  {
    const w = world(), j = job({ backs: [] }); w.__items.set(P, j);
    w.__f.artChanged(P, 'back'); await sleep(20);
    ok('S4 an approval with no saved file to keep goes back to be approved, as before', !j.standing && j.row.engrave.approved === false && j.state === 'ready', { standing: j.standing, engrave: j.row.engrave });
  }
  // Late backs must not turn an edit into a withdrawal. Only a saved
  // file for this copy, face, sheet and approval can stand in for the job.
  for (const patch of [null, {}, {face:'front'}, {invalidated:true}, {approvedAt:12}, {sheetId:'elsewhere'}, {poolId:'elsewhere'}]) {
    const w=world(),j=job({backs:[]});w.__items.set(P,j);
    if(patch) w.sheets[0].backPool.push({...rec(),...patch});
    w.__f.artChanged(P,'back');await sleep(10);
    const match=!!patch && !Object.keys(patch).length;
    ok('S4b no withdrawal while loading '+JSON.stringify(patch),!w.calls.some(c=>c.op==='backInvalidate') &&
       w.sheets[0].backPool.length===(patch?1:0) && !!j.standing===match && j.row.engrave.approved===match && j.state==='ready');
  }
  /* S5 */
  {
    const sb = cut('  function sheetBacks(sheet) {', '  const backsMarkup');
    ok('S5 the sheet\'s list of backs keeps the standing file while the face waits for Approve', /if \(j\.standing && \(j\.standing\.backs \|\| \[\]\)\.length && !\["none", "skipped"\]\.includes\(j\.state\)\) \{ records\.push\(\.\.\.j\.standing\.backs\); continue; \}/.test(sb || ''));
    ok('S5 a new approval recorded replaces the standing one', /sh\.backPool\.push\(rec\); job\.backs\.push\(rec\); job\.standing = null;/.test(src));
    ok('S5 the Library\'s view of the sheet reads a standing approval as approved, with its file', /if\(j\.standing && \(j\.standing\.backs \|\| \[\]\)\.length && !\['approved','written','none','skipped'\]\.includes\(j\.state\)\)\{d\.engraving\[pid\]=\{needed:true,state:'written',approved:true\};d\.backPool=/.test(src));
  }
  console.log(failed ? `${failed} FAILED` : 'all passed');
  process.exit(failed ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
