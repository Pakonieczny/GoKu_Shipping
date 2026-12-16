// GATHER (Paul, 2 Dec 2026: "A: keep orders whole"). Live: SS Draft 1 held the late lines of three orders whose first lines were on SS sheets of three different sets (Set 1 of
// 27 Nov, Set 1 and Set 3 of 30 Nov); the set rules wanted it in all three, every one of them read "breaks your rules", and "Rebuild this set correctly" could not mend it.
// Now the cloud's placement puts such an order back together on one sheet (R16: the whole order passes on). Offline (_cloudFakes.cjs), the real placement unit and the real
// library handler; no network, no Etsy, no live data:
//   A  an order split over a sheet of an open set and a released draft: its pieces of that colour end on ONE sheet, its old set sheet lists them no more, the set's order list
//      follows, the rows say the new sheet, no piece is marked held, cancelled or taken off
//   B  the set that read "breaks your rules" (cardinal) before reads right after (charm-nest-set-repair.js diagnose)
//   C  kept: an order whose other sheet is in a set approved for laser cutting, an order with a piece a person pinned, and a Rose Gold / Gold Filled pair (two colours) are not touched
//   D  a second pass writes nothing
//   F  an order whose set-sheet piece is "engraved" (its engraving file written, not cut) is put back together too; G  a lifted piece left on no sheet is placed by the next pass
//   E  GATHER NOW: the cloud's minute pass on a run that waits at "complete" (processed) puts a split order back together by itself, and places no new line
//   node tests/charm-nest/gather-split.cjs
'use strict';
process.env.EDIT_PASSCODE = 'test-pass';
const T0 = Date.UTC(2026, 11, 2, 15, 0, 0);
const F = require('./_cloudFakes.cjs')({ now: T0 });
const log0 = console.log.bind(console); const said = []; console.log = (...a) => said.push(a.join(' ')); console.warn = () => {};
let failed = 0;
const ok = (name, cond, detail) => { log0((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 1500))); if (!cond) failed++; };
const lib = F.load('charmNestLibrary.js'), Lease = F.load('_charmNestLease.js'), PlaceUnit = F.load('_charmNestPlaceUnit.js'), Intake = F.load('_charmNestIntake.js');
const Place = require('../../charm-nest-place.js');
const R = 'run-2026-12-02-gather';
const O1 = '4255083955', O2 = '4258095340', O3 = '4252684199', O4 = '4256613435', X = '4250000001', Y = '4250000002', Z = '4250000003';
const pid = (o, t) => `${o}_53${String(t).padStart(8, "0")}_1`;
const charm = (p, o, extra) => Object.assign({ id: 'c-' + p, poolId: p, order: o, name: p, hash: 'h-' + p, sku: 'HEART_3750', areaPt2: 300, widthPt: 20, heightPt: 20 }, extra || {});
const pose = p => ({ id: 'c-' + p, cxPt: 30, cyPt: 30, angle: 0, wPt: 20, hPt: 20, scale: 1 });
const sheetsListing = id => F.list('Charm_Nest_Sheets').map(x => x.data || x).filter(s => !s.archived && (s.poolIds || []).includes(id));

function seed() {
  F.reset(); F.clock.set(T0);
  F.seed('Charm_Nest_Open/drive', { mode: 'on', runMode: 'auto', cloudSteps: ['nest'], flippedAt: T0 - 3600e3 }); lib._driveForget();
  F.seed('Charm_Nest_Open/run', { runId: R, at: T0 - 3600e3 });
  F.seed('Charm_Nest_Run_Carrier/' + R, { runId: R, carrier: { dev: 'cloud', by: 'Cloud', at: T0, since: T0 - 3600e3 } });
  const L = {}, line = (o, t, metal) => { L[`${o}_${t}`] = { orderId: o, state: 'pooled', material: metal, poolIds: [pid(o, t)], arrivedAt: T0 - 86400e3 }; };
  // O1: first line on SS Sheet 1 of the open Set 1, late line on the released SS draft. O2: first line in the approved Set 2 (stays). O3: pinned by hand (stays).
  // O4: a Gold Filled piece and a Sterling Silver piece (two colours: no split). X, Y, Z: other orders filling the sheets.
  for (const [o, t, m] of [[O1, 1, 'silver'], [O1, 2, 'silver'], [O2, 1, 'silver'], [O2, 2, 'silver'], [O3, 1, 'silver'], [O3, 2, 'silver'], [O4, 1, 'gold'], [O4, 2, 'silver'], [X, 1, 'silver'], [Y, 1, 'gold'], [Z, 1, 'gold']]) line(o, t, m);
  F.seed('Charm_Nest_Runs/' + R, { runId: R, status: 'processed', step: 'complete', mode: 'auto', day: '2026-12-02', sheets: {}, holds: {}, errors: [], orders: [O1, O2, O3, O4, X, Y, Z], processingComplete: true, lines: L });
  const sheet = (id, metal, page, pieces, extra) => {
    F.seed('Charm_Nest_Sheets/' + id, Object.assign({ id, runId: R, metal, page, draft: true, status: 'complete', releaseFull: true, layoutRev: 3, contentRev: 3, fileBase: id, archived: false,
      charms: pieces.map(([p, o, x]) => charm(p, o, x)), poolIds: pieces.map(([p]) => p), orders: [...new Set(pieces.map(([, o]) => o))], placements: pieces.map(([p]) => pose(p)) }, extra || {}));
    for (const [p, o] of pieces) F.seed('Charm_Pool/' + p, { poolId: p, runId: R, orderId: o, lineKey: p.replace(/_\d+$/, ''), state: 'nested', sheetId: id, material: metal, sku: 'HEART_3750', areaPt2: 300, widthPt: 20, heightPt: 20 });
  };
  sheet('gf-s1', 'gold', 1, [[pid(Y, 1), Y]], { draft: false, setId: 'set-1', setSeq: 1, sheetIndex: 1 });
  sheet('gf-d3', 'gold', 3, [[pid(O4, 1), O4]]);
  sheet('ss-s1', 'silver', 1, [[pid(O1, 1), O1], [pid(X, 1), X]], { draft: false, setId: 'set-1', setSeq: 1, sheetIndex: 1 });
  sheet('gf-s2', 'gold', 2, [[pid(Z, 1), Z]], { draft: false, setId: 'set-2', setSeq: 2, sheetIndex: 1 });
  sheet('ss-s2', 'silver', 2, [[pid(O2, 1), O2], [pid(O3, 1), O3, { pinned: { at: T0 - 9e6, by: 'Ann' } }]], { draft: false, setId: 'set-2', setSeq: 2, sheetIndex: 1 });
  sheet('ss-d3', 'silver', 3, [[pid(O1, 2), O1], [pid(O2, 2), O2], [pid(O3, 2), O3], [pid(O4, 2), O4]]);
  const orders = ids => Object.fromEntries(ids.map(([o, p, s]) => [o, { held: null, lines: [{ transactionId: p.split('_')[1], copies: [{ copy: 1, sheetId: s, poolId: p }] }] }]));
  F.seed('Charm_Nest_Sets/set-1', { setId: 'set-1', runId: R, seq: 1, day: '2026-11-30', name: 'Set-1', group: 'dispatch', status: 'awaiting review', formedAt: T0 - 86400e3, sheetIds: ['gf-s1', 'ss-s1'],
    orders: orders([[O1, pid(O1, 1), 'ss-s1'], [X, pid(X, 1), 'ss-s1'], [Y, pid(Y, 1), 'gf-s1']]) });
  F.seed('Charm_Nest_Sets/set-2', { setId: 'set-2', runId: R, seq: 2, day: '2026-11-30', name: 'Set-2', group: 'dispatch', status: 'awaiting review', processReady: true, formedAt: T0 - 86000e3, sheetIds: ['gf-s2', 'ss-s2'],
    orders: orders([[O2, pid(O2, 1), 'ss-s2'], [O3, pid(O3, 1), 'ss-s2'], [Z, pid(Z, 1), 'gf-s2']]) });
}
async function ctx() {
  const lease = await Lease.dispatch(F.db, F.db.collection('Charm_Nest_Drive').doc('lease'), 'test', { heartbeat: true });
  await F.db.collection('Charm_Nest_Drive').doc('lease').set({ state: 'running', startedAt: Date.now() }, { merge: true });   // (as the driver's claim leaves it: the fence reads a running pass)
  const fence = { path: 'Charm_Nest_Drive/lease', nonce: lease.nonce, runId: R }, writes = [];
  const call = async (body, unit) => { const r = await lib.call(body, { unit: String(unit || ''), fence }); if (!['shareGet', 'partialPolicyGet'].includes(body.op)) writes.push({ op: body.op, kind: body.kind, sheetId: body.sheetId, status: r && r.status, error: r && r.error }); return r; };
  return { c: { db: F.db, runId: R, run: Object.assign({}, F.doc('Charm_Nest_Runs/' + R)), read: b => lib.call(b, {}), call, budgetEnd: Date.now() + 60000 }, writes };
}
const recs = () => F.list('Charm_Nest_Sheets').map(x => x.data || x).filter(s => !s.archived);
const sets = () => F.list('Charm_Nest_Sets').map(x => Object.assign({ setId: x.id || (x.data || x).setId }, x.data || x));

(async () => {
  seed();
  /* the pure plan first */
  const plan = Place.gatherPlanRec(recs(), sets(), { runId: R }, { now: T0 });
  ok('plan · only O1 is gathered (O2: its other sheet is in an approved set; O3: pinned by hand; O4: two colours)', plan.length === 1 && plan[0].orderId === O1 && plan[0].metal === 'silver' && plan[0].sources.length === 2, plan);

  let SR = null; try { global.self = global; require('../../charm-nest-set-rules.js'); require('../../charm-nest-shared-orders.js'); require('../../charm-nest-sheet-name.js'); require('../../charm-nest-set-invariants.js'); SR = require('../../charm-nest-set-repair.js'); } catch (e) { SR = null; log0('note: set repair not loadable in node: ' + e.message); }
  const diag = () => SR ? SR.diagnose(sets(), recs(), {}) : null;
  const d0 = diag();
  if (SR) ok('B · before: the red line names only the sheet that shares an order with Set 1 (SS Draft 3), not its order mate GF Draft 3', !!(d0 && d0.bySet['set-1']) && /SS Draft 3/.test(d0.bySet['set-1'].line) && !/GF Draft/.test(d0.bySet['set-1'].line), d0 && d0.list.map(i => i.line));
  if (SR) ok('B · before: Set 1 breaks the rules (cardinal: SS draft 3 shares an order with it)', !!(d0 && d0.bySet['set-1'] && d0.bySet['set-1'].items.some(i => i.rule === 'cardinal')), d0 && d0.list.map(i => i.line));

  /* A */
  const { c, writes } = await ctx();
  let threw = null; try { await PlaceUnit.placeAll(c); } catch (e) { threw = e.stack; }
  ok('A · the pass runs without an error', threw === null, threw);
  const on1 = sheetsListing(pid(O1, 1)), on2 = sheetsListing(pid(O1, 2));
  ok('A · both Sterling Silver pieces of O1 are on ONE sheet, each on exactly one', on1.length === 1 && on2.length === 1 && on1[0].id === on2[0].id, { on1: on1.map(s => s.id), on2: on2.map(s => s.id), writes, said: said.filter(s => /gather|Split|put back/.test(s)) });
  const dest = on1[0] || {}, ss1 = F.doc('Charm_Nest_Sheets/ss-s1'), set1 = F.doc('Charm_Nest_Sets/set-1');
  ok('A · that sheet is not the set sheet (it is in no set): SS Sheet 1 of Set 1 lists O1 no more, its other order stays with its pose', dest.id !== 'ss-s1' && !(ss1.poolIds || []).includes(pid(O1, 1)) && (ss1.poolIds || []).includes(pid(X, 1)) && JSON.stringify((ss1.placements || []).find(p => p.id === 'c-' + pid(X, 1))) === JSON.stringify(pose(pid(X, 1))), { dest: dest.id, ss1: ss1.poolIds });
  ok('A · Set 1 keeps both its sheets; its order list no longer names O1\'s copy; its files and label are owed again', JSON.stringify(set1.sheetIds) === JSON.stringify(['gf-s1', 'ss-s1']) && !JSON.stringify(set1.orders || {}).includes(pid(O1, 1)) && ss1.filesOwed > 0, { sheetIds: set1.sheetIds, orders: set1.orders, filesOwed: ss1.filesOwed });
  const rows = [pid(O1, 1), pid(O1, 2)].map(p => F.doc('Charm_Pool/' + p));
  ok('A · the rows say the new sheet; none is marked held, cancelled or taken off', rows.every(r => r.sheetId === dest.id && r.state !== 'abandoned' && !r.removedAt && !r.heldAt), rows);
  ok('A · the cloud said so in its log', said.some(s => s.includes(`Split order ${O1} put back together`)), said.slice(-6));

  /* B */
  if (SR) { const d1 = diag(); ok('B · after: Set 1 reads right (no cardinal break)', !(d1 && d1.bySet['set-1'] && d1.bySet['set-1'].items.some(i => i.rule === 'cardinal')), d1 && d1.list.map(i => i.line)); }

  /* C */
  ok('C · O2 stays where it is (its first sheet is in Set 2, approved for laser cutting)', sheetsListing(pid(O2, 1))[0].id === 'ss-s2' && sheetsListing(pid(O2, 2))[0].id === 'ss-d3');
  ok('C · O3 stays where it is (a piece a person pinned)', sheetsListing(pid(O3, 1))[0].id === 'ss-s2' && sheetsListing(pid(O3, 2))[0].id === 'ss-d3');
  ok('C · O4 stays where it is (Gold Filled + Sterling Silver: no split of one colour)', sheetsListing(pid(O4, 1))[0].id === 'gf-d3' && sheetsListing(pid(O4, 2))[0].id === 'ss-d3');
  ok('C · nothing was written to Set 2\'s sheets', F.doc('Charm_Nest_Sheets/ss-s2').layoutRev === 3 && F.doc('Charm_Nest_Sheets/gf-s2').layoutRev === 3);

  /* D */
  F.clock.advance(2 * 3600e3);
  const second = await ctx(); second.c.run = Object.assign({}, F.doc('Charm_Nest_Runs/' + R));
  try { await PlaceUnit.placeAll(second.c); } catch (e) { threw = e.stack; }
  ok('D · a second pass writes no sheet (nothing left to gather)', threw === null && !second.writes.some(w => ['cloudTakeOff', 'placeOnSheet'].includes(w.op)), { threw, writes: second.writes });

  /* E */
  seed(); F.clock.advance(3 * 3600e3);   // (the same order was gathered in A on this instance: its one-hour guard is over)
  // a line that waits for a sheet (its piece on none): the minute pass must not place it, only gather
  const NEWP = pid(X, 9); F.seed('Charm_Pool/' + NEWP, { poolId: NEWP, runId: R, orderId: X, lineKey: `${X}_53${'9'.padStart(8, '0')}`, state: 'pooled', material: 'silver', sku: 'HEART_3750', areaPt2: 300, widthPt: 20, heightPt: 20 });
  { const run0 = F.doc('Charm_Nest_Runs/' + R); run0.lines[`${X}_9`] = { orderId: X, state: 'pooled', material: 'silver', poolIds: [NEWP] }; F.seed('Charm_Nest_Runs/' + R, run0); }
  const third = await ctx();
  const env = Object.assign({}, third.c, { drive: { mode: 'on', runMode: 'manual' }, cloudSteps: ['pool', 'nest'], fence: { path: 'Charm_Nest_Drive/lease', nonce: (F.doc('Charm_Nest_Drive/lease') || {}).nonce, runId: R }, say: () => {} });
  let res = null; threw = null; try { res = await Intake.passIntake(env); } catch (e) { threw = e.stack; }
  const e1 = sheetsListing(pid(O1, 1)), e2 = sheetsListing(pid(O1, 2));
  ok('E · the minute pass on a processed run puts O1 back together on one sheet', threw === null && e1.length === 1 && e2.length === 1 && e1[0].id === e2[0].id && (res && res.summary && res.summary.gathered) === 1, { threw, res, e1: e1.map(x => x.id), e2: e2.map(x => x.id) });
  ok('E · it placed no new line (gather only)', !sheetsListing(NEWP).length, sheetsListing(NEWP).map(x => x.id));
  ok('E · the sheet that took O1 is asked to nest', !!(res && res.summary && (res.summary.nestAsked || []).includes(e1[0] && e1[0].id)), res && res.summary);

  /* F */
  seed(); F.clock.advance(6 * 3600e3);
  F.seed('Charm_Pool/' + pid(O1, 1), Object.assign({}, F.doc('Charm_Pool/' + pid(O1, 1)), { state: 'engraved' }));
  { const f = await ctx(); threw = null; try { await PlaceUnit.placeAll(f.c); } catch (e) { threw = e.stack; }
    const a1 = sheetsListing(pid(O1, 1)), a2 = sheetsListing(pid(O1, 2));
    ok('F · an "engraved" piece of a split order is lifted and placed with the rest of its order', threw === null && a1.length === 1 && a2.length === 1 && a1[0].id === a2[0].id && a1[0].id !== 'ss-s1', { threw, a1: a1.map(x => x.id), a2: a2.map(x => x.id), writes: f.writes });
    ok('F · it leaves the list of lifted pieces once placed', !(F.doc('Charm_Pool/' + pid(O1, 1)) || {}).gatheredAt, F.doc('Charm_Pool/' + pid(O1, 1))); }
  /* G */
  seed(); F.clock.advance(9 * 3600e3);
  // the live state of 2 Dec 2026 00:47: both pieces of O1 lifted (gatheredAt), on no sheet, one of them "engraved"
  for (const [p0, sid] of [[pid(O1, 1), 'ss-s1'], [pid(O1, 2), 'ss-d3']]) {
    const sh0 = F.doc('Charm_Nest_Sheets/' + sid); F.seed('Charm_Nest_Sheets/' + sid, Object.assign({}, sh0, { poolIds: sh0.poolIds.filter(x => x !== p0), charms: sh0.charms.filter(c => c.poolId !== p0), placements: sh0.placements.filter(q => q.id !== 'c-' + p0) }));
    F.seed('Charm_Pool/' + p0, Object.assign({}, F.doc('Charm_Pool/' + p0), { sheetId: null, setId: null, gatheredAt: Date.now() - 60000, state: p0 === pid(O1, 1) ? 'engraved' : 'ready' }));
  }
  { const g = await ctx(); const env2 = Object.assign({}, g.c, { drive: { mode: 'on', runMode: 'manual' }, cloudSteps: ['pool', 'nest'], fence: { path: 'Charm_Nest_Drive/lease', nonce: (F.doc('Charm_Nest_Drive/lease') || {}).nonce, runId: R }, say: () => {} });
    // (the minute pass's own 5-minute guard: GATHER NOW last ran in E on this instance)
    let res2 = null; threw = null; try { res2 = await Intake.passIntake(env2); } catch (e) { threw = e.stack; }
    const g1 = sheetsListing(pid(O1, 1)), g2 = sheetsListing(pid(O1, 2));
    ok('G · the minute pass puts both lifted pieces of O1 on ONE sheet', threw === null && g1.length === 1 && g2.length === 1 && g1[0].id === g2[0].id, { threw, res2, g1: g1.map(x => x.id), g2: g2.map(x => x.id) });
    ok('G · neither is listed as lifted any more', [pid(O1, 1), pid(O1, 2)].every(x => !(F.doc('Charm_Pool/' + x) || {}).gatheredAt)); }

  // RGCLEAR uses the same persistent recovery path. It must not lift a
  // shipped piece, touch the GF partner, or run before the source cut.
  seed();
  {
    const rid='4260000001', k=pid(rid,5), keep=pid(Y,8), source='rg-clear', key='Charm_Nest_Sheets/'+source;
    const rg={id:source,metal:'rose',runId:R,page:1,layoutRev:3,contentRev:5,draft:true,status:'complete',releaseFull:true,
      poolIds:[k,keep],orders:[rid,Y],charms:[charm(k,rid),charm(keep,Y)],placements:[pose(k),pose(keep)]};
    F.seed(key,{...rg,shippedOut:{[k]:{at:T0}}});
    F.seed('Charm_Pool/'+k,{poolId:k,orderId:rid,runId:R,state:'nested',material:'rose',sku:'HEART_3750',sheetId:source,areaPt2:300,widthPt:20,heightPt:20});
    const ask={op:'cloudTakeOff',kind:'gather',ids:[k],greenWait:source,orderId:rid,sheetId:source,layoutBase:3,contentBase:5,who:'Cloud',at:T0};
    const {c}=await ctx();
    const denied=await c.call(ask,'rg-shipped');
    ok('RG · shipped history stays',denied.status===409 && F.doc(key).poolIds.includes(k),denied);
    F.seed(key,rg);
    const moved=await c.call(ask,'rg-clear');
    ok('RG · only that order moved', moved.removed?.length===1 && F.doc(key).poolIds.join()===keep && F.doc('Charm_Pool/'+k).greenWait===source,moved);
    await PlaceUnit.placeAll({...c,gatherOnly:true});
    ok('RG · no early placement',!sheetsListing(k).length);
    F.seed(key,{...F.doc(key),roseCutAt:T0});
    await PlaceUnit.placeAll({...c,gatherOnly:true});
    ok('RG · placement resumes once, after the line',sheetsListing(k).length===1 && !F.doc('Charm_Pool/'+k).greenWait && !F.doc(key).poolIds.includes(k),F.doc('Charm_Pool/'+k));
  }
  ok('rule · Etsy was never called', F.etsy.calls === 0);
  log0(failed ? `${failed} FAILED` : 'all passed');
  process.exit(failed ? 1 : 0);
})().catch(e => { log0('FAIL crash ' + e.stack); process.exit(1); });
