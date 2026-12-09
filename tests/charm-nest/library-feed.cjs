// CHANGEFEED (9 Dec 2026): the Library's live reads (laserStatus and its probe, listSheets, poolGet, getOrderPieces) through the feed answer exactly what they answer without it, at
// every step of a sequence of writes (a sheet changed, moved to another set, deleted, added; a set marked cut; a pool row changed; a run's lines changed; a custom order completed by
// hand), and cost far fewer reads once warm. The real handler over the in-memory Firestore with the write stamp (feed: true); each step asks every read twice, with the feed off
// (CHARM_NEST_FEED=0: exactly as before) and on, and compares. Offline, no production record.
'use strict';
const assert = require('assert');
const F = require('./_cloudFakes.cjs')({ now: 1796800000000, feed: true });
const lib = F.load('charmNestLibrary.js');
const Feed = require(F.fnDir + '/_charmNestFeed.js');
const call = async body => { const r = await lib.handler({ httpMethod: 'POST', headers: { 'x-edit-passcode': 'test-pass' }, body: JSON.stringify(body) }); let o = {}; try { o = JSON.parse(r.body || '{}'); } catch (_) {} return Object.assign({ status: r.statusCode }, o); };
const strip = a => JSON.parse(JSON.stringify(a, (k, v) => (k === 'checkedAt' || k === 'gen' ? undefined : v)));
const S = 'Charm_Nest_Sheets', T = 'Charm_Nest_Sets', R = 'Charm_Nest_Runs', P = 'Charm_Pool', C = 'Charm_Custom_Orders';
const RUN = 'run-2026-12-09-feed', DAY = '2026-12-09', N = 120;   // (a run of 120 sheets, 240 order lines: a shop day's size)

const sheet = (id, n, extra) => Object.assign({ runId: RUN, day: DAY, metal: 'gold', fileBase: 'GF_' + id, sheetIndex: n, setId: 'set-1', status: 'nested', placedCount: 2,
  poolIds: [`700${n}_1_1`, `700${n}_2_1`], orders: [`700${n}`], current: true, charms: [{ id: 'c1', poolId: `700${n}_1_1` }, { id: 'c2', poolId: `700${n}_2_1` }], updatedAt: 1796800000000 + n }, extra || {});
const line = (rid, t, sid) => ({ orderId: rid, receiptId: rid, transactionId: t, key: `${rid}_${t}`, sku: 'A1', quantity: 1, state: 'written', poolIds: [`${rid}_${t}_1`], sheetId: sid });

(async () => {
  const ext = Array.from({ length: N - 6 }, (_, i) => 'sh-' + (i + 8));   // (the run's other sheets, in sets of their own)
  for (let n = 1; n <= 6; n++) F.seed(`${S}/sh-${n}`, sheet(`sh-${n}`, n, n > 4 ? { setId: 'set-2' } : {}));
  ext.forEach((id, i) => F.seed(`${S}/${id}`, sheet(id, i + 8, { setId: 'set-x' + Math.floor(i / 4) })));
  for (let k = 0; k * 4 < ext.length; k++) F.seed(`${T}/set-x${k}`, { runId: RUN, day: DAY, sheetIds: ext.slice(k * 4, k * 4 + 4), name: 'Set x' + k });
  F.seed(`${T}/set-1`, { runId: RUN, day: DAY, sheetIds: ['sh-1', 'sh-2', 'sh-3', 'sh-4'], name: 'Set 1' });
  F.seed(`${T}/set-2`, { runId: RUN, day: DAY, sheetIds: ['sh-5', 'sh-6'], name: 'Set 2' });
  const lines = {}; for (const n of [1, 2, 3, 4, 5, 6, ...ext.map((_, i) => i + 8)]) { lines[`700${n}_1`] = line(`700${n}`, '1', `sh-${n}`); lines[`700${n}_2`] = line(`700${n}`, '2', `sh-${n}`); }
  F.seed(`${R}/${RUN}`, { runId: RUN, day: DAY, status: 'running', lines, orders: Object.keys(lines).map(k => k.split('_')[0]) });
  for (const n of [1, 2, 3, 4, 5, 6, ...ext.map((_, i) => i + 8)]) for (const t of ['1', '2']) F.seed(`${P}/700${n}_${t}_1`, { poolId: `700${n}_${t}_1`, orderId: `700${n}`, lineKey: `700${n}_${t}`, state: 'written', sheetId: `sh-${n}`, runId: RUN });
  for (let i = 0; i < 8; i++) await F.db.collection('Elsewhere').doc('w' + i).set({ i });   // (the fake's clock past the seeding: a look reaches 5 ticks back)

  const ids = () => ['sh-1', 'sh-2', 'sh-3', 'sh-4', 'sh-5', 'sh-6', 'sh-7', ...ext];
  const asks = () => [
    { op: 'laserStatus', sheetIds: ids(), setIds: ['set-1', 'set-2'], wantRevs: true },
    { op: 'listSheets', runId: RUN, limit: 300 },
    { op: 'listSheets', runId: RUN, limit: 50 },
    { op: 'listSheets', limit: 50 },
    { op: 'listSheets', excludeDone: true, limit: 50 },
    { op: 'poolGet', poolIds: ['7001_1_1', '7002_1_1', '7005_2_1', '7009_1_1'] },
    { op: 'getOrderPieces', orderIds: ['7001', '7002', '7005'] }
  ];
  let steps = 0; const reads = { off: 0, on: 0 }, quiet = { off: 0, on: 0 };
  async function same(label, tally) {
    for (const body of asks()) {
      process.env.CHARM_NEST_FEED = '0'; let r0 = F.stats.reads; const off = strip(await call(body)); reads.off += F.stats.reads - r0; if (tally) tally.off += F.stats.reads - r0;
      delete process.env.CHARM_NEST_FEED; r0 = F.stats.reads; const on = strip(await call(body)); reads.on += F.stats.reads - r0; if (tally) tally.on += F.stats.reads - r0;
      assert.deepStrictEqual(on, off, `${label}: ${body.op} ${JSON.stringify(body).slice(0, 80)} answers the same with the feed`);
      assert.ok(!off.error && off.status === 200, `${label}: ${body.op} answered (${off.error || off.status})`);
    }
    // the probe: a page holding the revisions of its last answer asks whether anything it was made from moved
    process.env.CHARM_NEST_FEED = '0'; const full = await call(asks()[0]); const probe = { op: 'laserStatus', sheetIds: ids(), setIds: ['set-1', 'set-2'], ifRevs: full.revs };
    let r0 = F.stats.reads; const p0 = strip(await call(probe)); if (tally) tally.off += F.stats.reads - r0; delete process.env.CHARM_NEST_FEED; r0 = F.stats.reads; const p1 = strip(await call(probe)); if (tally) tally.on += F.stats.reads - r0;
    assert.deepStrictEqual(p1, p0, `${label}: the probe answers the same with the feed`);
    steps++;
  }
  await same('cold');
  await same('nothing written');
  F.clock.advance(5000);

  await F.db.collection(S).doc('sh-2').set({ status: 'cut', laserDoneAt: Date.now(), updatedAt: Date.now() }, { merge: true });
  await same('a sheet cut');
  await F.db.collection(S).doc('sh-3').set({ setId: 'set-2', updatedAt: Date.now() }, { merge: true });
  await F.db.collection(T).doc('set-2').set({ sheetIds: ['sh-3', 'sh-5', 'sh-6'] }, { merge: true });
  await F.db.collection(T).doc('set-1').set({ sheetIds: ['sh-1', 'sh-2', 'sh-4'] }, { merge: true });
  await same('a sheet moved to another set');
  await F.db.collection(T).doc('set-2').set({ laserDoneAt: Date.now(), laserDoneBy: 'Ann' }, { merge: true });
  await same('a set marked cut');
  await F.db.collection(P).doc('7001_1_1').set({ state: 'abandoned', sheetId: null }, { merge: true });
  await same('a pool row taken off');
  await F.db.runTransaction(async tx => { tx.delete(F.db.collection(S).doc('sh-4')); tx.set(F.db.collection(T).doc('set-1'), { sheetIds: ['sh-1', 'sh-2'] }, { merge: true }); });
  await same('a sheet deleted (in a transaction)');
  await F.db.collection(S).doc('sh-7').set(sheet('sh-7', 7));
  await same('a sheet added');
  await F.db.collection(R).doc(RUN).set({ lines: Object.assign({}, lines, { '7001_1': Object.assign({}, lines['7001_1'], { state: 'held' }) }) }, { merge: true });
  await same("a run's lines changed");
  await F.db.collection(C).doc('7006_2').set({ state: 'done', how: 'button', completedAt: Date.now(), completedBy: 'Ann' });
  await same('a custom order completed by hand');
  F.clock.advance(Feed.VERIFY_MS + 1000);
  await same('after the 10-minute check');
  for (let i = 0; i < 8; i++) await F.db.collection('Elsewhere').doc('q' + i).set({ i });   // (past the overlap: a quiet minute in the shop)
  await same('nothing written again');
  await same('nothing written: what a quiet ask costs', quiet);

  assert.strictEqual(Feed.stats.errors, 0, 'no fallback by error');
  assert.ok(reads.on < reads.off, `the feed reads less: ${reads.on} against ${reads.off}`);
  assert.ok(quiet.on * 5 < quiet.off, `a quiet ask costs a fraction: ${quiet.on} against ${quiet.off}`);
  console.log(`library-feed: PASS (${steps} steps; all steps: ${reads.on} reads with the feed against ${reads.off} without, ${Math.round(100 - 100 * reads.on / reads.off)}% fewer; a quiet round of every read: ${quiet.on} against ${quiet.off}, ${Math.round(100 - 100 * quiet.on / quiet.off)}% fewer)`, JSON.stringify(Feed.stats));
})().catch(e => { console.error(e); process.exit(1); });
