// CHANGEFEED (9 Dec 2026): the world build reads again only the orders the stamps say were touched since its last build (_charmNestWorld.js touchedOrders), and its pieces' records
// through the feed. After every kind of change (a piece placed on a sheet, a sheet cut, a set marked cut, a piece taken off, a sheet deleted), the build's kept facts and the rail's
// counts are exactly those of a forced build that reads every order again; and it reads far fewer orders' pieces. With CHARM_NEST_FEED=0 every order is read, as before.
// The real world build and Library over the in-memory Firestore with the write stamp (feed: true). Offline, no production record.
//   node tests/charm-nest/world-feed.cjs
'use strict';
const assert = require('assert');
const F = require('./_cloudFakes.cjs')({ now: Date.now(), feed: true });
const A = require('./_autorunWorld.cjs');
const Lib = F.load('charmNestLibrary.js');
const World = require(F.fnDir + '/_charmNestWorld.js');
const db = F.db, P = 'Charm_Pool', S = 'Charm_Nest_Sheets', T = 'Charm_Nest_Sets';
const recs = A.wave(3940000001, 10);   // (20 open orders)
const asV3 = r => Object.assign({}, r, { updated_timestamp: r.updated_timestamp || r.update_timestamp, created_timestamp: r.created_timestamp || r.create_timestamp, is_paid: r.is_paid !== false });
for (const r of recs) F.seed('EtsyMail_Receipts/' + r.receipt_id, Object.assign({}, asV3(JSON.parse(JSON.stringify(r))), { receipt_id: String(r.receipt_id), is_shipped: false }));
const etsy = { SHOP_ID: 'shop', etsyFetch: async () => ({ results: [], count: 0 }), getShopReceiptFull: async id => { const r = recs.find(x => String(x.receipt_id) === String(id)); return r ? asV3(JSON.parse(JSON.stringify(r))) : null; } };

let lastRead = null;
const build = async force => { lastRead = null; const out = await World.build({ db, admin: F.admin, Lib, etsy, sweep: true, force: !!force, log: t => { const m = /pieces read for (\d+)/.exec(t); if (m) lastRead = +m[1]; } }); assert.deepStrictEqual(out.errors, [], 'the build had no error'); return lastRead; };
const world = async () => { const p = (await db.collection('Charm_World').doc('place').get()).data() || {}, r = (await db.collection('Charm_World').doc('review').get()).data() || {}; return { facts: JSON.parse(p.data || '{}'), flow: (r.counts || {}).flow || null }; };
const bump = async () => { const g = await db.collection('Charm_Nest_Rev').doc('placement').get(); await db.collection('Charm_Nest_Rev').doc('placement').set({ n: ((g.exists && g.data().n) || 0) + 1 }); };   // (every op that may write a piece raises it)
const quiet = async () => { for (let i = 0; i < 8; i++) await db.collection('Elsewhere').doc('t' + Math.random()).set({ i }); };   // (the fake's clock a few ticks on: past the overlap)

(async () => {
  const feedOff = process.env.CHARM_NEST_FEED === '0';
  assert.strictEqual(await build(true), 20, 'the first build reads every order');
  const keys = Object.keys((await world()).facts).sort(), key = i => keys[i], rid = i => keys[i].split('_')[0], pid = i => keys[i] + '_1';
  assert.strictEqual(keys.length, 20);
  let feedReads = 0, steps = 0;
  async function step(label, change, want) {
    await quiet(); await change(); await bump(); await quiet();
    const n = await build(false), got = await world();
    feedReads += n; steps++;
    await build(true); const all = await world();
    assert.deepStrictEqual(got.facts, all.facts, `${label}: the kept facts are a full read's`);
    assert.deepStrictEqual(got.flow, all.flow, `${label}: the rail's counts are a full read's`);
    if (feedOff) assert.strictEqual(n, 20, `${label}: with the feed off every order is read`);
    else assert.strictEqual(n, want, `${label}: ${want} order(s) read again, not ${n}`);
  }
  const sheet = (ids, extra) => Object.assign({ runId: 'run-x', metal: 'gold', fileBase: 'GF_x', sheetIndex: 1, status: 'nested', poolIds: ids.map(pid), orders: ids.map(rid) }, extra || {});
  const pooled = (i, sid, extra) => Object.assign({ poolId: pid(i), orderId: rid(i), lineKey: key(i), state: sid ? 'written' : 'pooled', sheetId: sid || null }, extra || {});

  await step('nothing placed moved', async () => {}, 0);
  await step('two pieces placed on a new sheet', async () => {
    await db.collection(P).doc(pid(0)).set(pooled(0, 'SA')); await db.collection(P).doc(pid(1)).set(pooled(1, 'SA'));
    await db.collection(S).doc('SA').set(sheet([0, 1], { setId: 'T1' })); await db.collection(T).doc('T1').set({ sheetIds: ['SA'] });
  }, 2);
  await step('a piece pooled, on no sheet', async () => { await db.collection(P).doc(pid(5)).set(pooled(5)); }, 1);
  await step('a second sheet, in no set', async () => {
    await db.collection(P).doc(pid(2)).set(pooled(2, 'SB')); await db.collection(P).doc(pid(3)).set(pooled(3, 'SB'));
    await db.collection(S).doc('SB').set(sheet([2, 3]));
  }, 2);
  await step('a sheet cut', async () => { await db.collection(S).doc('SB').set({ laserDoneAt: Date.now(), status: 'cut' }, { merge: true }); }, 2);
  await step('a set marked cut', async () => { await db.collection(T).doc('T1').set({ laserDoneAt: Date.now() }, { merge: true }); }, 2);
  await step('a piece taken off its sheet', async () => {
    await db.runTransaction(async tx => { tx.set(db.collection(P).doc(pid(1)), { state: 'abandoned', sheetId: null }, { merge: true }); tx.set(db.collection(S).doc('SA'), { poolIds: [pid(0)], orders: [rid(0)] }, { merge: true }); });
  }, 2);
  await step('a sheet deleted (its pieces still name it)', async () => { await db.collection(S).doc('SB').delete(); }, 2);
  await step('a pool row deleted', async () => { await db.collection(P).doc(pid(5)).delete(); }, 1);

  const fullReads = steps * 20;
  if (!feedOff) assert.ok(feedReads * 4 < fullReads, `far fewer orders read: ${feedReads} against ${fullReads}`);
  console.log(`world-feed: PASS (${feedOff ? 'feed off: every order read each build' : `${steps} builds read the pieces of ${feedReads} orders, against ${fullReads} without the feed`})`);
})().catch(e => { console.error(e); process.exit(1); });
