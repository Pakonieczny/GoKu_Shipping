// CHANGEFEED (9 Dec 2026): the world build reads again only the orders whose pieces could have moved since its last build (_charmNestWorld.js touchedOrders): those of every pool
// row written or deleted, every order a written sheet lists (by order or by pool id), and every order whose kept facts put a piece on a sheet or in a set that was written or deleted.
// Offline, over the in-memory Firestore with the write stamp (feed: true).
'use strict';
const assert = require('assert');
const F = require('./_cloudFakes.cjs')({ now: 1790000000000, feed: true });
const W = require(F.fnDir + '/_charmNestWorld.js');
const db = F.db, P = 'Charm_Pool', S = 'Charm_Nest_Sheets', T = 'Charm_Nest_Sets';
const mark = async () => (await db.collection('Charm_Nest_Rev').doc('placement').get()).readTime;   // (a Firestore time read before the build's pieces: the build's upTo)
const later = async () => { for (let i = 0; i < 8; i++) await db.collection('Elsewhere').doc('t' + Math.random()).set({ i }); };   // (the fake's clock moves a tick a write: past the overlap)
const sorted = s => (s ? [...s].sort() : s);
(async () => {
  F.seed(`${P}/501_1_1`, { orderId: '501', sheetId: 'SA', state: 'written' });
  F.seed(`${P}/502_1_1`, { orderId: '502', sheetId: 'SA', state: 'written' });
  F.seed(`${P}/503_1_1`, { orderId: '503', sheetId: 'SB', state: 'written' });
  F.seed(`${P}/504_1_1`, { orderId: '504', state: 'pooled' });
  F.seed(`${S}/SA`, { orders: ['501', '502'], poolIds: ['501_1_1', '502_1_1'], setId: 'T1' });
  F.seed(`${S}/SB`, { orders: ['503'], poolIds: ['503_1_1'] });
  F.seed(`${T}/T1`, { sheetIds: ['SA'] });
  const kept = {   // (the facts a build kept: where each line's pieces were)
    '501_1': { sh: [{ id: 'SA', setId: 'T1' }] }, '502_1': { sh: [{ id: 'SA', setId: 'T1' }] }, '503_1': { sh: [{ id: 'SB', setId: null }] }, '504_1': { sh: [] }, '505_1': { sh: [{ id: 'SC', setId: null }] }
  };
  await later();
  let up = await mark();

  // 1. nothing written since: no order is touched
  assert.deepStrictEqual(sorted(await W.touchedOrders(db, up, kept)), [], 'nothing written: nothing touched');

  // 2. a pool row written: its order; deleted: its order
  await db.collection(P).doc('504_1_1').set({ state: 'abandoned' }, { merge: true });
  assert.deepStrictEqual(sorted(await W.touchedOrders(db, up, kept)), ['504']);
  await later(); up = await mark();
  await db.collection(P).doc('503_1_1').delete();
  assert.deepStrictEqual(sorted(await W.touchedOrders(db, up, kept)), ['503'], 'a deleted pool row touches its order');

  // 3. a sheet written: every order it lists, by order and by pool id
  await later(); up = await mark();
  await db.collection(S).doc('SB').set({ orders: ['503', '506'], poolIds: ['503_1_1', '507_2_1'] }, { merge: true });
  assert.deepStrictEqual(sorted(await W.touchedOrders(db, up, kept)), ['503', '506', '507']);

  // 4. a sheet that stops listing an order: that order too (its kept facts put it there)
  await later(); up = await mark();
  await db.collection(S).doc('SA').set({ orders: ['501'], poolIds: ['501_1_1'] }, { merge: true });
  assert.deepStrictEqual(sorted(await W.touchedOrders(db, up, kept)), ['501', '502'], 'the order taken off is read again');

  // 5. a sheet deleted: every order whose facts were on it
  await later(); up = await mark();
  F.seed(`${S}/SC`, { orders: [], poolIds: [] }); await later(); up = await mark();
  await db.collection(S).doc('SC').delete();
  assert.deepStrictEqual(sorted(await W.touchedOrders(db, up, kept)), ['505']);

  // 6. a set written (its laser mark): every order whose facts put a piece in it
  await later(); up = await mark();
  await db.collection(T).doc('T1').set({ laserDoneAt: Date.now() }, { merge: true });
  assert.deepStrictEqual(sorted(await W.touchedOrders(db, up, kept)), ['501', '502']);

  // 7. in a transaction, and a stamp that reads a little before the last build's mark: still found
  await later(); up = await mark();
  F.hooks.stampLag = 2;
  await db.runTransaction(async tx => { tx.set(db.collection(P).doc('502_1_1'), { state: 'cut' }, { merge: true }); });
  F.hooks.stampLag = 0;
  assert.deepStrictEqual(sorted(await W.touchedOrders(db, up, kept)), ['502'], 'the overlap finds a stamp from just before the mark');

  // 8. more changes than one look takes: null (the build reads every order, as before)
  await later(); up = await mark();
  for (let i = 0; i < W.TOUCH_MAX; i++) await db.collection(P).doc(`9${i}_1_1`).set({ orderId: '9' + i });
  assert.strictEqual(await W.touchedOrders(db, up, kept), null, 'too many changes: every order');

  console.log('world-touched: PASS');
})().catch(e => { console.error(e); process.exit(1); });
