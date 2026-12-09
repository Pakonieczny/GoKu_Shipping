// CHANGEFEED (9 Dec 2026): _charmNestFeed.js answers from the copies it holds, after asking Firestore only what was written or deleted since its last look; every answer is
// exactly what a plain read gives at that moment, and costs a few reads instead of one per document. Offline, over the in-memory Firestore with the write stamp (feed: true).
'use strict';
const assert = require('assert');
const F = require('./_cloudFakes.cjs')({ now: 1790000000000, feed: true });
const Feed = require(F.fnDir + '/_charmNestFeed.js');
const db = F.db, S = 'Charm_Nest_Sheets', SETS = 'Charm_Nest_Sets';
const big = n => Array.from({ length: n }, (_, i) => ({ id: 'c' + i, x: i, y: i * 2 }));
const rec = d => Object.assign({ id: d.id }, d.data());
const plainWhere = async (coll, f, v, sel) => (await (sel ? db.collection(coll).where(f, '==', v).select(...sel) : db.collection(coll).where(f, '==', v)).get()).docs.map(rec);
const plainIds = async (coll, ids, mask) => (await db.getAll(...ids.map(id => db.collection(coll).doc(id)), ...(mask ? [{ fieldMask: mask }] : []))).map(d => (d.exists ? rec(d) : { id: d.id, missing: true }));
const feedIds = async (coll, ids, mask) => (await Feed.docsByIds(db, coll, ids, mask ? { fieldMask: mask } : {})).map(d => (d.exists ? rec(d) : { id: d.id, missing: true }));
const feedWhere = async (coll, f, v, sel) => (await Feed.docsWhere(db, coll, [[f, v]], sel ? { select: sel } : {})).map(rec);
const reads = async fn => { const r0 = F.stats.reads; const out = await fn(); return { out, n: F.stats.reads - r0 }; };

(async () => {
  for (let i = 1; i <= 40; i++) F.seed(`${S}/s${String(i).padStart(2, '0')}`, { runId: i <= 30 ? 'R' : 'OTHER', metal: i % 2 ? 'gold' : 'silver', placements: big(30), status: 'ready', poolIds: ['p' + i] });
  F.seed(`${SETS}/A`, { runId: 'R', sheetIds: ['s01', 's02'], cleanup: { removedPoolIds: ['p9'] }, status: 'open' });
  F.seed(`${SETS}/B`, { runId: 'R', sheetIds: ['s03'], status: 'open' });
  assert.ok(await Feed.on(db), 'the stamps are on here');
  // (a look reaches OVERLAP_MS behind the last one; in this fake Firestore's clock moves one tick a write: writes elsewhere move it past the seeding)
  for (let i = 0; i < 8; i++) await db.collection('Elsewhere').doc('w' + i).set({ i });

  // 1. a cold look reads like a plain query (and keeps what it read)
  let r = await reads(() => feedWhere(S, 'runId', 'R'));
  assert.deepStrictEqual(r.out, await plainWhere(S, 'runId', 'R'), 'the same records, in the query\'s order');
  assert.strictEqual(r.out.length, 30);

  // 2. nothing written: a look (2 reads) and the members' count (1): 3 reads, not 30
  r = await reads(() => feedWhere(S, 'runId', 'R'));
  assert.deepStrictEqual(r.out, await plainWhere(S, 'runId', 'R'));
  assert.strictEqual(r.n, 3, 'nothing written costs 3 reads: ' + r.n);

  // 3. a caller that changes what it got changes nothing for the next caller
  r.out[0].status = 'MUTATED'; r.out[0].placements.push({ id: 'zz' });
  const again = await feedWhere(S, 'runId', 'R');
  assert.strictEqual(again[0].status, 'ready'); assert.strictEqual(again[0].placements.length, 30);

  // 4. one sheet written: the look brings it (and only it)
  await db.collection(S).doc('s05').set({ status: 'nesting', placements: big(31) }, { merge: true });
  r = await reads(() => feedWhere(S, 'runId', 'R'));
  assert.deepStrictEqual(r.out, await plainWhere(S, 'runId', 'R'));
  assert.strictEqual(r.out.find(s => s.id === 's05').status, 'nesting');
  assert.strictEqual(r.n, 4, 'one written sheet: the look (names it: 1 read) + the empty delete look (1) + the count (1) + the sheet itself (1): ' + r.n);

  // 5. a sheet that joins, one deleted, one moved to another run, one moved in: seen at once
  await db.collection(S).doc('s41').set({ runId: 'R', metal: 'gold', placements: big(3) });
  await db.collection(S).doc('s01').delete();
  await db.collection(S).doc('s02').set({ runId: 'OTHER' }, { merge: true });
  await db.collection(S).doc('s35').update({ runId: 'R' });
  r = await reads(() => feedWhere(S, 'runId', 'R'));
  assert.deepStrictEqual(r.out, await plainWhere(S, 'runId', 'R'));
  assert.ok(!r.out.some(s => s.id === 's01' || s.id === 's02') && r.out.some(s => s.id === 's41') && r.out.some(s => s.id === 's35'));
  assert.ok(r.n <= 8, 'four changes cost about four reads more: ' + r.n);

  // 6. inside a transaction too (the stamp and the delete marker are made at its commit)
  await db.runTransaction(async tx => { tx.set(db.collection(S).doc('s03'), { status: 'cut' }, { merge: true }); tx.delete(db.collection(S).doc('s04')); });
  assert.deepStrictEqual(await feedWhere(S, 'runId', 'R'), await plainWhere(S, 'runId', 'R'));

  // 7. a sheet deleted and made again before the next look: there, with its new record
  await db.collection(S).doc('s06').delete();
  await db.collection(S).doc('s06').set({ runId: 'R', metal: 'rose', placements: big(2), status: 'new' });
  assert.deepStrictEqual(await feedWhere(S, 'runId', 'R'), await plainWhere(S, 'runId', 'R'));

  // 8. select: only those fields, as a select() query gives them
  const SEL = ['runId', 'cleanup'];
  assert.deepStrictEqual(await feedWhere(SETS, 'runId', 'R', SEL), await plainWhere(SETS, 'runId', 'R', SEL));
  await db.collection(SETS).doc('B').set({ cleanup: { removedPoolIds: ['p3'] } }, { merge: true });
  assert.deepStrictEqual(await feedWhere(SETS, 'runId', 'R', SEL), await plainWhere(SETS, 'runId', 'R', SEL));

  // 9. by ids: getAll's answer (missing ones too, the order asked, a field mask honoured), from the copies
  const want = ['s41', 'nope', 's05', 's41', 's01'];
  assert.deepStrictEqual(await feedIds(S, want), await plainIds(S, want));
  // (a look reaches OVERLAP_MS behind the last one; in this fake Firestore's clock moves one tick a write: writes elsewhere move it past the last sheet writes)
  for (let i = 0; i < 8; i++) await db.collection('Elsewhere').doc('t' + i).set({ i });
  await feedIds(S, want);
  r = await reads(() => feedIds(S, want));
  assert.strictEqual(r.n, 2, 'by ids, nothing written: the look only (2 reads), every copy held (the missing ones too): ' + r.n);
  assert.deepStrictEqual(await feedIds(S, want, ['status']), await plainIds(S, want, ['status']));
  await db.collection(S).doc('nope').set({ runId: 'Z', status: 'born' });
  assert.deepStrictEqual(await feedIds(S, want), await plainIds(S, want), 'a missing one that is made is seen');

  // 10. a write that went around the stamp (it should never happen: the safety net) is held at most 10 minutes: then the check of every copy's update time finds it;
  //     a member that went away unseen is caught at once by the members' count
  F.hooks.noStamp = /\/(s07|s41)$/;
  await db.collection(S).doc('s07').set({ status: 'UNSTAMPED' }, { merge: true });
  await db.collection(S).doc('s41').set({ status: 'UNSTAMPED' }, { merge: true });
  F.hooks.noStamp = null;
  assert.strictEqual((await feedWhere(S, 'runId', 'R')).find(s => s.id === 's07').status, 'ready', '(held until checked)');
  assert.notStrictEqual((await feedIds(S, ['s41']))[0].status, 'UNSTAMPED', '(held until checked)');
  F.clock.advance(Feed.VERIFY_MS + 1000);
  const v0 = Feed.stats.verified;
  assert.deepStrictEqual(await feedIds(S, ['s41', 's05']), await plainIds(S, ['s41', 's05']), 'by ids: the 10-minute check finds it');
  assert.ok(Feed.stats.verified > v0, 'the copies were checked');
  assert.deepStrictEqual(await feedWhere(S, 'runId', 'R'), await plainWhere(S, 'runId', 'R'), 'a query: the 10-minute check finds it');
  F.store.delete(`${S}/s08`);
  assert.deepStrictEqual(await feedWhere(S, 'runId', 'R'), await plainWhere(S, 'runId', 'R'), 'the count catches a member that went away unseen');

  // 11. more changes than a look takes: that collection starts again, the answer is still exact
  for (let i = 0; i < Feed.MAX_CHANGES + 5; i++) await db.collection(S).doc('bulk' + i).set({ runId: 'BULK', n: i });
  await db.collection(S).doc('s09').set({ status: 'after-bulk' }, { merge: true });
  assert.deepStrictEqual(await feedWhere(S, 'runId', 'R'), await plainWhere(S, 'runId', 'R'));
  assert.strictEqual((await feedWhere(S, 'runId', 'BULK')).length, Feed.MAX_CHANGES + 5);

  // 12a. a stamp that reads a little earlier than the look that missed it (Firestore keeps the stamp to the millisecond): the next look reaches back and finds it
  await feedWhere(S, 'runId', 'R');
  F.hooks.stampLag = 2;
  await db.collection(S).doc('s10').set({ status: 'LATE-STAMP' }, { merge: true });
  F.hooks.stampLag = 0;
  assert.strictEqual((await feedWhere(S, 'runId', 'R')).find(s => s.id === 's10').status, 'LATE-STAMP', 'the overlap finds a stamp from before the last look');
  assert.strictEqual((await feedIds(S, ['s10']))[0].status, 'LATE-STAMP');

  // 12b. a field mask keeps only those fields (a document asked whole only by mask is never read whole); a whole copy answers a masked ask
  await Feed.docsByIds(db, SETS, ['A'], { fieldMask: ['status'] });
  assert.ok(Feed._state(db).colls.get(SETS).byId.get('A').has('status'), 'a copy of A with that mask');
  assert.ok(!Feed._state(db).colls.get(SETS).byId.get('A').has('*'), 'A was never read whole');
  await Feed.docsByIds(db, SETS, ['B']);
  r = await reads(() => Feed.docsByIds(db, SETS, ['B'], { fieldMask: ['status'] }));
  assert.deepStrictEqual(r.out.map(rec), await plainIds(SETS, ['B'], ['status']), 'a whole copy seen through the mask');
  assert.ok(r.n <= 2, 'the whole copy answers it: the look only: ' + r.n);

  // 12. off: CHARM_NEST_FEED=0 reads plainly; no stamps here (no __writeStamp) reads plainly; the epoch gate
  process.env.CHARM_NEST_FEED = '0';
  assert.strictEqual(await Feed.on(db), false); r = await reads(() => feedWhere(S, 'runId', 'R')); assert.strictEqual(r.n, (await plainWhere(S, 'runId', 'R')).length, 'off: a plain query');
  delete process.env.CHARM_NEST_FEED;
  const W = global.__writeStamp; global.__writeStamp = { ok: false }; assert.strictEqual(await Feed.on(db), false); global.__writeStamp = W;
  W.epochOk = false; Feed._reset(db);
  assert.strictEqual(await Feed.on(db), false, 'no epoch record: not yet');
  F.seed('Ops_Feed/epoch', { at: Date.now() - 5 * 60000 }); F.clock.advance(3 * 60000);
  assert.strictEqual(await Feed.on(db), false, 'an epoch 8 minutes old: not yet');
  F.clock.advance(15 * 60000);
  assert.strictEqual(await Feed.on(db), true, 'an epoch past 20 minutes: on');
  assert.deepStrictEqual(await feedWhere(S, 'runId', 'R'), await plainWhere(S, 'runId', 'R'));

  assert.strictEqual(Feed.stats.errors, 0, 'no fallback by error');
  console.log('feed-reads: PASS', JSON.stringify(Feed.stats));
})().catch(e => { console.error(e); process.exit(1); });
