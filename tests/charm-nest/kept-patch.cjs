// KEPTPATCH + SHAREDLOOK (Paul, 11 Dec 2026: "we already cut everything down"): a kept array-contains-any answer (_charmNestFeed.js queryKept with a spec) is brought up to date
// by each look, not asked again whole at every write to its collection; and the reads of one request share their looks. Every answer must stay exactly what a plain query gives.
// Offline, over the in-memory Firestore with the write stamp (feed: true).
'use strict';
const assert = require('assert');
const F = require('./_cloudFakes.cjs')({ now: 1790000000000, feed: true });
const Feed = require(F.fnDir + '/_charmNestFeed.js');
const db = F.db, L = 'Charm_Nest_Run_Lines';
const reads = async fn => { const r0 = F.stats.reads; const out = await fn(); return { out, n: F.stats.reads - r0 }; };
const ids = q => q.docs.map(d => d.id).sort();
const plain = async any => (await db.collection(L).where('orders', 'array-contains-any', any).select('runId', 'orders').get()).docs.map(d => ({ id: d.id, ...d.data() })).sort((a, b) => (a.id < b.id ? -1 : 1));
const kept = (any, key) => Feed.queryKept(db, L, key || 'k|' + JSON.stringify(any), () => db.collection(L).where('orders', 'array-contains-any', any).select('runId', 'orders').get(), { field: 'orders', any, select: ['runId', 'orders'] });
const rows = q => q.docs.map(d => ({ id: d.id, ...d.data() })).sort((a, b) => (a.id < b.id ? -1 : 1));
let step = 0; const ok = m => console.log('OK  ', ++step, m);

(async () => {
  for (let i = 0; i < 60; i++) F.seed(`${L}/p${String(i).padStart(2, '0')}`, { runId: 'R' + (i % 3), orders: ['o' + i, 'o' + (i + 1), 1000 + i], json: 'x'.repeat(200) });
  assert.ok(await Feed.on(db));
  for (let i = 0; i < 8; i++) await db.collection('Elsewhere').doc('w' + i).set({ i });
  const any = ['o5', 'o6', 'o7', 1010];

  // 1. cold: the query itself
  let r = await reads(() => kept(any));
  assert.deepStrictEqual(rows(r.out), await plain(any)); ok('a cold kept query is the plain query (' + r.out.docs.length + ' parts)');

  // 2. a part of ANOTHER order written: before, the whole query was asked again; now the look patches nothing and the answer is served
  await db.collection(L).doc('p40').set({ runId: 'R1', orders: ['o40', 'o41', 1040], json: 'y' }, { merge: true });
  r = await reads(() => kept(any));
  assert.deepStrictEqual(rows(r.out), await plain(any));
  assert.ok(r.n <= 3, 'an unrelated write costs the look only: ' + r.n); ok('an unrelated write: the look only (' + r.n + ' reads)');

  // 3. a part that comes to hold an asked order joins; one that stops holding it leaves; a deleted one leaves; one deleted and made again is there
  await db.collection(L).doc('p50').set({ orders: ['o50', 'o7'] }, { merge: true });
  await db.collection(L).doc('p05').set({ orders: ['zz'] }, { merge: true });
  await db.collection(L).doc('p06').delete();
  await db.collection(L).doc('p09').delete(); await db.collection(L).doc('p09').set({ runId: 'R9', orders: [1010, 'q'] });
  r = await reads(() => kept(any));
  assert.deepStrictEqual(rows(r.out), await plain(any)); assert.ok(ids(r.out).includes('p50') && !ids(r.out).includes('p05') && !ids(r.out).includes('p06') && ids(r.out).includes('p09'));
  assert.ok(r.n <= 8, 'four changes cost the look and those four: ' + r.n); ok('join, leave, delete, delete-and-make: exact (' + r.n + ' reads)');

  // 4. the number and the text are not the same value (array-contains-any): 1010 asked, "1010" written
  await db.collection(L).doc('p51').set({ runId: 'R0', orders: ['1010'] });
  r = await reads(() => kept(any));
  assert.deepStrictEqual(rows(r.out), await plain(any)); assert.ok(!ids(r.out).includes('p51')); ok('"1010" is not 1010');

  // 5. a select: only runId and orders, as the query gives them (json never comes back)
  assert.ok(r.out.docs.every(d => d.data().json === undefined && 'runId' in d.data())); ok('only the selected fields');

  // 6. a caller that changes what it got changes nothing for the next
  r.out.docs.splice(0, 2); const again = await kept(any); assert.deepStrictEqual(rows(again), await plain(any)); ok('a caller cannot change the kept answer');

  // 7. still asked again whole every VERIFY_MS
  const q0 = F.stats.reads; F.clock.t += Feed.VERIFY_MS + 1000; const v = await kept(any); assert.deepStrictEqual(rows(v), await plain(any));
  assert.ok(F.stats.reads - q0 >= v.docs.length, 'asked again after ' + Feed.VERIFY_MS + ' ms'); ok('asked again after 10 minutes');

  // 8. SHAREDLOOK: one request's reads share their looks; two requests never do; this process's own write is never hidden from a read that comes after it
  const many = Array.from({ length: 10 }, (_, i) => ['o' + (i * 5), 'o' + (i * 5 + 1)]);
  for (const a of many) await kept(a);
  let n0 = F.stats.reads, l0 = Feed.stats.looks; await Feed.scope(() => Promise.all(many.map(a => kept(a))));
  const inScope = Feed.stats.looks - l0; assert.strictEqual(inScope, 1, 'ten kept reads, one look: ' + inScope); const scoped = F.stats.reads - n0;
  l0 = Feed.stats.looks; await Promise.all(many.map(a => kept(a))); assert.strictEqual(Feed.stats.looks - l0, 10, 'outside a request: each its own look');
  l0 = Feed.stats.looks; await Feed.scope(() => kept(many[0])); await Feed.scope(() => kept(many[0])); assert.strictEqual(Feed.stats.looks - l0, 2, 'two requests: two looks');
  const seen = await Feed.scope(async () => {
    await kept(['o3']);
    await db.collection(L).doc('p52').set({ runId: 'R2', orders: ['o3'] });   // (written by this request)
    return kept(['o3']);
  });
  assert.ok(ids(seen).includes('p52'), 'its own write is seen'); assert.deepStrictEqual(rows(seen), await plain(['o3'])); ok('one request, one look (' + scoped + ' reads for ten kept queries); two requests never share; its own write is seen');

  // 9. too many changes for a look: the collection starts again, the answer is exact
  for (let i = 0; i < Feed.MAX_CHANGES + 5; i++) await db.collection(L).doc('bulk' + i).set({ runId: 'RB', orders: i === 3 ? ['o5'] : ['b' + i] });
  r = await reads(() => kept(any)); assert.deepStrictEqual(rows(r.out), await plain(any)); ok('a flood of changes: started again, exact');

  console.log('kept-patch: PASS', JSON.stringify({ keptPatched: Feed.stats.keptPatched, lookShared: Feed.stats.lookShared, keptServed: Feed.stats.keptServed }));
})().catch(e => { console.error('kept-patch: FAIL', e); process.exit(1); });
