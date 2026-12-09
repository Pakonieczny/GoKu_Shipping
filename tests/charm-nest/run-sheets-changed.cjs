// CHANGEDONLY (Paul, 6 Dec 2026: Firestore cost): _charmNestRunSheets.js gives the run's sheets exactly as a whole query would, but sends again only the records written since the last look.
'use strict';
const assert = require('assert');
const F = require('./_cloudFakes.cjs')({ now: 1790000000000, updateTimes: true, feed: false });   // (CHANGEFEED: this tests the reads without the feed; feed-reads.cjs tests them with it)
const RS = require(F.fnDir + '/_charmNestRunSheets.js');
const db = F.db, S = 'Charm_Nest_Sheets';
const big = n => Array.from({ length: n }, (_, i) => ({ id: 'c' + i, x: i, y: i * 2 }));
(async () => {
  F.seed(S + '/s1', { runId: 'R', metal: 'gold', placements: big(50), status: 'ready' });
  F.seed(S + '/s2', { runId: 'R', metal: 'silver', placements: big(40), status: 'ready' });
  F.seed(S + '/s3', { runId: 'R', metal: 'rose', placements: big(10), archived: true });
  F.seed(S + '/x1', { runId: 'OTHER', metal: 'gold', placements: big(5) });
  const plain = async () => (await db.collection(S).where('runId', '==', 'R').get()).docs.map(d => Object.assign({ id: d.id }, d.data()));

  // 1. the first look reads every record whole, and gives what the plain query gives, in its order
  let st0 = Object.assign({}, RS.stats);
  let got = await RS.recordsOfRun(db, 'R');
  assert.deepStrictEqual(got, await plain(), 'the same records as the whole query, in its order');
  assert.strictEqual(RS.stats.read - st0.read, 3, 'a cold look reads all three whole');

  // 2. nothing written: the next look sends nothing whole again, and gives the same
  st0 = Object.assign({}, RS.stats);
  got = await RS.recordsOfRun(db, 'R');
  assert.deepStrictEqual(got, await plain());
  assert.strictEqual(RS.stats.read - st0.read, 0, 'no sheet is read whole when none changed');
  assert.strictEqual(RS.stats.kept - st0.kept, 3);

  // 3. a caller that changes what it got changes nothing for the next caller (each .data() is a new object)
  got[0].status = 'MUTATED'; got[0].placements.push({ id: 'zz' });
  const again = await RS.recordsOfRun(db, 'R');
  assert.strictEqual(again[0].status, 'ready'); assert.strictEqual(again[0].placements.length, 50);

  // 4. one sheet written: only it is read whole, and its new record is given
  await db.collection(S).doc('s2').set({ status: 'nesting', placements: big(41) }, { merge: true });
  st0 = Object.assign({}, RS.stats);
  got = await RS.recordsOfRun(db, 'R');
  assert.deepStrictEqual(got, await plain());
  assert.strictEqual(got.find(s => s.id === 's2').status, 'nesting');
  assert.strictEqual(got.find(s => s.id === 's2').placements.length, 41);
  assert.strictEqual(RS.stats.read - st0.read, 1, 'only the changed sheet is read whole');

  // 5. a sheet that joins the run, and one that leaves it (deleted), are seen at once
  await db.collection(S).doc('s4').set({ runId: 'R', metal: 'gold', placements: big(3) });
  await db.collection(S).doc('s1').delete();
  got = await RS.recordsOfRun(db, 'R');
  assert.deepStrictEqual(got, await plain());
  assert.ok(!got.some(s => s.id === 's1') && got.some(s => s.id === 's4'));

  // 6. a sheet moved to another run is not given for this one
  await db.collection(S).doc('s3').set({ runId: 'OTHER' }, { merge: true });
  got = await RS.recordsOfRun(db, 'R');
  assert.deepStrictEqual(got, await plain());

  // 7. by ids: getAll's answer (existing ones, in the order asked), changed ones only read whole
  const want = ['s4', 'nope', 's2', 's4'];
  const plainIds = (await db.getAll(...['s4', 'nope', 's2'].map(id => db.collection(S).doc(id)))).filter(d => d.exists).map(d => Object.assign({ id: d.id }, d.data()));
  st0 = Object.assign({}, RS.stats);
  let byIds = (await RS.docsByIds(db, want)).map(d => Object.assign({ id: d.id }, d.data()));
  assert.deepStrictEqual(byIds, plainIds);
  assert.strictEqual(RS.stats.read - st0.read, 0, 'both were read whole by the run look already');
  await db.collection(S).doc('s4').set({ status: 'x' }, { merge: true });
  st0 = Object.assign({}, RS.stats);
  byIds = (await RS.docsByIds(db, want)).map(d => Object.assign({ id: d.id }, d.data()));
  assert.strictEqual(byIds[0].status, 'x'); assert.strictEqual(RS.stats.read - st0.read, 1);

  // 8. a database whose records carry no update time is read whole every time (as before)
  const rec = { runId: 'R', placements: big(2) }, snapOf = (fields) => ({ id: 'a', exists: true, ref: { id: 'a' }, updateTime: null, data: () => JSON.parse(JSON.stringify(fields ? { runId: rec.runId } : rec)) });
  const q = fields => ({ select: () => q(true), get: async () => ({ size: 1, docs: [snapOf(fields)] }) });
  const G = { collection: () => ({ where: () => q(false) }) };
  const g1 = await RS.recordsOfRun(G, 'R'), g2 = await RS.recordsOfRun(G, 'R');
  assert.deepStrictEqual(g1, g2); assert.strictEqual(g1.length, 1); assert.strictEqual(g1[0].placements.length, 2);

  console.log('run-sheets-changed: all passed');
})().catch(e => { console.error(e); process.exit(1); });
