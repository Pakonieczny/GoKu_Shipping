/* CHANGEFEED part 1 (9 Dec 2026): _writeStamp.js against the REAL Firestore library (@google-cloud/firestore, the version firebase-admin 11 runs), its network call replaced
   by a recorder, so each commit's writes are seen exactly as they would be sent:
     1. a set / merge set / update (object and field-value pairs) / create of a stamped collection carries `_u` = REQUEST_TIME as a field transform, its own fields untouched,
        and `_u` is not in its update mask (Firestore applies transforms after the mask);
     2. a write of any other collection is sent exactly as before (no transform added);
     3. a delete of a stamped document adds its marker Ops_Gone_<coll>/<id> { c, id, _u } in the same commit, and the commit's answer still has one result per write the caller made;
     4. a transaction's writes are stamped the same way (one commit, with the transaction id); a batch mixing collections stamps only the stamped ones;
     5. a write that already has transforms (serverTimestamp, increment) keeps them and gains `_u`; a stamped write is never stamped twice (a retried commit);
     6. data() never shows `_u`, get("_u") still reads it; a field-masked or a missing document reads as before;
     8. a commit whose markers would take it past Firestore's 500 writes is sent as the caller made it, and the markers follow at once in commits of their own.
   Skipped (exit 0) when the library is not installed: set FIRESTORE_SDK_DIR to a folder holding node_modules/@google-cloud/firestore. Offline: no network, no production record. */
'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const dirs = [process.env.FIRESTORE_SDK_DIR, path.join(__dirname, '../..')].filter(Boolean);
let SDK = null;
for (const d of dirs) { try { SDK = require(require.resolve('@google-cloud/firestore', { paths: [d] })); break; } catch (_) { /* next */ } }
if (!SDK) { console.log('write-stamp-sdk: skipped (no @google-cloud/firestore; set FIRESTORE_SDK_DIR)'); process.exit(0); }
delete global.__writeStamp;
const WS = require('../../netlify/functions/_writeStamp.js');
const S = WS.install(SDK);
assert.equal(S.ok, true, 'installed on the real library: ' + S.why);

const fs = new SDK.Firestore({ projectId: 'stamp-test', ignoreUndefinedProperties: true });
const sent = [], epochs = [];
let txn = 0;
fs.initializeIfNeeded = async () => {};
fs.request = async (method, req) => {
  if (method === 'beginTransaction') return { transaction: Buffer.from('tx' + (++txn)) };
  if (method === 'commit') { (/\/documents\/Ops_Feed\/epoch$/.test((req.writes[0].update || {}).name || '') ? epochs : sent).push(req); return { commitTime: { seconds: 1800000000, nanos: 0 }, writeResults: req.writes.map(() => ({ updateTime: { seconds: 1800000000, nanos: 0 } })) }; }
  throw new Error('unexpected request ' + method);
};
const last = () => sent[sent.length - 1];
const uOf = w => (w.updateTransforms || []).filter(t => t.fieldPath === '_u');
const fieldsOf = w => Object.keys((w.update && w.update.fields) || {}).sort();
const S1 = 'Charm_Nest_Sheets', OTHER = 'Brites_Orders';

(async () => {
  // 1. set, merge set, update (object), update (pairs), create
  await fs.collection(S1).doc('a').set({ status: 'ready', n: 1 });
  let w = last().writes[0];
  assert.deepEqual(uOf(w), [{ fieldPath: '_u', setToServerValue: 'REQUEST_TIME' }], 'a set carries _u');
  assert.deepEqual(fieldsOf(w), ['n', 'status'], 'its own fields untouched, no _u field in the data');
  assert.ok(!w.updateMask, 'a whole set has no mask');

  await fs.collection(S1).doc('a').set({ status: 'cut' }, { merge: true });
  w = last().writes[0];
  assert.equal(uOf(w).length, 1); assert.deepEqual(w.updateMask.fieldPaths, ['status'], 'the mask is the caller\'s fields only');

  await fs.collection(S1).doc('a').update({ 'nestJob.status': 'queued', n: 2 });
  w = last().writes[0];
  assert.equal(uOf(w).length, 1); assert.ok(!w.updateMask.fieldPaths.includes('_u')); assert.deepEqual(w.currentDocument, { exists: true });

  await fs.collection(S1).doc('a').update('n', 3, 'status', 'nesting');
  w = last().writes[0];
  assert.equal(uOf(w).length, 1); assert.deepEqual(w.updateMask.fieldPaths.slice().sort(), ['n', 'status']);

  await fs.collection('Sandbox_Charm_Pool').doc('p1').create({ state: 'ready' });
  w = last().writes[0];
  assert.equal(uOf(w).length, 1, 'the sandbox\'s copy of a stamped collection is stamped too'); assert.deepEqual(w.currentDocument, { exists: false });

  // 2. another collection: as before
  await fs.collection(OTHER).doc('o').set({ x: 1 });
  w = last().writes[0];
  assert.equal(uOf(w).length, 0); assert.ok(!w.updateTransforms || !w.updateTransforms.length, 'no transform on an unstamped collection');
  await fs.collection(S1).doc('a').collection('sub').doc('z').set({ y: 1 });
  assert.equal(uOf(last().writes[0]).length, 0, 'a subcollection document is not stamped');

  // 3. a delete leaves its marker in the same commit; the answer has one result per caller write
  const r = await fs.collection(S1).doc('gone1').delete();
  assert.ok(r && r.writeTime, 'delete() resolves its own result');
  let req = last();
  assert.equal(req.writes.length, 2, 'the delete and its marker, one commit');
  assert.ok(req.writes[0].delete.endsWith('/documents/Charm_Nest_Sheets/gone1'));
  assert.ok(req.writes[1].update.name.endsWith('/documents/Ops_Gone_Charm_Nest_Sheets/gone1'), 'the marker is named by the collection and the id');
  assert.deepEqual(fieldsOf(req.writes[1]), ['c', 'id']); assert.equal(uOf(req.writes[1]).length, 1, 'the marker is stamped');
  const b = fs.batch(); b.delete(fs.collection(S1).doc('g2')); b.set(fs.collection(OTHER).doc('o2'), { x: 2 }); b.update(fs.collection('Charm_Nest_Sets').doc('s'), { a: 1 });
  const results = await b.commit();
  req = last();
  assert.equal(results.length, 3, 'batch.commit() answers the caller\'s three writes, not the marker');
  assert.equal(req.writes.length, 4); assert.equal(uOf(req.writes[1]).length, 0, 'the unstamped set stays as it was'); assert.equal(uOf(req.writes[2]).length, 1);
  assert.ok(req.writes[3].update.name.endsWith('/Ops_Gone_Charm_Nest_Sheets/g2'), 'the marker goes last: the caller\'s writes keep their places');

  // 4. a transaction: one commit with its id, stamped writes inside
  await fs.runTransaction(async tx => { tx.set(fs.collection(S1).doc('t1'), { a: 1 }); tx.update(fs.collection(OTHER).doc('o'), { b: 2 }); tx.delete(fs.collection('Charm_Nest_Runs').doc('r9')); });
  req = last();
  assert.ok(req.transaction, 'committed inside its transaction');
  assert.equal(req.writes.length, 4); assert.equal(uOf(req.writes[0]).length, 1); assert.equal(uOf(req.writes[1]).length, 0);
  assert.ok(req.writes[2].delete.endsWith('/Charm_Nest_Runs/r9')); assert.ok(req.writes[3].update.name.endsWith('/Ops_Gone_Charm_Nest_Runs/r9'));

  // 5. transforms kept; never twice
  await fs.collection(S1).doc('a').set({ at: SDK.FieldValue.serverTimestamp(), k: SDK.FieldValue.increment(1) }, { merge: true });
  w = last().writes[0];
  assert.deepEqual(w.updateTransforms.map(t => t.fieldPath).sort(), ['_u', 'at', 'k'], 'the caller\'s transforms stay, _u is added once');
  const b2 = fs.batch(); b2.set(fs.collection(S1).doc('x'), { a: 1 });
  await b2._commit();   // (a commit built twice, as a retry would)
  const again = b2._ops[0].op();
  assert.equal(uOf(again).length, 1, 'stamped once');

  // 6. reading: data() hides _u, get() reads it
  const ts = SDK.Timestamp.fromMillis(1800000000123);
  const ref = fs.collection(S1).doc('read');
  const snap = new SDK.QueryDocumentSnapshot(ref, { status: { stringValue: 'ready' }, _u: { timestampValue: { seconds: ts.seconds, nanos: ts.nanoseconds } } }, ts, ts, ts);
  assert.deepEqual(snap.data(), { status: 'ready' }, 'data() never shows _u');
  assert.equal(snap.get('_u').toMillis(), ts.toMillis(), 'get("_u") reads it');
  const plain = new SDK.DocumentSnapshot(ref, { status: { stringValue: 'x' } }, ts, ts, ts);
  assert.deepEqual(plain.data(), { status: 'x' });
  assert.equal(new SDK.DocumentSnapshot(ref, undefined, ts).data(), undefined, 'a missing document reads as before');

  // 8. a batch of 450 deletes: the deletes alone in their commit (not past 500), the markers right after, in commits of their own
  const big = fs.batch(), n = sent.length;
  for (let i = 0; i < 450; i++) big.delete(fs.collection('Charm_Pool').doc('big' + i));
  big.set(fs.collection(S1).doc('with-big'), { a: 1 });
  const bigRes = await big.commit();
  assert.equal(bigRes.length, 451, "the caller's 451 results");
  assert.equal(sent[n].writes.length, 451, 'the deletes and the set, nothing added');
  assert.equal(uOf(sent[n].writes[450]).length, 1, 'the set in it is still stamped');
  const marks = sent.slice(n + 1).flatMap(q => q.writes);
  assert.equal(marks.length, 450, 'a marker for every delete'); assert.ok(sent.slice(n + 1).every(q => q.writes.length <= 500), 'each marker commit within the limit');
  assert.ok(marks.every(w => /\/Ops_Gone_Charm_Pool\/big\d+$/.test(w.update.name) && uOf(w).length === 1), 'markers named and stamped');

  // 7. the epoch: the first stamped write of this process created Ops_Feed/epoch once (create: never overwritten), and only once
  await new Promise(r => setTimeout(r, 20));
  assert.equal(epochs.length, 1, 'one epoch create per process');
  assert.deepEqual(epochs[0].writes[0].currentDocument, { exists: false }, 'created, never overwritten');

  assert.equal(S.errors, 0, 'no error on the way');
  console.log('write-stamp-sdk: PASS (' + sent.length + ' commits, ' + S.stamped + ' writes stamped, ' + S.gone + ' delete markers)');
})().catch(e => { console.error(e); process.exit(1); });
