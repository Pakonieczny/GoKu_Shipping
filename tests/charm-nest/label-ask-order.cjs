// ASKORDER (9 Dec 2026): the cloud's labels unit answers a person's asks in the order they were asked (_charmNestLabels.js askList). A sheet put into a set asks for its relabel and
// then for the set's files (SetEdit.askCloud); asked in the same millisecond, the tie fell to the documents' ids ("set-…" before "sheet-…") and the set's files were made before the
// new sheet's label, without it. A tie now puts a sheet's ask before a set's files, and the order never depends on how a query returns its documents.
// Offline, over the in-memory Firestore.   node tests/charm-nest/label-ask-order.cjs
'use strict';
const assert = require('assert');
const F = require('./_cloudFakes.cjs')({ now: 1790000000000, feed: true });   // (feed: true: a query returns its documents in id order, as Firestore does)
const Labels = F.load('_charmNestLabels.js');
const { COLLECTIONS } = require(F.fnDir + '/_charmNestCloudSetOps.js');
const A = COLLECTIONS.LABEL_ASKS, T = 1790000000000;
const ask = (key, kind, at, extra) => F.seed(`${A}/${key}`, Object.assign({ key, kind, at, runId: 'run-a', state: 'asked', seq: 1, by: 'Ann' }, key.startsWith('set-') ? { setId: key.slice(4) } : { sheetId: key.slice(6) }, extra || {}));
const order = async run => (await Labels.askList(F.db, run)).map(a => a.key);
(async () => {
  // 1. the press of a drop on a committed set: the sheet's relabel and the set's files, in the same millisecond
  ask('set-S2', 'setFiles', T); ask('sheet-gf-draft-2', 'relabel', T);
  assert.deepStrictEqual(await order('run-a'), ['sheet-gf-draft-2', 'set-S2'], "the sheet's label is drawn before the set's files are made");
  // 2. two sheets and the set, all at once: both sheets first
  ask('sheet-gf-draft-3', 'relabel', T);
  assert.deepStrictEqual(await order('run-a'), ['sheet-gf-draft-2', 'sheet-gf-draft-3', 'set-S2']);
  // 3. a sheet's own label (complete) ties the same way
  ask('sheet-aa-own', 'complete', T);
  assert.deepStrictEqual((await order('run-a')).slice(-1), ['set-S2']);
  // 4. asked at different times: the order they were asked, whatever their kind
  F.reset();
  ask('sheet-late', 'relabel', T + 5); ask('set-early', 'setFiles', T);
  assert.deepStrictEqual(await order('run-a'), ['set-early', 'sheet-late'], 'the earlier ask first');
  // 5. the open run's asks still come first
  ask('sheet-other-run', 'relabel', T - 1000, { runId: 'run-old' });
  assert.deepStrictEqual(await order('run-a'), ['set-early', 'sheet-late', 'sheet-other-run'], "this run's asks before another run's");
  // 6. done and refused asks are not answered again; a working ask older than 10 minutes is
  ask('sheet-done', 'relabel', T - 5000, { state: 'done' }); ask('sheet-stuck', 'relabel', T - 11 * 60000, { state: 'working' });
  assert.deepStrictEqual(await order('run-a'), ['sheet-stuck', 'set-early', 'sheet-late', 'sheet-other-run']);
  console.log('label-ask-order: PASS');
})().catch(e => { console.error(e); process.exit(1); });
