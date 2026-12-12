// RUNREV (10 Dec 2026): a run's revision in the Library's live read (laserStatus revs, 'r:<run>') is its update time and a signature of what the answer takes of the run
// (its lines, the names of its live parts, its line archive: RUN_READY_FIELDS). The cloud driver saves the open run's own fields at every pass (status, step, note, driveAt,
// control: _charmNestDrive.js recordOf, never its lines); each save moved the run's update time, and every open Library then took a full answer that came out the same.
// The real handler over the in-memory Firestore, once with the change feed on and once off (each in its own process):
//   1. a save of a run's own fields: the probe answers unchanged; a full answer made then is the one held (revisions aside); the probe reads the run once, then not at all;
//   2. a change to the open run's lines (new live parts), to an older run's lines in its record, to its line archive: a full answer at once, the same as one made from scratch;
//   3. a run deleted: a full answer;
//   4. revisions without a signature (a page that read before this): nothing moved is unchanged, a moved run is a full answer, as before;
//   5. reads: the probe after a driver save costs fewer reads than the full answer it replaces (measured, both ways).
// Offline, no production record.
'use strict';
const assert = require('assert');
const { spawnSync } = require('child_process');
const MODE = process.argv[2];

if (!MODE) {
  const got = {};
  for (const m of ['on', 'off']) {
    const r = spawnSync(process.execPath, [__filename, m], { encoding: 'utf8', timeout: 120000 });
    if (r.status !== 0) { process.stdout.write(r.stdout || ''); process.stderr.write(r.stderr || ''); console.error(`laser-run-rev: FAIL (feed ${m})`); process.exit(1); }
    got[m] = JSON.parse(String(r.stdout || '').trim().split('\n').pop());
  }
  const say = m => `feed ${m}: a call after a driver save ${got[m].probe} reads (then ${got[m].again}) against ${got[m].full} for the full answer it replaces`;
  console.log(`laser-run-rev: PASS (${got.on.steps} steps each way; ${say('on')}; ${say('off')})`);
  process.exit(0);
}

const NOW = 1796800000000;
const F = require('./_cloudFakes.cjs')(MODE === 'on' ? { now: NOW, feed: true } : { now: NOW, updateTimes: true });
const lib = F.load('charmNestLibrary.js');
const call = async body => { const r = await lib.handler({ httpMethod: 'POST', headers: { 'x-edit-passcode': 'test-pass' }, body: JSON.stringify(body) }); let o = {}; try { o = JSON.parse(r.body || '{}'); } catch (_) {} return Object.assign({ status: r.statusCode }, o); };
const S = 'Charm_Nest_Sheets', T = 'Charm_Nest_Sets', R = 'Charm_Nest_Runs', P = 'Charm_Pool';
const RUN = 'run-2026-12-10-open', OLD = 'run-2026-12-08-older', DAY = '2026-12-10', N = 40;
const line = (rid, t, sid, run) => ({ orderId: rid, receiptId: rid, transactionId: t, key: `${rid}_${t}`, sku: 'A1', quantity: 1, state: 'written', poolIds: [`${rid}_${t}_1`], sheetId: sid, runId: run });
const REV = /^\d+\.\d+~[0-9a-f]{16}$/;
const sigOf = r => String(r).split('~')[1], timeOf = r => String(r).split('~')[0];
const plain = revs => Object.fromEntries(Object.entries(revs).map(([k, v]) => [k, timeOf(v)]));   // (a page that read before RUNREV: update times only)
const strip = a => JSON.parse(JSON.stringify(a, (k, v) => (k === 'checkedAt' || k === 'probed' || k === 'gen' ? undefined : v)));
const body = a => { const o = strip(a); delete o.revs; delete o.rev; return o; };

(async () => {
  let steps = 0; const step = () => steps++;
  // the open run: 40 sheets of 2 order lines each, its lines in live parts (runPut makes them); an older run holding a third line of four of those orders, its lines in its record
  const lines = {};
  for (let n = 1; n <= N; n++) {
    F.seed(`${S}/sh-${n}`, { runId: RUN, day: DAY, metal: 'gold', fileBase: 'GF_' + n, sheetIndex: n, setId: 'set-' + Math.ceil(n / 4), status: 'nested', placedCount: 2, poolIds: [`700${n}_1_1`, `700${n}_2_1`], orders: [`700${n}`], current: true,
      charms: [{ id: 'c1', poolId: `700${n}_1_1` }, { id: 'c2', poolId: `700${n}_2_1` }], updatedAt: NOW + n });
    for (const t of ['1', '2']) { lines[`700${n}_${t}`] = line(`700${n}`, t, `sh-${n}`, RUN); F.seed(`${P}/700${n}_${t}_1`, { poolId: `700${n}_${t}_1`, orderId: `700${n}`, lineKey: `700${n}_${t}`, state: 'written', sheetId: `sh-${n}`, runId: RUN }); }
  }
  for (let k = 1; k <= N / 4; k++) F.seed(`${T}/set-${k}`, { runId: RUN, day: DAY, sheetIds: [1, 2, 3, 4].map(j => 'sh-' + ((k - 1) * 4 + j)), name: 'Set ' + k });
  const orders = Object.keys(lines).map(k => k.split('_')[0]).filter((o, i, a) => a.indexOf(o) === i);
  F.seed(`${R}/${RUN}`, { runId: RUN, day: DAY, status: 'running', orders });
  const put = await call({ op: 'runPut', run: { runId: RUN, day: DAY, status: 'running', lines, orders } });
  assert.equal(put.ok, true, 'the open run is saved with its lines: ' + JSON.stringify(put));
  assert.ok(F.doc(`${R}/${RUN}`).liveLines && !F.doc(`${R}/${RUN}`).lines, 'its lines are in live parts, not in its record');
  const oldLines = {}; for (let n = 1; n <= 4; n++) oldLines[`700${n}_3`] = line(`700${n}`, '3', null, OLD);
  F.seed(`${R}/${OLD}`, { runId: OLD, day: '2026-12-08', status: 'running', lines: oldLines, orders: ['7001', '7002', '7003', '7004'] });
  for (let i = 0; i < 8; i++) await F.db.collection('Elsewhere').doc('w' + i).set({ i });   // (the fake's clock past the seeding: a look reaches 5 ticks back)
  const ids = Array.from({ length: N }, (_, i) => 'sh-' + (i + 1)), setIds = Array.from({ length: N / 4 }, (_, i) => 'set-' + (i + 1));
  const ask = extra => call(Object.assign({ op: 'laserStatus', sheetIds: ids, setIds, wantRevs: true }, extra || {}));
  const measured = async extra => { const m = F.count(); const a = await ask(extra); const d = F.since(m); return { a, reads: d.reads, paths: d.readPaths }; };
  const readsOf = (paths, p) => paths.filter(x => x === p).length;
  const fresh = async () => { process.env.CHARM_NEST_HOLDERS_MS = '0'; try { return await ask(); } finally { delete process.env.CHARM_NEST_HOLDERS_MS; } };
  const save = async (id, fields) => { F.clock.advance(5000); await F.db.collection(R).doc(id).set(fields, { merge: true }); };

  // 0. the first answer: every run named with its signature
  const held = await ask(); await ask();
  assert.equal(held.status, 200); assert.ok(Array.isArray(held.sheets) && held.sheets.length === N, 'every sheet answered');
  assert.ok(REV.test(held.revs['r:' + RUN]) && REV.test(held.revs['r:' + OLD]), 'both runs are watched, each with its signature: ' + JSON.stringify([held.revs['r:' + RUN], held.revs['r:' + OLD]]));
  assert.ok(Object.entries(held.revs).every(([k, v]) => k[0] === 'r' || !String(v).includes('~')), 'only runs carry a signature');
  { const a = await ask({ ifRevs: held.revs }); assert.equal(a.unchanged, true, 'nothing written: unchanged'); } step();
  { const a = await ask({ ifRevs: plain(held.revs) }); assert.equal(a.unchanged, true, 'nothing written, a page that read before this (update times only): unchanged, as before'); } step();

  // 1. the driver saves the open run's own fields, and a page saves the older run's note: unchanged, and the answer made now is the one held
  await save(RUN, { status: 'running', step: 'nest', note: 'pass 1: nesting set 3', driveAt: Date.now(), errors: [], pendingWork: { nest: 2 }, control: { seq: 4, ack: 4 }, updatedAt: Date.now() });
  await save(OLD, { note: 'looked at', updatedAt: Date.now() });
  const p1 = await measured({ ifRevs: held.revs });
  assert.equal(p1.a.unchanged, true, 'a save of the runs\' own fields is no change');
  assert.ok(readsOf(p1.paths, `${R}/${RUN}`) >= 1, 'the open run is read for the fields the answer takes of it');
  const p2 = await measured({ ifRevs: held.revs });
  assert.equal(p2.a.unchanged, true, 'and asked again: unchanged');
  assert.ok(p2.reads <= p1.reads, `the second probe reads no more than the first (${p2.reads} / ${p1.reads})`);
  if (MODE === 'off') assert.equal(readsOf(p2.paths, `${R}/${RUN}`), 1, 'the second probe reads the open run for its update time only: its signature at that time is known');
  const now1 = await fresh();
  assert.deepEqual(body(now1), body(held), 'the full answer made now is exactly the one held: unchanged was the truth');
  for (const r of [RUN, OLD]) { assert.notEqual(timeOf(now1.revs['r:' + r]), timeOf(held.revs['r:' + r]), r + ': its update time moved'); assert.equal(sigOf(now1.revs['r:' + r]), sigOf(held.revs['r:' + r]), r + ': its signature did not'); }
  const before = await measured({ ifRevs: plain(held.revs) });   // (what the same call cost before RUNREV: its revisions are update times, the run moved, a full answer)
  assert.ok(!before.a.unchanged && Array.isArray(before.a.sheets), 'revisions without a signature: a moved run is a full answer, as before');
  assert.deepEqual(body(before.a), body(held), 'and that full answer is the same');
  // (KEPTPATCH, 11 Dec 2026: with the feed on, the full answer's kept queries are brought up to date instead of asked again, and a warm full answer can now cost less than the probe;
  //  the probe must then still cost no more than it did before, 14 reads)
  assert.ok(p1.reads < before.reads || (MODE === 'on' && p1.reads <= 14), `the probe costs fewer reads than the full answer it replaces, or (feed on) no more than before (${p1.reads} / ${before.reads})`);
  step();

  // 2a. the open run's lines change (a line held): new live parts, a new signature, a full answer at once, the same as a fresh one
  const changed = JSON.parse(JSON.stringify(lines)); changed['7005_2'].state = 'held'; changed['7005_2'].hold = 'customer asked';
  F.clock.advance(5000);
  { const r = await call({ op: 'runPut', run: { runId: RUN, day: DAY, status: 'running', lines: changed, orders } }); assert.equal(r.ok, true, JSON.stringify(r)); }
  const a2 = await ask({ ifRevs: now1.revs });
  assert.ok(!a2.unchanged && Array.isArray(a2.sheets), 'a change to the open run\'s lines is seen by the next probe: a full answer');
  assert.notEqual(sigOf(a2.revs['r:' + RUN]), sigOf(now1.revs['r:' + RUN]), 'with a new signature');
  assert.deepEqual(strip(a2), strip(await fresh()), 'the same as a full answer made from scratch');
  assert.notDeepEqual(body(a2), body(held), 'and the answer shows the change');
  step();
  // (the driver's next pass over the changed run: unchanged again)
  await save(RUN, { note: 'pass 2', driveAt: Date.now() });
  assert.equal((await ask({ ifRevs: a2.revs })).unchanged, true, 'the driver\'s next save after it: unchanged again'); step();

  // 2b. the older run's lines, in its record, change: a full answer
  const o2 = JSON.parse(JSON.stringify(oldLines)); o2['7003_3'].state = 'cancelled';
  await save(OLD, { lines: o2 });
  const a3 = await ask({ ifRevs: a2.revs });
  assert.ok(!a3.unchanged && Array.isArray(a3.sheets), 'a change to a run\'s lines in its record: a full answer');
  assert.deepEqual(strip(a3), strip(await fresh()), 'the same as one made from scratch'); step();

  // 2c. its line archive changes (an archive pass counts what it took): a full answer
  await save(OLD, { lineArchive: { lines: 0, committed: 0, held: 0, sheets: 0, parts: 0, at: Date.now() } });
  const a4 = await ask({ ifRevs: a3.revs });
  assert.ok(!a4.unchanged && Array.isArray(a4.sheets), 'a change to a run\'s line archive: a full answer');
  assert.deepEqual(strip(a4), strip(await fresh()), 'the same as one made from scratch'); step();

  // 3. the older run deleted: a full answer
  F.clock.advance(5000); await F.db.collection(R).doc(OLD).delete();
  const a5 = await ask({ ifRevs: a4.revs });
  assert.ok(!a5.unchanged && Array.isArray(a5.sheets), 'a watched run deleted: a full answer');
  // (the runs that hold an order are kept a minute in an instance, as ever: this answer still names the deleted run, as "0"; the answer itself is the same)
  assert.deepEqual(body(a5), body(await fresh()), 'the same as one made from scratch'); step();

  // 4. a revision that names a signature the run never had (a damaged or foreign value) is never taken for unchanged
  await save(RUN, { note: 'pass 3', driveAt: Date.now() });
  { const bad = Object.assign({}, a5.revs, { ['r:' + RUN]: timeOf(a5.revs['r:' + RUN]) + '~0000000000000000' }); const a = await ask({ ifRevs: bad }); assert.ok(!a.unchanged && Array.isArray(a.sheets), 'a signature that is not the run\'s: a full answer'); }
  step();

  console.log(JSON.stringify({ steps, probe: p1.reads, again: p2.reads, full: before.reads }));
})().catch(e => { console.error(e); process.exit(1); });
