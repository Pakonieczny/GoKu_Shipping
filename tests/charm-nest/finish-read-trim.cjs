// READTRIM (9 Dec 2026): the cloud's sheet writer (_charmNestFinish.js) reads a set, or the run, for the few fields it uses, not the whole record (a set ~35 KB, a run ~250 KB).
// Offline, over the in-memory cloud of _cloudFakes.cjs: pathsOf asks the set for sheetIds and day only, and files the sheet exactly as a whole read of the set files it
// (a set sheet under its set, a draft or a sheet its set does not list under its day); afterNestMarks asks the run for mode and status only, and reads the run as live exactly
// as a whole read does.   NODE_PATH=<deps> node tests/charm-nest/finish-read-trim.cjs
'use strict';
const path = require('path');
const T0 = Date.UTC(2026, 11, 9, 23, 0, 0);
const F = require('./_cloudFakes.cjs')({ now: T0 });
const root = path.join(__dirname, '../..');
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 1200))); if (!cond) failed++; };
process.on('unhandledRejection', e => { console.log('FAIL an unhandled rejection: ' + ((e && e.stack) || e)); failed++; });
console.warn = () => {};

// every getAll: which documents, with which field mask
const asked = [];
const realGetAll = F.db.getAll.bind(F.db);
F.db.getAll = (...args) => { const last = args[args.length - 1], o = last && typeof last.get !== 'function' && !last.path ? last : null; for (const r of args) if (r && r.path) asked.push({ path: r.path, mask: o && o.fieldMask ? o.fieldMask.slice() : null }); return realGetAll(...args); };
// the same cloud, read whole: what the writer read before READTRIM
const whole = Object.create(F.db);
whole.getAll = (...args) => { const last = args[args.length - 1]; if (last && typeof last.get !== 'function' && !last.path) args.pop(); return realGetAll(...args); };

(async () => {
  const Finish = require(path.join(F.fnDir, '_charmNestFinish.js'));
  const FC = require(path.join(root, 'charm-nest-finish-core.js'));
  const O = require(path.join(root, 'charm-nest-orders.js')), Host = require(path.join(F.fnDir, '_charmNestFinishHost.js'));
  const RUN = 'run-2026-12-09', bulk = Array.from({ length: 400 }, (_, i) => ({ id: 'x' + i, d: 'M0 0 L10 10 L20 0 Z' }));
  F.seed('Charm_Nest_Sets/set-5', { setId: 'set-5', runId: RUN, sheetIds: ['sh-in'], day: '2026-12-08', seq: 5, bulk });
  F.seed('Charm_Nest_Sets/set-6', { setId: 'set-6', runId: RUN, sheetIds: ['someone-else'], day: '2026-12-08', seq: 6, bulk });

  /* 1. pathsOf: the set's sheetIds and day only, and the same paths as a whole read */
  const cases = [
    ['a set sheet the set lists is filed under its set, on the set\'s day', { id: 'sh-in', metal: 'gold', runId: RUN, setId: 'set-5', setSeq: 5, sheetIndex: 1, day: '2026-12-09' }],
    ['a sheet its set does not list is filed under its own day', { id: 'sh-out', metal: 'gold', runId: RUN, setId: 'set-6', setSeq: 6, sheetIndex: 1, day: '2026-12-09' }],
    ['a draft that names a set is filed under its own day', { id: 'd-1', metal: 'silver', runId: RUN, draft: true, setId: 'set-5', setSeq: 5, day: '2026-12-09' }],
    ['a set that is gone: its own day', { id: 'sh-gone', metal: 'gold', runId: RUN, setId: 'set-404', setSeq: 4, day: '2026-12-09' }]
  ];
  for (const [name, rec] of cases) {
    asked.length = 0;
    const p = await Finish.pathsOf({ db: F.db, rec, O, Host, FC });
    const setAsks = asked.filter(a => a.path.startsWith('Charm_Nest_Sets/'));
    const p0 = await Finish.pathsOf({ db: whole, rec, O, Host, FC });
    ok('1 · ' + name + ': the same paths as a whole read of the set', JSON.stringify(p) === JSON.stringify(p0), { p, p0 });
    ok('1 · ' + name + ': the set is asked for its sheetIds and day only', setAsks.length === 1 && JSON.stringify(setAsks[0].mask) === JSON.stringify(['sheetIds', 'day']), setAsks);
  }
  {
    const p = await Finish.pathsOf({ db: F.db, rec: cases[0][1], O, Host, FC });
    ok('1 · the listed set sheet is under the set\'s folder of the set\'s day', p.base.startsWith(O.setFolder('2026-12-08', 5) + '/') && p.day === '2026-12-08', p);
  }

  /* 2. afterNestMarks: the run's mode and status only, and the same marks as a whole read */
  F.seed('Charm_Nest_Runs/' + RUN, { runId: RUN, mode: 'auto', status: 'nesting', lines: Object.fromEntries(bulk.map(b => [b.id, b])), orders: bulk.map(b => b.id) });
  F.seed('Charm_Nest_Runs/run-manual', { runId: 'run-manual', mode: 'manual', status: 'nesting', lines: {} });
  F.seed('Charm_Nest_Runs/run-done', { runId: 'run-done', mode: 'auto', status: 'complete', lines: {} });
  const NP = require(path.join(root, 'charm-nest-nest-plan.js')), S = { settings: { maxFill: 0.8, clearancePt: 0, nospread: 'on' } };
  const charm = (id, order) => ({ id, order, poolId: id, name: id, areaPt2: 900, widthPt: 30, heightPt: 30 });
  for (const runId of [RUN, 'run-manual', 'run-done', 'run-none']) {
    const charms = [charm('6001_1_1', '6001'), charm('6002_1_1', '6002')];
    const rec = { id: 'sh-m', metal: 'gold', runId, draft: true, placements: [{ id: '6001_1_1' }], noRoomRun: [] };
    const sh = () => ({ sheetId: 'sh-m', metal: 'gold', runId, charms, placements: [{ id: '6001_1_1', x: 10, y: 10 }], rejects: ['6002_1_1'], verification: { ok: true }, topup: null, nestInitial: [] });
    const result = { endedBy: 'cap', density: 0.5, usablePt2: 20000, placedPt2: 10000, freePt2: 10000, trials: 3, rejects: ['6002_1_1'] };
    const X = db => ({ db, notes: [], rec, FC, NP, S, sheetId: 'sh-m' });
    asked.length = 0;
    let m = null, m0 = null, err = null;
    try { m = await Finish.afterNestMarks(X(F.db), sh(), result, charms, { FC, NP, rec, S }); } catch (e) { err = e; }
    const runAsks = asked.filter(a => a.path.startsWith('Charm_Nest_Runs/'));
    try { m0 = await Finish.afterNestMarks(X(whole), sh(), result, charms, { FC, NP, rec, S }); } catch (e) { err = err || e; }
    ok(`2 · ${runId}: the same marks as a whole read of the run`, !err && JSON.stringify(m) === JSON.stringify(m0), { err: err && String(err.stack || err).slice(0, 400), m, m0 });
    ok(`2 · ${runId}: the run is asked for its mode and status only`, runAsks.length === 1 && JSON.stringify(runAsks[0].mask) === JSON.stringify(['mode', 'status']), runAsks);
  }

  console.log(failed ? `FAIL finish-read-trim (${failed})` : 'PASS finish-read-trim');
  process.exit(failed ? 1 : 0);
})().catch(e => { console.log('FAIL ' + ((e && e.stack) || e)); process.exit(1); });
