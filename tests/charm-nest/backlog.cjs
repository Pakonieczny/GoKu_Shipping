// BACKLOG (11 Dec 2026, Paul: "start nesting all the backlog immediately and quickly"): a Gold Filled / Sterling Silver draft with a long line seats many orders in ONE nest, one order after another, the
// oldest first, each whole, beside the pieces on the sheet, which never move for it. The REAL nestStart, prepare, search and pick, on the shop's own charm silhouettes (cloud-nest-quality.cjs's world):
// the same line nested the old way (one order a nest) and the new way, compared.
//   NODE_PATH=<deps> node tests/charm-nest/backlog.cjs        (BL_QUICK=1: without the long comparison)
'use strict';
const path = require('path'), Module = require('module');
process.env.EDIT_PASSCODE = 'test-pass';
const F = require('./_cloudFakes.cjs')({ now: Date.now(), clock: false });
const L = require('./pocket-fill-lib.cjs'), FL = require('./nest-front-lib.cjs'), S = L.solverOf(L.REPO);
const log0 = console.log.bind(console); console.log = () => {}; console.warn = () => {};
let failed = 0; const ok = (n, c, d) => { log0((c ? 'OK   ' : 'FAIL ') + n + (c || d === undefined ? '' : ' :: ' + JSON.stringify(d).slice(0, 900))); if (!c) failed++; };

// the cloud makes each piece again from its master file: here from the shop's own library silhouettes (the solver's PROBES), the record's manual mark read by the REAL manualOf
const realPieces = require(path.join(F.fnDir, '_charmNestNestPieces.js')), SHAPES = new Map(), prevLoad = Module._load;
Module._load = function (req, parent, ...rest) {
  if (req === './_charmNestNestPieces' && parent && /_charmNestNestSlot\.js$/.test(parent.filename || '')) return Object.assign({}, realPieces, { create: () => ({
    rebuild: async (rec, rows) => ({ missing: [], charms: (rec.charms || []).filter(rc => rc && !rc.excluded).map(rc => { const pool = rows.get(String(rc.poolId)) || {}, man = realPieces.manualOf(rc), sh = SHAPES.get(rc.id);
      return Object.assign({ id: String(rc.id), name: rc.name, sku: pool.sku || null, order: String(pool.orderId || rc.id), orderDate: +pool.orderDate || 0, arrivedAt: 0, poolId: String(rc.poolId), metal: rec.metal, excluded: false, pinned: null,
        w: sh.w, h: sh.h, scale: sh.scale, bits: sh.bits, areaPt2: sh.areaPt2, widthPt: sh.widthPt, heightPt: sh.heightPt, hash: rc.hash, orderInfo: { receiptId: pool.orderId } }, man ? { manual: man } : {}); }) }) }) });
  return prevLoad.call(this, req, parent, ...rest);
};
const lib = F.load('charmNestLibrary.js'), Nest = F.load('_charmNestNest.js'), Slot = F.load('_charmNestNestSlot.js'), Lease = F.load('_charmNestLease.js');

/* ── the world ── */
const R = 'run-2026-11-21-nq';
/** `n` charms of the shop's library, enlarged by `f`, in orders of 1 to 4 pieces, oldest first (seeded). */
function makePieces(n, f, seed) {
  const r = L.rng(seed || 7), sizes = [1, 2, 1, 3, 1, 2, 4, 1, 2, 1, 3, 2, 1, 1, 2, 3, 1, 2, 1, 4], out = []; let o = 0;
  while (out.length < n) { const k = Math.min(sizes[o % sizes.length], n - out.length); for (let j = 0; j < k; j++) { const idx = Math.floor(r() * S.PROBES.length), id = 'c' + out.length; out.push({ id, order: String(4200000000 + o), date: Date.UTC(2026, 10, 1) + o * 3600e3, shape: L.charm(S, id, idx, f, null, 0) }); } o++; }
  return out;
}
function seedWorld(metal, pieces, o = {}) {
  F.reset();
  F.seed('Charm_Nest_Open/drive', { mode: 'on', runMode: 'auto', cloudSteps: ['nest', 'files'], flippedAt: Date.now() - 3600e3 }); if (lib._driveForget) lib._driveForget();
  F.seed('Charm_Nest_Runs/' + R, { runId: R, status: 'running', step: 'nest', mode: 'auto', day: '2026-11-21', sheets: {}, holds: {}, errors: [], orders: [] });
  F.seed('Charm_Nest_Run_Carrier/' + R, { runId: R, carrier: { dev: 'cloud', by: 'Cloud', at: Date.now(), since: Date.now() - 3600e3 } });
  if (o.budgetS) F.seed('Charm_Nest_Shared/sorter-settings', { f: { budgetS: { j: JSON.stringify(o.budgetS) } } });
  SHAPES.clear(); const pools = [];
  for (const p of pieces) { SHAPES.set(p.id, p.shape); p.poolId = `${p.order}_${p.order}1_${p.id}`; pools.push(p.poolId); F.seed('Charm_Pool/' + p.poolId, { poolId: p.poolId, runId: R, orderId: p.order, orderDate: p.date, state: 'placed', sku: 'T_' + p.id }); }
  const SH = metal + '-s19-nq';
  F.seed('Charm_Nest_Sheets/' + SH, Object.assign({ id: SH, runId: R, metal, draft: true, fileBase: metal.toUpperCase() + '_NQ_Sheet-19', status: 'ready', layoutRev: 1, contentRev: 1, poolIds: pools, placements: [],
    charms: pieces.map(p => ({ id: p.id, poolId: p.poolId, hash: 'h' + p.id, name: p.id, areaPt2: p.shape.areaPt2, widthPt: p.shape.widthPt, heightPt: p.shape.heightPt, excluded: false })) }, o.rec || {}));
  return SH;
}
const rec = SH => F.doc('Charm_Nest_Sheets/' + SH), put = (SH, patch) => F.seed('Charm_Nest_Sheets/' + SH, Object.assign({}, rec(SH), patch));
const owed = SH => Nest.owedNest(rec(SH), F.doc('Charm_Nest_Runs/' + R), Date.now()).owed;
/** The REAL prepare (slot 0) of the nest nestStart would ask now. */
async function prepared(SH, mode) {
  const r = Object.assign({ id: SH }, rec(SH)), S0 = await Nest.readSettings(F.db), plate = Nest.plateOf(r, S0, null, await Nest.readPolicy(F.db));
  const job = { id: 'nest-nq-' + mode + '-' + r.layoutRev, sheetId: SH, layoutBase: +r.layoutRev || 0, contentBase: +r.contentRev || 0, inputKey: Nest.inputKeyOf(r, await Nest.poolRowsOf(F.db, r), S0, plate, mode), mode, seed: 7 };
  return Slot.prepare({ db: F.db, bucket: F.bucket, job, log: () => {}, tick: async () => {}, stop: false });
}
/** One REAL cloud nest of the sheet, nestStart to the pick, the slots run one after another in this process through their real leases. → the job */
async function cloudNest(SH, fresh) {
  const st = await Nest.start({ db: F.db, FV: F.FieldValue, PREFIX: '', MARKED: true, driveMode: async () => 'on' }, { sheetId: SH, fresh: !!fresh, auto: !fresh, why: fresh ? 'Nest' : 'Nest the rest' });
  if (!st.ok || !st.created) throw new Error('nestStart: ' + JSON.stringify(st));
  const jobId = st.jobId, queue = [], dispatch = async i => ({ nonce: (await Lease.dispatch(F.db, Nest.slotRef(F.db, jobId, i), 'test', { heartbeat: true })).nonce, jobId, slot: i });
  queue.push(await dispatch(0));
  for (let g = 0; queue.length && g < 40; g++) {
    const k = queue.shift(), out = await Slot.run({ db: F.db, FV: F.FieldValue, bucket: F.bucket, nonce: k.nonce, jobId, slot: k.slot, log: () => {}, kickSlot: x => queue.push(x), kickDriver: () => {} });
    if (out && out.prepared && out.searchLater) queue.push(await dispatch(0));
  }
  const j = F.doc('Charm_Nest_Jobs/' + jobId); if (j.status !== 'done') throw new Error(`job ${j.status}: ${j.error || ''}`);
  return j;
}
const FC = require(path.join(L.REPO, 'charm-nest-finish-core.js')), NP = require(path.join(L.REPO, 'charm-nest-nest-plan.js'));
const B0 = Object.assign({}, Slot.BACKLOG), backlog = o => Object.assign(Slot.BACKLOG, B0, o || {}), OLD = { orders: 1e9 };
/** The sheet writer, as far as the line goes: the layout onto the record, what was turned away gone to another sheet, the rest of the line, the run of orders with no room. */
function write(SH, j) {
  const r = rec(SH), res = j.result, gone = new Set((res.rejects || []).map(String)), pools = id => F.doc('Charm_Pool/' + (r.charms.find(c => c.id === id) || {}).poolId) || {};
  const run = FC.noRoomRunOf({ placements: res.placements, rejects: res.rejects }, Object.assign({}, res, { usablePt2: 1e9 }), r.placements || [], r.charms.map(c => ({ id: c.id, order: String(pools(c.id).orderId), areaPt2: 1 })), r.noRoomRun, { orderKey: NP.orderKey });
  put(SH, { charms: r.charms.filter(c => !gone.has(c.id)), poolIds: r.charms.filter(c => !gone.has(c.id)).map(c => c.poolId), placements: res.placements.map(p => Object.assign({}, p, { scale: 0.971 })), rejects: [], feedWait: res.feedWait.length ? res.feedWait : null, noRoomRun: run.length ? run : null,
    layoutRev: (+r.layoutRev || 0) + 1, contentRev: (+r.contentRev || 0) + (gone.size ? 1 : 0), nestJob: Object.assign({}, r.nestJob, { status: 'applied' }) });
  return { gone: [...gone], run };
}
const orderOf = pieces => { const m = new Map(pieces.map(p => [p.id, p.order])); return id => m.get(id); };
/** The whole line of a sheet, nest after nest, until no piece waits or the sheet is full (five orders in a row with no room). */
async function drain(SH, pieces) {
  const ord = orderOf(pieces), out = { nests: 0, away: [], moved: 0, bad: [], split: [] }; let wait = true;
  while (wait && out.nests < 80) {
    const before = rec(SH).placements || [], j = await cloudNest(SH, false), res = j.result; out.nests++;
    if (!res.verification || !res.verification.ok) out.bad.push(res.verification);
    const at = new Map(res.placements.map(p => [p.id, p])); for (const p of before) { const q = at.get(p.id); if (!q) out.bad.push('lost ' + p.id); else if (Math.abs(q.cxPt - p.cxPt) > 1e-6 || Math.abs(q.cyPt - p.cyPt) > 1e-6) out.moved++; }
    const seen = new Set([...res.placements.map(p => p.id), ...res.rejects, ...res.feedWait]); if (seen.size !== res.placements.length + res.rejects.length + res.feedWait.length) out.bad.push('a piece in two places');
    for (const c of rec(SH).charms) if (!seen.has(c.id)) out.bad.push('forgotten ' + c.id);
    const w = write(SH, j); out.away.push(...w.gone); out.run = w.run; wait = !!(rec(SH).feedWait || []).length && w.run.length < FC.FULL_AFTER_ORDERS;
    const on = new Set(res.placements.map(p => p.id)); for (const o of new Set(pieces.map(p => p.order))) { const ps = pieces.filter(p => p.order === o), n = ps.filter(p => on.has(p.id)).length; if (n && n !== ps.length) out.split.push(o); }
  }
  out.placed = rec(SH).placements.map(p => p.id); out.orders = [...new Set(out.placed.map(ord))].sort(); out.waiting = (rec(SH).feedWait || []).length; out.area = Math.round(out.placed.reduce((n, id) => n + SHAPES.get(id).areaPt2, 0));
  return out;
}
(async () => {
  for (const [name, n, f, seed] of process.env.BL_QUICK ? [] : [['a line that all fits', 30, 1, 7], ['a line longer than the sheet, the pieces big', 60, 1.6, 11]]) {
    const pieces = makePieces(n, f, seed), world = () => seedWorld('gold', pieces, { budgetS: 60 });
    backlog(OLD); let t = Date.now(), SH = world(); const was = await drain(SH, pieces), tw = Math.round((Date.now() - t) / 1000);
    backlog({ ms: 10 * 60000 }); t = Date.now(); SH = world(); const now = await drain(SH, pieces), tn = Math.round((Date.now() - t) / 1000);
    log0(`     ${name}: one order a nest: ${was.nests} nests, ${was.placed.length} placed, ${was.away.length} turned away, area ${was.area}, ${tw} s · backlog: ${now.nests} nests, ${now.placed.length} placed, ${now.away.length} turned away, area ${now.area}, ${tn} s`);
    ok(`1 · ${name}: far fewer nests`, now.nests * 3 <= was.nests, { was: was.nests, now: now.nests });
    ok(`1 · ${name}: every layout passes the check, no piece lost, forgotten or in two places`, !now.bad.length && !was.bad.length, { now: now.bad, was: was.bad });
    ok(`1 · ${name}: the sheet is as full as it was one order at a time (within 3 %)`, now.area >= was.area * 0.97, { was: was.area, now: now.area });
    ok(`1 · ${name}: no order is split`, !now.split.length, now.split);
  }
  {
    // a checkpoint, the clock, a person's Stop, and who is in line
    const pieces = makePieces(24, 1, 5), ord = orderOf(pieces); backlog(); let SH = seedWorld('gold', pieces);
    const p = await prepared(SH, 'auto'), units = p.input.seq.units, orders = units.map(u => ord(u[0]));
    ok('2 · the oldest orders first, each whole, one slot', p.n === 1 && orders.join() === [...new Set(pieces.map(x => x.order))].slice(0, orders.length).join() && units.every(u => u.length === pieces.filter(x => x.order === ord(u[0])).length) && new Set(units.flat()).size === units.flat().length, { n: p.n, orders });
    backlog({ ms: 1 }); let j = await cloudNest(SH, false);
    ok('2 · out of time: the order under way is kept, the others wait for the next nest (none is turned away)', j.result.placements.length === units[0].length && !j.result.rejects.length && j.result.feedWait.length === pieces.length - units[0].length, { placed: j.result.placements.length, rejects: j.result.rejects, wait: j.result.feedWait.length });
    backlog({ pieces: 6 }); SH = seedWorld('gold', pieces); const p6 = await prepared(SH, 'auto');
    ok('2 · at most so many pieces a nest, whole orders', p6.input.seq.units.flat().length <= 6 && p6.feedWait.length === 24 - p6.input.seq.units.flat().length, p6.input.seq.units);
    backlog(); SH = seedWorld('gold', pieces); const lastOrder = pieces[0].order; put(SH, { feedLast: pieces.filter(x => x.order === lastOrder).map(x => x.id), contentRev: 2, charms: rec(SH).charms.map(c => Object.assign({}, c, { order: ord(c.id) })) });
    const pl = await prepared(SH, 'auto'); ok('2 · NOBLOCK: an order that could not move on is tried last', ord(pl.input.seq.units[pl.input.seq.units.length - 1][0]) === lastOrder && ord(pl.input.seq.units[0][0]) !== lastOrder, pl.input.seq.units.map(u => ord(u[0])));
    for (const [why, patch, metal] of [['a released sheet', { releaseFull: true }], ['a sheet of a set', { draft: false, setId: 's1' }], ['an approved sheet', { approvedAt: 5 }], ['a 10K sheet', {}, 'gold10k'], ['a Rose Gold sheet', {}, 'rose']]) {
      const S2 = seedWorld(metal || 'gold', pieces, { rec: patch }); let q = null; try { q = await prepared(S2, 'auto'); } catch (e) { q = { error: e.message }; }
      ok(`2 · ${why} is nested as before`, !!q && !(q.input && q.input.seq), q && q.input && q.input.seq);
    }
    {
      // a draft that promised its charms stay (appendOnly: every draft the line moved on to) takes the line too, and moves none of them
      const PA = makePieces(14, 1, 3), A = seedWorld('gold', PA); backlog({ ms: 10 * 60000, pieces: 5 }); write(A, await cloudNest(A, false)); put(A, { appendOnly: true, intakeAppend: true }); const was = rec(A).placements.length;
      const pa = await prepared(A, 'auto'); ok('2 · a draft that promised its charms stay takes a long line too, and never makes room by moving one', !!pa.input.seq && Slot.unpackJob(pa.input.job).unjam === false, pa.input && pa.input.seq);
      backlog({ ms: 10 * 60000 }); const da = await drain(A, PA); ok('2 · ... and every charm on it stays where it was, the rest seated, every layout passes the check', was > 0 && da.placed.length === 14 && !da.moved && !da.bad.length && !da.split.length && da.nests === 1, { was, placed: da.placed.length, moved: da.moved, bad: da.bad, nests: da.nests });
      backlog();
    }
    SH = seedWorld('gold', makePieces(3, 1, 5)); const few = await prepared(SH, 'auto'); ok('2 · a short line (two orders) is nested one order at a time, as before', !few.input.seq, few.input.seq);
    SH = seedWorld('gold', pieces); const fr = await prepared(SH, 'fresh'); ok("2 · a person's Nest is as before", !fr.input.seq);
  }
  {
    // taken up again after the slot was cut off: it goes on where it was
    const pieces = makePieces(16, 1, 9), SH = seedWorld('gold', pieces); backlog();
    const st = await Nest.start({ db: F.db, FV: F.FieldValue, PREFIX: '', MARKED: true, driveMode: async () => 'on' }, { sheetId: SH, auto: true, why: 'x' }), jobId = st.jobId, sref = Nest.slotRef(F.db, jobId, 0);
    const solve0 = S.solve, NS = require(path.join(F.fnDir, '_charmNestSolver.js')), real = NS.solve; let k = 0, hold = null;
    NS.solve = async (...a) => { if (++k === 4) throw new Error('the function died'); return real(...a); };
    const run = async () => Slot.run({ db: F.db, FV: F.FieldValue, bucket: F.bucket, nonce: (await Lease.dispatch(F.db, sref, 'test', { heartbeat: true })).nonce, jobId, slot: 0, log: () => {}, kickSlot: () => {}, kickDriver: () => {} });
    try { await run(); } catch (_) { /* it died */ }
    const snap = F.doc('Charm_Nest_Jobs/' + jobId), sl = (await sref.get()).data() || {}, part = JSON.parse(sl.bestJson || '{}'); hold = (part.placements || []).length;
    NS.solve = real;
    const r0 = snap.result || {};
    ok('3 · a search that breaks ends the nest with what it seated; the other orders wait for the next nest, none is turned away', snap.status === 'done' && hold > 0 && r0.placements.length === hold && !r0.rejects.length && r0.feedWait.length === 16 - hold, { status: snap.status, hold, err: snap.error });
    F.seed('Charm_Nest_Jobs/' + jobId, Object.assign({}, snap, { status: 'running', state: 'running', result: null, picking: null, error: null, finishedMs: null })); await sref.set({ final: null }, { merge: true });
    let j = null; try { await run(); } catch (e) { hold = 'again: ' + e.message; } j = F.doc('Charm_Nest_Jobs/' + jobId);
    const at = new Map(((j.result || {}).placements || []).map(p => [p.id, p]));
    ok('3 · a nest cut off is taken up again where it was: what it had seated stays, the rest is seated', j.status === 'done' && hold > 0 && (part.placements || []).every(p => at.has(p.id) && Math.abs(at.get(p.id).cxPt - p.cxPt) < 1e-6) && j.result.placements.length === 16 && !j.result.rejects.length, { status: j.status, hold, placed: j.result && j.result.placements.length, err: j.error });
  }
  {
    // the count of orders with no room
    const items = ['a', 'b', 'c', 'd', 'e', 'f'].map(x => ({ id: x, order: x, areaPt2: 1 })), run = (rej, early, prev, seated) => FC.noRoomRunOf({ placements: seated ? [{ id: 'z' }] : [], rejects: rej }, { usablePt2: 1e9, endedBy: 'no-room', missedEarly: early }, [], items, prev, { orderKey: NP.orderKey });
    ok('4 · orders turned away before a later one was seated are not "in a row"', run(['a', 'b', 'c', 'd', 'e'], ['a', 'b', 'c', 'd'], [], true).join() === 'e' && run(['a', 'b'], [], ['c'], false).join() === 'c,a,b' && run(['a', 'b', 'c', 'd', 'e'], [], [], true).length === 5);
  }
  log0(failed ? `FAIL backlog (${failed})` : 'PASS backlog'); process.exit(failed ? 1 : 0);
})().catch(e => { log0('FAIL backlog: ' + (e && e.stack || e)); process.exit(1); });
