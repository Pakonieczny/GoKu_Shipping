// NOBLOCK, ENGRAVEDMOVES, WANTWHOLE, RETAKE (11 Dec 2026). Offline: the in-memory cloud of _cloudFakes.cjs.
//   A Gold Filled draft stood still with 495 pieces waiting: the one order its nests tried had no room and, its engraving approved ("engraved"), was never moved on. And six pieces that fitted a set sheet were never
//   on it: an old ask for the sheet's picture, left on the writer's task by a merge, was answered in place of the nest.
//     node tests/charm-nest/no-block.cjs      (NODE_PATH=<deps>)
'use strict';
process.env.EDIT_PASSCODE = 'test-pass';
const path = require('path'), T0 = Date.UTC(2026, 11, 11, 15, 0, 0), F = require('./_cloudFakes.cjs')({ now: T0 });
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + (typeof detail === 'string' ? detail : JSON.stringify(detail)).slice(0, 900))); if (!cond) failed++; };
process.on('unhandledRejection', e => { ok('an unhandled rejection: ' + ((e && e.stack) || e), false); });
console.warn = () => {};
const lib = F.load('charmNestLibrary.js'), Finish = F.load('_charmNestFinish.js'), Ops = F.load('_charmNestFinishOps.js'), Lane = F.load('_charmNestFinishLane.js'), Nest = F.load('_charmNestNest.js'), Slot = F.load('_charmNestNestSlot.js');
const NP = require(path.join(__dirname, '../../charm-nest-nest-plan.js')), RUN = 'run-noblock', M = 60000;
const charm = (id, order, o = {}) => Object.assign({ id, poolId: id, order, name: 'Piece ' + id, hash: 'h' + id, sourceId: 'src-' + id, areaPt2: 600, widthPt: 30, heightPt: 25, metal: 'gold', orderDate: T0 - 86400e3, excluded: false }, o);
const pl = (id, x) => ({ id, cxPt: x, cyPt: 40, angle: 0, scale: 0.971, wPt: 30, hPt: 25 });
const OUT = { ai: { path: 'a.ai', url: 'u' }, preview: { path: 'p.png', url: 'u' } };
/** A sheet with the pieces placed / turned away / waiting, and its pool rows (state: what a piece's row says). */
function seedSheet(id, o, state = {}) {
  const placed = o.placed || [], rejects = o.rejects || [], wait = o.wait || [], all = placed.concat(rejects, wait, o.loose || []);
  const rec = Object.assign({ id, metal: 'gold', runId: RUN, page: 1, draft: true, setId: null, cardStartedAt: T0 - 180 * M, layoutRev: 3, contentRev: 3, verification: { ok: true }, status: 'partial', archived: false, endedBy: 'no-room', usablePt2: 20000, freePt2: 5000, density: 0.6,
    fileBase: 'GF_working_' + id, outputs: OUT, charms: all.map((c, i) => charm(c, c.split('_')[0], { orderDate: T0 - (500 - i) * 3600e3 })), poolIds: all, placements: placed.map((c, i) => pl(c, 40 + 40 * i)), rejects, feedWait: wait.length ? wait : null }, o.rec || {});
  // A shortcut needs the actual report of the saved layout.
  if (rec.outputs === OUT) {
    rec.outputs = { ...OUT, report:{path:id+'.json'} };
    F.blobs.set(id+'.json', {buf:Buffer.from(JSON.stringify({sheetId:id, placements:rec.placements.map(p=>({...p,hash:'h'+p.id}))}))});
  }
  F.seed('Charm_Nest_Sheets/' + id, rec);
  for (const c of all) F.seed('Charm_Pool/' + c, { poolId: c, state: state[c] || 'ready', sheetId: id, runId: RUN, material: 'gold', orderId: c.split('_')[0] });
  return rec;
}
const nestDoc = (id, rec, o = {}) => F.seed('Charm_Nest_Jobs/' + id, Object.assign({ id, kind: 'nest', cloud: true, sheetId: rec.id, runId: RUN, metal: rec.metal, status: 'done', state: 'done', auto: true, mode: 'auto', layoutBase: rec.layoutRev, contentBase: rec.contentRev,
  result: { placements: rec.placements.concat(o.more || []).filter(p => !(o.less || []).includes(p.id)), rejects: rec.rejects || [], feedWait: rec.feedWait || [], endedBy: 'no-room', usablePt2: 20000, freePt2: 5000, placedPt2: 12000, density: 0.6, trials: 1, appendOnly: true, verification: { ok: true } } }, o.job || {}));
function writerX(sheetId, task) {
  const nonce = 'n' + sheetId, calls = [];
  F.seed('Charm_Nest_Finish/' + sheetId, Object.assign({ sheetId, runId: RUN, nonce, state: 'running', heartbeat: true, startedAt: Date.now(), beatAt: Date.now() }, task));
  const X = { db: F.db, bucket: F.bucket, sheetId, notes: [], log: () => {}, live: () => {}, calls, task: Object.assign({ runId: RUN }, JSON.parse(JSON.stringify(task))), saveTask: async p => { Object.assign(X.task, p); }, read: b => lib.call(b, {}),
    call: async (b, u) => { calls.push(JSON.parse(JSON.stringify(b))); return lib.call(b, { unit: `finish|${sheetId}|${(X.task.job && X.task.job.jobId) || '-'}|${u}`, fence: { path: 'Charm_Nest_Finish/' + sheetId, nonce, runId: RUN } }); } };
  return X;
}
const sheetNow = id => F.doc('Charm_Nest_Sheets/' + id), jobsOf = id => F.list('Charm_Nest_Jobs').filter(j => j.sheetId === id);
const s8 = (id, n) => ({ job: { jobId: 'fin-' + id + '-' + n, step: 'S8', steps: [], nestJobId: 'nest-' + id, written: { layoutRev: sheetNow(id).layoutRev, contentRev: sheetNow(id).contentRev } } });

(async () => {
  F.seed('Charm_Nest_Open/drive', { mode: 'on', runMode: 'auto', cloudSteps: ['pull', 'claim', 'pool', 'plan', 'nest', 'files'], at: T0 - 3600e3 });
  F.seed('Charm_Nest_Open/run', { runId: RUN });
  F.seed('Charm_Nest_Runs/' + RUN, { runId: RUN, status: 'processed', step: 'complete', mode: 'auto', day: '2026-12-11', releasePolicy: 2, lines: {}, errors: [], startedAt: T0 - 240 * M });
  F.seed('Charm_Nest_Run_Carrier/' + RUN, { runId: RUN, carrier: { dev: 'cloud', by: 'Cloud', at: T0, since: T0 - 3600e3 } });

  /* ═══ 1 · ENGRAVEDMOVES ═══ */
  {
    const rec = seedSheet('gold1', { placed: ['11_1'], rejects: ['12_1'], wait: ['13_1', '14_1'], rec: { backPool: [{ poolId: '12_1', sheetId: 'gold1', text: 'ABC' }] } }, { '12_1': 'engraved' });
    seedSheet('gold2', { placed: ['21_1'], rec: { page: 2, cardStartedAt: T0 - 60 * M, endedBy: 'complete', status: 'complete', freePt2: 15000 } });
    F.seed('Charm_Pool_Back/' + require(path.join(__dirname, '../../charm-nest-engrave-faces.js')).recKey('12_1', 'back'), { poolId: '12_1', sheetId: 'gold1', text: 'ABC' });
    nestDoc('nest-gold1', rec);
    const X = writerX('gold1', s8('gold1', 1)); await Finish.STEP.S8(X);
    const a = sheetNow('gold1'), b = sheetNow('gold2');
    ok('1 · an approved ("engraved") piece with no room moves to the next draft', (F.doc('Charm_Pool/12_1') || {}).sheetId === 'gold2' && b.poolIds.includes('12_1') && !a.poolIds.includes('12_1'), { row: F.doc('Charm_Pool/12_1'), notes: X.notes, calls: X.calls.map(c => c.op) });
    ok('1 · it is still approved, and its engraving went with it', F.doc('Charm_Pool/12_1').state === 'engraved' && (b.backPool || []).some(x => x.poolId === '12_1' && x.text === 'ABC') && !(a.backPool || []).some(x => x.poolId === '12_1') && F.list('Charm_Pool_Back').some(x => x.poolId === '12_1' && x.sheetId === 'gold2'), { b: b.backPool, backs: F.list('Charm_Pool_Back') });
    ok('1 · the draft it left is asked its next nest, at new revisions; the charms already placed did not move', jobsOf('gold1').some(j => j.status === 'queued' && j.layoutBase === a.layoutRev) && a.layoutRev > 3 && JSON.stringify(a.placements) === JSON.stringify(rec.placements), jobsOf('gold1').map(j => [j.status, j.layoutBase]));
  }
  /* ═══ 2 · what must still never move, and NOBLOCK ═══ */
  for (const [i, st] of ['committed', 'labelled'].entries()) {
    const id = 'made' + i, p = k => `3${i}${k}_1`, rec = seedSheet(id, { placed: [p(1)], rejects: [p(2)], wait: [p(3), p(4)], rec: { page: 5 + i } }, { [p(2)]: st });
    nestDoc('nest-' + id, rec, { job: { inputKey: 'x' } });
    const X = writerX(id, s8(id, 1)); await Finish.STEP.S8(X); const a = sheetNow(id);
    ok(`2 · a ${st} piece still never moves`, (F.doc('Charm_Pool/' + p(2)) || {}).sheetId === id && a.poolIds.includes(p(2)), F.doc('Charm_Pool/' + p(2)));
    ok(`2 · NOBLOCK: it goes last in line and the next nest is a new one, though nothing on the sheet changed`, JSON.stringify(a.feedLast) === JSON.stringify([p(2)]) && a.layoutRev === 3 && a.contentRev === 3 && jobsOf(id).filter(j => j.status === 'queued').length === 1, { feedLast: a.feedLast, jobs: jobsOf(id).map(j => [j.id || j._id, j.status]), notes: X.notes });
    const X2 = writerX(id, s8(id, 2)); await Finish.STEP.S8(X2);
    ok(`2 · the same again changes nothing and asks no other nest (no loop)`, jobsOf(id).filter(j => j.status === 'queued').length === 1 && !X2.calls.some(c => c.op === 'putSheet'), X2.calls.map(c => c.op));
  }
  {
    // the line: the order put last is tried only when no other waits
    const ids = ['41_1', '42_1', '42_2', '43_1', '44_1'], rec = { metal: 'gold', runId: RUN, charms: ids.map((c, i) => charm(c, c.split('_')[0], { orderDate: T0 - (100 - i) * 3600e3 })), feedLast: ['41_1', '42_2'] };
    const last = Slot.lastOrders(rec); ok('2 · NOBLOCK: an order is last whole (both pieces of a pair), and a sheet with none has none', last.has('41') && last.has('42') && last.size === 2 && Slot.lastOrders({ charms: rec.charms }).size === 0, [...last]);
    const k0 = Nest.inputKeyOf.toString().includes('feedLast'); ok('2 · the nest\'s key reads who is last in line', k0);
    const isLast = c => (last.has(c.order) ? 1 : 0), env = { settings: {}, carefulNest: () => true }, plain = NP.turnOrder({ metal: 'gold' }, rec.charms, env), turn = (a, b) => isLast(a) - isLast(b) || plain(a, b);
    ok('2 · the others come first, oldest first; the last ones follow', rec.charms.slice().sort(turn).map(c => c.id).join() === '43_1,44_1,41_1,42_1,42_2', rec.charms.slice().sort(turn).map(c => c.id));
  }
  /* ═══ 3 · WANTWHOLE ═══ */
  {
    seedSheet('want1', { placed: ['51_1'], loose: ['52_1'] });
    F.seed('Charm_Nest_Finish/want1', { sheetId: 'want1', runId: RUN, state: 'done', want: { reason: 'picture', picture: 111, nestJobId: null, at: 1 }, lastDone: { nestJobId: 'nest-old', at: 1 } });
    await Ops.startWriter(F.db, 'want1', { runId: RUN, nestJobId: 'nest-want1', reason: 'nest' });
    let w = F.doc('Charm_Nest_Finish/want1').want; ok('3 · a nest that ends asks its writer for the nest, the old picture ask gone', w.nestJobId === 'nest-want1' && !w.picture, w);
    F.seed('Charm_Nest_Finish/want2', { sheetId: 'want2', runId: RUN, state: 'done', want: { reason: 'picture', picture: 111, retake: true, nestJobId: null, at: 1 } }); seedSheet('want2', { placed: ['53_1'] });
    await lib.call({ op: 'finishSheet', id: 'want2', reason: 'owed' }, { unit: 't|want2' });
    w = F.doc('Charm_Nest_Finish/want2').want; ok('3 · nor does an ask for its files keep an old picture or retake mark', w.reason === 'owed' && !w.picture && !w.retake, w);
    await lib.call({ op: 'finishSheet', id: 'want2', reason: 'picture', picture: true }, { unit: 't|want2b' });
    w = F.doc('Charm_Nest_Finish/want2').want; ok('3 · an ask for the picture alone still asks for it', w.picture > 0 && !w.nestJobId, w);
    // a task that already carries the old mark (54 sheets do today): the nest is taken, not the picture
    const rec = seedSheet('want3', { placed: ['54_1'], rejects: ['55_1'] }); nestDoc('nest-want3', rec);
    const X = writerX('want3', { want: { reason: 'nest', picture: 111, nestJobId: 'nest-want3', at: Date.now() }, lastDone: { nestJobId: 'nest-old', at: 1 } });
    let r = null, e = null; try { r = await Finish.STEP.S0(X); } catch (x) { e = x; }
    ok('3 · a nest is taken even where an old picture ask is still on the task', r === 'S8' && X.task.job && X.task.job.nestJobId === 'nest-want3', { r, e: e && e.message });
  }
  /* ═══ 4 · RETAKE: what the lane asks again, and what it never does ═══ */
  {
    const asks = async (rec, t) => { F.seed('Charm_Nest_Finish/' + rec.id, Object.assign({ sheetId: rec.id, runId: RUN, state: 'done' }, t)); const calls = []; await Lane.driveUnit({ db: F.db, runId: RUN, sheets: [sheetNow(rec.id)], call: async (b, u) => { calls.push(b); return { ok: true, status: 200 }; }, log: () => {} }); return calls; };
    const nj = id => ({ nestJob: { id: 'nest-' + id, status: 'nested' }, filesOwed: null });
    const PIC = { outcome: 'skipped', why: 'its picture was drawn again: its shipped pieces are marked; its files were not touched', forNest: true }, OLD = { outcome: 'skipped', why: 'No new nest and no piece added', forNest: false };
    const set = { draft: false, setId: 'set-x', releaseFull: true };
    let rec = seedSheet('six', { placed: ['61_1'], loose: ['62_1', '62_2'], rec: Object.assign({}, set, nj('six')) }); nestDoc('nest-six', rec, { more: [pl('62_1', 200), pl('62_2', 240)] });
    const t6 = { lastDone: Object.assign({ nestJobId: 'nest-six', at: Date.now() - 600 * M }, PIC) };
    let c = await asks(rec, t6); ok('4 · Sheet-6: a layout made and never written is taken again', c.length === 1 && c[0].op === 'finishSheet' && c[0].retake === true && c[0].nestJobId === 'nest-six', c);
    c = await asks(rec, { lastDone: Object.assign({}, t6.lastDone, { outcome: 'done', why: 'written' }) }); ok('4 · once written it is not asked again', !c.length, c);
    rec = seedSheet('five', { placed: ['63_1', '64_1'], loose: ['63_2'], rec: Object.assign({}, set, nj('five')) }); nestDoc('nest-five', rec, { less: ['63_1'] });
    c = await asks(rec, { lastDone: Object.assign({ nestJobId: 'nest-five', at: Date.now() - 600 * M }, PIC) }); ok('4 · Dec 5: a layout that would take a placed charm off the sheet is NEVER taken again', !c.length, c);
    rec = seedSheet('mv', { placed: ['65_1'], loose: ['66_1'], rec: Object.assign({}, set, nj('mv')) }); nestDoc('nest-mv', rec, { more: [pl('66_1', 200)], job: { contentBase: 2 } });
    c = await asks(rec, { lastDone: Object.assign({ nestJobId: 'nest-mv', at: 1 }, PIC) }); ok('4 · nor one made before the sheet changed', !c.length, c);
    rec = seedSheet('jamdraft', { placed: ['71_1'], rejects: ['72_1'], wait: ['73_1'], rec: nj('jamdraft') }, { '72_1': 'engraved' }); nestDoc('nest-jamdraft', rec);
    c = await asks(rec, { lastDone: Object.assign({ nestJobId: 'nest-jamdraft', at: Date.now() - 6 * M }, OLD) }); ok('4 · a jammed gold draft is taken again after five minutes', c.length === 1 && c[0].retake === true && c[0].nestJobId === 'nest-jamdraft', c);
    c = await asks(rec, { lastDone: Object.assign({ nestJobId: 'nest-jamdraft', at: Date.now() - 4 * M }, OLD) }); ok('4 · at most every five minutes', !c.length, c);
    for (const [why, o] of [['full', { releaseFull: true }], ['in a set', { draft: false, setId: 's' }], ['cut', { laserDoneAt: 5 }], ['stopped by a person', { endedBy: 'stopped' }], ['Rose Gold', { metal: 'rose' }], ['with nothing waiting behind', { feedWait: null }]]) {
      F.seed('Charm_Nest_Sheets/jamdraft', Object.assign({}, rec, o)); c = await asks(rec, { lastDone: Object.assign({ nestJobId: 'nest-jamdraft', at: 1 }, OLD) }); ok(`4 · a sheet ${why} is left alone`, !c.length, c); }
    F.seed('Charm_Nest_Sheets/jamdraft', rec);
    // … and all the way: today's jammed draft, from the lane's ask to the next nest
    seedSheet('jamdraft2', { placed: ['81_1'], rec: { page: 9, cardStartedAt: T0 - 10 * M, status: 'complete', endedBy: 'complete', freePt2: 15000 } });
    const at = Date.now() - 60 * M, X = writerX('jamdraft', { want: { reason: 'nest', retake: true, nestJobId: 'nest-jamdraft', at: Date.now() }, lastDone: Object.assign({ nestJobId: 'nest-jamdraft', at }, OLD) });
    const r0 = await Finish.STEP.S0(X); await Finish.STEP.S8(X); const a = sheetNow('jamdraft');
    ok('4 · end to end: the blocker leaves, and the order behind it gets its nest', r0 === 'S8' && F.doc('Charm_Pool/72_1').sheetId !== 'jamdraft' && (a.feedWait || []).join() === '73_1' && jobsOf('jamdraft').some(j => j.status === 'queued' && j.layoutBase === a.layoutRev && j.contentBase === a.contentRev), { r0, row: F.doc('Charm_Pool/72_1'), notes: X.notes, jobs: jobsOf('jamdraft').map(j => [j.status, j.layoutBase, a.layoutRev]) });
    X.task.want = { reason: 'nest', retake: true, nestJobId: 'nest-jamdraft', at }; X.task.lastDone = { nestJobId: 'nest-jamdraft', at: Date.now() }; X.task.job = null; let w = null; try { w = await Finish.STEP.S0(X); } catch (e) { w = e.kind; }
    ok('4 · a retake already answered is spent', w === 'skipped' || w === 'S1' && !(X.nest), { w, nest: X.nest });
  }
  // A released sheet can be edited after its last nest became stale.
  // Both an explicit request and an owed-files retry must use the saved layout.
  for (const [i, [summary, status, named, expected]] of [
    ['stale','stale',false,'S1'], ['stale','stale',true,'S1'], ['running','stale',false,'S1'],
    ['stale','running',false,'waiting'], ['queued','queued',false,'waiting'],
    ['running','running',true,'waiting'], ['running','unknown',false,'waiting']
  ].entries()) {
    const id = 'retry' + i, jobId = 'nest-' + id;
    const rec = seedSheet(id, { placed:['81_1'], rec:{ draft:false, releaseFull:true, setId:'set-y', filesOwed:T0,
      outputs:{...OUT,report:{path:id+'.json'}}, nestJob:{id:jobId,status:summary} } });
    await F.bucket.file(id+'.json').save(Buffer.from(JSON.stringify({placements:[{...rec.placements[0],scale:0.97096}]})));
    nestDoc(jobId,rec,{ job:{status,state:status}, more:[pl('82_1',200)] });
    const X = writerX(id,{want:{reason:'owed',nestJobId:named?jobId:null,at:T0}});
    let result;
    try { result = await Finish.STEP.S0(X); } catch(e) { if(e.kind!=='waiting')throw e; result=e.kind; }
    ok('5 · '+summary+'/'+status+' '+(named?'named':'owed')+' → '+expected,result===expected,result);
    if(expected==='S1')ok('5 · stale results ignored, current drawing claimed',!X.nest && !!sheetNow(id).filesJob && !X.task.job.nestJobId);
    else ok('5 · active job still holds the sheet',!sheetNow(id).filesJob);
  }
  console.log(failed ? `FAIL no-block: ${failed}` : 'PASS no-block'); process.exit(failed ? 1 : 0);
})().catch(e => { console.log('FAIL no-block: ' + ((e && e.stack) || e)); process.exit(1); });
