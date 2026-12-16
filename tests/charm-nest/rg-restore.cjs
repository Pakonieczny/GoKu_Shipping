// A historical nest spans a recorded RG cut and two separately reserved drafts.
// The offline driver must refuse every attempt to combine them or rewind the cut.
'use strict';
process.env.EDIT_PASSCODE = 'test-pass';
const fs = require('fs'), path = require('path');
const T0 = Date.UTC(2026, 10, 23, 4, 30, 0);
const F = require('./_cloudFakes.cjs')({ now: T0 });
const log0 = console.log.bind(console); console.log = () => {}; console.warn = () => {}; console.error = () => {};
let failed = 0;
const ok = (name, cond, detail) => { log0((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 1500))); if (!cond) failed++; };
const lib = F.load('charmNestLibrary.js'), Drive = F.load('_charmNestDrive.js'), Lease = F.load('_charmNestLease.js'), Unit = F.load('_charmNestCmdUnit.js');
const FX = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'rg-restore.json'), 'utf8'));
const R = FX.runId, S = FX.sheetId, D = FX.draftId, T = FX.targetId, JOB = FX.jobId, STOCK = FX.stockId, SET = FX.setId, DEV = 'd0paulk0001', CV = 'cloud14-20261122';
const BULL = '4239845119_5302267849_1';
const clone = o => JSON.parse(JSON.stringify(o));
const P = async body => { const r = await lib.handler({ httpMethod: 'POST', headers: { 'x-edit-passcode': 'test-pass' }, body: JSON.stringify(body) }); let o = {}; try { o = JSON.parse(r.body || '{}'); } catch (_) {} return Object.assign({}, o, { http: r.statusCode }); };
const sheet = id => F.doc('Charm_Nest_Sheets/' + id), stock = () => F.doc('Charm_Nest_Rose_Stock/' + STOCK), rem = rev => F.doc(`Charm_Nest_Remnants/${STOCK}-${rev}`), pool = id => F.doc('Charm_Pool/' + id);
const cutDoc = id => F.doc(`Charm_Nest_Rose_Stock/${STOCK}/cuts/${id}`);
const active = r => ((r && r.charms) || []).filter(c => c && !c.excluded);
const NESTP = new Map(FX.job.result.placements.map(p => [p.id, p]));
const CUT1 = FX.cuts.find(c => +c.revision === 1), CUT2 = FX.cuts.find(c => +c.revision === 2);
const D_PLACED = active(FX.sheets[D]).filter(c => NESTP.has(c.id)), D_REST = active(FX.sheets[D]).filter(c => !NESTP.has(c.id));

function seed(o = {}) {
  F.reset(); F.clock.set(T0);
  F.seed('Charm_Nest_Open/drive', { mode: 'on', runMode: FX.runMode || 'auto', cloudSteps: o.steps || FX.cloudSteps.filter(s => s === 'nest' || /^cmd:/.test(s)), flippedAt: T0 - 86400e3 }); lib._driveForget();
  F.seed('Charm_Nest_Runs/' + R, clone(FX.run));
  F.seed('Charm_Nest_Open/run', { runId: R, at: T0 - 86400e3 });
  F.seed('Charm_Nest_Run_Carrier/' + R, { runId: R, carrier: { dev: 'cloud', by: 'Cloud', at: T0, since: T0 - 86400e3 } });
  for (const [id, rec] of Object.entries(FX.sheets)) F.seed('Charm_Nest_Sheets/' + id, clone(rec));
  F.seed('Charm_Nest_Jobs/' + JOB, clone(FX.job));
  F.seed('Charm_Nest_Rose_Stock/' + STOCK, clone(FX.stock));
  for (const c of FX.cuts) F.seed(`Charm_Nest_Rose_Stock/${STOCK}/cuts/${c.sheetId}`, clone(c));
  F.seed('Charm_Nest_Rose_Stock/' + FX.stock2.id, clone(FX.stock2));
  for (const r of FX.remnants) F.seed('Charm_Nest_Remnants/' + r.id, clone(r));
  F.seed('Charm_Nest_Sets/' + SET, clone(FX.set));
  for (const [id, row] of Object.entries(FX.pool)) F.seed('Charm_Pool/' + id, clone(row));
  if (o.edit) o.edit();
}
async function pass() {
  F.net.kicks.length = 0;
  const L = F.doc('Charm_Nest_Drive/lease') || {};
  const nonce = L.state === 'dispatched' && L.nonce && Date.now() - (+L.at || 0) < 110000 ? L.nonce : (await Lease.dispatch(F.db, F.db.collection('Charm_Nest_Drive').doc('lease'), 'test', { heartbeat: true })).nonce;
  return Drive.pass({ db: F.db, Lib: lib, nonce, passItems: Unit.units.passItems, sleep: async () => {}, renewMs: 0, budgetMs: 600000 });
}
// Exercise the same untyped legacy request that can already be in the queue.
const ask = () => P({ op: 'runCmdPut', runId: R, dev: DEV, by: 'Paul_K', cv: CV, cmd: { type: 'restorenest', sheetId: S, sourceId: JOB, fromId: D, targetId: T, label: 'Put RG Sheet 1 back as nest-8462 left it' } });
const cmdOf = id => (((F.doc('Charm_Nest_Run_Cmds/' + R) || {}).cmds || {})[id]) || {};
/** Nothing of the three sheets, the stock or its leftovers was written. */
const untouched = () => {
  const s = sheet(S), d = sheet(D), t = sheet(T), st = stock();
  return s.layoutRev === FX.sheets[S].layoutRev && s.roseCutAt === FX.sheets[S].roseCutAt && active(s).length === 18 && d.layoutRev === FX.sheets[D].layoutRev && active(d).length === 12 && !d.archived && !!d.problemStop
    && t.layoutRev === FX.sheets[T].layoutRev && st.owner === D && st.profileJson === FX.stock.profileJson && rem(2).status === 'inUse' && !cutDoc(S).setAsideAt;
};
// Driver heartbeats and command status can change. Production records cannot.
const protectedPath = /^Charm_(?:Nest_(?:Sheets|Sets|Rose_Stock|Remnants|Jobs|Run_Live|Run_Lines)|Pool|Pool_Back)\//;
const checkpoint = () => {
  const {note, driveAt, updatedAt, createdAt, ...run} = F.doc('Charm_Nest_Runs/' + R);
  const records = [...F.store].filter(([k]) => protectedPath.test(k));
  return {value:JSON.stringify([records,run]), count:F.count()};
};
const unchanged = before => before.value === checkpoint().value &&
  !F.since(before.count).writePaths.some(k=>protectedPath.test(k));
const separate = /Rose Gold sheets must stay separate/i;
const denied = cmd => cmd.state === 'failed' && separate.test(cmd.text || '');

const {isDeepStrictEqual:same}=require('node:util');
async function refused(name,edit){
  seed({edit});
  const before=checkpoint(),request=await ask(),result=await pass();
  const cmd=cmdOf(request.id);
  ok('restore is refused without modifying records when '+name,request.ok && result.ok && denied(cmd) && unchanged(before),
    {state:cmd.state,text:cmd.text});
}

(async () => {
  ok('the fixture retains 18 pieces on the cut sheet and 12 on the stopped draft, including 11 from the verified 29-piece nest',
    active(FX.sheets[S]).length === 18 && FX.sheets[S].roseCutRevision === 2 && FX.sheets[S].roseStockId === STOCK && active(FX.sheets[D]).length === 12 && D_PLACED.length === 11 && D_REST.length === 1 && D_REST[0].poolId === BULL
      && FX.stock.owner === D && !!FX.sheets[D].problemStop && FX.job.result.placements.length === 29 && FX.job.result.verification.ok === true && FX.run.status === 'stopped');
  await refused('Sheet 1 has already been laser cut', () => { const s = sheet(S); s.laserDoneAt = T0 - 60000; F.seed('Charm_Nest_Sheets/' + S, s); });
  await refused('Set 2 was sent to the station', () => { const s = F.doc('Charm_Nest_Sets/' + SET); s.committedAt = T0 - 60000; F.seed('Charm_Nest_Sets/' + SET, s); });
  await refused('a piece of Sheet 1 is not where nest-8462 left it (the pieces put back could overlap)', () => { const s = sheet(S); s.placements[3].cxPt += 3; F.seed('Charm_Nest_Sheets/' + S, s); });
  await refused('the stock is used by a third sheet (an uncut sheet seated on it)', () => F.seed('Charm_Nest_Sheets/rose-third-1', { id: 'rose-third-1', runId: R, metal: 'rose', draft: true, roseStockId: STOCK, roseRevision: 2, charms: [], poolIds: [], placements: [], fileBase: 'RG_working_rose-third-1', page: 9 }));
  await refused('Sheet 1 holds a piece that nest did not place (the pieces put back could overlap it)', () => { const s = sheet(S); s.charms.push({ id: 'pool:x:4299999999_5399999999_1', poolId: '4299999999_5399999999_1', order: '4299999999', name: 'NEW' }); s.poolIds.push('4299999999_5399999999_1'); F.seed('Charm_Nest_Sheets/' + S, s); });
  await refused('the stock is held by a third sheet', () => { const st = stock(); st.owner = 'rose-third-3'; F.seed('Charm_Nest_Rose_Stock/' + STOCK, st); });
  await refused('the cut\'s leftover is in use by a third sheet', () => { const r = rem(2); r.inUseBySheetId = 'rose-third-2'; r.inUseBySheetName = 'RG Draft 9'; F.seed(`Charm_Nest_Remnants/${STOCK}-2`, r); });
  seed();
  { const before=checkpoint(),r = await P({ op: 'cmdRestoreNest', runId: R, sheetId: S, jobId: JOB, from: [D], dev: DEV, cv: CV, by: 'Paul_K' });
    ok('a page\'s own call of cmdRestoreNest is refused (CLOUD_ONLY), nothing written', r.http === 403 && r.cloudOnly === true && untouched() && unchanged(before), r); }


  // The previous repair would have returned eleven pieces to a cut section
  // and moved the remaining piece onto a different draft. Neither leg may run.
  seed();
  const saved=checkpoint(),r1=await ask();
  ok('the legacy request reaches the active command lane with both drafts and the original job',
    r1.http===200 && r1.ok && r1.cmd.type==='restorenest' && r1.cmd.args.sheetId===S &&
    r1.cmd.args.sourceId===JOB && r1.cmd.args.fromId===D && r1.cmd.args.targetId===T);
  const firstPass=await pass(),c1=cmdOf(r1.id);
  ok('the driver completes normally and explains why the restore cannot combine RG sheets',
    firstPass.ok && !firstPass.error && denied(c1) && unchanged(saved),{state:c1.state,text:c1.text});
  const s=sheet(S),d=sheet(D),t=sheet(T),run=F.doc('Charm_Nest_Runs/'+R);
  ok('all original positions, angles and scales survive on the three sheets',
    [S,D,T].every(id=>same(sheet(id).placements,FX.sheets[id].placements)) &&
    s.placements.length===18 && !d.placements.length && t.placements.length===13);
  ok('the two cuts retain their exact outlines, dates and history',
    same(cutDoc(CUT1.sheetId),CUT1) && same(cutDoc(CUT2.sheetId),CUT2) &&
    s.roseCutRevision===2 && !cutDoc(S).setAsideAt && same(s.roseReseated,FX.sheets[S].roseReseated) &&
    s.rosePlanHash===FX.sheets[S].rosePlanHash && same(s.roseRedraw,FX.sheets[S].roseRedraw));
  ok('both stock owners and profiles stay intact and neither remnant changes status',
    same(stock(),FX.stock) && stock().owner===D && same(F.doc('Charm_Nest_Rose_Stock/'+FX.stock2.id),FX.stock2) &&
    FX.stock2.owner===T && rem(1).status==='used' && rem(2).status==='inUse' &&
    FX.remnants.every(r=>same(rem(r.revision),r)));
  ok('the eleven historical copies and the remaining copy stay together on the original draft',
    !d.archived && active(d).length===12 && [...D_PLACED,...D_REST].every(c=>
      d.poolIds.includes(c.poolId) && !s.poolIds.includes(c.poolId) && !t.poolIds.includes(c.poolId) &&
      pool(c.poolId).sheetId===D && same(pool(c.poolId),FX.pool[c.poolId])));
  ok('artwork sources, orders, set membership and saved job history are unchanged',
    [S,D,T].every(id=>same(sheet(id).sources,FX.sheets[id].sources) && same(sheet(id).orders,FX.sheets[id].orders)) &&
    same(F.doc('Charm_Nest_Sets/'+SET),FX.set) && same(run.lines,FX.run.lines) &&
    same(F.doc('Charm_Nest_Jobs/'+JOB),FX.job) && F.list('Charm_Nest_Jobs').length===1);
  ok('a refused restore leaves the run stopped with the same reason and the original draft problem intact',
    run.status==='stopped' && run.stoppedBy===FX.run.stoppedBy && same(run.errors,FX.run.errors) &&
    same(d.problemStop,FX.sheets[D].problemStop) && untouched());

  F.clock.advance(120000); await pass();
  const retry=await ask(); await pass();
  ok('a repeated pass and a new request both preserve the refusal and every production record',
    retry.ok && retry.id!==r1.id && denied(cmdOf(r1.id)) && denied(cmdOf(retry.id)) && unchanged(saved));
  for(const dry of [true,false]){
    const response=await lib.call({op:'cmdRestoreNest',runId:R,sheetId:S,jobId:JOB,from:[D],dry,by:'fixture'},
      {unit:'restore-replay|'+dry});
    ok((dry?'preview':'direct cloud execution')+' independently blocks the restore',
      response.status===409 && separate.test(response.error||'') && unchanged(saved),response.error);
  }
  for(const lane of ['cmd:renest','cmd:seat','cmd:restorenest']){
    seed({steps:['nest',lane]});
    const before=checkpoint(),request=await ask(); await pass();
    const c=cmdOf(request.id);
    ok(lane+' cannot be used to bypass the separation rule',request.ok && denied(c) && unchanged(before),c.text);
  }
  seed({steps:['nest','cmd:hop','cmd:release']});
  const before=checkpoint(),request=await ask(); await pass();
  const c=cmdOf(request.id);
  ok('an unavailable restore lane explains the limitation without changing any production record',
    request.ok && c.state==='failed' && /restorenest/.test(c.text||'') && untouched() && unchanged(before),c.text);
  ok('the offline driver contacted no external service', F.etsy.calls === 0 && !F.net.tripwire.length && !F.net.other.length, { etsy: F.etsy.calls, trip: F.net.tripwire, other: F.net.other });
  log0(failed ? `FAIL rg-restore (${failed})` : 'PASS rg-restore');
  process.exit(failed ? 1 : 0);
})().catch(e => { log0('FAIL crashed: ' + (e && e.stack || e)); process.exit(1); });
