// RG empty commands must never merge drafts, even if the target has room.
// The historical fixture runs through the real command unit and offline library.
'use strict';
process.env.EDIT_PASSCODE = 'test-pass';
const fs = require('fs'), path = require('path');
const T0 = Date.UTC(2026, 10, 23, 5, 40, 0);
const F = require('./_cloudFakes.cjs')({ now: T0 });
const log0 = console.log.bind(console); console.log = () => {}; console.warn = () => {}; console.error = () => {};
let failed = 0;
const ok = (name, cond, detail) => { log0((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 1200))); if (!cond) failed++; };
const lib = F.load('charmNestLibrary.js'), Drive = F.load('_charmNestDrive.js'), Lease = F.load('_charmNestLease.js'), Unit = F.load('_charmNestCmdUnit.js');
const FX = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'rg-empty.json'), 'utf8'));
const R = FX.runId, SRC = FX.src.id, TGT = FX.tgt.id, SRC_STOCK = FX.src.roseStockId, TGT_STOCK = FX.tgt.roseStockId, DEV = 'd0paulk0001', CV = 'cloud14-20261123';
const clone = o => JSON.parse(JSON.stringify(o));
const P = async body => { const r = await lib.handler({ httpMethod: 'POST', headers: { 'x-edit-passcode': 'test-pass' }, body: JSON.stringify(body) }); let o = {}; try { o = JSON.parse(r.body || '{}'); } catch (_) {} return Object.assign({ status: r.statusCode }, o); };
const sheet = id => F.doc('Charm_Nest_Sheets/' + id), stock = id => F.doc('Charm_Nest_Rose_Stock/' + id), pool = id => F.doc('Charm_Pool/' + id);
const active = r => ((r && r.charms) || []).filter(c => c && !c.excluded);
function seed(edit) {
  F.reset(); F.clock.set(T0);
  F.seed('Charm_Nest_Open/drive', { mode: 'on', runMode: 'auto', cloudSteps: FX.cloudSteps.filter(s => s === 'nest' || /^cmd:/.test(s)), flippedAt: T0 - 86400e3 }); lib._driveForget();
  F.seed('Charm_Nest_Runs/' + R, Object.assign(clone(FX.run), { runId: R }));
  F.seed('Charm_Nest_Open/run', { runId: R, at: T0 - 86400e3 });
  F.seed('Charm_Nest_Run_Carrier/' + R, { runId: R, carrier: { dev: 'cloud', by: 'Cloud', at: T0, since: T0 - 86400e3 } });
  F.seed('Charm_Nest_Sheets/' + SRC, clone(FX.src)); F.seed('Charm_Nest_Sheets/' + TGT, clone(FX.tgt));
  for (const [id, s] of Object.entries(FX.stocks)) F.seed('Charm_Nest_Rose_Stock/' + id, clone(s));
  for (const [id, row] of Object.entries(FX.pool)) F.seed('Charm_Pool/' + id, clone(row));
  if (edit) edit();
}
async function pass() {
  const L = F.doc('Charm_Nest_Drive/lease') || {};
  const nonce = L.state === 'dispatched' && L.nonce && Date.now() - (+L.at || 0) < 110000 ? L.nonce : (await Lease.dispatch(F.db, F.db.collection('Charm_Nest_Drive').doc('lease'), 'test', { heartbeat: true })).nonce;
  return Drive.pass({ db: F.db, Lib: lib, nonce, passItems: Unit.units.passItems, sleep: async () => {}, renewMs: 0, budgetMs: 600000 });
}
const ask = target => P({ op: 'runCmdPut', runId: R, dev: DEV, by: 'Paul_K', cv: CV, cmd: Object.assign({ type: 'empty', sheetId: SRC }, target ? { targetId: target } : {}) });
const cmdOf = id => (((F.doc('Charm_Nest_Run_Cmds/' + R) || {}).cmds || {})[id]) || {};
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
const patch = (id,fields) => F.seed('Charm_Nest_Sheets/'+id,{...sheet(id),...fields});
(async () => {
  const srcPieces = active(FX.src).map(c => String(c.poolId));
  ok('the two drafts have three and eighteen placed pieces and distinct reserved plates',
    srcPieces.length===3 && FX.src.placements.length===3 && FX.tgt.placements.length===18 &&
    FX.stocks[SRC_STOCK].owner===SRC && FX.stocks[TGT_STOCK].owner===TGT &&
    SRC_STOCK!==TGT_STOCK && !FX.stocks[SRC_STOCK].revision);

  // A current request identifies Rose Gold, while a queued legacy request can
  // omit the metal. Both must stop before any piece or plate changes hands.
  seed();
  const initial=checkpoint();
  const explicit=await P({op:'runCmdPut',runId:R,dev:DEV,by:'fixture',cv:CV,
    cmd:{type:'empty',sheetId:SRC,targetId:TGT,metal:'rose'}});
  ok('an explicit RG empty request is refused before queuing',explicit.status===409 && separate.test(explicit.error) &&
    !F.list('Charm_Nest_Run_Cmds').length && unchanged(initial),explicit.error);

  for(const [why,edit,target] of [
    ['two uncut RG drafts',null,TGT],
    ['no target named',null,null],
    ['a cut target',()=>patch(TGT,{roseCutAt:T0-60000}),TGT],
    ['a target in a set',()=>patch(TGT,{setId:'set-x',draft:false}),TGT],
    ['a target of another metal',()=>patch(TGT,{metal:'gold'}),TGT],
    ['a source with a protected layout',()=>patch(SRC,{roseProtectedJson:'{"version":1}'}),TGT],
    ['a target with an outstanding nest',()=>patch(TGT,{nestOwed:T0,nestJob:{id:'previous',status:'nested'}}),TGT]
  ]){
    seed(edit);
    const before=checkpoint(), request=await ask(target), result=await pass(), cmd=cmdOf(request.id);
    ok('refusal for '+why+' explains the separation rule and changes no data',
      request.ok && result.ok && denied(cmd) && unchanged(before),{state:cmd.state,text:cmd.text});
  }

  seed();
  const saved=checkpoint(), first=await ask(TGT);
  await pass();
  const firstResult=cmdOf(first.id);
  F.clock.advance(120000); await pass();
  const again=await ask(TGT);await pass();
  ok('driver replay and a new request cannot turn the refusal into a successful move',
    first.id!==again.id && denied(firstResult) && denied(cmdOf(first.id)) && denied(cmdOf(again.id)) && unchanged(saved));
  ok('both drafts keep the original positions, rotation, scale and piece owners',
    [SRC,TGT].every(id=>JSON.stringify(sheet(id).placements)===JSON.stringify((id===SRC?FX.src:FX.tgt).placements)) &&
    srcPieces.every(id=>pool(id).sheetId===SRC && !sheet(TGT).poolIds.includes(id)) &&
    !sheet(SRC).archived && !sheet(TGT).archived);
  ok('neither draft gives up its plate or starts another nest',
    stock(SRC_STOCK).owner===SRC && stock(TGT_STOCK).owner===TGT &&
    F.list('Charm_Nest_Jobs').length===0 && unchanged(saved));

  // Bypass the command dispatcher and verify the lower-level cloud transaction.
  for(const [why,edit,poolIds,reason] of [
    ['an entire draft',null,undefined,separate],
    ['one selected piece',null,[srcPieces[0]],separate],
    ['a cut target',()=>patch(TGT,{roseCutAt:T0-60000}),undefined,/already cut/i],
    ['an incompatible metal',()=>patch(TGT,{metal:'gold'}),undefined,/one metal/i]
  ]){
    seed(edit);
    const before=checkpoint();
    const edge=id=>({sheetId:id,layoutBase:sheet(id).layoutRev,contentBase:sheet(id).contentRev});
    const reply=await lib.call({op:'cmdMovePieces',runId:R,from:edge(SRC),to:edge(TGT),
      ...(poolIds?{poolIds}:{}),by:'fixture'},{unit:'direct|'+why});
    ok('direct transaction refuses '+why+' without moving any pieces',
      reply.status===409 && reason.test(reply.error||'') && unchanged(before),reply.error);
  }
  ok('no external access',F.etsy.calls===0 && !F.net.tripwire.length && !F.net.other.length);
  log0(failed ? `FAIL rg-empty (${failed})` : 'PASS rg-empty'); process.exit(failed ? 1 : 0);
})().catch(e => { log0('FAIL rg-empty: ' + (e && e.stack || e)); process.exit(1); });
