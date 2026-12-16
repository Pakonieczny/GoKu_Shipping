// Legacy links are retired without consuming metal. See rg-auto-adversarial.cjs
// for the independent automatic cut path. Run with node tests/charm-nest/rg-link-cut.cjs.
'use strict';
process.env.EDIT_PASSCODE = 'test-pass';
const fs = require('fs'), path = require('path');
const T0 = Date.UTC(2026, 10, 23, 7, 0, 0);
const F = require('./_cloudFakes.cjs')({ now: T0 });
const log0 = console.log.bind(console); if (!process.env.RGDEBUG) { console.log = () => {}; console.warn = () => {}; console.error = () => {}; }
let failed = 0;
const ok = (name, cond, detail) => { log0((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail).slice(0, 900))); if (!cond) failed++; };
// Fail safely if a regression tries to load artwork during link processing.
let vectorReads=0;
F.load('_charmNestRoseShapes.js').forSheet=async()=>{ vectorReads++; throw Error('legacy link attempted to plan'); };
const lib = F.load('charmNestLibrary.js'), Drive = F.load('_charmNestDrive.js'), Lease = F.load('_charmNestLease.js'), Green = F.load('_charmNestGreenLine.js'), NestStep = F.load('_charmNestNestStep.js');
const FX = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'rg-empty.json'), 'utf8'));
const R = FX.runId, D1 = FX.tgt.id, PLATE = FX.tgt.roseStockId;
const clone = o => JSON.parse(JSON.stringify(o));
const sheet = id => F.doc('Charm_Nest_Sheets/' + id), stock = id => F.doc('Charm_Nest_Rose_Stock/' + id);
const MARK = { at: T0 - 60e3, orderId: '4244381926', by: 'Cloud' };
function seed(edit) {
  F.reset(); F.clock.set(T0);
  F.seed('Charm_Nest_Open/drive', { mode: 'on', runMode: 'auto', cloudSteps: ['rosecut'], flippedAt: T0 - 86400e3 }); lib._driveForget();
  F.seed('Charm_Nest_Runs/' + R, Object.assign(clone(FX.run), { runId: R }));
  F.seed('Charm_Nest_Open/run', { runId: R, at: T0 - 86400e3 });
  F.seed('Charm_Nest_Run_Carrier/' + R, { runId: R, carrier: { dev: 'cloud', by: 'Cloud', at: T0, since: T0 - 86400e3 } });
  const d1 = clone(FX.tgt); Object.assign(d1, { roseLinkCut: MARK, outputs: { ai: { path: 'charmnest/x/RG_working.ai', url: 'https://example.invalid/x.ai' } }, nestJob: { id: 'nest-x', status: 'nested', at: T0 - 600e3 }, filesJob: null, nestOwed: null });
  F.seed('Charm_Nest_Sheets/' + D1, d1);
  for (const [id, s] of Object.entries(FX.stocks)) if (id === PLATE) F.seed('Charm_Nest_Rose_Stock/' + id, clone(s));
  // A pending arrival belongs to a different existing set.
  for (const [n, order] of [[1, d1.charms[0].order], [2, MARK.orderId]]) {
    const id = 'gf-partner-' + n, piece = { id: 'c' + n, poolId: order + '_100_1', order };
    F.seed('Charm_Nest_Sheets/' + id, { id, runId: R, metal: 'gold', setId: 'set-test-' + n, draft: false, releaseFull: true, orders: [order],
      poolIds: [piece.poolId], charms: [piece], placements: [{ id: piece.id }], page: n });
    F.seed('Charm_Nest_Sets/set-test-' + n, { setId: 'set-test-' + n, runId: R, sheetIds: [id], seq: n });
  }
  if (edit) edit();
}
async function pass(items) {
  const L = F.doc('Charm_Nest_Drive/lease') || {};
  const nonce = L.state === 'dispatched' && L.nonce && Date.now() - (+L.at || 0) < 110000 ? L.nonce : (await Lease.dispatch(F.db, F.db.collection('Charm_Nest_Drive').doc('lease'), 'test', { heartbeat: true })).nonce;
  return Drive.pass({ db: F.db, Lib: lib, nonce, passItems: items || Green.units.passItems.filter(p => p.name === 'greenLinks'), sleep: async () => {}, renewMs: 0, budgetMs: 600000 });
}


// Link requests are obsolete intake markers. Only the separate automatic
// eligibility pass can draw and cut an RG section. Exercise the actual driver,
// fenced library writes and run data migration with in-memory fixtures.
const assert = require('node:assert/strict');
const {isDeepStrictEqual: same} = require('node:util');
const Place = require('../../charm-nest-place.js');
const SHEETS = 'Charm_Nest_Sheets/', STOCK = 'Charm_Nest_Rose_Stock/', RUN = 'Charm_Nest_Runs/' + R;
const key = '4244381926_5306860871';
const ids = [key + '_1', key + '_2'];
const patch = (id, fields) => F.seed(SHEETS + id, { ...sheet(id), ...fields });
const runLines = lines => F.seed(RUN, { ...F.doc(RUN), lines });
const waiting = (cut, poolIds = ids) => ({ orderId: MARK.orderId, material: 'rose', state: 'waiting', poolIds,
  wait: { kind: 'green', cut, material: 'rose', sheetId: D1, at: T0 - 60000 }, reason: 'waiting for the original section' });
const spy = F.spy(lib);
async function readLines() {
  const r = await lib.handler({ httpMethod: 'POST', headers: { 'x-edit-passcode': 'test-pass' },
    body: JSON.stringify({op:'runGet',runId:R}) });
  const data = JSON.parse(r.body);
  assert.equal(r.statusCode, 200, data.error);
  return data.run.lines;
}
// Read-only checks on the layout and its plate also catch a transient reservation,
// even if a later operation rolls it back before the end of this pass.
async function links(intercept) {
  const before = sheet(D1), plates = F.list('Charm_Nest_Rose_Stock'), old = spy.ops.length;
  if (!intercept) await pass();
  else await pass([{name:'greenLinks',lane:'rosecut',unit:ctx=>Green.linkUnit({...ctx,call:(b,u)=>intercept(b,()=>ctx.call(b,u))})}]);
  const after = sheet(D1);
  const forbidden = spy.ops.slice(old).map(x=>x.op).filter(op=>/^(roseClaim|roseRelease|rosePlan|roseRecordCut|roseReopen|cloudTakeOff|setUpdate|placeOnSheet)$/.test(op));
  assert.deepEqual(forbidden, [], 'link processing attempted a cut, membership change or transfer');
  assert.deepEqual(F.list('Charm_Nest_Rose_Stock'), plates);
  for (const field of ['roseCutAt','rosePlanHash','roseProtectedJson','roseStockId','setId','draft','poolIds','placements'])
    assert.deepEqual(after[field], before[field], 'link processing changed '+field);
}
const anotherPass = async () => { F.clock.advance(120000); await links(); };

(async () => {
  for (const [label, edit] of [
    ['both linked partners full',()=>{}],
    ['GF still filling',()=>patch('gf-partner-1',{releaseFull:false})],
    ['SS still filling',()=>{
      const id='ss-third', set=F.doc('Charm_Nest_Sets/set-test-1');
      F.seed(SHEETS+id,{...sheet('gf-partner-1'),id,metal:'silver',releaseFull:false});
      F.seed('Charm_Nest_Sets/set-test-1',{...set,sheetIds:[...set.sheetIds,id]});
    }],
    ['finished destination',()=>{
      const k='Charm_Nest_Sets/set-test-1';
      F.seed(k,{...F.doc(k),completedAt:T0});
    }],
    ['shipped partner',()=>patch('gf-partner-2',{shippedOut:{[sheet('gf-partner-2').poolIds[0]]:{at:T0}}})],
    ['manual removal',()=>patch(D1,{autoCutOff:true})],
    ['missing reservation',()=>patch(D1,{roseStockId:null})],
    ['plate owned elsewhere',()=>{
      patch(D1,{roseStockId:null});
      F.seed(STOCK+PLATE,{...stock(PLATE),owner:'another-sheet'});
    }],
    ['existing multi-set conflict',()=>{
      const partner=sheet('gf-partner-2'), order=sheet(D1).charms[0].order, poolId=order+'_101_1';
      patch(partner.id,{orders:[order],poolIds:[poolId],charms:[{...partner.charms[0],order,poolId}]});
    }],
    ['preexisting protected boundary',()=>patch(D1,{rosePlanHash:'existing-plan',roseProtectedJson:'{"version":1}'})]
  ]) {
    seed(edit);
    await links();
    ok(label+' clears the obsolete marker without cutting or moving a piece', !sheet(D1).roseLinkCut && !sheet(D1).roseCutAt);
  }

  seed(()=>patch(D1,{filesOwed:T0-5000,verification:{ok:false},roseLinkCut:{...MARK,attempts:4,retryAt:T0+3600000,why:'old failure'}}));
  await links();
  ok('a failed old request cannot hold intake while files are being written', !sheet(D1).roseLinkCut && !!sheet(D1).filesOwed);
  patch(D1,{filesOwed:null,verification:{ok:true},layoutRev:25,previewRev:25});
  await anotherPass();
  ok('a new verified layout does not resurrect an old link cut', !sheet(D1).roseLinkCut && !sheet(D1).roseCutAt);
  for (const metal of ['gold10k','gold14k']) {
    seed(()=>{patch(D1,{metal});F.seed(STOCK+PLATE,{...stock(PLATE),metal});});
    await links();
    ok(metal+' is untouched',same(sheet(D1).roseLinkCut,MARK) && stock(PLATE).revision===0);
  }
  seed(()=>{
    for(let i=0;i<23;i++) F.seed(SHEETS+'a-stale-'+i,{runId:'old',roseLinkCut:MARK});
    F.seed(SHEETS+'a-archived',{runId:R,metal:'rose',archived:true,roseLinkCut:MARK});
  });
  await links();
  ok('another run cannot hide the active mark after the first page',!sheet(D1).roseLinkCut &&
    same(sheet('a-stale-0').roseLinkCut,MARK) && same(sheet('a-archived').roseLinkCut,MARK));

  // A legacy marker is retired first. Its waiting line returns to placement
  // review on the next pass. An incompatible order must still wait there.
  const section=waiting('section',[MARK.orderId+'_1111_1']),overflow=waiting('overflow',[MARK.orderId+'_2222_1']);
  seed(()=>runLines({[key]:waiting('link'),section,overflow}));
  await links();
  let lines=await readLines();
  ok('retiring a marker does not immediately wake any wait',same(lines,{[key]:waiting('link'),section,overflow}));
  await anotherPass(); lines=await readLines();
  const ln=lines[key], run=F.doc(RUN);
  const pick=Place.recordHost({run:{...run,lines},records:F.list('Charm_Nest_Sheets'),sets:F.list('Charm_Nest_Sets')})
    .rules.chooseSheet({run:{...run,lines},metal:'rose',rid:MARK.orderId,list:[],matePages:[]});
  ok('legacy wake-up returns both copies to review without inventing a cut source',ln.state==='pooled' &&
    !ln.reason && !ln.wait && !ln.roseAfter && same(ln.poolIds,ids) && !!pick.wait);
  ok('modern section and overflow waits survive a rewrite into live line parts',!!run.liveLines?.ids?.length &&
    same(lines.section,section) && same(lines.overflow,overflow));
  patch(D1,{releaseFull:true,setId:'set-test-1',draft:false});
  await anotherPass();lines=await readLines();
  ok('a set number and release flag alone leave both current waits intact',
    same(lines.section,section) && same(lines.overflow,overflow));

  // Model a real cut saved elsewhere. No legacy request may perform it.
  const nextId='d-next-rg';
  patch(D1,{roseCutAt:T0,roseCutRevision:1,roseNext:nextId});
  F.seed(STOCK+PLATE,{...stock(PLATE),revision:1,lastCutAt:T0,lastCutSheetId:D1,owner:nextId,continuation:nextId,available:false});
  const nd={id:nextId,runId:R,metal:'rose',page:9,draft:true,setId:null,charms:clone(FX.src.charms),
    poolIds:clone(FX.src.poolIds||[]),placements:[],roseContinuation:D1,
    greenLeftover:{stockId:PLATE,revision:1,partialId:PLATE+'-1',from:D1},layoutRev:1,contentRev:1};
  F.seed(SHEETS+nextId,nd);
  await anotherPass(); lines=await readLines();
  ok('a recorded cut wakes both current waits and retains their original plate source',
    [lines.section,lines.overflow].every((l,i)=>l.state==='pooled' && l.roseAfter===D1 && !l.wait && !l.reason && same(l.poolIds,[section,overflow][i].poolIds)));
  await anotherPass();
  ok('a retry cannot duplicate the wake-up or lose the source',same(await readLines(),lines));
  F.seed(STOCK+'rgs-other-left',{...stock(PLATE),id:'rgs-other-left',revision:2,owner:null,continuation:null,available:true,lastCutAt:T0+200000,lastCutSheetId:'rose-other'});
  const S={stockPreset:null,settings:{stock:{}}};
  let err='not run'; F.clock.advance(120000);
  await pass([{name:'claimTest',lane:'rosecut',unit:async ctx=>{
    err=await NestStep.claimStock(ctx,sheet(nextId),S,{rose:{mode:'auto'}});
  }}]);
  ok('after interruption the successor claims its own right side even beside a newer leftover',!err &&
    sheet(nextId).roseStockId===PLATE && +sheet(nextId).roseRevision===1 && stock(PLATE).owner===nextId &&
    stock('rgs-other-left').available && F.list('Charm_Nest_Rose_Stock').length===2,err);
  for(const error of ['reserved for another layout','network timeout','Partial sheet not found']){
    const calls=[];
    const refused=await NestStep.claimStock({db:F.db,call:async b=>{calls.push(b);return {status:error.includes('network')?503:409,error};}},nd,S,{rose:{mode:'new'}});
    ok('no second plate on '+error, !!refused && calls.length===1 && calls[0].stockId===PLATE && calls[0].exact && calls[0].revision===1 && !calls[0].fresh,calls);
  }

  seed(()=>{patch(D1,{roseLinkCut:null,roseCutAt:T0,roseCutRevision:1});runLines({[key]:waiting('section',[])});});
  await links(); lines=await readLines();
  ok('a waiting intake with no pool rows returns to pulled and keeps the source',
    lines[key].state==='pulled' && lines[key].roseAfter===D1 && !lines[key].wait && !lines[key].reason);

  // An unavailable write leaves an intact wait for the next pass.
  seed(()=>{patch(D1,{roseLinkCut:null,roseCutAt:T0,roseCutRevision:1});runLines({[key]:section});});
  let unavailable=0;
  await links(async(b,send)=>{
    if(b.op!=='runLinesPatch')return send();
    unavailable++;
    return {status:503,error:'simulated temporary failure'};
  });
  ok('a failed wake-up preserves the existing wait for retry',unavailable===1 && same((await readLines())[key],section));
  await anotherPass();
  const recovered=(await readLines())[key];
  ok('a later wake-up recovers all of the same copies on the same source',recovered.state==='pooled' &&
    same(recovered.poolIds,section.poolIds) && recovered.roseAfter===D1 && !recovered.wait);

  // Interleave a newer record between reading a wait and the fenced write.
  for(const [what,change] of [
    ['cancelled',{state:'gone',wait:null}],
    ['replaced',{poolIds:['replacement']}],
    ['waiting again',{wait:{...waiting('section').wait,sheetId:'later-section',at:T0+1}}]
  ]){
    seed(()=>{patch(D1,{roseLinkCut:null,roseCutAt:T0,roseCutRevision:1});runLines({[key]:waiting('section')});});
    let attempted=false;
    const newer={...waiting('section'),...change,reason:'newer decision'};
    await links(async(b,send)=>{
      if(b.op==='runLinesPatch'){attempted=true;runLines({[key]:newer});}
      return send();
    });
    ok('a delayed wake-up cannot overwrite a line that is '+what,attempted && same((await readLines())[key],newer));
  }
  seed();
  let status;
  await links(async(b,send)=>{
    if(b.linkBase!==MARK.at)return send();
    patch(D1,{roseLinkCut:{...MARK,at:T0+1},contentRev:sheet(D1).contentRev+1});
    const response=await send();status=response.status;return response;
  });
  ok('an obsolete cleanup cannot erase a newer marker',status===409 && sheet(D1).roseLinkCut?.at===T0+1,status);
  await anotherPass();
  ok('a later pass retires the newer marker without cutting',!sheet(D1).roseLinkCut && !sheet(D1).roseCutAt);

  // A stale partial-sheet explanation cannot overwrite a newer contour or membership.
  seed(()=>{
    const x=sheet(D1);
    Object.assign(x,{rosePlanHash:'current-plan',roseLinkCut:null,autoMatched:'set-test-1',setId:'set-test-1',draft:false});
    F.seed('Charm_Nest_Sheets/'+D1,x);
  });
  const waits=[];
  await pass([{name:'partialWait',lane:'rosecut',unit:async ctx=>{
    for(const [plan,set] of [['obsolete','set-test-1'],['current-plan','old-set'],['current-plan','set-test-1']]){
      const r=await ctx.call({op:'putSheet',waitPlanBase:plan,waitSetBase:set,sheet:{id:D1,autoCutWhy:'partial '+plan}},'wait|'+plan+'|'+set);
      waits.push(r.status);
    }
  }}]);
  ok('a hold reason is written only to the same partial and its current set',waits.join()==='409,409,200' &&
     sheet(D1).autoCutWhy==='partial current-plan' && !sheet(D1).roseCutAt && sheet(D1).setId==='set-test-1',waits);
  ok('link processing never reads artwork or makes an external request',!vectorReads && !F.net.other.length && !F.net.tripwire.length);
  ok('rule · Etsy was never called', !F.etsy || !(F.etsy.calls || []).length);
  log0(failed ? `FAIL rg-link-cut (${failed})` : 'PASS rg-link-cut'); process.exit(failed ? 1 : 0);
})().catch(e => { log0('FAIL rg-link-cut: ' + (e && e.stack || e)); process.exit(1); });
