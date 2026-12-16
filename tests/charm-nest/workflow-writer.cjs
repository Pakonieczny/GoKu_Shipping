// Offline regression tests with synthetic records. No network or file exports.
'use strict';
process.env.EDIT_PASSCODE = 'test-pass';

const T0 = Date.UTC(2026, 10, 20, 18, 0, 0);
const F = require('./_cloudFakes.cjs')({ now: T0 });
const assert = require('node:assert/strict');
const lib = F.load('charmNestLibrary.js');
const Finish = F.load('_charmNestFinish.js');

const RUN = 'run-fc7b';

/* ── the shop (made-up data) ── */
const charm = (id, order, o = {}) => Object.assign({ id, poolId: id, order, name: 'Piece ' + id, hash: 'h' + id, sourceId: 'src-' + id, areaPt2: 600, widthPt: 30, heightPt: 25, metal: 'gold', orderDate: T0 - 86400e3, excluded: false }, o);
const pl = (id, x) => ({ id, cxPt: x, cyPt: 40, angle: 0, scale: 0.971, wPt: 30, hPt: 25 });
function sheet(id, o) {
  return Object.assign({ id, metal: 'gold', runId: RUN, page: 1, draft: true, setId: null, cardStartedAt: T0 - 3 * 3600e3, layoutRev: 3, contentRev: 3, verification: { ok: true }, status: 'partial', archived: false, endedBy: 'cap', usablePt2: 20000, freePt2: 5000 }, o);
}
function seedSheet(rec) { F.seed('Charm_Nest_Sheets/' + rec.id, rec); for (const c of rec.charms || []) F.seed('Charm_Pool/' + c.poolId, { poolId: c.poolId, state: 'pooled', sheetId: rec.id, runId: RUN, material: 'gold', orderId: String(c.order).split('/')[0], areaPt2: c.areaPt2, widthPt: c.widthPt, heightPt: c.heightPt }); }
function seedWorld() {
  F.seed('Charm_Nest_Open/drive', { mode: 'standby', runMode: 'auto', cloudSteps: ['pull', 'claim', 'pool', 'plan', 'nest', 'files'], at: T0 - 3600e3 });
  F.seed('Charm_Nest_Open/run', { runId: RUN });
  F.seed('Charm_Nest_Runs/' + RUN, { runId: RUN, status: 'running', step: 'nest', mode: 'auto', day: '2026-11-20', releasePolicy: 2, lines: {}, errors: [], startedAt: T0 - 4 * 3600e3 });
  F.seed('Charm_Nest_Run_Carrier/' + RUN, { runId: RUN, carrier: { dev: 'cloud', by: 'Cloud', at: T0, since: T0 - 3600e3 } });
}
/** The writer's context for one sheet's S8, as Finish.run builds it: Lib.call fenced on the sheet's task nonce, under the job's unit. */
function writerX(sheetId, job) {
  const nonce = 'n' + sheetId.replace(/[^\w]/g, '');
  F.seed('Charm_Nest_Finish/' + sheetId, { sheetId, runId: RUN, nonce, state: 'running', heartbeat: true, startedAt: Date.now(), beatAt: Date.now() });
  const task = { runId: RUN, job: Object.assign({ jobId: 'fin-test-' + sheetId, step: 'S8', steps: [] }, job) }, saved = JSON.parse(JSON.stringify(task.job));
  const fence = { path: 'Charm_Nest_Finish/' + sheetId, nonce, runId: RUN }, calls = [];
  const X = { db: F.db, bucket: F.bucket, sheetId, task, notes: [], log: () => {}, live: () => {}, calls, saved,
    saveTask: async p => { Object.assign(task, p); },
    call: async (body, unit) => { calls.push(JSON.parse(JSON.stringify(body))); return lib.call(body, { unit: `finish|${sheetId}|${saved.jobId}|${unit}`, fence }); },
    read: body => lib.call(body, {}) };
  return X;
}




const prove=async(name,kind='gold',opts={})=>{
 F.reset();seedWorld();
 const id='fixture',jobId='nest-fixture',order='3700000123',pool=order+'_3111111111_1',ch=charm(pool,order,{metal:kind});
 const current={...pl(pool,40),hash:ch.hash,scale:.971*1.11};
 const report={frontInSheet:1,placements:[{...current}],verification:{ok:true}};
 const row=sheet(id,{fileBase:'standalone_test',metal:kind,charms:[ch],placements:[current],poolIds:[pool],orders:[order],previewRev:3,outputs:{ai:{url:'https://example.invalid/file.ai',path:'file.ai'},report:{path:'saved.json',url:'https://example.invalid/json'},preview:{url:'https://example.invalid/preview',path:'file.png'}},filesOwed:T0});
 const result={endedBy:'cap',trials:1,placements:[{...current}],rejects:[]};
 if(opts.edit)opts.edit(report.placements[0],report,row,result);
 if(!opts.noFile)await F.bucket.file('saved.json').save(opts.corrupt?'not JSON':JSON.stringify(report));
 seedSheet(row);
 F.seed('Charm_Nest_Jobs/'+jobId,{sheetId:id,status:'done',cloud:true,layoutBase:3,layoutRev:3,runId:RUN,result});
 const X=writerX(id,{step:'S0'});X.task.want={at:T0,...(opts.noNest?{}:{nestJobId:jobId})};
 let reads=0; X.bucket={file:path=>({download:()=>{reads++;return F.bucket.file(path).download()}})};
 if(opts.race){
  const call=X.call;
  X.call=async(body,unit)=>{
   if(body.op==='putSheet'){
    const path='Charm_Nest_Sheets/'+id, old=F.doc(path);
    F.seed(path,{...old,layoutRev:old.layoutRev+1});
   }
   return call(body,unit);
  };
 }
 let next;
 try{next=await Finish.STEP.S0(X)}catch(e){if(!e.kind)throw e;next=e.kind}
 const r=F.doc('Charm_Nest_Sheets/'+id);
 assert.equal(next, opts.expected||'S1',name);
 if(next==='S8')assert.equal(reads,1);
 if(name.endsWith('nest moved'))assert.equal(reads,0);
 if(opts.race)assert.equal(r.previewRev,3,'stale preview was promoted');
 if(opts.race || next==='S1')assert.ok(r.filesOwed,name+' lost drawing request');
 else assert.ok(!r.filesOwed,name+' remained pending');
};
(async()=>{
 for(const metal of ['gold','silver']){
  await prove(metal+' current',metal,{expected:'S8'});
  // A crash after report.json and before preview.png must not promote the earlier picture.
  for(const noNest of [true,false])await prove(metal+' interrupted thumbnail upload',metal,{
   noNest,edit:(_p,_report,row)=>{row.saving=true;row.previewRev=2;}
  });
  await prove(metal+' layout changed during shortcut',metal,{race:true,expected:'superseded'});
  await prove(metal+' layout changed during confirmation',metal,{race:true,noNest:true,expected:'superseded'});
  await prove(metal+' moved',metal,{edit:p=>p.cxPt+=5});
  await prove(metal+' scaled',metal,{edit:p=>p.scale=.971});
  await prove(metal+' rotated',metal,{edit:p=>p.angle=45});
  await prove(metal+' art hash',metal,{edit:p=>p.hash='earlier'});
  await prove(metal+' removed scale',metal,{edit:p=>delete p.scale});
  await prove(metal+' missing report blob',metal,{noFile:true});
  await prove(metal+' missing report path',metal,{edit:(p,r,s)=>delete s.outputs.report});
  await prove(metal+' bad JSON',metal,{corrupt:true});
  await prove(metal+' duplicate in report',metal,{edit:(p,r)=>r.placements.push({...p})});
  await prove(metal+' prior verification failed',metal,{edit:(p,r,s)=>s.verification.ok=false});
  await prove(metal+' no nest, missing report + owed',metal,{noFile:true,noNest:true});
  await prove(metal+' no nest, matching + owed',metal,{noNest:true,expected:'skipped'});
  await prove(metal+' no nest, missing report, no owed',metal,{noFile:true,noNest:true,expected:'skipped',edit:(p,r,s)=>delete s.filesOwed});
  await prove(metal+' art owed',metal,{edit:(p,r,s)=>s.artOwed=T0});
  await prove(metal+' nest moved',metal,{edit:(p,r,s,n)=>n.placements[0].cxPt+=5});
 }
 console.log('Drawing regeneration OK')
})().catch(e=>{console.error(e);process.exitCode=1})
