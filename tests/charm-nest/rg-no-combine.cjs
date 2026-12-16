// In-memory cloud transactions. No live data or network, no browser.
// node tests/charm-nest/rg-no-combine.cjs
'use strict';
const assert = require('node:assert/strict');
const F = require('./_cloudFakes.cjs')({now: Date.UTC(2026,11,15,18)});
const runId='run-no-combine', A='rg-first', B='rg-second';
const SHEETS='Charm_Nest_Sheets', POOL='Charm_Pool', RUNS='Charm_Nest_Runs', SETS='Charm_Nest_Sets', BACK='Charm_Pool_Back';
const db=F.db, col=name=>db.collection(name), str=(v,n)=>String(v??'').slice(0,n||200);
const Faces=require('../../charm-nest-engrave-faces.js'), Place=require('../../charm-nest-place.js');
const deps={db,col,FV:F.FieldValue, prefix:()=>'', sandbox:()=>false, marked:()=>true, fenced:()=>true, fenceTx:async()=>{},
  txGetAll:async(tx,refs,fields)=>fields?tx.getAll(...refs,{fieldMask:fields}):tx.getAll(...refs),
  revTouch:()=>{},feedOrders:()=>{}, SHEETS,POOL,RUNS,SETS,BACK,Faces,Placement:F.load('_charmNestPlacement.js'),
  sheetBack:r=>r,recKeyOf:r=>Faces.recKey(r.poolId,Faces.faceOf(r)), isId:Boolean, isPoolId:Boolean, orderOfKey:k=>k.split('_')[0], str,num:v=>Number(v)||0,
  SHEET_DOC_BYTES:900000, OPS:{}, NO_GEN_BUMP:new Set()};
const ops=F.load('_charmNestCmdOps.js')(deps), Exec=F.load('_charmNestCmdExec.js').EXEC;
const Combine=F.load('_charmNestCombine.js'), lib=F.load('charmNestLibrary.js');
const {placeOnSheet}=F.load('_charmNestPlaceOp.js')(deps);
F.load('_charmNestFinishOps.js').install(deps);
const {finishOverflow}=deps.OPS;
const doc=(c,id)=>F.doc(c+'/'+id), seed=(c,id,d)=>F.seed(c+'/'+id,d);
const src=(id,order)=>({id:'pool:'+id,poolId:id,order,metal:'rose',sku:'HEART',widthPt:5,heightPt:6,areaPt2:19});
const seated=src('1001_001_1','1001'), loose=src('1002_002_1','1002'), other=src('1003_003_1','1003');
const P=loose.poolId;
const poses=[{poolId:P,cxPt:50,cyPt:35,angle:0}];
const run={runId,lines:{line:{orderId:loose.order,material:'rose',state:'pooled',poolIds:[P]}}};
function reset(extra={}){
  F.reset();seed(RUNS,runId,run);
  for(const [id,charms] of [[A,[seated,loose]],[B,[other]]]){
    const c=charms[0],poolIds=charms.map(x=>x.poolId),backPool=[];
    for(const m of charms)seed(POOL,m.poolId,{...m,runId,orderId:m.order,material:'rose',state:m===loose?'engraved':'pooled',sheetId:id});
    if(id===A)for(const face of ['back','front']){
      const r={poolId:P,face,sheetId:id,sku:'HEART',approvedBy:'Fixture',approvedAt:101,invalidated:false};
      seed(BACK,Faces.recKey(P,face),r); backPool.push(r);
    }
    seed(SHEETS,id,{id,runId,draft:true,metal:'rose',page:id===A?1:2,charms,poolIds,backPool,orders:charms.map(x=>x.order),
      placements:[{id:c.id,cxPt:30,cyPt:30,angle:5,scale:.92}],layoutRev:4,contentRev:6,...(id===A?{rejects:[loose.id],...extra}:{})});
  }
}
const ctx={db,run,runId,cloudSteps:['nest','files'],read:async()=>({status:200}),call:async b=>assert.fail('unexpected write '+b.op)};
const move={runId,from:{sheetId:A,layoutBase:4,contentBase:6},to:{sheetId:B,layoutBase:4,contentBase:6},poolIds:[P]};
const overflow={runId,id:A,layoutBase:4,contentBase:6,pieceIds:[loose.id],to:move.to};
const place=()=>placeOnSheet({runId,sheetId:B,layoutBase:4,contentBase:6,pieces:[loose]});
const before=()=>JSON.stringify([...F.store]);
async function denied(fn){
  const was=before(), count=F.count();
  const r=await fn();
  assert.equal(r?.status,409,JSON.stringify(r));
  assert.equal(F.since(count).writes,0);
  assert.equal(before(),was);
}
const cases=[];
const test=(name,fn)=>cases.push([name,fn]);
test('new commands refused before enqueue',async()=>{
  for(const type of ['rgmerge','empty','consolidate','restorenest'])await denied(()=>lib.ops.runCmdPut({runId,dev:'test',cmd:{type,metal:'rose',sheetId:A,targetId:B}}));
});
test('old requests and incorrect metal hints are refused from actual records',async()=>{
  for(const [type,args,work={}] of [['rgmerge',{}, {stage:'move'}],['empty',{}],['empty',{ids:[P]}],
    ['consolidate',{metal:'gold10k',via:'options'}],['restorenest',{fromId:B,sourceId:'old-job'}]]){
    const a={sheetId:A,sourceId:A,targetId:B,...args}, was=before();
    const r=await Exec[type]({ctx,a,work,cmd:{by:'Fixture'}});
    assert.equal(r?.done?.ok,false,JSON.stringify(r));
    assert.match(r.done.text,/Rose Gold|10K/);assert.equal(before(),was);
  }
});
test('automatic combine, draft targets and split-order gather',async()=>{
  assert.equal(Combine.plan(await Combine.look(ctx)),null);
  assert.equal((await Combine.judgeMove(ctx,A,B)).ok,false);
  assert.deepEqual((await Combine.targetsFor(ctx,A)).targets,[]);
  assert.deepEqual(Place.gatherPlanRec([doc(SHEETS,A),{...doc(SHEETS,B),charms:[{...other,order:loose.order}]}],[],run),[]);
});
test('legacy transaction, whole and partial move, recovery and manual drop',async()=>{
  await denied(()=>ops.cmdRoseMerge({runId,sheetId:A,targetId:B}));
  for(const poolIds of [undefined,[P]])await denied(()=>ops.cmdMovePieces({...move,poolIds}));
  for(const dry of [false,true]){
    await denied(()=>ops.cmdRestoreNest({runId,from:[A],sheetId:B,jobId:'old-job',dry}));
    for(const fill of [false,true])await denied(()=>ops.cmdHopPieces({...move,poses,fill,dry,free:true}));
  }
});
test('stale fit, changed pool owner and live manual layout are preserved',async()=>{
  await denied(()=>finishOverflow({...overflow,layoutBase:2}));
  await denied(()=>finishOverflow({...overflow,contentBase:2}));
  seed(POOL,P,{...doc(POOL,P),sheetId:B});await denied(()=>finishOverflow(overflow));
  reset({manualEdit:{at:Date.now()}});await denied(()=>finishOverflow(overflow));
});
test('uncut overflow queues exactly once, retaining both approvals and the original placement',async()=>{
  const target=doc(SHEETS,B),saved=doc(SHEETS,A).placements;
  const r=await finishOverflow(overflow);assert.ok(r.queued,JSON.stringify(r));
  assert.deepEqual(doc(SHEETS,B),target);assert.equal(F.list(SHEETS).length,2);
  assert.deepEqual(doc(SHEETS,A).placements,saved);assert.deepEqual(doc(SHEETS,A).roseOverflow,[P]);
  assert.equal(doc(POOL,P).greenWait,A);assert.equal(doc(POOL,P).sheetId,null);
  for(const face of ['front','back']){
    const bk=doc(BACK,Faces.recKey(P,face));assert.equal(bk.sheetId,null);assert.equal(bk.approvedAt,101);
  }
  await denied(()=>finishOverflow(overflow));
});
for(const mark of ['roseCutAt','laserDoneAt'])test(mark+' cannot move a pending piece to another existing layout',async()=>{
  reset({[mark]:Date.now()});await denied(()=>finishOverflow(overflow));
});
test('delayed placement cannot take overflow before its source cut',async()=>{
  assert.ok((await finishOverflow(overflow)).queued);
  await denied(place);
});
test('same-sheet manual recovery ignores foreign pieces and preserves the local scale',async()=>{
  const writes=[], client={...ctx,call:async b=>{writes.push(b);return {ok:true};}};
  const args={sheetId:A,poses:[{poolId:seated.poolId,cxPt:5,cyPt:5,angle:11,scale:.92},{poolId:other.poolId,cxPt:8,cyPt:9,angle:19}]};
  const result=await Exec.renest({ctx:client,a:args,work:{},cmd:{by:'Fixture'}});
  assert.equal(result.done.ok,true);assert.equal(writes.length,1);
  const b=writes[0];assert.equal(b.op,'putSheet');assert.equal(b.sheet.id,A);assert.equal(b.layoutBase,4);assert.equal(b.contentBase,6);
  assert.deepEqual(b.sheet.placements.map(q=>[q.id,q.scale]),[[seated.id,.92]]);
});
test('a newer face on another sheet is never detached by a stale overflow',async()=>{
  const k=Faces.recKey(P,'front');
  seed(BACK,k,{...doc(BACK,k),sheetId:B,approvedAt:999});
  await denied(()=>finishOverflow(overflow));
});
for(const gather of ['on','off'])test('recorded cut restores the engraved piece and both approvals with gather '+gather,async()=>{
  assert.ok((await finishOverflow(overflow)).queued);
  seed(SHEETS,A,{...doc(SHEETS,A),roseCutAt:222,roseCutRevision:3,roseStockId:'plate-first'});
  seed(SHEETS,B,{...doc(SHEETS,B),archived:true});
  const unit=F.load('_charmNestPlaceUnit.js'), sent=[];
  const client={...ctx,run:structuredClone(run),read:async()=>({status:200,items:{'sorter-settings':{f:{gather:{j:JSON.stringify(gather)}}}}}),
    call:async b=>{
      if(b.op==='placeOnSheet'){sent.push(b);return placeOnSheet(b);}
      if(b.op==='runLinesPatch')return {ok:true};
      assert.fail(b.op);
    }};
  await unit.placeAll(client);
  assert.equal(sent.length,1);assert.equal(sent[0].create.greenLeftover.stockId,'plate-first');
  const owner=doc(POOL,P).sheetId;
  assert.ok(owner && owner!==A && owner!==B);
  assert.deepEqual(doc(SHEETS,owner).poolIds,[P]);
  assert.equal(doc(SHEETS,owner).backPool.length,2);
  for(const face of ['front','back'])assert.equal(doc(BACK,Faces.recKey(P,face)).sheetId,owner);
});
test('a leftover hint cannot override the actual plate assigned to the destination',async()=>{
  assert.ok((await finishOverflow(overflow)).queued);
  seed(SHEETS,A,{...doc(SHEETS,A),roseCutAt:222,roseCutRevision:3,roseStockId:'plate-first'});
  seed(SHEETS,B,{...doc(SHEETS,B),roseStockId:'plate-second',greenLeftover:{stockId:'plate-first',from:A,revision:3}});
  await denied(place);
});
test('an approval missing from the sheet summary follows the other face through recovery',async()=>{
  const original=doc(SHEETS,A),front=Faces.recKey(P,'front');
  seed(SHEETS,A,{...original,backPool:original.backPool.filter(x=>x.face==='back')});
  assert.equal(doc(BACK,front).sheetId,A);
  assert.ok((await finishOverflow(overflow)).queued);
  assert.equal(doc(BACK,front).sheetId,null);
  seed(SHEETS,A,{...doc(SHEETS,A),roseCutAt:222,roseCutRevision:3,roseStockId:'plate-first'});
  seed(SHEETS,B,{...doc(SHEETS,B),roseStockId:'plate-first',greenLeftover:{stockId:'plate-first',from:A,revision:3}});
  const r=await place();assert.ok(r.ok,JSON.stringify(r));
  assert.deepEqual(doc(SHEETS,B).backPool.map(q=>q.face).sort(),['back','front']);
  assert.equal(doc(BACK,front).sheetId,B);assert.equal(doc(BACK,front).approvedAt,101);
});
(async()=>{
  let failures=0;
  for(const [name,fn] of cases){reset();try{await fn();console.log('PASS',name);}catch(e){failures++;console.error('FAIL',name,e.message);}}
  assert.equal(failures,0,'Rose Gold separation regressions');
})().catch(e=>{console.error(e);process.exitCode=1;});
