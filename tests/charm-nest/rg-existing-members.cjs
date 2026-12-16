'use strict';
// No network or production records. The real placement unit and cloud writes
// run against the same in-memory Firestore as the drive tests.
const assert = require('node:assert/strict');
const F = require('./_cloudFakes.cjs')({now:Date.UTC(2026,11,15)});
const Place = require('../../charm-nest-place.js');
const Unit = F.load('_charmNestPlaceUnit.js');
const runId='run-2026-12-15-review', run={runId,lines:{}}, db=F.db, col=name=>db.collection(name);
const SHEETS='Charm_Nest_Sheets',SETS='Charm_Nest_Sets',POOL='Charm_Pool',RUNS='Charm_Nest_Runs';
const make = (id,metal,setId,order,releaseFull=true) => {
  const poolId=order+'_'+id+'_1', c={id:'pool:'+poolId,poolId,order,metal};
  return {id,runId,metal,setId,draft:!setId,releaseFull,layoutRev:1,contentRev:1,charms:[c],placements:[{id:c.id}],poolIds:[poolId],orders:[order]};
};
const a=make('11','gold','A','1001'), b=make('12','silver','A','1002'), c=make('13','gold','A','1003',false);
const foreign=make('14','gold','B','1004'), loose=make('15','silver',null,'1005',false), rg=make('16','rose',null,'1001',false);
const A={setId:'A',runId,sheetIds:['11','12','13']}, B={setId:'B',runId,sheetIds:['14']};
const records=[a,b,c,foreign,loose,rg],sets=[A,B];
const pick=(rid,list=records,store=sets)=>Place.recordHost({run,records:list,sets:store}).rules.chooseSheet({metal:'rose',rid,run,list:[],matePages:[]});
assert.equal(pick('1003').wait,null);
assert.equal(pick('1003').page.sheetId,rg.id);
assert.equal(pick('1004').wait.cut,'section');
assert.equal(pick('1005').wait.cut,'section');
assert.equal(pick('1006').wait,null);
assert.equal(pick('1003',records,[{...A,sheetIds:['11','12']},B]).wait.kind,'green');
assert.equal(pick('1004',records.map(q=>q===rg?{...q,releaseFull:true}:q)).wait.cut,'section');
assert.equal(pick('1004',records.map(q=>q===rg?{...q,manualEdit:{at:Date.now()}}:q)).wait.cut,'section');
const cutWait=(rows=[])=>Place.roseCutWait(A,records,rows,q=>q.releaseFull);
assert.match(cutWait(),/every/);
c.releaseFull=true;
assert.equal(cutWait(),'');
assert.equal(pick('1004').wait.cut,'section');
const pending={order:{receiptId:'1003'},spec:{material:'rose'},poolIds:['1003_35_1'],state:'pooled'};
assert.match(cutWait([pending]),/1003/);
assert.equal(cutWait([{...pending,state:'gone'}]),'');
assert.equal(cutWait([{...pending,order:{receiptId:'1004'}}]),'');
assert.ok(Place.roseCutWait({...A,sheetIds:[...A.sheetIds,'missing']},records,[],()=>true));
assert.ok(Place.roseCutWait({...A,committedAt:1},records,[],()=>true));
assert.ok(Place.roseWorked({...b,shippedOut:{foo:1}}));
run.lines={pending:{orderId:'1004',material:'gold',state:'pooled',poolIds:['1004_14_2']}};
assert.equal(pick('1004').wait.cut,'partner');
run.lines={};
const real={...rg,setId:'A',draft:false}, active=records.slice(0,-1).concat(real);
const copies=[{sheetId:c.id,poolId:c.poolIds[0],sheet:'GF_Dec.15_Set-A_Sheet-3'}];
const member={...A,sheetIds:[...A.sheetIds,rg.id],orders:{1003:{lines:{13:{copies}}}}};
const target=pick('1003',active,[member,B]);
assert.equal(target.rosePartner.setId,'A');
assert.equal(pick('1004',active,[member,B]).wait.cut,'section');
assert.equal(pick('1003',active,[{...member,completedAt:1},B]).wait.cut,'section');
for(const patch of [{releaseFull:true},{intakeFinalized:true}]){
  const candidate=pick('1003',active.map(p=>p===real?{...real,...patch}:p),[member,B]);
  assert.equal(candidate.rosePartner.setId,'A');
  const draft=pick('1003',records.map(p=>p===rg?{...rg,...patch}:p));
  assert.equal(draft.page.sheetId,rg.id);assert(!draft.wait);
}
assert.match(Place.roseCutWait(A,records,[pending],q=>q.releaseFull,{...rg,roseOverflow:pending.poolIds}),/did not fit/);
const row={poolId:'1003_35_1',orderId:'1003',sku:'EXAMPLE',material:'rose',runId,state:'pooled',widthPt:5,heightPt:6,areaPt2:20,quantity:1,copy:1};
const deps={db,col,marked:()=>true,fenced:()=>true,prefix:()=>'',sandbox:()=>false,revTouch:()=>{},feedOrders:()=>{},
  txGetAll:async(tx,refs)=>tx.getAll(...refs),isId:Boolean,isPoolId:Boolean,orderOfKey:key=>String(key).split('_')[0],
  fenceTx:async()=>{},FV:{serverTimestamp:()=>Date.now()},SHEETS,SETS,POOL,RUNS,SHEET_DOC_BYTES:900000,Placement:F.load('_charmNestPlacement.js')};
const op=F.load('_charmNestPlaceOp.js')(deps);
const seed=(collection,id,data)=>F.seed(collection+'/'+id,data);
const doc=(collection,id)=>F.doc(collection+'/'+id);
const reset=()=>{
  F.reset();seed(RUNS,runId,run);for(const q of records)seed(SHEETS,q.id,q);
  for(const s of sets)seed(SETS,s.setId,s);
};
(async()=>{
  reset();seed(SHEETS,real.id,real);seed(POOL,row.poolId,row);
  const body={runId,sheetId:real.id,layoutBase:1,contentBase:1,rosePartner:target.rosePartner,pieces:[Place.charmOfRow(row,row,Date.now())]};
  seed(SETS,'A',{...member,sheetIds:['11','12',real.id]});
  assert.equal((await op.placeOnSheet(body)).refused,'rosePartner');
  seed(SETS,'A',member);
  seed(SHEETS,real.id,{...real,releaseFull:true,intakeFinalized:true});
  const result=await op.placeOnSheet(body);
  assert.ok(result.ok,JSON.stringify(result));
  assert.equal(doc(POOL,row.poolId).sheetId,real.id);
  assert.equal(doc(SHEETS,real.id).releaseFull,false);
  assert.deepEqual(doc(SETS,'A').sheetIds,member.sheetIds);
  reset();seed(SHEETS,c.id,{...c,releaseFull:false});
  const outside={...row,orderId:'1004',poolId:'1004_35_1'};
  seed(POOL,outside.poolId,outside);
  const saved={key:{orderId:'1004',material:'rose',poolIds:[outside.poolId],state:'pooled'}};
  let attempts=0, writes=0, lost=true, left=null;
  const ctx=()=>({db,runId,run:{runId,lines:JSON.parse(JSON.stringify(saved))},read:async()=>({status:200}),call:async cmd=>{
    if(cmd.op==='runLinesPatch'){writes++; for(const [k,{roseBase,...patch}] of Object.entries(cmd.lines))Object.assign(saved[k],patch);return {ok:true,status:200};}
    if(cmd.op==='placeOnSheet'){attempts++;left=cmd.create?.greenLeftover;
      const reply=await op.placeOnSheet(cmd);assert.ok(reply.ok,JSON.stringify(reply));
      if(lost){lost=false;throw Error('lost receipt');}return reply;
    }
    throw Error(cmd.op);
  }});
  await Unit.placeAll(ctx());assert.equal(saved.key.wait.cut,'section');assert.equal(attempts,0);
  const before=writes;await Unit.placeAll(ctx());assert.equal(writes,before);
  const cut={...rg,roseCutAt:10,roseStockId:'plate-a',roseCutRevision:2};
  seed(SHEETS,cut.id,cut);
  seed(SHEETS,'other',{...cut,id:'other',roseCutAt:20,roseStockId:'plate-b',roseCutRevision:3});
  seed('Charm_Nest_Runs',runId,{runId,lines:saved});
  await assert.rejects(Unit.placeAll(ctx()),/lost receipt/);
  assert.equal(left.stockId,'plate-a');assert.equal(left.revision,2);
  await Unit.placeAll(ctx());assert.equal(attempts,1);assert.equal(saved.key.state,'pooled');assert.equal(saved.key.roseAfter,null);
  const made=doc(SHEETS,doc(POOL,outside.poolId).sheetId);
  assert.equal(made.greenLeftover.stockId,'plate-a');assert.deepEqual(made.poolIds,[outside.poolId]);
  console.log('PASS rg-existing-members');
})().catch(e=>{console.error(e);process.exitCode=1;});
