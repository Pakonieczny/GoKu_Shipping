// Offline. Every request uses a real rule or a real cloud transaction over _cloudFakes.
'use strict';
const assert=require('node:assert/strict');
const F=require('./_cloudFakes.cjs')({now:Date.UTC(2026,11,16,12)});
const Place=require('../../charm-nest-place.js');
const SHEETS='Charm_Nest_Sheets', SETS='Charm_Nest_Sets', RUNS='Charm_Nest_Runs', POOL='Charm_Pool';
const {db}=F,runId='rg-owner-run',run={runId,lines:{}},col=k=>db.collection(k);
const get=(c,id)=>F.doc(c+'/'+id),seed=(c,id,d)=>F.seed(c+'/'+id,d);
const deps={db,col,FV:F.FieldValue,SHEETS,SETS,RUNS,POOL,marked:()=>true,fenced:()=>true,sandbox:()=>false,prefix:()=>'',
  fenceTx:async()=>{},txGetAll:async(tx,refs,mask)=>mask?tx.getAll(...refs,{fieldMask:mask}):tx.getAll(...refs),
  isId:Boolean,isPoolId:Boolean,orderOfKey:k=>String(k).split('_')[0],revTouch:()=>{},feedOrders:()=>{},
  SHEET_DOC_BYTES:900000, Placement:F.load('_charmNestPlacement.js')};
const {placeOnSheet}=F.load('_charmNestPlaceOp.js')(deps);
const sheet=(id,metal,order,setId='set-A')=>{
  const poolId=order+'_'+id+'_1',c={id:'pool:'+poolId,order,poolId,metal};
  return {id,metal,runId,setId,draft:!setId,status:'complete',releaseFull:metal!=='rose',layoutRev:3,contentRev:4,
    charms:[c],orders:[order],poolIds:[poolId],placements:[{id:c.id,cxPt:9,cyPt:10,angle:0,scale:.93}]};
};
const gf=sheet('1101','gold','9001'),ss=sheet('1102','silver','9002'),rg=sheet('1103','rose','9001');
const gf2=sheet('1104','gold','9003','set-B'),rg2=sheet('1105','rose','9003','set-B');
const member=(q)=>({sheetId:q.id,poolId:q.poolIds[0],sheet:(q.metal==='gold'?'GF':'SS')+'_Dec.16_Set1'});
const group=(id,records)=>({runId,setId:id,sheetIds:records.map(q=>q.id),orders:Object.fromEntries(records.filter(q=>q.metal!=='rose').map(q=>[q.orders[0],{lines:{test:{copies:[member(q)]}}}]))});
const A=group('set-A',[gf,ss,rg]),B=group('set-B',[gf2,rg2]);
const makeRow=(orderId,txn='3001')=>({orderId,poolId:orderId+'_'+txn+'_1',runId,material:'rose',state:'pooled',sku:'STAR',areaPt2:20,widthPt:6,heightPt:5,quantity:1,copy:1});
const mixed=makeRow('9002'),plain=makeRow('9004'),foreign=makeRow('9003');
const choose=(row,records,sets)=>Place.recordHost({run,records,sets}).rules.chooseSheet({run,metal:'rose',rid:row.orderId,list:[],matePages:[]});
const seeded=(records=[gf,ss,rg,gf2],sets=[A,group('set-B',[gf2])])=>{
  F.reset();F.hooks.beforeCommit=null; F.hooks.skip=0;
  seed(RUNS,runId,run);
  for(const q of records)seed(SHEETS,q.id,q);
  for(const s of sets)seed(SETS,s.setId,s);
  for(const row of [mixed,plain,foreign])seed(POOL,row.poolId,row);
};
const body=(row=mixed,records=[gf,ss,rg,gf2],sets=[A,group('set-B',[gf2])])=>{
  const d=choose(row,records,sets);
  assert.ok(!d.wait && d.page.sheetId===rg.id,'the planner first chose the open RG section');
  return {runId,sheetId:rg.id,layoutBase:rg.layoutRev,contentBase:rg.contentRev,rosePartner:d.rosePartner,pieces:[Place.charmOfRow(row,row,Date.now())]};
};
const reject=async(req,reason)=>{
  const prior=get(SHEETS,req.sheetId),row=req.pieces[0].poolId;
  const r=await placeOnSheet(req);
  assert.equal(r?.status,409,reason+' '+JSON.stringify(r));
  assert.deepEqual(get(SHEETS,req.sheetId),prior);
  assert.ok(!get(POOL,row)?.sheetId);
};
const cases=[];
const test=(name,fn)=>cases.push([name,fn]);
test('existing member admits a matching mixed order and preserves membership',async()=>{
  const req=body(),old=get(SETS,A.setId),r=await placeOnSheet(req);
  assert.equal(r.ok,true,JSON.stringify(r));assert.deepEqual(get(SETS,A.setId),old);
  assert.deepEqual(get(SHEETS,rg.id).placements,rg.placements);
});
test('foreign order waits, ordinary RG-only piece can still join',async()=>{
  const pick=choose(foreign,[gf,ss,rg,gf2],[A,group('set-B',[gf2])]);
  assert.ok(pick.wait);assert.equal(pick.wait.cut,'section');
  const r=await placeOnSheet(body(plain));assert.equal(r.ok,true,JSON.stringify(r));
});
test('finished set at transaction retry stops the placement',async()=>{
  const req=body(); F.hooks.beforeCommit=()=>seed(SETS,A.setId,{...A,completedAt:Date.now()});
  await reject(req,'finished set');
});
for(const [name,patch] of [
 ['partner moved to another set',{setId:'set-B'}],
 ['partner lost its placement',{placements:[]}],
 ['partner shipped',{shippedOut:{[ss.poolIds[0]]:true}}],
 ['partner laser complete',{laserDoneAt:Date.now()}],
 ['partner archived',{archived:true}]
]) test(name+' while placing must invalidate the old proof',async()=>{
  const req=body(); F.hooks.beforeCommit=()=>seed(SHEETS,ss.id,{...ss,...patch});
  await reject(req,name);
});
test('a set with another active RG cannot receive a duplicate section',async()=>{
  const req=body(),duplicate=sheet('7701','rose','9003');
  seed(SHEETS,duplicate.id,duplicate);seed(SETS,A.setId,{...A,sheetIds:[...A.sheetIds,duplicate.id]});
  await reject(req,'duplicate RG');
});
test('a newly mixed order cannot use an RG-only request from the previous snapshot',async()=>{
  const req=body(plain),late=sheet('7702','silver',plain.orderId,'set-B');
  seed(SHEETS,late.id,late);seed(SETS,B.setId,group('set-B',[gf2,late]));
  await reject(req,'partner arrived in a different set');
});
test('a draft whose partner set has finished cannot admit a new mixed order',async()=>{
  const draft={...rg,setId:null,draft:true},set=group('set-A',[gf,ss]);
  seeded([gf,ss,draft],[set]);
  const req=body(mixed,[gf,ss,draft],[set]);
  seed(SETS,set.setId,{...set,completedAt:Date.now()});
  await reject(req,'associated set just finished');
});

for(const state of [{completedAt:1},{committedAt:1},{processReady:true},{status:'completed'}])
  test('a matched draft must stop on '+Object.keys(state)[0],async()=>{
    const q={...rg,draft:true,setId:null,autoMatched:A.setId}, sets=[{...group(A.setId,[gf,ss]),...state}];
    for(const row of [mixed,plain])assert.ok(choose(row,[gf,ss,q],sets).wait,'no new work when its set is closed');
  });
test('two writers opening the first draft cannot both create it',async()=>{
  seeded([],[]);
  const add=row=>placeOnSheet({runId,create:{metal:'rose',page:1},pieces:[Place.charmOfRow(row,row,Date.now())]});
  const results=await Promise.all([add(mixed),add(plain)]);
  assert.equal(results.filter(x=>x.ok).length,1);
  assert.equal(F.list(SHEETS).length,1);
  assert.equal(F.list(POOL).filter(x=>x.sheetId).length,1);
});
const STOCK='Charm_Nest_Rose_Stock';
const Stock=F.load('_charmNestRoseStock.js'),Readiness=require('../../charm-nest-readiness.js'),remnants=F.load('_charmNestRemnants.js')(deps);
const api=Stock({db,col,FV:F.FieldValue,Readiness,recordRemnant:remnants.recordRemnant,remnantSync:remnants.sync});
remnants.bind(api);
async function prepared(){
 seeded([gf,ss,rg],[A]);const saved={...rg,verification:{ok:true},dirty:false,saving:false,placedCount:1,outputs:{ai:{url:'saved.ai'},preview:{url:'saved.png'}}};
 seed(SHEETS,rg.id,saved);
 const claim=await api.roseClaim({sheetId:rg.id,wPt:100,hPt:50}),stockId=claim.stock.id;
 const id=rg.charms[0].id,shapes=[{id,paths:[[[2,2],[12,2],[12,32],[2,32]]]}];
 const p=await api.rosePlan({sheetId:rg.id,stockId,revision:0,fingerprint:Stock.fingerprint(get(SHEETS,rg.id)),shapesJson:JSON.stringify(shapes),allowanceMm:.2,cut:true});
 return {sheetId:rg.id,stockId,revision:0,planHash:p.planHash,via:'auto',setBaseId:A.setId};
}
test('two concurrent attempts reserve only one plate for a draft',async()=>{
  const b={sheetId:rg.id,wPt:100,hPt:50,metal:'rose',nesting:true};
  const res=await Promise.allSettled([api.roseClaim(b),api.roseClaim(b)]);
  assert.ok(res.some(r=>r.status==='fulfilled' && r.value.stock?.id));
  const held=F.list(STOCK).filter(stock=>stock.owner===rg.id);
  assert.equal(held.length,1);assert.equal(get(SHEETS,rg.id).roseStockId,held[0].id);
});
test('an interrupted cut retry records the same cut once, with the profile visible to the next section',async()=>{
  const arg=await prepared();
  const cut=await api.roseRecordCut(arg), replay=await api.roseRecordCut(arg);
  assert.equal(cut.cut.at,replay.cut.at);
  assert.equal(get(STOCK,arg.stockId).revision,1);
  const state=await api.roseGet({stockId:arg.stockId});
  assert.equal(state.cuts.length,1);
  assert.equal(state.stock.profileJson,JSON.stringify(JSON.parse(state.cuts[0].planJson).profile));
});
for(const [name,change] of [
 ['a GF or SS member resumed filling',()=>seed(SHEETS,ss.id,{...ss,releaseFull:false})],
 ['the set just completed',()=>seed(SETS,A.setId,{...A,completedAt:Date.now()})],
 ['a required RG piece is still absent',()=>seed(RUNS,runId,{...run,lines:{incoming:{orderId:'9002',material:'rose',state:'pooled',poolIds:[mixed.poolId]}}})]
])test('an automatic cut rechecks when '+name,async()=>{
  const arg=await prepared();
  F.hooks.beforeCommit=change;
  const result=await api.roseRecordCut(arg).catch(e=>({error:e.message}));
  assert.ok(!result.ok && result.error,'must stop before recording the cut');
  assert.equal(get(STOCK,arg.stockId).revision,0);
  assert.equal(get(STOCK,arg.stockId).owner,rg.id);
  assert.ok(!get(SHEETS,rg.id).roseCutAt);
  assert.equal((await api.roseGet({stockId:arg.stockId})).cuts.length,0);
});
test('a stale fresh selection cannot skip or steal the successor’s physical stock',async()=>{
  const arg=await prepared();await api.roseRecordCut(arg);
  const draft=sheet('1121','rose',plain.orderId,null);
  seed(SHEETS,draft.id,{...draft,greenLeftover:{stockId:arg.stockId,from:rg.id,revision:1}});
  const b={sheetId:draft.id,metal:'rose',wPt:100,hPt:50,nesting:true};
  await assert.rejects(api.roseClaim({...b,fresh:true}));
  await assert.rejects(api.roseClaim({...b,stockId:arg.stockId,revision:1,exact:true}));
  await assert.rejects(remnants.ops.partialClaim({id:arg.stockId+'-1',sheetId:draft.id,metal:'rose',swap:true}));
  assert.equal(F.list(STOCK).length,1,'no new plate before trying the right-hand side');
  const successors=F.list(SHEETS).filter(q=>q.metal==='rose'&&q.draft&&q._id!==draft.id);
  assert.equal(successors.length,1);
  const successor=successors[0],id=successor._id;
  assert.ok(!successor.setId);
  const claim=await api.roseClaim({...b,sheetId:id,stockId:arg.stockId,revision:1,exact:true});
  assert.equal(claim.stock.id,arg.stockId);assert.ok(claim.stock.profileJson);
  assert.equal(get(STOCK,arg.stockId).owner,id);
  const record=get('Charm_Nest_Remnants',arg.stockId+'-1');
  assert.equal(record.status,'inUse');assert.equal(record.inUseBySheetId,id);
});

test('a draft linked through its own pieces cannot be redirected by a stale request',async()=>{
  const draft={...rg,draft:true,setId:null},s=group('set-A',[gf,ss]),t=group('set-B',[gf2]),list=[gf,ss,draft,gf2];
  seeded(list,[s,t]);
  const req=body(mixed,list,[s,t]),moved={...ss,setId:t.setId};
  seed(SHEETS,ss.id,moved);seed(SETS,s.setId,group('set-A',[gf]));seed(SETS,t.setId,group('set-B',[gf2,moved]));
  await reject(req,'must not bridge the two existing sets');
});
test('RG-only additions still check the existing partners of an untagged draft',async()=>{
  const draft={...rg,setId:null,draft:true},set=group('set-A',[gf,ss]);
  seeded([gf,ss,draft],[set]);
  const req=body(plain,[gf,ss,draft],[set]);
  seed(SETS,set.setId,{...set,completedAt:Date.now()});
  await reject(req,'prior GF partner belongs to a finished set');
});
const unit=F.load('_charmNestPlaceUnit.js');
async function overflow(exhausted,extra=[]){
  const src={...rg,roseCutAt:222,roseStockId:'plate-left',roseCutRevision:1,roseExhausted:exhausted};
  seeded([gf,ss,src,...extra],[A]);
  seed(POOL,plain.poolId,{...plain,greenWait:src.id,gatheredAt:200});
  const wait={kind:'green',sheetId:src.id,cut:'overflow',at:199};
  const runCopy={runId,lines:{waiting:{state:'waiting',wait,material:'rose',orderId:plain.orderId,poolIds:[plain.poolId]}}};
  seed(RUNS,runId,runCopy);
  const {log}=await waitResume(runCopy),owner=get(POOL,plain.poolId).sheetId;
  const sent=log.filter(b=>b.op==='placeOnSheet').map(b=>({asked:b.sheetId||b.create}));
  return {sent,owner,record:get(SHEETS,owner)};
}
for(const empty of [false,true])test('overflow resumes on the same '+(empty?'empty':'occupied')+' right section',async()=>{
  const n={...sheet('1121','rose','9100',null),roseContinuation:rg.id,roseStockId:'plate-left',roseRevision:1,
    greenLeftover:{stockId:'plate-left',from:rg.id,revision:1}};
  const draft=empty?{...n,charms:[],poolIds:[],orders:[],placements:[]}:n;
  const {sent,owner,record}=await overflow(false,[draft]);
  assert.equal(sent.length,1);assert.equal(owner,draft.id);assert.deepEqual(record.placements,draft.placements);
  assert.deepEqual(record.poolIds,[...draft.poolIds,plain.poolId]);
  assert.equal(F.list(SHEETS).filter(q=>q.metal==='rose').length,2);
});
test('unusable stock with a recorded exhaustion does not permanently strand overflow',async()=>{
  const {sent,owner}=await overflow(true);
  assert.equal(sent.length,1);assert.ok(owner);assert.ok(!sent[0].asked.greenLeftover);
});
for(const scenario of ['required piece','missing part','unreadable part']) test('cut rechecks live order lines on retry with '+scenario,async()=>{
  const arg=await prepared();
  const incoming={orderId:'9002',material:'rose',state:'pooled',poolIds:[mixed.poolId]};
  F.hooks.beforeCommit=()=>{
    seed(RUNS,runId,{runId,liveLines:{ids:['orders-part'],lines:1}});
    if(scenario!=='missing part')seed('Charm_Nest_Run_Live','orders-part',{json:scenario==='unreadable part'?'invalid':JSON.stringify({incoming})});
  };
  await assert.rejects(api.roseRecordCut(arg));
  assert.equal(get(STOCK,arg.stockId).revision,0);assert.ok(!get(SHEETS,rg.id).roseNext);
});
async function nextDraft(){
  const arg=await prepared();await api.roseRecordCut(arg);
  const sheetId=get(SHEETS,rg.id).roseNext,rec=get(SHEETS,sheetId);
  assert.ok(rec && rec.draft && rec.roseStockId===arg.stockId);
  return {sheetId,stockId:arg.stockId,layoutBase:rec.layoutRev,contentBase:rec.contentRev,noRoom:true};
}
test('a stale partial-release request cannot detach the active continuation',async()=>{
  const arg=await nextDraft();
  await assert.rejects(remnants.ops.partialRelease({sheetId:arg.sheetId}));
  assert.equal(get(STOCK,arg.stockId).owner,arg.sheetId);
  assert.equal(get(SHEETS,arg.sheetId).roseStockId,arg.stockId);
  assert.equal(get('Charm_Nest_Remnants',arg.stockId+'-1').inUseBySheetId,arg.sheetId);
});
test('a real no-room result detaches unplaced metal and saves the exclusion atomically',async()=>{
  const arg=await nextDraft(),n=get(SHEETS,arg.sheetId);
  seed(SHEETS,arg.sheetId,{...n,charms:[rg2.charms[0]],poolIds:rg2.poolIds,orders:rg2.orders});
  await api.roseRelease(arg);
  const marked=get(SHEETS,arg.sheetId);
  assert.ok(marked.greenNoRoom.includes(arg.stockId));assert.ok(!marked.roseStockId && !marked.greenLeftover);
  assert.equal(get('Charm_Nest_Remnants',arg.stockId+'-1').status,'available');
  const claim=await api.roseClaim({sheetId:arg.sheetId,wPt:100,hPt:50,metal:'rose',nesting:true,skip:marked.greenNoRoom});
  assert.notEqual(claim.stock.id,arg.stockId);assert.equal(claim.stock.owner,arg.sheetId);
});
for (const patch of [{placements:rg.placements},{layoutRev:9},{contentRev:9}])
  test('a no-room check is stale after a concurrent change to '+Object.keys(patch)[0],async()=>{
    const arg=await nextDraft();
    F.hooks.beforeCommit=()=>seed(SHEETS,arg.sheetId,{...get(SHEETS,arg.sheetId),...patch});
    await assert.rejects(api.roseRelease(arg));
    assert.equal(get(STOCK,arg.stockId).owner,arg.sheetId);
    assert.equal(get(SHEETS,arg.sheetId).roseStockId,arg.stockId);
    assert.equal(get('Charm_Nest_Remnants',arg.stockId+'-1').inUseBySheetId,arg.sheetId);
  });
const Faces=require('../../charm-nest-engrave-faces.js');
const extra={...sheet('1121','rose','9004',null).charms[0],poolId:plain.poolId,id:'pool:'+plain.poolId};
const pExtra={id:extra.id,cxPt:75,cyPt:17,angle:15,scale:1.14};
async function prepareSplit(){
  const arg=await prepared();
  const claim=await api.roseClaim({...arg,nesting:true,metal:'rose',wPt:100,hPt:50});
  const row={...plain,state:'written',sheetId:rg.id,sheetName:'RG_Set_A',setId:rg.setId};
  seed(POOL,extra.poolId,row);
  const backPool=['front','back'].map(face=>({...row,face,approved:true}));
  for(const face of backPool)seed('Charm_Pool_Back',Faces.recKey(extra.poolId,face.face),face);
  const rec={...get(SHEETS,rg.id),charms:[...rg.charms,extra],poolIds:[...rg.poolIds,extra.poolId],orders:[...rg.orders,extra.order],placements:[...rg.placements,pExtra],backPool,dirty:false,placedCount:2};
  seed(SHEETS,rg.id,rec);
  const set=get(SETS,A.setId),Core=require('../../charm-nest-assembly-core.js');
  Core.addCopies(set,{...rec,sheetId:rg.id,fileBase:row.sheetName},k=>({...get(POOL,k),transactionId:k.split('_')[1]}));
  assert.ok(set.orders[plain.orderId]);seed(SETS,A.setId,set);
  const shapes=[...JSON.parse(claim.protectedJson).shapes,{id:extra.id,paths:[[[70,10],[80,10],[80,24],[70,24]]]}];
  const plan=await api.rosePlan({...arg,fingerprint:Stock.fingerprint(rec),shapesJson:JSON.stringify(shapes),allowanceMm:.2,cut:true});
  return {...arg,planHash:plan.planHash};
}
test('the saved boundary gives the set only its left pieces and preserves the right placements and both approvals',async()=>{
  const arg=await prepareSplit();
  const [a,b]=await Promise.all([api.roseRecordCut(arg),api.roseRecordCut(arg)]);
  assert.equal(a.cut.at,b.cut.at);
  const left=get(SHEETS,rg.id),right=get(SHEETS,left.roseNext);
  assert.deepEqual(left.poolIds,rg.poolIds);assert.deepEqual(left.placements,rg.placements);
  assert.deepEqual(left.orders,rg.orders);assert.equal(left.setId,A.setId);
  assert.ok(!left.outputs?.ai);assert.ok(left.filesOwed);assert.equal(left.backPool.length,0);
  assert.ok(right.draft && !right.setId);assert.equal(right.roseStockId,arg.stockId);
  assert.equal(right.roseRevision,1);assert.equal(get(STOCK,arg.stockId).owner,right.id);
  assert.deepEqual(right.placements,[pExtra]);assert.deepEqual(right.poolIds,[extra.poolId]);
  assert.deepEqual(right.orders,[plain.orderId]);assert.equal(right.backPool.length,2);
  assert.equal(get(POOL,extra.poolId).sheetId,right.id);
  assert.ok(!get(SETS,A.setId).orders[plain.orderId]);
  assert.equal(get(SETS,A.setId).orders[rg.orders[0]].lines[rg.id].copies[0].poolId,rg.poolIds[0]);
  assert.notEqual(get(POOL,extra.poolId).sheetName,'RG_Set_A');
  for(const face of ['front','back']){
    const record=get('Charm_Pool_Back',Faces.recKey(extra.poolId,face));
    assert.ok(record.approved);assert.equal(record.sheetId,right.id);assert.equal(record.setId,null);
  }
  const history=await api.roseGet({stockId:arg.stockId});
  assert.equal(history.cuts.length,1);
  assert.deepEqual(JSON.parse(history.cuts[0].planJson).shapes.map(q=>q.id),[rg.charms[0].id]);
  assert.equal(F.list(SHEETS).filter(q=>q.metal==='rose').length,2);
});
for(const state of ['abandoned','superseded','committed','labelled','held']) test('a right-hand piece marked '+state+' before the split stops the cut',async()=>{
  const arg=await prepareSplit();
  F.hooks.beforeCommit=()=>seed(POOL,extra.poolId,{...get(POOL,extra.poolId),state});
  await assert.rejects(api.roseRecordCut(arg));
  assert.equal(get(STOCK,arg.stockId).revision,0);assert.ok(!get(SHEETS,rg.id).roseNext);
  assert.equal(get(POOL,extra.poolId).sheetId,rg.id);
});
test('both sides are rechecked if an order on the right gains a partner in the set before cutting',async()=>{
  const arg=await prepareSplit(),late=sheet('1132','silver',plain.orderId);
  seed(SHEETS,late.id,late);
  seed(RUNS,runId,{...run,lines:{later:{...plain,poolIds:[plain.poolId]}}});
  F.hooks.beforeCommit=()=>seed(SETS,A.setId,group(A.setId,[gf,ss,rg,late]));
  await assert.rejects(api.roseRecordCut(arg));
  assert.equal(get(STOCK,arg.stockId).revision,0);assert.ok(!get(SHEETS,rg.id).roseNext);
});
async function restartNoRoom(afterClaim=false){
  const step=F.load('_charmNestNestStep.js'),arg=await nextDraft(),old=get(SHEETS,arg.sheetId);
  const job={id:'nest-interrupted',sheetId:old.id,kind:'nest',status:'done',endedBy:'no-room',roseStockId:arg.stockId,layoutBase:old.layoutRev,contentBase:old.contentRev,runId,auto:true};
  const draft={...old,dirty:true,charms:[extra],poolIds:[extra.poolId],orders:[extra.order],nestJob:{id:job.id,status:'done'}};
  seed(SHEETS,draft.id,draft);seed('Charm_Nest_Jobs',job.id,job);
  await api.roseRelease(arg);
  if(afterClaim)await api.roseClaim({sheetId:draft.id,metal:'rose',nesting:true,wPt:100,hPt:50,skip:[arg.stockId]});
  const calls=[],ctx={db,runId,run:{runId,status:'running',lines:{}},call:async b=>{calls.push(b);return {ok:true};},cursor:{},budgetEnd:Date.now()+30000};
  const result=await step.nestUnit(ctx);
  return {calls,result,arg};
}
for(const afterClaim of [false,true]) test('no-room recovery resumes after '+(afterClaim?'the replacement claim':'release'),async()=>{
  const {arg,calls}=await restartNoRoom(afterClaim);
  assert.deepEqual(calls.map(b=>b.op),['roseClaim','nestStart']);
  assert.equal(calls[0].sheetId,arg.sheetId);assert.equal(calls[1].sheetId,arg.sheetId);
  assert.ok(calls[0].skip.includes(arg.stockId));
  assert.notEqual(calls[0].stockId,arg.stockId);
});
for(const patch of [{setId:B.setId},{runId:'other-run'},{material:'gold'}])test('a right-hand piece that changed '+Object.keys(patch)[0]+' before commit stops the transfer',async()=>{
  const arg=await prepareSplit();
  F.hooks.beforeCommit=()=>seed(POOL,extra.poolId,{...get(POOL,extra.poolId),...patch});
  await assert.rejects(api.roseRecordCut(arg));assert.equal(get(STOCK,arg.stockId).revision,0);
});
async function waitResume(run){
  const log=[];
  const call=async b=>{
    log.push(b);
    if(b.op==='runLinesPatch')return {ok:true};
    if(b.op==='placeOnSheet')return placeOnSheet(b);
    throw Error(b.op);
  };
  const restart=structuredClone(run);
  await unit.placeAll({db,run:restart,runId,call,read:async()=>({status:200})});
  return {restart,log};
}
async function waitingSequence(){
  const arg=await prepared();
  seed(SHEETS,gf2.id,gf2);seed(SETS,B.setId,group(B.setId,[gf2]));
  const original={runId,lines:{q:{orderId:foreign.orderId,state:'pooled',poolIds:[foreign.poolId],material:'rose'}}};
  seed(RUNS,runId,original);
  const first=await waitResume(original),snapshot=first.restart;
  assert.deepEqual(first.log.map(b=>b.op),['runLinesPatch']);
  assert.equal(snapshot.lines.q.state,'waiting');
  assert.equal(snapshot.lines.q.wait.cut,'section');
  assert.equal(snapshot.lines.q.wait.sheetId,rg.id);
  seed(RUNS,runId,snapshot);
  const again=await waitResume(snapshot);
  assert.deepEqual(again.log,[]);assert.deepEqual(again.restart,snapshot);
  assert.equal(get(STOCK,arg.stockId).revision,0);
  await api.roseRecordCut(arg);
  return {snapshot,id:get(SHEETS,rg.id).roseNext};
}
test('a restarted incompatible order waits without cutting and then resumes once on the right',async()=>{
  const {snapshot,id}=await waitingSequence();
  const after=await waitResume(snapshot);
  assert.equal(get(POOL,foreign.poolId).sheetId,id);
  const patch=after.log.find(b=>b.op==='runLinesPatch').lines.q;
  assert.equal(patch.roseBase.state,'waiting');assert.equal(patch.roseBase.sheetId,rg.id);
  assert.equal(patch.wait,null);assert.equal(patch.roseAfter,null);
  await waitResume(snapshot);
  assert.deepEqual(get(SHEETS,id).poolIds,[foreign.poolId]);
});
test('a waiting order cannot join the successor after its destination also finishes',async()=>{
  const {snapshot,id}=await waitingSequence();
  seed(SETS,B.setId,{...get(SETS,B.setId),committedAt:Date.now()});
  const r=await waitResume(snapshot);
  assert.ok(!get(POOL,foreign.poolId).sheetId);assert.deepEqual(get(SHEETS,id).poolIds,[]);
  assert.equal(r.restart.lines.q.state,'waiting');
});
for(const sharded of [false,true])test('a delayed '+(sharded?'sharded':'inline')+' wake-up cannot physically place a line cancelled before pool cleanup',async()=>{
  const {snapshot,id}=await waitingSequence();
  const lines={q:{...snapshot.lines.q,state:'gone',poolIds:[]}};
  seed(RUNS,runId,sharded?{runId,liveLines:{ids:['new-order-part'],lines:1}}:{runId,lines});
  if(sharded)seed('Charm_Nest_Run_Live','new-order-part',{json:JSON.stringify(lines)});
  await waitResume(snapshot);
  assert.ok(!get(POOL,foreign.poolId).sheetId);assert.deepEqual(get(SHEETS,id).poolIds,[]);
});
test('an automatic claim from an old page must not rebind the rejected plate after no room',async()=>{
  const arg=await nextDraft(),n=get(SHEETS,arg.sheetId);
  seed(SHEETS,n.id,{...n,charms:[extra],poolIds:[extra.poolId],orders:[extra.order]});
  await api.roseRelease(arg);
  await api.roseClaim({sheetId:n.id,wPt:100,hPt:50,metal:'rose',nesting:true}).catch(()=>null);
  assert.notEqual(get(SHEETS,n.id).roseStockId,arg.stockId);
  assert.ok(!get(STOCK,arg.stockId).owner);
});
test('a stale unrelated same-run draft cannot start another plate beside the live right section',async()=>{
  const arg=await nextDraft(),draft=sheet('1121','rose',plain.orderId,null);
  seed(SHEETS,draft.id,draft);
  await assert.rejects(api.roseClaim({sheetId:draft.id,metal:'rose',wPt:100,hPt:50,nesting:true,fresh:true}));
  assert.equal(F.list(STOCK).length,1);assert.equal(get(STOCK,arg.stockId).owner,arg.sheetId);
});
(async()=>{
 let failed=0;
 for(const [name,fn] of cases){seeded();try{await fn();console.log('PASS',name);}catch(e){failed++;console.error('FAIL',name,e.message);}}
 console.log(cases.length-failed+' of '+cases.length+' checks passed');
 if(failed) process.exitCode=1;
})().catch(e=>{console.error(e);process.exitCode=1;});
