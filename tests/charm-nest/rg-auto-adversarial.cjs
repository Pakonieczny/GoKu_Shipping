// Offline. Green.autoUnit runs the assembly and automatic reserve/plan/cut operations.
// Only vector loading and generic library metadata persistence are simulated.
'use strict';
const assert=require('node:assert/strict');
const F=require('./_cloudFakes.cjs')({now:Date.UTC(2026,11,16,12)});
const Green=F.load('_charmNestGreenLine.js'), Shapes=F.load('_charmNestRoseShapes.js');
const Rose=require('../../charm-nest-rose.js'), Place=require('../../charm-nest-place.js');
const SHEETS='Charm_Nest_Sheets', SETS='Charm_Nest_Sets', POOL='Charm_Pool', RUNS='Charm_Nest_Runs';
const STOCK='Charm_Nest_Rose_Stock', runId='rg-auto', setId='set-auto', rg='11103';
const {db}=F, col=name=>db.collection(name);
const read=(c,k)=>F.doc(c+'/'+k), seed=(c,k,v)=>F.seed(c+'/'+k,v);
const deps={db,col,SHEETS,SETS,RUNS,POOL,FV:F.FieldValue,isId:Boolean,num:n=>+n||0,str:(s,n)=>String(s||'').slice(0,n),revTouch:()=>{}};
const partial=F.load('_charmNestRemnants.js')(deps);
const stock=F.load('_charmNestRoseStock.js')({...deps,Readiness:require('../../charm-nest-readiness.js'),
  recordRemnant:partial.recordRemnant,remnantSync:partial.sync});
partial.bind(stock);
const {ops}=F.load('_charmNestCloudSetOps.js')(deps);
const savedReader=Shapes.forSheet;
Shapes.forSheet=async(ctx,rec)=>Rose.shapes(rec.charms.map(c=>({...c,centerPt:[5,5],members:[],
  outline:{subpaths:[[['m',[0,0]],['l',[10,0]],['l',[10,10]],['l',[0,10]],['h']]]}})),rec.placements);

function sheet(id,metal,orders){
  const poolIds=orders.map(order=>order+'_'+id+'_1');
  const charms=orders.map((order,i)=>({order,id:'pool:'+poolIds[i],poolId:poolIds[i],metal}));
  const placements=charms.map((c,i)=>({id:c.id,cxPt:14,cyPt:12+i*22,angle:i*15,scale:i?1.05:.93}));
  return {id,runId,metal,orders,poolIds,charms,placements,setId,setSeq:1,page:1,layoutRev:3,contentRev:2,
    draft:false,status:'complete',releaseFull:metal!=='rose',placedCount:placements.length,stock:{wPt:100,hPt:50},
    verification:{ok:true},outputs:{ai:'front.ai',preview:'preview'},previewRev:3};
}
const required=order=>({orderId:order,poolIds:[order+'_'+rg+'_1'],material:'rose',state:'written'});
function setup({draft,duplicate,incomplete,missing,one}={}){
  F.reset();F.clock.advance(120000);
  const gf=sheet('11101','gold',['19001']),ss=sheet('11102','silver',['19002']);
  const rose=sheet(rg,'rose',missing||one?['19001']:['19001','19002']);
  const records=[gf,ss,rose];
  if(draft)Object.assign(rose,{draft:true,setId:null,setSeq:null,roseDestination:setId,autoMatched:setId});
  if(incomplete)ss.releaseFull=false;
  if(duplicate)records.push(sheet('11104','rose',['19004']));
  const lines={first:required('19001')};
  if(!one)lines.second={...required('19002'),state:missing?'pooled':'written'};
  const run={runId,lines,status:'running',releasePolicy:2};
  seed(RUNS,runId,run);
  const set={runId,setId,seq:1,group:'dispatch',status:'open',sheetIds:records.filter(q=>!q.draft).map(q=>q.id),orders:{}};
  const Core=require('../../charm-nest-assembly-core.js');
  for(const q of records){
    seed(SHEETS,q.id,q);
    for(const p of q.charms)seed(POOL,p.poolId,{poolId:p.poolId,orderId:p.order,transactionId:q.id,runId,material:q.metal,
      state:q.draft?'nested':'written',sheetId:q.id,setId:q.setId,sku:'STAR',copy:1});
    if(!q.draft)Core.addCopies(set,{...q,sheetId:q.id,fileBase:'Sheet_'+q.id},k=>read(POOL,k));
  }
  seed(SETS,setId,set);
  return {run,rose,calls:[]};
}
async function pass(world,{interrupt,intercept,unit=Green.autoUnit}={}){
  const call=async b=>{
    world.calls.push(b);
    if(intercept)await intercept(b);
    let result;
    if(world.lib && ['putSheet','setUpdate','poolUpdate'].includes(b.op)){
      const response=await world.lib.handler({httpMethod:'POST',headers:{'x-edit-passcode':'test-pass'},body:JSON.stringify(b)});
      const data=JSON.parse(response.body);
      assert.equal(response.statusCode,200,b.op+' '+JSON.stringify(data));result=data;
    }else if(['roseClaim','rosePlan','roseRecordCut','roseReopen'].includes(b.op)){
      try{result=await stock[b.op](b);}catch(e){return {status:409,error:e.message};}
    }else if(['greenStatePut','assemblyStatePut','roseCutAskPut'].includes(b.op)){
      result=await ops[b.op](b);
    }else if(b.op==='putSheet'){
      const id=b.sheet.id;seed(SHEETS,id,{...read(SHEETS,id),...b.sheet});
    }else if(b.op==='setUpdate'){
      const set=read(SETS,b.setId),setRev=(set.setRev||0)+1;
      assert.equal(b.setBase,setRev-1);
      seed(SETS,b.setId,{...set,...b.patch,setRev});result={setRev};
    }else if(b.op==='poolUpdate'){
      for(const k of b.poolIds)seed(POOL,k,{...read(POOL,k),...b.patch});
    }else if(b.op==='runLinesPatch'){
      const run=read(RUNS,runId);
      for(const [k,p] of Object.entries(b.lines))Object.assign(run.lines[k],p);
      seed(RUNS,runId,run);
    }else throw Error('Unexpected operation '+b.op);
    if(interrupt===b.op)throw Error('process interrupted after '+b.op);
    return {ok:true,status:200,...result};
  };
  await unit({db,run:read(RUNS,runId),budgetEnd:Date.now()+15000,call});
}
async function checkResult(world){
  const left=read(SHEETS,rg),right=read(SHEETS,left.roseNext);
  assert.ok(left.roseCutAt,left.autoCutWhy||'no automatic cut');
  assert.equal(left.setId,setId);assert.deepEqual(left.placements,world.rose.placements);
  assert.ok(right && right.draft && !right.setId);
  const svg=Buffer.from(right.roseRemainderPreview.split(',')[1],'base64').toString();
  assert(svg.includes('<polyline') && svg.includes('#008974') && svg.includes('#d8d5d0'));
  assert(!svg.includes('NaN'));
  assert.deepEqual(read(SETS,setId).sheetIds.slice().sort(),['11101','11102',rg]);
  assert.equal(F.list(STOCK).length,1);assert.equal(F.list(SHEETS).length,4);
  const plate=read(STOCK,left.roseStockId);
  assert.equal(plate.revision,1);assert.equal(plate.owner,right.id);
  assert.equal(right.roseStockId,plate.id);assert.equal(right.roseRevision,1);
  const history=await stock.roseGet({stockId:plate.id});
  assert.equal(history.cuts.length,1);
  assert.equal(plate.profileJson,JSON.stringify(JSON.parse(history.cuts[0].planJson).profile));
  assert.equal(read('Charm_Nest_Remnants',plate.id+'-1').inUseBySheetId,right.id);
  const request=world.calls.find(x=>x.op==='roseRecordCut');
  assert.equal(request.via,'auto');assert.equal(request.setBaseId,setId);
  assert.ok(world.calls.find(x=>x.op==='roseClaim').recover,'the worker recovered a saved layout itself');
}
const tests=[], test=(name,fn)=>tests.push([name,fn]);
test('a matching draft joins through the actual Library sheet and set saves',async()=>{
  const w=setup({draft:true});w.lib=F.load('charmNestLibrary.js');
  seed('Charm_Nest_Open','drive',{mode:'off'});w.lib._driveForget();
  await pass(w);await checkResult(w);
  for(const command of ['putSheet','setUpdate','poolUpdate'])assert(w.calls.some(b=>b.op===command),command);
});
for(const draft of [false,true])test('automatic cut for '+(draft?'an associated draft':'an existing member')+' with both partners and both mixed orders',async()=>{
  const w=setup({draft});await pass(w);await checkResult(w);
  F.clock.advance(120000);await pass(w);await checkResult(w);
  assert.equal(w.calls.filter(b=>b.op==='roseRecordCut').length,1);
});
test('one required RG piece waits for the last SS member, then only that section joins the set',async()=>{
  const w=setup({draft:true,one:true,incomplete:true});
  await pass(w);
  assert.equal(F.list(STOCK).length,0);
  assert.ok(!read(SHEETS,rg).roseCutAt);
  const ss=read(SHEETS,'11102');
  seed(SHEETS,ss.id,{...ss,releaseFull:true});
  F.clock.advance(120000);
  await pass(w);await checkResult(w);
  assert.equal(read(SHEETS,rg).placements.length,1);
  assert.equal(w.calls.filter(c=>c.op==='roseRecordCut').length,1);
});
for(const flag of ['incomplete','missing','duplicate'])test(flag+' blocks cutting before physical reservation',async()=>{
  const w=setup({[flag]:true});await pass(w);
  assert.equal(F.list(STOCK).length,0);assert.ok(!read(SHEETS,rg).roseCutAt);
  assert.ok(!w.calls.some(b=>['roseClaim','rosePlan','roseRecordCut','cloudTakeOff'].includes(b.op)));
});
for(const stage of ['roseClaim','rosePlan','roseRecordCut'])test('automatic retry after '+stage+' records one contour',async()=>{
  const w=setup();
  if(stage==='roseClaim'){
    // The recovery branch catches a lost response and leaves a retryable warning.
    await pass(w,{interrupt:stage});
    assert.ok(read(SHEETS,rg).roseStockId);assert.ok(!read(SHEETS,rg).roseCutAt);
    assert.match(read(SHEETS,rg).autoCutWhy,/process interrupted/);
  }else await assert.rejects(pass(w,{interrupt:stage}),/process interrupted/);
  F.clock.advance(120000);await pass(w);await checkResult(w);
});
test('concurrent workers reserve, cut and continue only once',async()=>{
  const w=setup();await Promise.all([pass(w),pass(w)]);await checkResult(w);
});
test('a partner reopening between planning and cutting keeps the stock and retries safely',async()=>{
  const w=setup(),ss=read(SHEETS,'11102');
  await pass(w,{intercept:b=>{if(b.op==='roseRecordCut')seed(SHEETS,ss.id,{...ss,releaseFull:false});}});
  const saved=read(SHEETS,rg);assert.ok(!saved.roseCutAt);assert.ok(!saved.rosePlanHash);
  assert.equal(read(STOCK,saved.roseStockId).revision,0);
  seed(SHEETS,ss.id,ss);F.clock.advance(120000);await pass(w);await checkResult(w);
});
test('a matching line that arrived during a crash can join before an interrupted plan is retried',async()=>{
  const w=setup({one:true});
  await assert.rejects(pass(w,{interrupt:'rosePlan'}),/process interrupted/);
  const run=read(RUNS,runId);run.lines.second={...required('19002'),state:'pooled'};
  seed(RUNS,runId,run);F.clock.advance(120000);await pass(w);
  assert.ok(!read(SHEETS,rg).roseCutAt);
  const host=Place.recordHost({run,records:F.list(SHEETS),sets:F.list(SETS)});
  const pick=host.rules.chooseSheet({run,metal:'rose',rid:'19002',list:[],matePages:[]});
  assert.equal(pick.page?.sheetId,rg,'the interrupted plan must not permanently lock out the required order');
});
for(const protectedLayout of [false,true])test('a previous '+(protectedLayout?'protected':'explicit')+' plan survives a new required order and a stale cancellation',async()=>{
  const w=setup({one:true});
  await assert.rejects(pass(w,{interrupt:'rosePlan'}),/process interrupted/);
  const plan=w.calls.find(b=>b.op==='rosePlan'),before=read(SHEETS,rg);
  if(protectedLayout){
    const claim=await stock.roseClaim({sheetId:rg,metal:'rose',wPt:100,hPt:50,stockId:plan.stockId,nesting:true});
    assert.ok(claim.protectedJson);
    seed(SHEETS,rg,{...read(SHEETS,rg),dirty:false});
  }
  // Reprepare the identical vectors as a person's saved plan, or from a protected boundary.
  await stock.rosePlan({...plan,autoSection:protectedLayout});
  const saved=read(SHEETS,rg);assert.ok(saved.rosePlanHash);assert.ok(!saved.roseAutoPlan);
  const run=read(RUNS,runId);run.lines.second={...required('19002'),state:'pooled'};seed(RUNS,runId,run);
  F.clock.advance(120000);await pass(w);
  const cancel=await stock.roseReopen({sheetId:rg,cancelAuto:true,planBase:before.rosePlanHash});
  assert.equal(cancel.changed,false);
  const current=read(SHEETS,rg);
  assert.ok(!current.roseCutAt);assert.equal(current.rosePlanHash,saved.rosePlanHash);
  assert.equal(current.rosePlanJson,saved.rosePlanJson);assert.equal(current.roseProtectedJson,saved.roseProtectedJson);
  assert.equal(read(STOCK,current.roseStockId).revision,0);
});
for(const incomplete of [false,true])test('a Rose Gold line request '+(incomplete?'waits on an open partner':'records one eligible section'),async()=>{
  const w=setup({incomplete});
  const req=await ops.roseCutAsk({sheetId:rg,by:'fixture',kind:'line'});assert.ok(req.ok);
  await pass(w,{unit:Green.askUnit});
  const result=read('Charm_Nest_Cut_Asks',rg);
  assert.equal(result.state,incomplete?'refused':'done',result.why);
  if(incomplete){
    assert.equal(F.list(STOCK).length,0);assert.ok(!read(SHEETS,rg).roseCutAt);
  }else{
    assert.equal(F.list(STOCK).length,1);assert.ok(read(SHEETS,rg).roseCutAt);
    assert.equal(w.calls.filter(b=>b.op==='roseRecordCut').length,1);
    assert.equal(read(STOCK,read(SHEETS,rg).roseStockId).revision,1);
  }
});
(async()=>{
  let failed=0;
  for(const [name,fn] of tests){
    try{await fn();console.log('PASS',name);}
    catch(e){failed++;console.error('FAIL',name,e.message);}
  }
  assert.deepEqual(F.net.tripwire,[]);assert.deepEqual(F.net.other,[]);
  console.log(tests.length-failed+' of '+tests.length+' automatic checks passed');
  if(failed)process.exitCode=1;
})().catch(e=>{console.error(e);process.exitCode=1;}).finally(()=>{Shapes.forSheet=savedReader;});
