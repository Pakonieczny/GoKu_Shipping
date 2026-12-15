// Exercise the production cursor, transactions, lease, task records and revision checks with a fake clock and database.
const assert=require('node:assert/strict');
const T=1797355000123, F=require('./_cloudFakes.cjs')({now:T}), Files=F.load('_charmEngraveFiles.js'), lib=F.load('charmNestLibrary.js');
const key='4100000001_5000000021', pid=key+'_1', runId='run-recovery', sheetId='sheet-recovery', fence={path:'Charm_Nest_Drive/lease',nonce:'busy',runId};
const cursor='Charm_Nest_Drive/engrave', record='Charm_Nest_Engrave/'+key;
const job={key,state:'approved',approvedBy:'Ann',approvedAt:T-50,place:{lines:['test']},text:'test'};
const line={state:'written',orderId:key.split('_')[0],poolIds:[pid],engraveCandidate:true,engrave:{needed:true,state:'approved',approved:true}};
const calls=[];
function setup(j=job,at=T){
  F.reset();F.clock.set(T);calls.length=0;
  F.seed(fence.path,{nonce:'busy',state:'running'});
  F.seed('Charm_Nest_Run_Carrier/'+runId,{carrier:{dev:'cloud'}});
  F.seed('Charm_Nest_Runs/'+runId,{runId,lines:{[key]:line},status:'running'});
  F.seed(cursor,{runId,oneCount:1,artLook:1,fontNow:2,faceArt:1,since:at-1,pending:{}});
  F.seed(record,{key,rev:1,at,order:line.orderId,rec:JSON.stringify({jobs:[j]})});
  F.seed('Charm_Pool/'+pid,{poolId:pid,sheetId,state:'written'});
  F.seed('Charm_Nest_Sheets/'+sheetId,{id:sheetId,poolIds:[pid],fileBase:'base',folderPath:'fake'});
}
const context=()=>({db:F.db,runId,run:F.doc('Charm_Nest_Runs/'+runId),fence,budgetEnd:Date.now()+120000,read:async b=>{calls.push(b.op+(b.keys?'-keys':''));return lib.call(b,{});},call:(b,unit)=>lib.call(b,{unit,fence})});
async function step(delta=0){
  F.clock.set(T+delta);const start=F.count();calls.length=0;
  await Files.fitUnit(context());
  const {reads,writes}=F.since(start);

  return {reads,writes,keys:calls.filter(k=>k==='engraveSyncGet-keys').length};
}
const tasks=()=>F.list(Files.TASKS);
const update=(fields,rev=2)=>F.seed(record,{...F.doc(record),rev,at:Date.now(),rec:JSON.stringify({jobs:[{...job,...fields}]})});
const latest=()=>JSON.parse(F.doc(record).rec).jobs[0];
(async()=>{
  setup();
  const first=await step(), idle=await step(60000);
  assert.equal(tasks().length,0);
  assert.equal(first.keys+idle.keys,0,'the feed already contains the line, no early rereads');
  assert.equal(idle.writes,1,'only the existing cursor update');
  await step(120001);
  assert.equal(tasks().length,1,'resume even when nothing else changed');
  const task=tasks()[0];
  assert.equal(task.origin,'resume');assert.equal(task.by,job.approvedBy);assert.equal(task.at,job.approvedAt);
  assert.equal((await step(180000)).keys,0,'no extra polling after recovery');
  assert.equal(tasks().length,1);

  // A temporary outage must not consume the pending decision or turn it into a missing job.
  setup();await step();F.clock.set(T+120001);
  const unavailable=context(), read=unavailable.read;
  unavailable.read=b=>b.keys?{status:503,error:'try later'}:read(b);
  await assert.rejects(Files.fitUnit(unavailable), /try later/);
  assert.ok(F.doc(cursor).pending[key]);
  const interrupted=context();
  let fail=true;
  interrupted.db={...F.db,runTransaction:fn=>{
    if(fail){fail=false;throw Error('transient enqueue failure');}
    return F.db.runTransaction(fn);
  }};
  await Files.fitUnit(interrupted);
  assert.equal(tasks().length,0);assert.ok(F.doc(cursor).pending[key]);
  await step(130000);assert.equal(tasks().length,0);
  await step(240002);assert.equal(tasks().length,1);
  // Resume from durable uploads. Stop the worker after the record write but before the run update.
  const outputs={ai:{url:'mock://saved.ai'},png:{url:'mock://saved.png'}};
  const back={poolId:pid,sheetId,approvedAt:task.at,approvedBy:task.by,outputs};
  const saved={...tasks()[0],staged:{[pid]:back}};
  const taskPath=Files.TASKS+'/'+saved.id;
  F.seed(taskPath,saved);
  const env={Fonts:{forJob:async()=>({})},worldLine:async()=>null,sheets:new Map(),
    sheet:async id=>F.doc('Charm_Nest_Sheets/'+id),
    piece:{rows:new Map([[pid,F.doc('Charm_Pool/'+pid)]]),poolRows:async()=>{}}};
  const stop=context(),call=stop.call;
  stop.call=async(b,u)=>{if(b.op==='runLinesPatch')return {status:503,error:'interrupted'};return call(b,u)};
  await assert.rejects(Files.runTask(stop,env,saved),/interrupted/);
  assert.equal(latest().state,'written');assert.equal(F.doc(taskPath).done[pid],true);
  assert.equal(F.doc('Charm_Nest_Runs/'+runId).lines[key].engrave.state,'approved');
  await Files.runTask(context(),env,F.doc(taskPath));
  assert.equal((await lib.call({op:'runGet',runId},{})).run.lines[key].engrave.state,'written');
  assert.equal(F.doc(taskPath).state,'done');assert.equal(latest().engravingSeals.length,1);
  assert.equal(F.list('Charm_Pool_Back').length,1);
  assert.deepEqual(F.list('Charm_Pool_Back')[0].outputs,outputs);

  // When the existing retry budget is exhausted, expose the failed save for review.
  setup(job,T-150000);await step();
  const last={...tasks()[0],errors:4,staged:{[pid]:back}};
  F.seed(Files.TASKS+'/'+last.id,last);
  const blocked=context(),send=blocked.call;
  blocked.call=(b,u)=>b.op==='backPut'?{status:503,error:'storage down'}:send(b,u);
  await Files.backUnit(blocked);
  assert.equal(tasks()[0].state,'failed');
  assert.equal(latest().state,'blocked');
  assert.match(latest().reason,/Press Approve again/);
  assert.equal(F.list('Charm_Pool_Back').length,0);

  // A decision that disappeared while waiting must not be recreated from the cursor.
  setup();await step();F.clock.set(T+1000);update({state:'review',approvedAt:null});
  await step(2000);await step(180000);assert.equal(tasks().length,0);
  assert.deepEqual(F.doc(cursor).pending,{});
  for (const change of [{state:'written'}, {archived:true}, {approving:{at:T+123}}, {state:'none'}, {state:'review'}]){
    setup({...job,...change});await step();await step(120001);
    assert.equal(tasks().length,0);assert.deepEqual(F.doc(cursor).pending,{});
  }
  setup(job,T-150000);
  const normal=await step();
  assert.equal(normal.keys,0);assert.equal(tasks().length,1);
  for(const change of [{state:'review',text:'revised',approvedAt:null}, {approvedAt:T+1}, {approving:{at:T+123}}, {archived:true}, {approvedBy:'Other'}, {text:'changed'}]){
    update(change);const before=F.doc(record);
    assert.equal(await Files.finalize(context(),{},task,{}),false);
    assert.deepEqual(F.doc(record),before,'no old seal or state is restored');
  }
  // The decision changes after the read but before the conditional write. A retry must check again.
  setup();const race=context(),put=race.call;let attempts=0;
  race.call=async (b,unit)=>{
    if(b.op==='engraveSyncPut' && ++attempts===1)update({state:'review',approvedAt:null,text:'new'});
    return put(b,unit);
  };
  assert.equal(await Files.finalize(race,{},task,{}),false);
  assert.equal(attempts,1);assert.equal(latest().text,'new');assert.equal(latest().state,'review');
  setup();assert.equal(await Files.finalize(context(),{},task,{}),true);
  assert.equal(latest().state,'written');assert.equal(latest().approvedBy,job.approvedBy);
  assert.equal(await Files.finalize(context(),{},task,{}),true);
  assert.equal(latest().engravingSeals.length,1,'lost response cannot duplicate the seal');
  assert.equal(F.net.other.length+F.net.tripwire.length,0);
  console.log('Engraving recovery OK', {first,idle,normal});
})().catch(e=>{console.error(e);process.exitCode=1});
