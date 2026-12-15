// Offline regression tests with synthetic records. No network or file exports.
const path = require("node:path");
const repo=path.join(__dirname,'../..');
const F=require(path.join(repo,"tests/charm-nest/_cloudFakes.cjs"))({now:1797355000123});
const lib=F.load("charmNestLibrary.js");
const assert=require('node:assert/strict');
let ix=0;const api=async b=>{if(b.op==='backPut')return lib.call(b,{unit:'unit-'+ ++ix});const r=await lib.handler({httpMethod:"POST",headers:{},body:JSON.stringify({cv:1,...b})}); return {status:r.statusCode,...JSON.parse(r.body)}};
const sr='Charm_Nest_Sheets/ready-sheet',id='ready-sheet',order='3700000101',pool=order+'_1234567890_1',runId='run-fixture',by='test';
const base={id,runId,metal:'gold',day:'2026-09-30',releaseFull:true,status:'complete',placedCount:1,charmCount:1,density:.72,stock:{wIn:6,hIn:4.5},poolIds:[pool],orders:[order],verification:{ok:true},outputs:{ai:{path:'front.ai',url:'https://example.invalid/file.ai'},preview:{path:'front.png',url:'https://example.invalid/file.png'}},label:{files:[{path:'qr.png',url:'https://example.invalid/qr.png',payload:order,orders:[order]}]},charms:[{id:pool,poolId:pool,name:'A',widthPt:12,heightPt:18,order}],placements:[{id:pool,cxPt:30,cyPt:30,angle:0,wPt:12,hPt:18,scale:.971}],contentRev:1,layoutRev:1,previewRev:1};
function seed(props){F.reset();F.seed(sr,{...base,...props});F.seed('Charm_Pool/'+pool,{poolId:pool,sheetId:id,orderId:order,runId,material:'gold',state:'written'});F.seed('Charm_Nest_Runs/'+runId,{runId,status:'running',lines:{[order+'_1234567890']:{orderId:order,state:'written',quantity:1,poolIds:[pool],engraveCandidate:false}}});F.seed('Charm_Nest_Open/drive',{mode:'on',cloudSteps:['files'],at:Date.now()});}
const vm=require('node:vm'),src=require('node:fs').readFileSync(repo+'/charm-nest-bridge.js','utf8');
const code=src.slice(src.indexOf('  function revokeBacks(job, why'),src.indexOf('  function invalidate(row, why'));
const pid2=order+'_1234567890_2', stamp=Date.now()-30000;
const rec=(part,face,at=stamp)=>({poolId:part,sheetId:id,order,...(face==='front'?{face}:{}),approvedAt:at,approvedBy:"test",artOnly:true,verified:{geometry:{ok:true},file:{ok:true}},outputs:{ai:{path:'engraved.ai',url:'https://example.invalid/back.ai'}}});
async function scenario({face='back',copies=[pool],race=false,standing=false,noRecord=false,local=false,legacy=false,alterQueue=false}={}){
  seed({poolIds:copies});
  const other=face==='front'?'back':'front',rows=copies.map((pid,i)=>rec(pid,face,stamp+200*i)),siblings=copies.map(pid=>rec(pid,other));
  const old=await api({op:'backPut',backs:[...(!noRecord?rows:[]),...siblings]});
  if(old.status!==200)throw Error('seed failed '+old.error);
  const sh={...F.doc(sr),sheetId:id};let captured=[],errs=[];
  const j={copies:[...copies],key:'saved',face,backs:noRecord||standing?[]:rows,approvedAt:noRecord||standing?null:stamp,state:standing?'review':'written',...(standing?{standing:{backs:rows,approvedAt:stamp,approvedBy:'test'}}:{})};
  let start;
  const ctx={window:{},B:{run:null},CNEngravingSeals:{keep:()=>{}},unplacedPre:()=>false,allSheets:()=>[sh],faceOf:r=>r.face==='front'?'front':'back',isFront:r=>r.face==='front',scheduleBackOutputs:()=>{},refreshBacks:()=>{},employeeName:()=>'test',RunCtl:{stopIfRunning:()=>{}},toast:m=>errs.push(m),backQueue:new Promise(r=>start=r),api:async(_,body)=>{captured.push(body);return {ok:true}},console};
  vm.createContext(ctx);vm.runInContext(code,ctx);
  ctx.revokeBacks(j,'sent back',{local});
  if(alterQueue) {j.approvedAt=stamp+1500;j.copies=[pid2];}
  const last=copies.at(-1);
  if(race){const st=await api({op:'backPut',back:{...rec(last,face,stamp+1500),approvedBy:'new operator'}});if(st.status!==200)throw Error('replace failed '+st.error);}
  start();await ctx.backQueue;
  const request=legacy?{op:'backInvalidate',poolIds:copies,by:'old tab',...(face==='front'?{face}:{}),why:'sent back'}:captured[0];
  const ans=request?await api(request):{status:'not sent'};
  const data=F.doc(sr).backPool;
  const own=data.filter(b=>(b.face||'back')===face), peers=data.filter(b=>(b.face||'back')===other);
  const keep=local||race;
  const valid=peers.length===siblings.length&&(keep?own.some(r=>r.poolId===last&&r.approvedAt===(race?stamp+1500:stamp)):own.length===0);
  assert.ok(valid,'lost '+face+' approval or sibling');
  if (local) assert.equal(ans.status,'not sent');
  else if (race) {
    assert.equal(ans.status,409);
    assert.equal(own.length,noRecord?1:copies.length,'a conflict should leave all copies alone');
  } else {
    assert.equal(ans.status,200);
    const old=F.doc('Charm_Pool_Back/'+pool+(face==='front'?'~front':'')).invalidatedAt;
    F.clock.set(Date.now()+1000);
    assert.equal((await api(request)).status,200);
    assert.equal(F.doc('Charm_Pool_Back/'+pool+(face==='front'?'~front':'')).invalidatedAt,old,'retry advanced withdrawal');
  }
}
async function branch(face){
seed({});
const key=pool+(face==='front'?'~front':''),doc='Charm_Pool_Back/'+key;
const withdrawal=(at,r=0)=>api({op:'backInvalidate',face,poolIds:[pool],by:'test',expectedApprovedAt:{[key]:at},expectedRestoredAt:{[key]:r}});
const start=await api({op:'backPut',back:rec(pool,face)});
const away=await withdrawal(stamp);
const back=await api({op:'backRestore',poolId:pool,face,by:'tester'});

const stale=await withdrawal(stamp);
const replacement=await api({op:'backPut',back:rec(pool,face,stamp+2000),expectedApprovedAt:stamp});

const retrieved=await api({op:'getSheet',id});
const fresh=await withdrawal(stamp+2000,retrieved.sheet?.backPool[0]?.restoredAt||0);
assert.deepEqual([start,away,back,stale,replacement,fresh].map(x=>x.status),[200,200,200,409,200,200]);
}
(async()=>{
 for(const face of ['back','front']){
  for(const o of [{},{standing:true},{local:true},{race:true},{race:true,standing:true},{race:true,noRecord:true},{race:true,legacy:true},{copies:[pool,pid2]},{copies:[pool,pid2],race:true},{alterQueue:true}])await scenario({...o,face});
 }
 await branch('back');await branch('front');console.log('Approval conflict and recovery OK')
})().catch(e=>{console.error(e.stack);process.exitCode=1})
