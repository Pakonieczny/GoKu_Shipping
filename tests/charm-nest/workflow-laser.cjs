// Offline regression tests with synthetic records. No network or file exports.
const path = require("node:path");
const repo=path.join(__dirname,'../..');
const F=require(path.join(repo,"tests/charm-nest/_cloudFakes.cjs"))({now:1797355000123});
const lib=F.load("charmNestLibrary.js");
const R=require(path.join(repo,"charm-nest-readiness.js"));
const api=async b=>{const r=await lib.handler({httpMethod:"POST",headers:{},body:JSON.stringify(b)}); return {status:r.statusCode,...JSON.parse(r.body)}};
const sr='Charm_Nest_Sheets/ready-sheet',id='ready-sheet',order='3700000101',pool=order+'_1234567890_1',runId='run-fixture',by='test';
const base={id,runId,metal:'gold',day:'2026-09-30',releaseFull:true,status:'complete',placedCount:1,charmCount:1,density:.72,stock:{wIn:6,hIn:4.5},poolIds:[pool],orders:[order],verification:{ok:true},outputs:{ai:{path:'front.ai',url:'https://example.invalid/file.ai'},preview:{path:'front.png',url:'https://example.invalid/file.png'}},label:{files:[{path:'qr.png',url:'https://example.invalid/qr.png',payload:order,orders:[order]}]},charms:[{id:pool,poolId:pool,name:'A',widthPt:12,heightPt:18,order}],placements:[{id:pool,cxPt:30,cyPt:30,angle:0,wPt:12,hPt:18,scale:.971}],contentRev:1,layoutRev:1,previewRev:1};
function seed(props){F.reset();F.seed(sr,{...base,...props});F.seed('Charm_Pool/'+pool,{poolId:pool,sheetId:id,orderId:order,runId,material:'gold',state:'written'});F.seed('Charm_Nest_Runs/'+runId,{runId,status:'running',lines:{[order+'_1234567890']:{orderId:order,state:'written',quantity:1,poolIds:[pool],engraveCandidate:false}}});F.seed('Charm_Nest_Open/drive',{mode:'on',cloudSteps:['files'],at:Date.now()});}

const O=require(path.join(repo,'charm-nest-orders.js'));
const setId='set-fixture',other='other-sheet',rid='3700000102',p2=rid+'_2222222222_1';
const set={setId,seq:1,day:base.day,runId,sheetIds:[id,other],materials:['gold','silver'],orders:{},status:'labelled'};
async function check(name,opts,expected=409){
 for(const kind of ['sheet','set']){
 seed({setId,setSeq:1,sheetIndex:1});
 F.seed('Charm_Nest_Sets/'+setId,set);
 const S={...base,id:other,sheetIndex:2,setId,setSeq:1,metal:'silver',orders:[rid],poolIds:[p2],
  charms:[{...base.charms[0],id:p2,poolId:p2,order:rid}],placements:[{...base.placements[0],id:p2}],
  label:{files:[{...base.label.files[0],orders:[rid],payload:O.encodeOrderList([rid],'silver')}]},...opts};
 F.seed('Charm_Nest_Sheets/'+other,S);
 F.seed('Charm_Pool/'+p2,{poolId:p2,sheetId:other,orderId:rid,runId,material:'silver',state:'written'});
 const run=F.doc('Charm_Nest_Runs/'+runId);run.lines[rid+'_2222222222']={orderId:rid,state:'written',quantity:1,poolIds:[p2],engraveCandidate:false};F.seed('Charm_Nest_Runs/'+runId,run);
 const live=await api({op:'laserStatus',sheetIds:[id]});
 const q=live.sheets?.find(x=>x.id===other);
 const done=await api({op:'laserDone',kind,id:kind==='sheet'?id:setId,stage:'laser',by});
 const assert=require('node:assert/strict');
 assert.equal(done.status,expected,name+' via '+kind);
 assert.equal(q.laser.ready, R.laserSheet(q).ready,name+' full/slim agreement');
 assert.equal(!!F.doc(sr).laserDoneAt,expected===200,name+' completion');
 }
}
(async()=>{
 await check('ready',{},200);
 await check('filesOwed',{filesOwed:Date.now()});
 await check('artOwed',{artOwed:Date.now()});
 await check('filesJob',{filesJob:{jobId:'job'}});
 // labelOwed is informational. Existing fresh labels keep this marker indefinitely.
 await check('valid QR despite historical labelOwed',{labelOwed:Date.now()},200);
 await check('labelOwed with stale QR',{labelOwed:Date.now(),label:{files:[{...base.label.files[0],orders:[rid],payload:O.encodeOrderList(['3700005100'],'silver')}]}});
 await check('preview stale',{previewRev:1,layoutRev:2});
 await check('dirty',{dirty:true});
 await check('staleQR',{label:{files:[{...base.label.files[0],orders:[rid],payload:O.encodeOrderList([rid,'3700005100'],'silver')}]}});
 await check('override+no debt',{laserOverride:{at:Date.now(),setId},verification:{ok:false}},200);
 await check('reopened+no debt',{processSeals:[{how:'laserDone',at:Date.now(),by}],verification:{ok:false}},200);
 await check('fresh draw owed after reopen',{processSeals:[{how:'laserDone',at:Date.now(),by}],filesOwed:Date.now()});
 await check('cut member',{laserDoneAt:Date.now(),laserDoneBy:by,filesOwed:Date.now()},200);
 console.log('Laser readiness and completion OK');
})().catch(e=>{console.error(e);process.exitCode=1})
