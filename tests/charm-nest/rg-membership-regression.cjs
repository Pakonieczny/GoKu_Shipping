'use strict';
// Production library handlers and the actual set membership writes, with local storage.
const assert = require('node:assert/strict');
const F = require('./_cloudFakes.cjs')({now:Date.UTC(2026,11,16,10)});
const lib = F.load('charmNestLibrary.js');
const S='Charm_Nest_Sheets/', T='Charm_Nest_Sets/', runId='run-rg-test', setId='test-set';
const doc=id=>F.doc(S+id), put=(id,data)=>F.seed(S+id,data);
const profile=(id,metal,member=true)=>({id,metal,runId,setId:member?setId:null,draft:!member,releaseFull:metal!=='rose',placedCount:3,orders:[],poolIds:[]});
function setup(){
  F.reset();lib._driveForget();
  F.seed('Charm_Nest_Open/drive',{mode:'off'});
  F.seed('Charm_Nest_Runs/'+runId,{runId,status:'running',lines:{}});
  put('gf-a',profile('gf-a','gold'));put('ss-a',profile('ss-a','silver'));
  put('rg-a',profile('rg-a','rose',false));put('rg-b',profile('rg-b','rose',false));put('gf-b',profile('gf-b','gold',false));
  F.seed(T+setId,{runId,setId,seq:1,sheetIds:['gf-a','ss-a'],materials:['gold','silver'],orders:{}});
}
async function write(body,expected){
  const r=await lib.handler({httpMethod:'POST',headers:{'x-edit-passcode':'test-pass'},body:JSON.stringify(body)});
  const reply=JSON.parse(r.body);assert.equal(r.statusCode,expected,JSON.stringify({body,reply}));
  if(expected===409)assert.match(reply.error,/Rose Gold|production|finished/);
}
const join=(id,status)=>write({op:'putSheet',sheet:{id,metal:id.startsWith('rg')?'rose':'gold',draft:false,setId,setSeq:1,solidIncluded:true}},status);
const save=(keys,status)=>write({op:'setUpdate',setId,patch:{sheetIds:keys}},status);
(async()=>{
  setup();
  await join('rg-a',200);
  await join('rg-b',409);
  assert.equal(doc('rg-b').setId,null);
  await save(['gf-a','ss-a','rg-a'],200);
  await join('gf-b',409);
  await save(['gf-a','ss-a','rg-a','rg-b'],409);
  assert.deepEqual(F.doc(T+setId).sheetIds,['gf-a','ss-a','rg-a']);
  setup();
  F.seed(T+setId,{...F.doc(T+setId),completedAt:5000});
  await join('rg-a',409);
  await save(['gf-a','ss-a','rg-b'],409);
  setup();
  put('ss-a',{...doc('ss-a'),shippedOut:{piece:1}});
  await join('rg-a',409);
  setup();
  await join('gf-b',200);
  await save(['gf-a','ss-a','gf-b'],200);
  await join('rg-a',200);
  setup();
  const Flow=require('../../charm-nest-flow.js');
  const members=['rg-a','rg-b','gf-b'];
  for(const [i,id] of members.entries()){
    const poolId=(12001+i)+'_20001_1';
    put(id,{...doc(id),charmCount:1,placedCount:1,releaseFull:!id.startsWith("rg"),poolIds:[poolId],orders:[poolId.split('_')[0]],
      verification:{ok:true},status:'complete',page:i+1,outputs:{ai:{url:'mock.ai'}}});
  }
  const before=members.map(doc);
  Flow.configure({rose:()=>null,roseJoin:async()=>assert.fail("unexpected join"),setPrinciple:false,sets:()=>[],setOf:()=>null,areaOf:()=>'progress',rows:()=>[],
    live:id=>({runHere:true,draft:true,dispatchSetId:null,can:{ok:true,byHand:false},split:[],...(id.startsWith('rg')?{rose:{full:false}}:{})}),
    include:()=>assert.fail('combining RG by drag and drop'),api:async body=>{
      const r=await lib.handler({httpMethod:'POST',headers:{'x-edit-passcode':'test-pass'},body:JSON.stringify(body)});
      return {status:r.statusCode,...JSON.parse(r.body)};
    }});
  for(const id of members)for(const other of members){
    if(id===other)continue;
    const move=await Flow.plan({kind:'sheet',id,to:{sheet:other}});
    assert(!move.ok && move.needs.some(n=>n.key==='roseCombine'),JSON.stringify([id,other,move.needs]));
    assert.equal(move.steps.length,0);
  }
  assert.deepEqual(members.map(doc),before);
  console.log('PASS six drag and drop combinations refused with unchanged records');
  console.log('PASS membership via the real Library: eligible joins, sheet-first race, direct set updates, completed sets, shipping and existing GF/SS membership');
})().catch(e=>{console.error(e);process.exitCode=1;});
