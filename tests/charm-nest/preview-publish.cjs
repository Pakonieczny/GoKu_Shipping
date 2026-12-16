// Simulate a reader arriving between the layout write and the thumbnail upload.
// Real writer step, Library transaction and preview URL. Simulate a warm cache by URL.
// No credentials, production data, files or network.
'use strict';
process.env.EDIT_PASSCODE='test-pass';
const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const F=require('./_cloudFakes.cjs')({now:1800000000000});
const lib=F.load('charmNestLibrary.js'), finish=F.load('_charmNestFinish.js');
const html=fs.readFileSync('charm-nest-1.html','utf8'), A=require('../../charm-nest-assets.js');
const pic=vm.runInNewContext(html.match(/^window\.picUrl = .*$/m)[0],{window:{},cors:A.url});
const id='draft2', runId='run-preview', jobId='fin-test-draft2', path='Charm_Nest_Sheets/'+id;
const folder='charmnest/sheets/2026-12-15/draft2', file=folder+'/preview.png';
const old={url:'https://firebasestorage.googleapis.com/v0/b/test-bucket/o/'+encodeURIComponent(file)+'?alt=media&token=kept',path:file};
const record=()=>F.doc(path);
const url=s=>s.outputs?.preview?.url && pic({...s,preview:s.outputs.preview.url});
const cache=new Map();
function see(s){
  const link=url(s);if(!link)return null;
  if(!cache.has(link))cache.set(link,F.blobs.get(s.outputs.preview.path)?.buf.toString()||'missing');
  return cache.get(link);
}
async function scenario({initial=true,fail=false,stale=false,missing=false,metal='silver'}={}){
  F.reset();F.clock.advance(60000);lib._driveForget();cache.clear();
  const before=Date.now()-6000,nonce='writer-2',fence={path:'Charm_Nest_Finish/'+id,nonce,runId};
  F.seed('Charm_Nest_Open/drive',{mode:'standby',runMode:'auto',cloudSteps:['files'],at:Date.now()});
  F.seed('Charm_Nest_Open/run',{runId});
  F.seed('Charm_Nest_Runs/'+runId,{runId,status:'running',step:'nest',releasePolicy:2,lines:{}});
  F.seed('Charm_Nest_Run_Carrier/'+runId,{runId,carrier:{dev:'cloud',by:'Cloud',at:Date.now()}});
  F.seed(fence.path,{sheetId:id,nonce,runId,state:'running',heartbeat:true,startedAt:Date.now(),beatAt:Date.now()});
  const charms=Array.from({length:9},(_,i)=>({id:'p'+i,poolId:'1000'+(i%5)+'_2_'+(1+i),order:'1000'+(i%5),metal}));
  const placements=charms.map((c,i)=>({id:c.id,cxPt:i*12+10,cyPt:15,scale:1,angle:0}));
  const rec={id,metal,runId,draft:true,archived:false,day:'2026-12-15',status:'complete',layoutRev:3,contentRev:3,
    charms,poolIds:charms.map(c=>c.poolId),orders:[...new Set(charms.map(c=>c.order))],placements:placements.slice(0,1),
    filesOwed:Date.now(),filesJob:{jobId,at:Date.now()},...(initial?{previewAt:before,previewRev:3,outputs:{preview:old}}:{})};
  F.seed(path,rec);
  if(initial)await F.bucket.file(file).save('one',{metadata:{metadata:{firebaseStorageDownloadTokens:'kept'}}});
  const dir=finish.workDir(id,jobId);
  for(const f of ['sheet.ai','labelled.pdf','report.json','preview.png'])
    await F.bucket.file(dir+'/'+f).save(f==='report.json'?'{}':f==='preview.png'?'nine':'fixture');
  const job={jobId,step:'S7',membership:{},base:{layoutRev:3,contentRev:3}};
  const sh={charms,placements,verification:{ok:true},placedCount:9,charmCount:9};
  const X={db:F.db,bucket:F.bucket,sheetId:id,rec,sh,byId:new Map(charms.map(c=>[c.id,c])),
    paths:{base:folder,name:id,day:rec.day},env:{fastSave:true},W:{preview:!missing,allPlaced:true},
    FC:{record:()=>sh,layoutKey:()=>'test'},Host:{labelOf:()=>metal},task:{job,runId},notes:[],S:{settings:{}},
    nonceHeld:async()=>{},saveTask:async()=>{},
    call:async(b,unit)=>{
      if(unit==='final' && stale)F.seed(path,{...record(),layoutRev:5,contentRev:5});
      const r=await lib.call(b,{unit:'finish|'+id+'|'+jobId+'|'+unit,fence});
      if(unit==='record' && r.ok){intermediate=record();see(intermediate);F.clock.advance(3370);}
      return r;
    }};
  let intermediate;
  if(fail){
    const nonce=X.nonceHeld;
    X.nonceHeld=async()=>{if(X.W.save.phase==='copy' && F.blobs.has(folder+'/draft2_nest-report.json'))throw Error('interrupted before preview');};
    await assert.rejects(finish.STEP.S7(X),/interrupted before preview/);
    assert.equal(record().previewAt,before);
    assert.equal(record().previewRev,3);
    assert.equal(see(record()),'one');
    X.nonceHeld=nonce;
  }
  if(stale){
    await assert.rejects(finish.STEP.S7(X),/changed|superseded|older/);
    assert.equal(record().layoutRev,5);assert.equal(record().previewAt,before);return;
  }
  assert.equal(await finish.STEP.S7(X),'S8');
  const final=record();assert.equal(final.placements.length,9);assert.equal(final.layoutRev,4);
  assert.equal(final.saving,false);assert.ok(final.outputs.ai.path && final.outputs.report.path);
  if(missing){assert.equal(final.previewAt,before);assert.notEqual(final.previewRev,4);return;}
  assert.equal(see(final),'nine','the cached first image must not survive the completed upload');
  assert.notEqual(url(intermediate),url(final));assert.equal(intermediate.saving,true);
  assert.equal(intermediate.previewAt,initial?before:undefined);assert.notEqual(intermediate.previewRev,4);
  assert.equal(final.previewRev,4);assert.ok(final.previewAt>=before+9370);
  assert.equal(see({...final,updatedAt:Date.now()+10000}),'nine');
  assert.equal(url(final),url({...final,updatedAt:Date.now()+10000}));
  assert.deepEqual(F.net.tripwire,[]);assert.deepEqual(F.net.other,[]);
}
(async()=>{
  for(const options of [{},{initial:false},{fail:true},{stale:true},{missing:true},{metal:'gold'},{metal:'rose'}]){
    await scenario(options);console.log('PASS real save and cache',options);
  }
})().catch(e=>{console.error(e);process.exitCode=1});

