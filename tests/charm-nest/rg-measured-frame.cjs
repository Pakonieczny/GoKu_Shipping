// Offline. An intake estimate must not override the measured saved drawing.
'use strict';
const assert = require('node:assert/strict');
const Shapes = require('../../netlify/functions/_charmNestRoseShapes');
const Maker = require('../../charm-nest-pool-make.js');
const Name = require('../../charm-nest-sheet-name.js');
const pos = { id:'key', hash:'aabbcc', cxPt:53.507, cyPt:43.37, angle:138, scale:.94672 };
const piece = { id:pos.id, hash:pos.hash, sku:'KEY2', poolId:'1234_4321_1', aiPath:'charmnest/master/KEY_2.ai#fit-12MM@1.33508', widthPt:30.32, heightPt:35.57 };
const sheet = { id:'rg-1', metal:'rose', stock:{wPt:283,hPt:142}, placements:[pos], charms:[piece], layoutRev:125, previewRev:125,
  verification:{ok:true}, outputs:{ai:{path:'charmnest/sheets/day/draft.ai'},report:{path:'charmnest/sheets/day/draft_nest-report.json'}} };
const setOutputs={ai:{path:'charmnest/sets/2026-12-02/Set-2/RG/RG.ai'},report:{path:'charmnest/sets/2026-12-02/Set-2/RG/RG_nest-report.json'}};
const frame = {...piece,widthPt:30.57,heightPt:35.82};
const proof = { sheetId:sheet.id,metal:'rose',stock:sheet.stock,placements:[pos],charms:[frame],verification:{ok:true} };
let report=proof, reads=0, drawing=frame, badMaster=false;
const ctx = { bucket:{file(path){assert.ok([sheet.outputs.report.path, setOutputs.report.path].includes(path));return {download:async()=>{reads++;return [Buffer.from(JSON.stringify(report))];}};}},
  db:{collection:name=>({doc:id=>({id,name})}),getAll:async(...refs)=>refs.map(r=>({exists:true,id:r.id,data:()=>r.name==='Charm_Pool'?
    {sku:'KEY2',size:'9MM',masterHash:'original'}:{aiPath:'charmnest/master/another.ai',masterHash:badMaster?'changed':'original'}}))}};
const unit={outline:{subpaths:[[['m',[0,0]],['l',[1,0]],['l',[1,1]],['h']]]},centerPt:[0,0],members:[]};
const make=Maker.create;
Maker.create=()=>({masterCharm:async(e,size)=>{assert.equal(e.aiPath,piece.aiPath);assert.equal(size,null);return {};},
  ensureBase:async()=>({...drawing,...unit}),cloneCharm:c=>({...c})});
(async()=>{
  const shapes=await Shapes.forSheet(ctx,sheet);
  assert.equal(shapes.length,1);assert.equal(reads,1);
  assert.equal(shapes[0].paths[0][0][0],pos.cxPt);
  assert.equal(shapes[0].paths[0][0][1],pos.cyPt);
  const refuse=async(s=sheet)=>assert.rejects(()=>Shapes.forSheet(ctx,s),/changed since it was placed/);
  drawing={...frame,widthPt:frame.widthPt+Shapes.TOL_PT+.001};await refuse();
  drawing=frame;
  for(const patch of [{sheetId:'other'},{metal:'gold'},{verification:{ok:false}},{stock:{wPt:100,hPt:142}},{placements:[]},{charms:[]},
    ...[{scale:.971},{cxPt:53.51},{angle:139},{hash:'different'},{id:'missing'}].map(x=>({placements:[{...pos,...x}]}))]){
    report={...proof,...patch};await refuse();
  }
  report=proof;
  for(const patch of [{dirty:true},{filesOwed:1},{artOwed:1},{previewRev:124},{outputs:{ai:sheet.outputs.ai}},{verification:{ok:false}}])await refuse({...sheet,...patch});
  // A moved set report and a writer-applied artwork edit must prove the
  // same placement, including its edit revision, even on the fast path.
  const edited={...pos,hash:pos.hash+'~ae7rathh'};
  const moved={...sheet,outputs:setOutputs,placements:[edited]};
  drawing={...frame,hash:edited.hash};
  report={...proof,frontInSheet:1,placements:[edited],charms:[drawing]};
  assert.equal((await Shapes.forSheet(ctx,moved)).length,1);
  const good=report;
  for(const patch of [{frontInSheet:0},{placements:[pos]},{charms:[frame]}]){
    report={...good,...patch};await refuse(moved);
  }
  report=good;
  for (const hash of [piece.hash, piece.hash+'~aeold']) {
    drawing={...piece,hash}; await assert.rejects(()=>Shapes.forSheet(ctx,moved),/artwork edit/);
  }
  drawing={...frame,hash:edited.hash};
  await assert.rejects(()=>Shapes.forSheet(ctx,{...moved,charms:[{...piece,hash:'wrong'}]}),/artwork edit/);
  await refuse({...moved,outputs:{...setOutputs,report:sheet.outputs.report}});
  report=proof;drawing=frame;
  badMaster=true;await refuse();badMaster=false;
  await assert.rejects(()=>Shapes.forSheet(ctx,{...sheet,placements:[pos,pos]}),/ambiguous/);
  const prev=reads; drawing=piece; await Shapes.forSheet(ctx,sheet);assert.equal(reads,prev);
  assert.match(Name.whereOf({...sheet,draft:true,roseLinkCut:{why:'check drawing'}}).stage,/blocked.*check drawing/);
  assert.match(Name.whereOf({...sheet,draft:true,roseLinkCut:{at:1}}).stage,/requested/);
  const ready={...sheet,rosePlanHash:'1',autoCutWhy:'the old design changed'};
  assert.equal(Name.greenStatus(ready),'Green line prepared · cut not recorded');
  assert.match(Name.greenStatus({...ready,autoCutWhy:'Another partial Rose Gold sheet belongs to this set.'}),/prepared.*partial/);
  assert.equal(Name.greenStatus({...sheet,roseCutAt:2,autoCutWhy:'stale'}),'');
  console.log('PASS measured frames, mismatch refusal, recorded size, retry status and fast path');
})().catch(e=>{console.error(e);process.exitCode=1;}).finally(()=>{Maker.create=make;});
