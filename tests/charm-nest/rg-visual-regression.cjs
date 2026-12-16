'use strict';
// Coordinates and copy grouping from the reported draft. No order identifiers,
// customer artwork or network calls. The circles are synthetic test outlines.
const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const R=require('../../charm-nest-rose.js'),P=require('../../charm-nest-place.js'),Core=require('../../charm-nest-assembly-core.js');
const file=name=>fs.readFileSync(name,'utf8');
const block=(source,start,end)=>{const i=source.indexOf(start),j=source.indexOf(end,i);assert(i>=0&&j>i,start);return source.slice(i,j);};
const positions=[[0,7.75,14.25,90,14,26.5],[0,7.75,39.75,90,14,26.5],[1,8.5,68,16,21,33.5],[1,8,122,164,21,33.5],[2,9.75,96,6,18,44.5],[2,20,22.75,184,17.5,44.5],[2,22.5,98.25,188,18,44.5],[3,24,65.25,4,28,33],[3,32.25,118.5,12,21.5,45],[3,39,39.5,118,33.5,38.5],[4,40.232,104.58,198,29,43],[5,37.75,12.25,356,34,24],[5,49.25,75.25,272,26,26],[6,54.5,124.5,282,33,33],[7,61.75,19.25,48,26.5,32.5],[8,61.75,53.25,174,29,32.5],[9,64.142,89.25,180,22,41.5],[10,74.25,125.25,70,21.5,21.5],[10,77.75,100.75,200,21.5,21.5],[11,78,48.25,192,25,41],[12,84.5,20.5,182,29,32.5],[13,89,76.75,326,16.5,30.5],[13,92.25,125.75,206,14.5,29.5]];
const run={runId:'run-section-23',releasePolicy:2,lines:{}};
const charms=positions.map(([n],i)=>({id:'piece-'+i,order:String(90000+n),poolId:(90000+n)+'_54321_'+(i+1)}));
const placements=positions.map(([,cxPt,cyPt,angle,wPt,hPt],i)=>({id:charms[i].id,cxPt,cyPt,angle,wPt,hPt,scale:1}));
const stock={wPt:100/R.MM,hPt:50/R.MM};
const rec={id:'section',metal:'rose',runId:run.runId,stock,draft:true,placedCount:23,releaseFull:false,status:'complete',density:.24,
  verification:{ok:true},outputs:{ai:'saved'},charms,placements,poolIds:charms.map(c=>c.poolId),orders:[...new Set(charms.map(c=>c.order))]};
assert.equal(rec.orders.length,14);
for(const c of charms)run.lines[c.id]={orderId:c.orderId||c.order,poolIds:[c.poolId],state:'written',material:'rose'};
const view={run,now:Date.now(),sets:[],pages:[Core.asPage(rec,{run,setsById:new Map(),now:Date.now()})]};
const automatic=Core.gate(view).autoCutPlan({});
assert.deepEqual(automatic.cut,[]);assert.deepEqual(automatic.merge,[]);
const host=P.recordHost({run,records:[rec],sets:[]});
const incoming=host.rules.chooseSheet({run,metal:'rose',rid:'90090',list:[],matePages:[]});
assert.equal(incoming.page.sheetId,rec.id);assert(!incoming.wait && !incoming.page._new);
console.log('PASS 23 pieces, 14 RG-only orders, 24 percent: no forced assignment, no line, next piece uses this draft');
const front=placements.slice(0,21).map(({id,cxPt:x,cyPt:y})=>({id,paths:[Array.from({length:16},(_,i)=>[x+3*Math.cos(i*Math.PI/8),y+3*Math.sin(i*Math.PI/8)])]}));
const plan=R.plan(front,stock.wPt,stock.hPt,null,.2,'x');
assert(plan.lines.length && !plan.full && plan.profile.axis==='x');
const planJson=JSON.stringify(plan), hist={stock:{id:'physical',profileJson:JSON.stringify(plan.profile)},cuts:[{sheetId:rec.id,revision:1,plan}]};
const ui=file('charm-nest-rose-ui.js'),win=file('charm-nest-sheetwin.js'),cloud=file('netlify/functions/_charmNestFinishRender.js');
const W={id:rec.id,rec:null,st:stock,k:1};
const box={window:{devicePixelRatio:2,CharmNestRose:R,CN:{}},W,CharmNestRose:R,tryDo:f=>f(),OX:()=>0,OY:()=>0,backFace:()=>!!W.back};
vm.createContext(box);
const source=[block(ui,'  const R=window.CharmNestRose','  const api='),'const parse=s=>s?JSON.parse(s):null;',
  block(ui,'  const current=h=>','  const stamp='),block(ui,'  const stagesOf=plan','  // Whether this layout leaves'),
  block(ui,'  const length=path','  // Where a line meets'),block(ui,'  function badge(ctx','  /** NOLINE'),
  'const RoseStock=window.RoseStock={paint};',block(win,'  const ROSEV =','  function roseLoad('),
  block(win,'  function roseUnder(ctx)','  function paintBase()'),block(cloud,'const parseJ =','/* FRONTPIC (Paul, 28 Nov')].join('\n');vm.runInContext(source,box);
function trace(){
  const strokes=[],fills=[],flips=[],paths=[];
  return {strokes,fills,flips,paths,save(){},restore(){},translate(){},scale(a,b){flips.push([a,b]);},setLineDash(){},beginPath(){this.path=[];},
    moveTo(x,y){this.path.push([x,y]);},lineTo(x,y){this.path.push([x,y]);},closePath(){},stroke(){strokes.push(this.strokeStyle);paths.push(this.path);},
    fill(){fills.push(this.fillStyle);},fillRect(){},arc(){},fillText(){}};
}
const grey=t=>t.fills.filter(x=>x==='#d8d5d0').length;
const line=t=>t.strokes.filter(x=>x==='#008974'||x==='#249c8a').length;
for(const k of [.75,2,7])for(const back of [false,true]){
  W.k=k;W.back=back;
  W.live={metal:'rose',sheetId:rec.id,_roseLoaded:true,roseStock:hist.stock,roseHistory:[],roseRevision:0};
  for(const field of ['rosePlanJson','roseProtectedJson']){
    W.rec={...rec,roseStockId:'physical',roseRevision:0,[field]:planJson};
    const zoom=trace();box.roseUnder(zoom);box.roseOver(zoom);
    const card=trace();box.roseLines(card,W.rec,null,k);
    assert.equal(grey(zoom),21);assert.equal(grey(card),21);assert.equal(line(zoom),plan.lines.length);assert.equal(line(card),plan.lines.length);
    assert.equal(zoom.flips.length,back?1:0);
    assert.deepEqual(zoom.paths.at(-1),card.paths.at(-1));
  }
  W.rec={...rec,roseStockId:'physical',roseRevision:0,rosePlanJson:planJson,rosePlanHash:'recorded',roseCutAt:10,roseCutRevision:1};
  const own=trace();box.roseOver(own);assert.equal(line(own),plan.lines.length);
  W.id='next';W.rec={...rec,id:W.id,roseStockId:'physical',roseRevision:1};
  W.live={metal:'rose',sheetId:W.id,_roseLoaded:true,roseStock:hist.stock,roseHistory:hist.cuts,roseRevision:1};
  const next=trace();box.roseUnder(next);box.roseOver(next);
  assert.equal(grey(next),21);assert.equal(line(next),plan.lines.length);
  W.id=rec.id;W.rec=rec;
  const cleared=trace();box.roseOver(cleared);assert.equal(line(cleared),0);
}
console.log('PASS cloud card and enlarged view, protected and recorded boundaries, grey history, both faces and three zoom levels');

// Optional real canvas check with the installed browser. No page, network or files from production.
if (process.env.CHROMIUM) (async()=>{
  const {chromium}=require('playwright-core');
  const browser=await chromium.launch({executablePath:process.env.CHROMIUM,headless:true});
  try{
    const page=await browser.newPage();
    await page.route('**/*',r=>r.abort());
    await page.addScriptTag({content:file('charm-nest-rose.js')});
    await page.evaluate(({rec,plan,hist,stock})=>{
      Object.assign(window,{W:{id:rec.id,rec,st:stock,k:1},CN:{},rec,plan,hist,tryDo:f=>f(),OX:()=>0,OY:()=>0,backFace:()=>W.back});
    },{rec,plan,hist,stock});
    await page.addScriptTag({content:source});
    const samples=await page.evaluate(()=>{
      const results=[];
      for(const k of [1,3,6])for(const back of [false,true])for(const mode of ['staged','recorded','next','removed']){
        W.k=k;W.back=back;W.id=mode==='next'?'remnant':rec.id;
        W.rec={...rec,id:W.id,roseStockId:'physical',roseRevision:mode==='next'?1:0};
        if(mode==='staged')W.rec.roseProtectedJson=JSON.stringify(plan);
        if(mode==='recorded')Object.assign(W.rec,{rosePlanJson:JSON.stringify(plan),roseCutAt:100,roseCutRevision:1});
        W.live=mode==='next'?{metal:'rose',sheetId:W.id,roseStock:hist.stock,roseHistory:hist.cuts,roseRevision:1,_roseLoaded:true}:null;
        const canvas=document.createElement('canvas');canvas.width=Math.ceil(k*W.st.wPt);canvas.height=Math.ceil(k*W.st.hPt);
        const c=canvas.getContext('2d');c.fillStyle='white';c.fillRect(0,0,canvas.width,canvas.height);
        roseUnder(c);roseOver(c);
        const data=c.getImageData(0,0,canvas.width,canvas.height).data;
        let green=0,grey=0,side=0;
        for(let i=0;i<data.length;i+=4){
          if(data[i+1]-data[i]>65 && data[i+2]-data[i]>45){green++;side+=(i/4)%canvas.width;}
          if(data[i]===216&&data[i+1]===213&&data[i+2]===208)grey++;
        }
        results.push({mode,k,back,green,grey,side:green?side/green/canvas.width:0});
      }
      return results;
    });
    for(const s of samples){
      if(s.mode==='removed')assert.equal(s.green,0);
      else {assert(s.green>50*s.k,JSON.stringify(s));assert.equal(s.side>.5,s.back,JSON.stringify(s));}
      if(s.mode==='next'||s.mode==='staged')assert(s.grey>50*s.k*s.k,JSON.stringify(s));
    }
    console.log('PASS '+samples.length+' Chromium canvas pixel checks. Correct side, colour, zoom and removal.');
  }finally{await browser.close();}
})().catch(e=>{console.error(e);process.exitCode=1;});
