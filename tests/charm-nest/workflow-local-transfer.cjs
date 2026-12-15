// Offline regression tests with synthetic records. No network or file exports.
const vm=require('node:vm'),root=__dirname+'/../../',srcText=require('node:fs').readFileSync(root+'charm-nest-sheetwin.js','utf8');
const scaleOf=z=>+(.971*z).toFixed(5);
function cut(a,b){let i=srcText.indexOf(a),j=srcText.indexOf(b,i);if(i<0||j<0)throw Error(a+' / '+b);return srcText.slice(i,j)}
const code=cut('  const drawScale =','  const mcPercent =')+'\n'+cut('  function moveNow(k, spots','  const sheetRec =')+'\n'+cut('  const recOrders =','  function hopUndo(');
async function test(name,save,draft,frozen=false,automatic=false){
 const pid='3700000101_1234567890_1',rid=pid.split('_')[0];
 const c={id:'fixture',poolId:pid,order:rid,manual:{by:'fixture',...(automatic?{}:{size:save})},...(frozen?{frozen:{name:'custom'}}:{})};
 const p={id:c.id,scale:frozen?1:scaleOf(save),angle:0,cxPt:30,cyPt:40,wPt:save*12,hPt:save*18};
 const src={id:'source',sheetId:'source',charms:[c],placements:[p],poolIds:[pid],backPool:[{poolId:pid,approvedAt:1000}]};
 const target={id:'target',sheetId:'target',charms:[],placements:[],poolIds:[],backPool:[]};
 const rec={source:structuredClone(src),target:structuredClone(target)};
 const HOP={chain:Promise.resolve(),jobs:[],writing:new Set(),pending:0};
 const MC={on:true,sh:src,owed:new Set(),edits:new Map(draft?[['fixture',{angle:90,size:draft,cxPt:90,cyPt:55}]]:[]),from:new Map([['fixture',{size:save}]])};
 let checked;
 const ctx=vm.createContext({window:{},MC_MIN:.8,MC_MAX:1.2,W:{},S:{settings:{clearancePt:1}},HOP,MC,allSheets:()=>[src,target],sheetWorking:()=>false,Cancelled:new Set(),rowsOfOrder:()=>[],pairGuard:()=>()=>false,pairHold:()=>false,mcLocked:()=>false,mcCheck:(_grid,_c,q)=>{checked=q.size;return {ok:true}},mcGrid:()=>null,mcVariant:(_c,_a,size)=>({solid:{w:size*36,h:size*24}}),hopChipNow:()=>{},hopChip:()=>{},hopRedraw:()=>{},journal:()=>{},sheetRec:async id=>structuredClone(rec[id]),putRec:async patch=>{rec[patch.id]=Object.assign({},rec[patch.id],structuredClone(patch));},goldOpen:()=>false,hopEntry:x=>x,Pool:{update:async()=>{}},agent:()=>{},api:async()=>({pools:{[pid]:{sheetId:'target'}}}),sheetName:sh=>sh.sheetId,console});
 vm.runInContext(code,ctx);
 const hop=require('node:fs').readFileSync(root+'charm-nest-sheet-hop.js','utf8');
 const obj=vm.runInContext('({'+cut('    hopPose: (c, p, q)','}, toPlate, hitPt')+'}})',ctx);
 const K={...obj,manualPose:id=>MC.edits.get(id)};
 ctx.kit=()=>K;ctx.tryDo=f=>f();ctx.norm=x=>x;
 vm.runInContext(hop.split('\n').find(l=>l.includes('const shown = (c, p)'))+'\n'+hop.slice(hop.indexOf('  function asDropped('),hop.indexOf('\n  }',hop.indexOf('  function asDropped('))+4),ctx);
 const z={c,src,placed:true,p:vm.runInContext('shown',ctx)(c,p)};
 const poses=ctx.asDropped(target,{pieces:[z]},{x:90,y:55});
 const res=ctx.moveNow({rid},poses,target,'operator',{free:true});
 await HOP.chain;
 const q=rec.target.placements[0],m=rec.target.charms[0]?.manual,newP=target.placements[0],want=frozen?1:scaleOf(draft||save),size=frozen?1:draft||save;
 const ok=res.ok && newP?.scale===want && q?.scale===want && Math.abs((m?.size||1)-size)<.00005 && Math.abs(checked-size)<.00005 && rec.target.backPool.length===1;
 require('node:assert/strict').ok(ok,name);
}
(async()=>{for(const args of [['saved',1.09,null],['pending',1,1.1],['reset',1.09,1],['automatic',.995,null,false,true],['automatic+turn',.975,.975,false,true],['frozen',1,null,true],['shrink',1,.8],['maximum',1,1.2]])await test(...args)})().catch(e=>{console.error(e.stack);process.exitCode=1});
