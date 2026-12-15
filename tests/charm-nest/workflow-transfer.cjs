// Offline regression tests with synthetic records. No network or file exports.
'use strict';
process.env.EDIT_PASSCODE = 'test-pass';
const fs = require('fs'), path = require('path');
const T0 = Date.UTC(2026, 10, 21, 15, 0, 0);
const F = require('./_cloudFakes.cjs')({ now: T0 });
const log0 = console.log.bind(console); console.log = () => {}; console.warn = () => {};


const lib = F.load('charmNestLibrary.js'), Drive = F.load('_charmNestDrive.js'), Lease = F.load('_charmNestLease.js'), Unit = F.load('_charmNestCmdUnit.js');
const P = async body => { const r = await lib.handler({ httpMethod: 'POST', headers: { 'x-edit-passcode': 'test-pass' }, body: JSON.stringify(body) }); let o = {}; try { o = JSON.parse(r.body || '{}'); } catch (_) {} return Object.assign({}, o, { http: r.statusCode }); };
const CV = 'cloud14-20261120', DEV = 'd0staff0001', R = 'run-2026-11-21-item13', A = 'g10-a-item13', B = 'g10-b-item13', C = 'g10-c-item13';
const pid = (o, l, n) => `${o}_${o}${l}_${n}`;
const charm = (id, poolId) => ({ id, poolId, order: poolId.split('_')[0], name: id, areaPt2: 300, widthPt: 20, heightPt: 20 });
function seed(steps) {
  F.reset(); F.clock.set(T0);
  F.seed('Charm_Nest_Open/drive', { mode: 'on', runMode: 'manual', cloudSteps: steps, flippedAt: T0 - 3600e3 }); lib._driveForget();
  F.seed('Charm_Nest_Runs/' + R, { runId: R, status: 'processed', step: 'complete', mode: 'auto', day: '2026-11-21', sheets: {}, holds: {}, errors: [], orders: [], processingComplete: true });
  F.seed('Charm_Nest_Open/run', { runId: R, at: T0 - 3600e3 });
  F.seed('Charm_Nest_Run_Carrier/' + R, { runId: R, carrier: { dev: 'cloud', by: 'Cloud', at: T0, since: T0 - 3600e3 } });
  const sheet = (id, page, list, o) => {
    const charms = list.map(([cid, p]) => charm(cid, p));
    F.seed('Charm_Nest_Sheets/' + id, Object.assign({ id, runId: R, metal: 'gold10k', page, draft: true, status: 'complete', layoutRev: 4, contentRev: 4, fileBase: id, charms, poolIds: charms.map(c => c.poolId),
      placements: charms.map((c, i) => ({ id: c.id, cxPt: 20 + i * 30, cyPt: 30, angle: 0, wPt: 20, hPt: 20, scale: 1 })), orders: [...new Set(charms.map(c => c.order))] }, o || {}));
    for (const c of charms) F.seed('Charm_Pool/' + c.poolId, { poolId: c.poolId, runId: R, orderId: c.order, state: 'nested', sheetId: id });
  };
  // A: order 111 (a pair, two pieces of one line) and order 222; B: order 333; C: order 444, in a set
  sheet(A, 1, [['a1', pid('111', '1', 1)], ['a2', pid('111', '1', 2)], ['a3', pid('222', '1', 1)]]);
  sheet(B, 2, [['b1', pid('333', '1', 1)]]);
  sheet(C, 3, [['c1', pid('444', '1', 1)]], { draft: false, setId: 'set-i13' });
  F.seed('Charm_Nest_Sets/set-i13', { setId: 'set-i13', runId: R, status: 'awaiting review', sheetIds: [C], orders: {} });
}
async function pass() {
  F.net.kicks.length = 0;
  const L = F.doc('Charm_Nest_Drive/lease') || {};
  const nonce = L.state === 'dispatched' && L.nonce && Date.now() - (+L.at || 0) < 110000 ? L.nonce : (await Lease.dispatch(F.db, F.db.collection('Charm_Nest_Drive').doc('lease'), 'test', { heartbeat: true })).nonce;
  return Drive.pass({ db: F.db, Lib: lib, nonce, passItems: Unit.units.passItems, sleep: async () => {}, renewMs: 0, budgetMs: 600000 });
}

const cmdOf = id => Object.values((F.doc('Charm_Nest_Run_Cmds/' + R) || {}).cmds || {}).find(c => c.id === id) || {};


const vm=require('node:vm'), root=path.join(__dirname,'../..'),js=fs.readFileSync(path.join(root,'charm-nest-sheet-hop.js'),'utf8');
const scaleOf=z=>+(.971*z).toFixed(5);
async function probe(metal,name,saved,edit,opts={}){
 seed(['nest','cmd:hop']);
 const source=F.doc('Charm_Nest_Sheets/'+A),target=F.doc('Charm_Nest_Sheets/'+B);
 source.metal=target.metal=metal;
 const c=source.charms[2], p=source.placements[2];Object.assign(c,{metal,pinned:{cxPt:p.cxPt,cyPt:p.cyPt,angle:p.angle},manual:{at:T0,by:'test'}});
 if(saved!==1&&!opts.omit)c.manual.size=c.pinned.size=saved;
 if(opts.frozen)c.frozen={name:'frozen',widthMm:8,heightMm:9,orderless:false};
 p.scale=opts.frozen?1:scaleOf(saved);p.wPt=p.hPt=+(20*saved).toFixed(3);
 F.seed('Charm_Nest_Sheets/'+A,source);F.seed('Charm_Nest_Sheets/'+B,target);
 const draft=edit==null?null:{size:edit,angle:45,cxPt:90,cyPt:50};
 let cmd;
 const win=fs.readFileSync(path.join(root,'charm-nest-sheetwin.js'),'utf8'),cut=(a,b)=>win.slice(win.indexOf(a),win.indexOf(b,win.indexOf(a)));
 const helper=vm.runInNewContext(cut('  const drawScale =','  const mcPercent =')+'\n({'+cut('    hopPose: (c, p, q)','}, toPlate, hitPt')+'}})',{window:{},MC_MIN:.8,MC_MAX:1.2});
 const K={...helper,manualPose:pid=>pid===c.id?draft:null};
 const ctx=vm.createContext({kit:()=>K,word:r=>r.sheetId,tryDo:f=>f(),CNViewer:{lane:()=>true},CNInstant:{pending:()=>!!opts.queued,press:x=>x.send()},window:{CharmNestRunFollow:{dev:()=>DEV},CNCmdNow:{put:async c=>{cmd=c;return {id:'fake',runId:R}},follow:async()=>({ok:true})}}});
 vm.runInContext(js.split('\n').find(l=>l.includes('const shown = (c, p)'))+'\n'+js.slice(js.indexOf('  async function hopCloud('),js.indexOf('  /** The two saved records and the pieces')),ctx);
 const shown=vm.runInContext('shown',ctx)(c,p);
 const piece={c,p:shown,size:shown.size,placed:true,src:{...source,sheetId:A}};
 await ctx.hopCloud({pg:piece.src},{sh:{...target,sheetId:B}},{rid:'222',pieces:[piece]},[{...piece,cxPt:130,cyPt:80,angle:shown.angle}],'operator',null,null,()=>{},opts.free||false);
 const res=await P({op:'runCmdPut',runId:R,dev:DEV,by:'TestUser',cmd,cv:CV});
 if(!res.id) throw Error(JSON.stringify(res));
 if(opts.race) {
  const divergent=F.doc('Charm_Nest_Sheets/'+A);
  divergent.contentRev++;divergent.placements[2].scale=scaleOf(1.2);divergent.charms[2].manual.size=1.2;
  F.seed('Charm_Nest_Sheets/'+A,divergent);
 }
 await pass();
 const there=F.doc('Charm_Nest_Sheets/'+B),here=F.doc('Charm_Nest_Sheets/'+A),newC=there.charms.find(x=>x.id===c.id),newP=there.placements.find(x=>x.id===c.id),out=cmdOf(res.id);
 const want=opts.frozen?1:scaleOf(opts.race?1.2:edit??saved);
 const valid=opts.race?((!newP&&here.placements[2]?.scale===want)||newP?.scale===want):newP?.scale===want && (!opts.frozen?Math.abs((newC.manual?.size||1)-(edit??saved))<.00005:true) && !here.charms.some(x=>x.id===c.id)&&newP?.angle===shown.angle&&here.filesOwed&&there.filesOwed;
 require('node:assert/strict').ok(valid,metal+' '+name+' '+out.state);
}
(async()=>{
 for(const metal of ['gold10k','gold14k']){
  for(const args of [['saved',1.09,null],['pending',1,1.1],['reset',1.09,1],['automatic',.995,null,{omit:true}],['automatic+turn',.975,.975,{omit:true}],['frozen',1,null,{frozen:true}],['shrink',1,.8],['free',1,1.2,{free:true}]]) await probe(metal,...args)
  await probe(metal,'first after another resize',1.09,null,{race:true});
  await probe(metal,'queued after another resize',1.09,null,{race:true,queued:true});
  await probe(metal,'queued after another resize, pending draft',1.09,1.04,{race:true,queued:true});
 }
 log0('Cloud transfer, scale and conflict checks OK');
})().catch(e=>{console.error(e);process.exitCode=1})
