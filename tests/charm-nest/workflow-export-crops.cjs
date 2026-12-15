'use strict';
const assert=require('node:assert/strict');
global.self=global;
global.PDFLib=require('../../vendor/pdf-lib-1.17.1.min.js');
global.ClipperLib=require('../../vendor/clipper-6.4.2.js');
require('../../charm-nest-pdf.js');
const L=PDFLib,P=CharmNestPDF,E=require('../../charm-nest-export.js');
async function form(ops,matrix=[1,0,0,1,0,0],wrapper='') {
 const d=await L.PDFDocument.create(),p=d.addPage([150,100]);p.node.normalize();
 const x=d.context.register(d.context.flateStream(ops,{Type:'XObject',Subtype:'Form',BBox:[0,0,20,10],Matrix:matrix}));
 p.node.Resources().set(L.PDFName.of('XObject'),d.context.obj({cut:x}));
 p.node.addContentStream(d.context.register(d.context.flateStream('q '+wrapper+' 1 0 0 1 50 30 cm /cut Do Q 1 0 0 RG 1 2 m 3 4 l S')));
 return d.save({useObjectStreams:false});
}
(async()=>{
 const cases=[
  ['bounded',await form('0 0 1 rg -10 2 20 4 re f 0 0 1 rg 25 3 3 3 re f'),[50,32,60,36]],
  ['rotated',await form('0 0 1 rg -10 2 20 4 re f 0 0 1 rg 25 3 3 3 re f',[0,1,-1,0,0,0]),[44,30,48,40]],
  ['angled',await form('0 0 1 rg -4 2 10 4 re f -3 6 2 1 re f',[.6,.8,-.8,.6,0,0]),[45.2,31.2,52,38.4]],
  ['nested',await form('0 0 1 rg -10 2 20 4 re f 0 0 1 rg 25 3 3 3 re f',[1,0,0,1,0,0],'30 30 25 8 re W n'),[50,32,55,36]]
 ];
 for(const [name,bytes,bbox] of cases) {
   const parsed=await P.parseSource(bytes,name);
   const paths=E.leaves(parsed);
   const final=await P.parseSource(await E.productionAi(bytes,name),'production');
   const production=E.leaves(final);
   const dxf=E.dxf(E.productionPaths(parsed));

   assert.deepEqual(paths.map(p=>p.bbox),[bbox,[1,2,3,4]],name);
   assert.deepEqual(production.filter(p=>p.fill).map(p=>p.bbox),[bbox]);
   assert.equal(dxf.entityCount,3,'one visible fill, its boundary and one outside stroke');
 }
 const sheet={id:'outer',charms:[{id:'c',poolId:'p'}],placements:[{id:'c',n:1,scale:1}]};
 const front={poolId:'p',face:'front',artOnly:true,bytes:await form('0 0 0 RG 1 1 10 8 re S')};
 const embedded=async x=>form('0 0 0 RG 0 0 20 10 re S /BritesEditorArt BMC 0 0 1 rg '+x+' 2 2 3 re f EMC');
 const shown=await E.compose(await embedded(4),sheet,[],[front]);
 assert.ok(shown.frontLayout[0].inDrawing,'visible embedded art counts');
 await assert.rejects(()=>embedded(25).then(bytes=>E.compose(bytes,sheet,[],[front])),/no engraving paths/,'hidden editor art cannot stand in for an empty file');
 console.log('Form clipping applies at the right transform to both production routes.');
})().catch(e=>{console.error(e);process.exitCode=1});
