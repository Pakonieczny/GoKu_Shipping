// Offline regression tests with synthetic records. No network or file exports.
'use strict';
const assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path');
const ROOT = path.join(__dirname,'../..');
const FIXED = Date.UTC(2026, 10, 25, 12, 0, 0), RealDate = Date;
global.Date = class extends RealDate { constructor(...a) { if (a.length) super(...a); else super(FIXED); } static now() { return FIXED; } };
let seed = 1; const reseed = () => { seed = 20261125; };
Math.random = () => { seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0; return seed / 4294967296; };
global.window = global; global.self = global;
global.PDFLib = require(path.join(ROOT, 'vendor/pdf-lib-1.17.1.min.js')); global.JSZip = require(path.join(ROOT, 'vendor/jszip-3.10.1.min.js'));
require(path.join(ROOT, 'charm-nest-pdf.js'));
global.CharmNestVector = require(path.join(ROOT, 'charm-nest-vector.js'));
global.CharmNestGeom = require(path.join(ROOT, 'charm-nest-geom.js'));
const P = global.CharmNestPDF, G = global.CharmNestGeom, E = global.CharmNestExport = require(path.join(ROOT, 'charm-nest-export.js'));
const AE = require(path.join(ROOT, 'charm-nest-art-edit.js')), BF = require(path.join(ROOT, 'charm-nest-back-file.js'));

const sq = (x, y, w, h) => [[['m', [x, y]], ['l', [x + w, y]], ['l', [x + w, y + h]], ['l', [x, y + h]], ['h']]];
const ident = { M: [1, 0, 0, 1, 0, 0], R: [1, 0, 0, 1, 0, 0] };
const toItem = (fr, subs) => subs.map(sp => sp.map(o => (o[0] === 'h' ? ['h'] : [o[0]].concat(o.slice(1).map(fr.toItem)))));
const SHEET = { wPt: 220, hPt: 120 };


(async () => {
  const real = await P.parseSource(new Uint8Array(fs.readFileSync(path.join(ROOT,'tests','charm-nest', 'fixtures', 'MASTER_5X8_5.ai'))), 'MASTER_5X8_5.ai');
  const c0 = P.groupCharms(real).charms[0]; P.integrateRings(c0);
  const base = Object.assign(c0, { id: 'm', sourceId: 's', name: 'MASTER_5X8_5', centerPt: [(c0.bbox[0] + c0.bbox[2]) / 2, (c0.bbox[1] + c0.bbox[3]) / 2], strokePt: 0.5, hash: 'm5x8' });
  const cx = base.centerPt[0], cy = base.centerPt[1], fr = AE.frame(ident);
  const piece = Object.assign({}, base, { id: 'p1', poolId: '4170000001_1001_1' });

  const sheetOf = async (charm, id) => { reseed(); const placements = [{ charm, angle: 0, cxPt: 80, cyPt: 60, scale: 1 }]; const bytes = await P.buildSheet({ sheet: SHEET, placements, sources: new Map([['s', real]]), title: id });
    return { bytes, rec: { id, fileBase: id, metal: 'gold', charms: [{ id: charm.id, poolId: charm.poolId }], poolIds: [charm.poolId], placements: placements.map((pl, i) => ({ id: charm.id, n: i + 1, layer: pl.layerName, scale: pl.scale })), backPool: [], outputs: {} } }; };
let F = 'asSeenFromBack',text='';

const shapes=(face,list)=>AE.apply(piece,Object.assign({at:FIXED,by:'test'},AE.encode({removed:[],added:list.map((x,i)=>({id:'part-'+i,kind:'path',...(x.line?{role:'line',stroke:[1,0,0],lw:.2}:{role:'hatch'}),subpaths:toItem(fr,x.sub)}))},{charm:piece,view:ident,face})),face);
const dot={sub:sq(cx-1,cy-1,2,2)},dot2={sub:sq(cx+2,cy-1,1,1)},stroke={line:true,sub:[[['m',[cx-1,cy-1]],['l',[cx+1,cy+1]]]]},wrong={sub:[[['m',[cx-1,cy-1]],['l',[cx+1,cy-1]],['l',[cx+1,cy+1]],['h']]]};
const build=async(charm,face,upAngle=90)=>{
 const X=BF.rebuild({artOnly:true,upAngle},{G,charm,face,marginMm:.25});
 const added=BF.backArtOf(X.view,charm,G);
 const built=await P.buildBackFile(BF.backSpec({charm,parsed:real,view:X.view,fit:X.fit,face,backFileView:F,title:face,meta:{poolId:piece.poolId}}));
 return {X,added,bytes:built.bytes};
}

const arc={line:true,sub:[[['m',[cx-1,cy-1]],['c',[cx+2,cy-.5],[cx-1,cy],[cx+1,cy+1]]]]};
for(const face of ['front','back']){
 for(const mode of (face==='back'?['asSeenFromBack','frontCoordinates']:['asSeenFromBack'])){
  F=mode;
  for(const a of [90,37])for(const [name,style,rgb] of [['red',stroke,[1,0,0]],['blue',stroke,[0,0,1]],['black arc',arc,[0,0,0]],['filled',dot]]){
   const c=shapes(face,[style]);const members=BF.faceArt(c,face);
   if(rgb)members[0].strokeRGB=rgb;
   const file=await build(c,face,a);
   const v=await BF.verifyBackFile(file.bytes,{P,G,view:file.X.view,mask:file.X.mask,fit:file.X.fit,face,backFileView:F,added:file.added});
   assert.ok(v.ok,[face,mode,a,name,v.why].join(' '));
  }
 }
}
F='asSeenFromBack';
for(const face of ['front','back']){
 const I=await build(shapes(face,[dot]),face),line=await build(shapes(face,[stroke]),face),T=await build(shapes(face,[dot,dot2]),face),substitute=await build(shapes(face,[wrong]),face);
 const empty=await (async()=>{try{return await build(piece,face);}catch(e){const view=G.backView(piece,{upAngle:90,...(face==='front'?{face}:{})});const spec=BF.backSpec({charm:piece,parsed:real,view,fit:{glyphs:[],weight:'Regular',size:0,capMm:0,angle:0},face,backFileView:F,title:'old-file',meta:{}});return {X:I.X,added:[],bytes:(await P.buildBackFile(spec)).bytes};}})();
 for(const [name,got,expected,want] of [['intact',I,I,true],['line only',line,line,true],['two intact',T,T,true],['one path missing',I,T,false],['all absent',empty,I,false],['same box wrong drawing',substitute,I,false],['extra line',line,I,false],['missing open line',empty,line,false]]){
  const v=await BF.verifyBackFile(got.bytes,{P,G,view:expected.X.view,mask:expected.X.mask,fit:expected.X.fit,face,backFileView:F,added:expected.added});
  assert.equal(v.ok,want,face+' '+name);
 }
 const plain=await sheetOf(piece,'plain-sheet'),onSheet=await sheetOf(shapes('front',[dot]),'drawn-sheet');
 for(const [name,file,sheet,want,date] of [['intact',I,plain,true],['line',line,plain,true],['modern absent',empty,plain,false],['legacy missing both',empty,plain,false,Date.UTC(2026,10,20)],['legacy embedded',empty,onSheet,face==='front',Date.UTC(2026,10,20)],['current embedded',empty,onSheet,face==='front'],['legacy missing artOnly field',empty,plain,false,Date.UTC(2026,10,20)]]){
  const rec={poolId:piece.poolId,face,...(!name.includes('field')?{artOnly:true}:{}),approvedAt:date||Date.UTC(2026,11,15),approvedBy:'test',bytes:file.bytes,text:'',lines:[]};
  try{
   const result=await E.compose(sheet.bytes,sheet.rec,face==='front'?[]:[rec],face==='front'?[rec]:[]);
   const f=result.frontLayout?.[0],d=await P.parseSource(result.ai,'out'),ink=E.leaves(d).filter(p=>p.fill).length;
   const actual=f?.leftOut?false:true;
   assert.equal(actual,want,face+' '+name);
  }catch(e){if(want)throw e;assert.match(e.message,/no engraving paths/);}
 }
}
console.log('Engraving geometry and composition OK');
})().catch(e=>{console.error(e.stack);process.exitCode=1});
