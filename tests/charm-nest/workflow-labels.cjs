// Offline regression tests with synthetic records. No network or file exports.
const root = __dirname+'/../../', vm=require('node:vm'), fs=require('node:fs');
const R=require(root+'charm-nest-readiness.js'), O=require(root+'charm-nest-orders.js');
const scan=fs.readFileSync(root+'sort-scan.html','utf8');
const decode = vm.runInNewContext(scan.slice(scan.indexOf('function fromB36('),scan.indexOf('let stream = null;'))+'\nparseScannedPayload');
const [a,b,c]=['3700000123','3700000124','3700000125'], custom='CUSTOM-20261215-1',num='12345678901234567890';
const B=(ids,metal='gold')=>O.encodeOrderList(ids,metal);
const file=(orders,payload=B(orders),part=1,parts=1)=>({path:part+'.png',url:'https://example.invalid/'+part+'.png',orders,payload,part,parts});
const sheet=(ids,files,metal='gold')=>{
 const poolIds=ids.map(x=>x+'_370000001_1');
 return {id:'sheet1',fileBase:'sheet',status:'complete',verification:{ok:true},outputs:{ai:{path:'x',url:'https://example.invalid/f.ai'},preview:{url:'https://example.invalid/f.png'}},orders:ids,poolIds,placedCount:ids.length,metal,
  engraving:Object.fromEntries(poolIds.map(id=>[id,{needed:false,approved:true,state:'none'}])),orderReadiness:Object.fromEntries(ids.map(id=>[id,{ready:true}])),
  label:{orders:ids.filter(id=>id!==custom),files},
  charms:ids.map((x,i)=>({id:poolIds[i],poolId:poolIds[i],order:x})),placements:poolIds.map((id,i)=>({id,cxPt:i+10,cyPt:15,scale:.971,angle:0}))}
};
const tests = [
 ['single decimal legacy', true,sheet([a],[file([a],a)])],
 ['multiple decimal CSV',true,sheet([a,b],[file([a,b],a+', '+b)])],
 ['canonical',true,sheet([a,b],[file([a,b])])],
 ['valid upper-case base36',true,sheet([a],[file([a],B([a]).replace(/[^|]+$/,s=>s.toUpperCase()))])],
 ['reordered metadata',true,sheet([a,b],[file([a,b],B([b,a]))])],
 ['10K canonical',true,sheet([a],[file([a],B([a],'10k'))],'gold10k')],
 ['14K canonical',true,sheet([a],[file([a],B([a],'14k'))],'gold14k')],
 ['20-digit precision',true,sheet([num],[file([num])])],
 ['orderless only',true,sheet([custom],[file([])])],
 ['mixed orderless and real',true,sheet([a,custom],[file([a])])],
 ['valid segmented',true,sheet([a,b],[file([a],B([a]).replace('gold|','gold|1/2|'),1,2),file([b],B([b]).replace('gold|','gold|2/2|'),2,2)])],
 ['stale extra metadata',false,sheet([a],[file([a,b])])],
 ['stale extra in payload',false,sheet([a],[file([a],B([a,b]))])],
 ['stale missing in payload',false,sheet([a,b],[file([a,b],B([a]))])],
 ['stale same-length changed',false,sheet([a],[file([a],B([b]))])],
 ['stale plain CSV',false,sheet([a],[file([a],b)])],
 ['wrong metal',false,sheet([a],[file([a],B([a],'silver'))])],
 ['stale extra part',false,sheet([a],[file([a],B([a]),1,2),file([b],B([b]),2,2)])],
 ['mixed split content',false,sheet([a,b],[file([a],B([b]),1,2),file([b],B([a]),2,2)])],
 ['missing part',false,sheet([a],[file([a],B([a]),1,2)])],
 ['duplicate part',false,sheet([a,b],[file([a],B([a]),1,2),file([b],B([b]),1,2)])],
 ['extra in CSV',false,sheet([a],[file([a],a+','+c)])],
 ['wrong large ID',false,sheet([num],[file([num],B([(BigInt(num)+1n).toString()]))])],
 ['empty B36 for real order',false,sheet([a],[file([a],'B36|gold|')])],
 ['stale sheet orders',false,Object.assign(sheet([a,b],[file([a])]),{orders:[a]})],
 ['QR missing',false,sheet([a],[])]
];
const assert=require('node:assert/strict');
for (const [name,expected,s] of tests) {
 const actual=R.sheet(s).stages.qr;
 assert.equal(actual,expected,name);
 if (expected && s.label.files.some(f=>!decode(f.payload))) throw Error('scanner does not accept '+name);
}

const many=Array.from({length:200},(_,i)=>String(3789100000+i));
const slices=O.safeChunks(many,'gold',1000,500,8), qs=sheet(many,slices.map((x,i)=>file(x,B(x),i+1,slices.length)));
assert.equal(R.sheet(qs).stages.qr,true);
console.log('Scanner and QR coverage OK');
