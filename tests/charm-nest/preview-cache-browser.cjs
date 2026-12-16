// Real Chromium HTTP cache, real Library image code and a loopback-only synthetic thumbnail.
// NODE_PATH=<...> CHROMIUM=<...> node tests/charm-nest/preview-cache-browser.cjs
'use strict';
const fs=require('node:fs'),http=require('node:http'),assert=require('node:assert/strict');
const {chromium}=require('playwright-core');
const html=fs.readFileSync('charm-nest-1.html','utf8');
const fn=html.slice(html.indexOf('(function livePreviews() {'),html.indexOf('/* ═══ SHEETBUSY'));
assert.ok(fn.includes('window.LivePreview'));
const pic=html.match(/^window\.picUrl = .*$/m)[0];
const hits=[];
let count=1,release,requested;
const stalled=new Promise(resolve=>requested=resolve);
const server=http.createServer((req,res)=>{
  const path=new URL(req.url,'http://localhost');
  if(path.pathname==='/'){
    res.writeHead(200,{'content-type':'text/html'});res.end('<!doctype html><body><img width="150" height="100" class="pv" alt="test"></body>');return;
  }
  if(path.pathname!=='/.netlify/functions/charmNestAsset'){res.writeHead(404);res.end();return;}
  const version=new URL(path.searchParams.get('url')).searchParams;
  hits.push([version.get('v'),version.get('pv')]);
  res.writeHead(200,{'Content-Type':'image/svg+xml','Cache-Control':'private, max-age=86400'});
  const art='<svg width="150" height="100" xmlns="http://www.w3.org/2000/svg">'+
    Array.from({length:count},(_,i)=>'<rect x="10" y="'+(i*10)+'" width="9" height="8" fill="blue"/>').join('')+'</svg>';
  if(version.has('slow')){release=()=>res.end(art);requested();}else res.end(art);
});
(async()=>{
  await new Promise((resolve,reject)=>server.on('error',reject).listen(0,'127.0.0.1',resolve));
  let browser;
  try{
    browser=await chromium.launch({executablePath:process.env.CHROMIUM,headless:true});
    const page=await browser.newPage();page.setDefaultTimeout(7000);
    const errors=[];page.on('pageerror',e=>errors.push(e.message));
    await page.goto('http://127.0.0.1:'+server.address().port+'/');
    await page.addScriptTag({path:'charm-nest-assets.js'});
    await page.addScriptTag({content:'var cors=CharmNestAssets.url;\n'+pic});
    await page.evaluate(async()=>{
      window.row={id:'ss2',placedCount:9,layoutRev:4,previewRev:4,previewAt:1797394100429,
        preview:'https://firebasestorage.googleapis.com/v0/b/fixture/o/charmnest%2Ftest%2Fpreview.png?alt=media&token=test'};
      window.S={library:{rows:[row]}};
      window.allSheets=()=>[];
      window.img=document.querySelector('img');
      window.pieces=async node=>{
        await node.decode();
        const c=document.createElement('canvas');c.width=150;c.height=100;
        const ctx=c.getContext('2d');ctx.drawImage(node,0,0);
        let total=0;for(let y=4;y<90;y+=10)if(ctx.getImageData(14,y,1,1).data[2]>150)total++;
        return total;
      };
      window.old=cors(row.preview+'&v='+row.previewAt);
      img.src=old;await img.decode();img.dataset.sheetPreview=row.id;
    });
    count=9;
    assert.equal(await page.evaluate(async()=>{const i=new Image();i.src=old;return pieces(i);}),1,'the pre-fix URL is stuck on one piece in the real browser cache');
    assert.equal(hits.length,1);
    await page.addScriptTag({content:fn});
    assert.equal(await page.evaluate(async()=>{LivePreview.tick();return pieces(img);}),9,'existing card and same revision recover without a sheet edit');
    assert.equal(hits.length,2);
    await page.evaluate(()=>{for(let i=0;i<200;i++){row.updatedAt=Date.now()+i;LivePreview.tick();}});
    assert.equal(hits.length,2,'no repeated request for unchanged preview or metadata changes');
    count=2;
    const late=page.evaluate(async()=>{await CharmNestAssets.loadImage(img,row.preview+'&slow=1');});
    await Promise.race([stalled,page.waitForTimeout(5000).then(()=>{throw Error('late request missing')})]);
    count=5;
    assert.equal(await page.evaluate(async()=>{Object.assign(row,{previewAt:row.previewAt+999,layoutRev:5,previewRev:5,placedCount:5});LivePreview.tick();return pieces(img);}),5);
    release();await late;
    assert.equal(await page.evaluate(()=>pieces(img)),5,'late image recovery cannot replace the new card');
    assert.equal(hits.length,4);
    count=3;
    await page.evaluate(()=>{Object.assign(row,{previewAt:row.previewAt+999,layoutRev:6,previewRev:6,placedCount:3});});
    await page.waitForFunction(()=>img.getAttribute('src')===picUrl(row),null,{timeout:3500});
    assert.equal(await page.evaluate(()=>pieces(img)),3,'automatic refresh without opening the sheet');
    assert.equal(hits.length,5);assert.deepEqual(errors,[]);
    console.log('PASS real browser cache: 1 to 9 without an edit, 200 quiet refreshes, delayed recovery, 9 to 5 to 3 without opening the sheet');
  }finally{if(release)release();if(browser)await browser.close();server.close();}
})().catch(e=>{console.error(e);process.exitCode=1;});

