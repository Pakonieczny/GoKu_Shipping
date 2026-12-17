/* Same-origin production assets: bounded retries, complete byte ranges and image recovery. */
(function(root,factory){
  if(typeof module==='object'&&module.exports)module.exports=factory();
  else root.CharmNestAssets=factory();
})(typeof self!=='undefined'?self:this,function(){
  'use strict';
  const endpoint='/.netlify/functions/charmNestAsset', chunk=2*1024*1024, requests=new Map();
  const pause=ms=>new Promise(r=>setTimeout(r,ms));
  function url(value){
    const raw=String(value||'');
    try{const u=new URL(raw);if(u.protocol==='https:'&&u.hostname==='firebasestorage.googleapis.com'&&/^\/v0\/b\/[^/]+\/o\/charmnest%2f/i.test(u.pathname))return endpoint+'?url='+encodeURIComponent(raw);}catch{}
    return raw;
  }
  async function request(target,headers,cache){
    for(let attempt=0;;attempt++){
      const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),25000);
      try{
        const r=await fetch(target,{headers,cache:cache||'no-store',signal:controller.signal});
        if(!r.ok){const e=Error('Could not read artwork ('+r.status+').');e.status=r.status;throw e;}
        const data=new Uint8Array(await r.arrayBuffer());
        if(!data.length)throw Error('Artwork download was empty.');
        const length=Number(r.headers?.get('content-length'));
        if(length && length!==data.length)throw Error('Artwork download was interrupted.');
        return {data,range:r.headers?.get('content-range'),etag:r.headers?.get('etag'),status:r.status};
      }catch(e){
        // a download cut off by the 25 s limit says so, in words the run's step retry knows ("timed out"): the bare
        // AbortError read "signal is aborted without reason" and stopped the run on a slow link
        if(e && e.name==='AbortError')e=Error('Artwork download timed out after 25 s.');
        if(attempt>=2 || (e.status && ![408,429,500,502,503,504].includes(e.status)))throw e;await pause(250*2**attempt);}
      finally{clearTimeout(timer);}
    }
  }
  async function read(value){
    const target=url(typeof value==='string'?value:value?.url);
    if(!target)throw Error('Artwork is still saving.');
    const ranged=target.startsWith(endpoint+'?'),parts=[];let offset=0,total=null,etag=null;
    do{
      const headers=ranged?{Range:`bytes=${offset}-${offset+chunk-1}`}:{};
      if(etag)headers['If-Match']=etag;
      const r=await request(target,headers);
      if(r.status===206){
        const m=/^bytes (\d+)-(\d+)\/(\d+)$/.exec(r.range||'');
        if(!m || +m[1]!==offset || +m[2]-offset+1!==r.data.length || +m[3]<=+m[2] || (total!==null && +m[3]!==total) || (etag && r.etag!==etag))throw Error('Artwork changed or was incomplete. Please download again.');
        total=+m[3];if(!r.etag)throw Error('Artwork version is missing.');etag=r.etag;
      }else{if(offset)throw Error('Artwork range was not returned.');total=r.data.length;}
      parts.push(r.data);offset+=r.data.length;
    }while(offset<total);
    const out=new Uint8Array(total);let at=0;for(const part of parts){out.set(part,at);at+=part.length;}return out;
  }
  function bytes(value){
    if(value instanceof Uint8Array)return Promise.resolve(value);
    const key=typeof value==='string'?value:value?.url;
    if(!requests.has(key))requests.set(key,read(value).finally(()=>requests.delete(key)));
    return requests.get(key);
  }
  /* A picture (a sheet's preview, a label) is read once as one plain request that the browser keeps: the next page, the next
     card, the next tab asks the cache first, and the answer is the same bytes or a 304 with no body. (Every card used to
     fetch its picture again, in full, with no-store, through the function and out of Storage, on every page load.)
     Anything the one request cannot give (too large, interrupted, refused) is read again the way a file always was. */
  function imageBytes(value){
    if(value instanceof Uint8Array)return Promise.resolve(value);
    const key=typeof value==='string'?value:value?.url,target=url(key);
    if(!target || !target.startsWith(endpoint+'?'))return bytes(value);
    const k='image|'+key;
    if(!requests.has(k))requests.set(k,request(target,{},'default').then(r=>r.status===200?r.data:bytes(value),e=>{
      // A byte range cannot repair a missing file or an expired token.
      // Let the caller recover the current link. Oversized files still use ranges.
      if([400,401,403,404,410].includes(e.status))throw e;
      return bytes(value);
    }).finally(()=>requests.delete(k)));
    return requests.get(k);
  }
  const imageTasks=new WeakMap();
  function loadImage(img,source){
    const prior=imageTasks.get(img),start=img.getAttribute?.('src');
    if(prior && prior.source===source && prior.start===start)return prior.promise;
    const state={source,start};imageTasks.set(img,state);
    state.promise=(async()=>{
      const data=await imageBytes(source);
      if(imageTasks.get(img)!==state)return;
      // Another view can install a newer URL or a live drawing during this read.
      if(img.getAttribute?.('src')!==state.start){imageTasks.delete(img);return;}
      let binary='';for(let i=0;i<data.length;i+=8192)binary+=String.fromCharCode(...data.subarray(i,i+8192));
      const type=data[0]===255&&data[1]===216?'image/jpeg':String.fromCharCode(...data.subarray(0,4))==='RIFF'?'image/webp':'image/png';
      img.src='data:'+type+';base64,'+btoa(binary);await img.decode();
    })().catch(e=>{if(imageTasks.get(img)===state)imageTasks.delete(img);throw e;});
    return state.promise;
  }
  async function sheetImage(img,id,source,known){
    const start=img.getAttribute?.('src'),replaced=()=>img.getAttribute?.('src')!==start;
    try{if(!source)throw Error('Missing preview');await loadImage(img,source);return;}catch(error){
      if(replaced())return;
      if(!id)throw error;
      const {sheet}=known?{sheet:known}:await CN.api('charmNestLibrary',{op:'getSheet',id},{label:'Restoring sheet preview'});   // (PERFSCALE: the record recover has just read is not read a second time)
      if(replaced())return;
      if(!sheet)throw error;
      try{const preview=sheet.outputs?.preview?.url;if(!preview)throw error;
        const url=typeof window!=='undefined' && window.picUrl?window.picUrl({preview,previewAt:sheet.previewAt,previewRev:sheet.previewRev}):preview;
        if(url===source){
          // Library recovery already tried the saved link again. For a recalled sheet,
          // allow one delayed retry while a newly published picture becomes available.
          if(known || ![403,404].includes(error.status))throw error;
          await pause(250);
          if(replaced())return;
        }
        await loadImage(img,url);return;
      }catch{}
      if(replaced())return;
      await CN.ensurePdfJs();
      const data=await bytes(sheet.outputs?.ai),task=window.pdfjsLib.getDocument({data});
      const pdf=await task.promise;
      try{const page=await pdf.getPage(1),base=page.getViewport({scale:1}),viewport=page.getViewport({scale:Math.min(3,1200/base.width)}),cv=document.createElement('canvas');cv.width=Math.ceil(viewport.width);cv.height=Math.ceil(viewport.height);await page.render({canvasContext:cv.getContext('2d'),viewport}).promise;if(replaced())return;img.src=cv.toDataURL('image/png');await img.decode();}finally{await pdf.destroy();}
    }
  }
  /** The Library list's record of a sheet, while that list was read under a minute ago (null otherwise). */
  const libIx=new WeakMap();
  function libRow(id){
    try{const L=window.CN&&CN.S&&CN.S.library,rows=L&&L.rows;if(!Array.isArray(rows)||!(Date.now()-(L.loadedAt||0)<60000))return null;
      let ix=libIx.get(rows);if(!ix||ix.n!==rows.length){ix={n:rows.length,by:new Map(rows.map(r=>[String(r.id||r.sheetId),r]))};libIx.set(rows,ix);}
      return ix.by.get(String(id))||null;}catch(_){return null;}
  }
  function mount(){
    const recovering=new WeakSet();
    /* PERFSCALE (Paul, 26 Oct 2026: "the performance of the overall platform once it's being used at scale with tens of thousands of orders in live and historical"): every card drawn without a picture (a Library
       of hundreds of sets, each redraw) read its sheet record twice, on screen or not, and again on the next redraw: 8,740 reads of one session (tests/perf/sorter-scale.cjs). A picture is restored when it
       comes near the screen, from ONE read, and a sheet that has no picture to give is not asked again for a minute (a click on the picture still retries at once). */
    const noPicture=new Map(),NO_PICTURE_MS=60000;
    async function recover(img,force){
      if(recovering.has(img))return;
      const sid=img.dataset.sheetPreview||img.dataset.labelSheet;
      const src=img.getAttribute('src');
      if(!force && sid && noPicture.get(sid)?.src===src && Date.now()-(noPicture.get(sid)?.at||0)<NO_PICTURE_MS){img.dataset.assetFailed='1';img.classList.add('assetFailed');img.alt='Preview unavailable — click to retry';return;}
      const replaced=()=>img.getAttribute('src')!==src;
      recovering.add(img);
      img.dataset.assetLoading='1';
      try{
        try{await loadImage(img,img.dataset.assetSource||img.getAttribute('src'));}
        catch(error){
          if(replaced())return;
          const id=img.dataset.sheetPreview||img.dataset.labelSheet;
          if(!id || !window.CN)throw error;
          // NAV (28 Oct 2026, Paul: "keep the API calls to the bare minimum"): a sheet picture the Library's own list (read under a minute ago, with the record's files: listSheets' SLIM_SHEET) says
          // the sheet has none of is not read again for it (a scroll of the Library read 82 sheets for pictures none of them had); a press on the picture still reads at once (force)
          if(!force && img.dataset.sheetPreview && !img.dataset.labelSheet){const row=libRow(id);if(row && !(row.outputs && (row.outputs.preview?.url || row.outputs.ai)) && !row.preview)throw error;}
          const {sheet}=await CN.api('charmNestLibrary',{op:'getSheet',id},{label:'Restoring preview'});
          if(replaced())return;
          if(!sheet)throw error;
          if(img.dataset.labelSheet){
            const files=sheet.label?.files||[];
            const f=files.find(f=>f.path && f.path===img.dataset.labelPath) || files.find(f=>+f.part===+img.dataset.labelPart);
            if(!f)throw error;
            if(f.payload && window.Sets){img.src=(await Sets.renderLabelPng(f.payload,f.label)).dataUrl;await img.decode();}
            else await loadImage(img,f.url);
          }else{
            const preview=sheet.outputs?.preview?.url;
            const saved=preview && window.picUrl?window.picUrl({preview,previewAt:sheet.previewAt,previewRev:sheet.previewRev}):preview;
            await sheetImage(img,id,saved,sheet);
          }
        }
        delete img.dataset.assetFailed;img.classList.remove('assetFailed');if(sid)noPicture.delete(sid);
      }catch{if(replaced())return;if(sid)noPicture.set(sid,{at:Date.now(),src});img.dataset.assetFailed='1';img.classList.add('assetFailed');img.alt='Preview unavailable — click to retry';}
      finally{delete img.dataset.assetLoading;recovering.delete(img);}
    }
    document.addEventListener('error',e=>{
      const img=e.target;if(img.tagName!=='IMG'||img.closest('.backThumb')||(!img.src.includes(endpoint)&&!img.dataset.sheetPreview&&!img.dataset.labelSheet))return;
      e.stopImmediatePropagation();if(!img.src.startsWith('data:'))img.dataset.assetSource=img.getAttribute('src');void recover(img);
    },true);
    document.addEventListener('click',e=>{const img=e.target.closest?.('img[data-asset-failed]');if(img){e.preventDefault();e.stopImmediatePropagation();void recover(img,true);}},true);
    const retry=()=>document.querySelectorAll('img[data-asset-failed]').forEach(img=>recover(img));
    window.addEventListener('online',retry);document.addEventListener('visibilitychange',()=>{if(!document.hidden)retry();});
    // Handle failures that occurred before this listener and records awaiting their preview URL.
    let queued=false;
    // (PERFSCALE: a picture to restore waits until it is near the screen; without IntersectionObserver it is restored at once, as before)
    const near=typeof IntersectionObserver==='function'?new IntersectionObserver(es=>{for(const e of es)if(e.isIntersecting){near.unobserve(e.target);if(e.target.isConnected)void recover(e.target);}},{rootMargin:'600px'}):null;
    const scan=()=>{queued=false;document.querySelectorAll('img[data-sheet-preview],img[data-label-sheet]').forEach(img=>{if(!img.dataset.assetFailed && !img.dataset.assetLoading && (!img.getAttribute('src') || (img.complete&&!img.naturalWidth))){if(near)near.observe(img);else void recover(img);}});};
    new MutationObserver(()=>{if(!queued){queued=true;requestAnimationFrame(scan);}}).observe(document.body,{childList:true,subtree:true});scan();
  }
  if(typeof document!=='undefined'){if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',mount,{once:true});else mount();}
  return {url,bytes,loadImage,sheetImage};
});
