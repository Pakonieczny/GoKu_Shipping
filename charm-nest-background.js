/* Bounded computation queues and interaction-aware presentation updates. */
(function(root){
  'use strict';
  const pending=new Map();let pointer=false,until=0,timer=0;
  const active=()=>pointer||performance.now()<until||!!root.Seal?.busy?.();
  function flush(){clearTimeout(timer);timer=0;if(active()){timer=setTimeout(flush,80);return;}const work=[...pending.values()];pending.clear();for(const fn of work)fn();}
  function touch(e){if(e.target?.closest?.('.placementThumb,canvas,input,textarea,select,.sheetOptions,.osDlg')){until=performance.now()+220;clearTimeout(timer);timer=setTimeout(flush,240);}}
  document.addEventListener('pointerdown',e=>{touch(e);if(e.target?.closest?.('.placementThumb,canvas'))pointer=true;},true);
  for(const event of ['pointerup','pointercancel'])document.addEventListener(event,e=>{pointer=false;touch(e);clearTimeout(timer);timer=setTimeout(flush,240);},true);
  root.addEventListener('blur',()=>{pointer=false;until=0;flush();});
  document.addEventListener('wheel',touch,{capture:true,passive:true});document.addEventListener('input',touch,true);
  root.CharmNestInteraction={active,defer(key,fn){if(!active())return false;pending.set(key,fn);if(!timer)timer=setTimeout(flush,240);return true;},idle(){return new Promise(resolve=>{if(!this.defer(Symbol(),resolve))resolve();});}};
  const P=root.CharmNestPDF;
  // No synchronous heavy fallback after a worker crash: reject that task so the
  // existing retry UI can recover without freezing the page.
  if(!P||!root.Worker||!root.OffscreenCanvas)return;
  function client(){
    const queue=[];let worker=null,current=null,id=0;
    function end(error,result){if(!current)return;const task=current;current=null;clearTimeout(task.timer);error?task.reject(error):task.resolve(result);setTimeout(pump,0);}
    function fail(error){worker?.terminate();worker=null;end(error instanceof Error?error:new Error(error?.message||'Background calculation stopped. Retry this item.'));}
    function pump(){if(current||!queue.length)return;current=queue.shift();try{
      if(!worker){worker=new Worker('charm-nest-compute-worker.js?v=20261009-flat-cutfill-gt1-bx2-hoops-col-rv71-pt1-pt2-plb2-pt3-bc2-pe2-mi1-bf1-mi3-bf2-mi4-bf3-mi5-as1-mi6-bf4-mi7-pm8-pm9-cg1-bb1-rlp1-rlp3-ba1-sx1-ba2-lv1-lm1-fb1-ef1-fb2-ml1-mfile1-mw1-bh2-ae1-up2-bm1-clp1-ls2-lw1-cl2-zz1-rs1-ai1-sf1-aim2-nat1-ts3-fx1-fis1-cb1-cb2-wf6-cr1');const owner=worker;worker.onerror=e=>{if(owner===worker)fail(e);};worker.onmessageerror=()=>{if(owner===worker)fail(new Error('Unreadable background result'));};worker.onmessage=({data})=>{if(!current||data.id!==current.id)return;if(data.progress){current.progress?.(...data.progress);return;}end(data.error?new Error(data.error):null,data.result);};}
      current.timer=setTimeout(()=>fail(new Error('Background calculation timed out. Retry this item.')),120000);worker.postMessage({id:current.id,type:current.type,input:current.input});
    }catch(e){fail(e);}}
    return {run(type,input,progress){return new Promise((resolve,reject)=>{queue.push({id:++id,type,input,progress,resolve,reject});pump();});}};
  }
  const geometry=client(),preview=client();let key=0;
  const plain=p=>{const {doc,page,...rest}=p;return rest;};
  // (sizeXform: the matrix the standard size scaled the charm by, charm-nest-pdf.js fitCharmSize; the writers copy its source artwork under it. Without it a scaled charm's file held the scaled cut line over the artwork at its old size)
  const charm=c=>Object.fromEntries(['id','sourceId','name','slug','bbox','outline','members','strokePt','topIndices','dropIndices','centerPt','side','sizeXform','artFront'].filter(k=>c[k]!==undefined).map(k=>[k,c[k]]));
  P.parseSource=(bytes,name)=>geometry.run('parse',{bytes,name,key:'source-'+(++key)});
  // the grouping names the worker's copies of the segments; the page takes its own back (labels are matched by identity)
  P.groupCharmsAsync=async(parsed,opts)=>P.adoptGrouping(await geometry.run('group',{parsed:plain(parsed),opts}),parsed);
  P.buildSilhouettes=async(parsed,charms,scale,onProgress)=>{const result=await geometry.run('silhouettes',{charms:charms.map(charm),scale},onProgress);result.forEach((fields,i)=>Object.assign(charms[i],fields));return charms;};
  P.thumbnail=(c,size)=>preview.run('thumbnail',{charm:charm(c),size});
  P.frontPreview=(c,size,opts)=>preview.run('front',{charm:charm(c),size,opts:opts&&(opts.highlight||opts.body===0||opts.body===1||opts.mirror===true||opts.mirror===false||opts.side||opts.pair===true||opts.plain===true)?{highlight:opts.highlight,body:opts.body,mirror:opts.mirror,side:opts.side,plain:opts.plain===true?true:undefined,pair:opts.pair===true?true:undefined,facing:opts.pair===true?opts.facing:undefined,sku:opts.pair===true?opts.sku:undefined,other:opts.pair===true&&opts.other?charm(opts.other):undefined,turnRight:opts.pair===true&&opts.other?opts.turnRight===true:undefined}:undefined});
  P.buildSheet=async spec=>{const data={...spec,placements:spec.placements.map(p=>({...p,charm:charm(p.charm)})),sources:new Map([...spec.sources].map(([key,p])=>[key,plain(p)]))};const result=await geometry.run('sheet',{spec:data});result.layers.forEach((layer,i)=>{spec.placements[i].layerName=layer;});return result.bytes;};
  // (opts.bodies: the bodies of a pair folded into one design, each written as a form of its own so a line can cut one body alone: BROKENHEART2, Paul 20 Oct 2026, order 4204452679 — the page's copy dropped them and wrote the pair as ONE form)
  P.buildSingleCharm=(c,parsed,opts)=>geometry.run('single',{charm:charm(c),parsed:plain(parsed),opts:opts&&Array.isArray(opts.bodies)&&opts.bodies.length>1?{bodies:opts.bodies.map(charm)}:undefined});
  P.buildBackFile=spec=>geometry.run('back',{spec:{...spec,charm:charm(spec.charm),parsed:plain(spec.parsed)}});
  const E=root.CharmNestExport;
  // Parent-scale verification needs only each charm's identity, never its DOM,
  // rendered images, workers, masks or cached source document.
  // (EXPORTFACES, 11 Nov 2026: the front engravings (4th argument) and each record's ear (side, groupKey) go to the worker too; they were dropped here, so a sheet
  //  composed in the worker lost its FRONT layers and named no Left / Right on its BACK layers)
  // (FRONTARTONLY, Paul 28 Nov 2026, GF_Nov.25.26_Set-1_Sheet-3 would not download: "Front engraving contains no engraving paths". A front approved before 25 Nov whose Charm Editor parts are in
  //  the sheet's own drawing says artOnly, and the composer goes on without it (FRONTLIKEBACK); this copy for the worker dropped that word, so the worker stopped the whole download on it)
  const rec=b=>Object.fromEntries(['poolId','bytes','face','side','groupKey','artOnly'].filter(k=>b[k]!==undefined).map(k=>[k,b[k]]));
  E.compose=(front,sheet,backs,fronts)=>{
    const minimal={...sheet,charms:(sheet.charms||[]).map(c=>({id:c.id,poolId:c.poolId,...(c.side==='L'||c.side==='R'?{side:c.side}:{})}))};
    const data=Object.fromEntries(['id','sheetId','fileBase','metal','roseStockId','rosePlanJson','rosePlan','placements','charms'].filter(k=>minimal[k]!==undefined).map(k=>[k,minimal[k]]));
    return geometry.run('compose',{front,sheet:data,backs:(backs||[]).map(rec),...(fronts&&fronts.length?{fronts:fronts.map(rec)}:{})});
  };
  E.productionDxf=bytes=>geometry.run('dxf',{bytes});
  E.productionAi=(bytes,title)=>geometry.run('ai',{bytes,title});
  E.productionAiNative=(bytes,title)=>geometry.run('aiNative',{bytes,title});   // (AINATIVE: Illustrator's own layers; the download falls back to productionAi when this throws)   // (AIMATCH: the .ai is written from the .dxf's own entities, in the worker too)
  // the engraved backs' index is a summary for people: drawn beside the thumbnails, never ahead of a sheet being finished
  E.backIndexPdf=spec=>preview.run('backIndex',spec);
  root.CharmNestBackground={run:(type,input)=>geometry.run(type,input),front:P.frontPreview};
})(window);
