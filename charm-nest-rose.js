/* Physical Rose Gold stock geometry. Coordinates are points, origin top left.
 * A conservative, stepped envelope preserves one connected reusable offcut.
 * History geometry is separate from current production artwork. */
(function(root,factory){const api=factory();if(typeof module==='object'&&module.exports)module.exports=api;else{root.CharmNestRose=api;root.CharmNestCutLine=api;}})(typeof self!=='undefined'?self:this,function(){
  'use strict';
  const STEP=.5, MM=25.4/72;
  // The metals whose sheets carry a green cut line (Cut Sheet, dated lines, a saved leftover): Rose Gold, 10K and 14K
  // solid gold. The ONE list: the page, its workers and the server all ask cuts(metal). The names of the geometry below
  // keep saying "Rose Gold" (its first metal); the rules are the same for all three.
  const CUT_METALS=['rose','gold10k','gold14k'], CUT_CODE={rose:'RG',gold10k:'10K',gold14k:'14K'}, CUT_WORD={rose:'Rose Gold',gold10k:'10K Gold',gold14k:'14K Gold'};
  const cuts=metal=>CUT_METALS.includes(metal), cutCode=metal=>CUT_CODE[metal]||'', cutWord=metal=>CUT_WORD[metal]||'Rose Gold';
  // The ONE test for "this sheet still owes its green dash line" (GF1, Paul 7 Oct: a 14K sheet moved to Laser cutting without being asked for its
  // line, then blocked on it). Readiness (a sheet that holds its line is held back from Laser cutting: holdsLine), the Library flow (a move
  // asks for the line: owesLine) and the checks all ask these two, so they can never disagree about what a record says.
  //   owesLine: a sheet of a metal that has a green line, not cut, with no saved line (the plan hash the Cut Sheet press saves).
  //   holdsLine: it owes its line AND already holds its physical sheet (roseStockId; a 10K/14K sheet takes it when it needs a line, Rose Gold
  //              at nest): readiness holds it on "Green line needed" from then on. A full sheet takes the rest of the metal whole and holds none.
  const owesLine=s=>!!s&&cuts(s.metal)&&!s.roseCutAt&&!s.rosePlanHash;
  const holdsLine=s=>owesLine(s)&&!!s.roseStockId;
  // Saved cut outlines are simplified once, so a full sheet fits one saved
  // record. Every dropped point stays within OUTLINE_PT (plus 3-decimal
  // rounding) of the kept outline, and contours add that distance back.
  // Engraving detail is only drawn in the grey history, so it is coarser.
  const OUTLINE_PT=.015, INK_PT=.05, SLIM_MARGIN_PT=OUTLINE_PT+.001;
  // Stock thinner than EDGE_PT beside the sheet's far edge, or narrower than
  // POCKET_PT between charms or beside the sheet's ends, cannot hold a charm.
  const EDGE_PT=1/MM, POCKET_PT=3/MM;
  function validate(p,w,h) {
    if(!p||p.version!==1||!['x','y'].includes(p.axis)||!(p.step>0&&p.step<=1)||Math.abs(p.wPt-w)>.01||Math.abs(p.hPt-h)>.01)throw new Error('Invalid Rose Gold remnant dimensions');
    const length=p.axis==='x'?h:w,depth=p.axis==='x'?w:h;
    if(!Array.isArray(p.values)||p.values.length!==Math.ceil(length/p.step)||p.values.length>6000||p.values.some(v=>!Number.isFinite(v)||v<0||v>depth))throw new Error('Invalid Rose Gold remnant contour');
    return p;
  }
  function area(p){return p.values.reduce((sum,v,i)=>sum+v*Math.min(p.step,(p.axis==='x'?p.hPt:p.wPt)-i*p.step),0);}
  function frontier(p,lo,hi,pad=0){
    let max=0;const a=Math.max(0,Math.floor((lo-pad)/p.step)),b=Math.min(p.values.length-1,Math.floor((hi+pad)/p.step));
    for(let i=a;i<=b;i++)max=Math.max(max,p.values[i]);return max?max+pad:0;
  }
  function intersects(p,x,y,w,h,pad=0){if(!p)return false;return p.axis==='x'?x<frontier(p,y,y+h,pad):y<frontier(p,x,x+w,pad);}
  // Stamp the entire pixel footprint, not just its centre. Negative charm
  // clearance never authorizes cutting through an already removed region.
  function stamp(grid,p,res,pad=0){
    if(!p)return;validate(p,p.wPt,p.hPt);
    if(Math.abs(grid.W/res-p.wPt)>2/res||Math.abs(grid.H/res-p.hPt)>2/res)throw new Error("Remnant grid dimensions changed");
    for(let y=0;y<grid.H;y++)for(let x=0;x<grid.W;x++)if(intersects(p,x/res,y/res,1/res,1/res,pad)){grid.set(x,y);grid.free[y*grid.W+x]=0;}
  }
  function compact(points){const out=[];for(const p of points){const n=out.length;if(n&&p[0]===out[n-1][0]&&p[1]===out[n-1][1])continue;if(n>1){const a=out[n-2],b=out[n-1];if((a[0]===b[0]&&b[0]===p[0])||(a[1]===b[1]&&b[1]===p[1]))out.pop();}out.push(p);}return out;}
  // A green line is where the new frontier differs from the one already cut.
  // It follows the charms from one sheet edge to another, never repeats an
  // earlier line and never runs along the sheet's own edge.
  function lines(p,prior){
    const v=p.values,o=prior?.values||v.map(()=>0),len=p.axis==='x'?p.hPt:p.wPt,depth=p.axis==='x'?p.wPt:p.hPt,same=(a,b)=>Math.abs(a-b)<=1e-7,result=[];
    let path=null;
    const draw=(d0,t0,d1,t1)=>{const end=path?.[path.length-1];if(end&&same(end[0],d0)&&same(end[1],t0))path.push([d1,t1]);else result.push(path=[[d0,t0],[d1,t1]]);};
    for(let i=0;i<v.length;i++){
      const t=i*p.step;
      if(i&&!same(v[i-1],v[i])){
        // The step between two rows, less any part an earlier line already cut.
        const a=v[i-1],b=v[i],x0=Math.min(a,b),x1=Math.max(a,b),lo=Math.min(o[i-1],o[i]),hi=Math.max(o[i-1],o[i]),pieces=[];
        if(x0<lo-1e-7)pieces.push([x0,Math.min(x1,lo)]);
        if(x1>hi+1e-7)pieces.push([Math.max(x0,hi),x1]);
        for(const [c,d] of a<b?pieces:pieces.reverse().map(([c,d])=>[d,c]))draw(c,t,d,t);
      }
      if(!same(v[i],o[i])&&v[i]<depth-1e-7)draw(v[i],t,v[i],Math.min(len,t+p.step));
    }
    return result.map(path=>compact(path.map(([d,t])=>p.axis==='x'?[d,t]:[t,d])));
  }
  // Pockets that could never hold a charm go with the cut, so no green line
  // runs into a narrow gap between charms or along the sheet's edge. Each row
  // takes the lowest maximum of any POCKET_PT window that holds it (a closing
  // of the used depth along the sheet). Values only ever grow.
  function settle(values,step,depth){
    const n=values.length,k=Math.min(n,Math.max(1,Math.ceil(POCKET_PT/step))),peak=[];
    const edge=()=>{for(let i=0;i<n;i++)if(values[i]>depth-EDGE_PT)values[i]=depth;};
    edge();
    for(let s=0;s+k<=n;s++){let m=0;for(let j=s;j<s+k;j++)m=Math.max(m,values[j]);peak.push(m);}
    for(let i=0;i<n;i++){let m=Infinity;for(let s=Math.max(0,i-k+1);s<=Math.min(i,n-k);s++)m=Math.min(m,peak[s]);values[i]=Math.max(values[i],m);}
    edge();
    return values;
  }
  // Side of the largest square of sheet left free beside a profile.
  function room(p){
    const depth=p.axis==='x'?p.wPt:p.hPt,free=p.values.map(v=>depth-v);
    const fits=s=>{const need=Math.max(1,Math.ceil(s/p.step-1e-9));let run=0;for(const f of free){run=f>=s?run+1:0;if(run>=need)return true;}return false;};
    let lo=0,hi=Math.min(depth,free.length*p.step);
    for(let k=0;k<40;k++){const mid=(lo+hi)/2;if(fits(mid))lo=mid;else hi=mid;}
    return lo;
  }
  function cross(a,b,c){return (b[0]-a[0])*(c[1]-a[1])-(b[1]-a[1])*(c[0]-a[0]);}
  function apart(a,b,c,d){
    const d1=cross(c,d,a),d2=cross(c,d,b),d3=cross(a,b,c),d4=cross(a,b,d);
    if(((d1>0&&d2<0)||(d1<0&&d2>0))&&((d3>0&&d4<0)||(d3<0&&d4>0)))return 0;
    return Math.min(segmentDistance(a,c,d),segmentDistance(b,c,d),segmentDistance(c,a,b),segmentDistance(d,a,b));
  }
  // Contours saved before lines stopped at the sheet's edge can end in a run
  // along it. That run is dropped and the line carried straight to the edge,
  // unless that would come within clearPt of a charm. Each dated line keeps its
  // range. Lines drawn by lines() come back unchanged.
  function tidy(paths,stages,w,h,shapes,clearPt){
    const along=(a,b)=>a[1]===b[1]?a[1]<=EDGE_PT||a[1]>=h-EDGE_PT:a[0]===b[0]&&(a[0]<=EDGE_PT||a[0]>=w-EDGE_PT);
    const onEdge=(a,b)=>(a[1]===b[1]&&(a[1]<=0||a[1]>=h))||(a[0]===b[0]&&(a[0]<=0||a[0]>=w));
    const clear=(a,b)=>(shapes||[]).every(s=>(s.paths||[]).every(path=>path.every((q,i)=>apart(a,b,q,path[(i+1)%path.length])>=clearPt)));
    const reach=(end,from)=>{const to=from[1]===end[1]?[end[0],end[1]<=EDGE_PT?0:h]:[end[0]<=EDGE_PT?0:w,end[1]];return (to[0]===end[0]&&to[1]===end[1])||clear(end,to)?to:null;};
    const fix=path=>{
      let pts=path;
      if(pts.length>2&&along(pts[0],pts[1])){const to=reach(pts[1],pts[0]);if(to)pts=[to,...pts.slice(2)];}
      const n=pts.length;
      if(n>2&&along(pts[n-2],pts[n-1])){const to=reach(pts[n-2],pts[n-1]);if(to)pts=[...pts.slice(0,n-2),to];}
      const out=[];let cur=[pts[0]];
      for(let i=1;i<pts.length;i++){if(onEdge(pts[i-1],pts[i])){if(cur.length>1)out.push(cur);cur=[pts[i]];}else cur.push(pts[i]);}
      if(cur.length>1)out.push(cur);
      return out.map(compact);
    };
    const parts=(paths||[]).map(fix),at=[0];for(const part of parts)at.push(at[at.length-1]+part.length);
    const index=i=>at[Math.max(0,Math.min(parts.length,i))];
    return {lines:parts.flat(),stages:(stages||[]).map(s=>({...s,lines:[index(s.lines[0]),index(s.lines[1])]}))};
  }
  function profile(shapes,w,h,axis,prior,allowancePt){
    const step=prior?.step||STEP,len=axis==='x'?h:w,depth=axis==='x'?w:h,values=prior?prior.values.slice():Array(Math.ceil(len/step)).fill(0);
    for(const shape of shapes)for(const path of shape.paths)for(let j=0;j<path.length;j++){
      const a=path[j],b=path[(j+1)%path.length],t0=axis==='x'?a[1]:a[0],t1=axis==='x'?b[1]:b[0],d0=axis==='x'?a[0]:a[1],d1=axis==='x'?b[0]:b[1];
      const lo=Math.max(0,Math.floor((Math.min(t0,t1)-allowancePt)/step)),hi=Math.min(values.length-1,Math.floor((Math.max(t0,t1)+allowancePt)/step));
      for(let i=lo;i<=hi;i++){
        const ta=Math.max(Math.min(t0,t1),i*step-allowancePt),tb=Math.min(Math.max(t0,t1),(i+1)*step+allowancePt);
        const da=t0===t1?Math.max(d0,d1):d0+(d1-d0)*(ta-t0)/(t1-t0),db=t0===t1?da:d0+(d1-d0)*(tb-t0)/(t1-t0);
        values[i]=Math.min(depth,Math.max(values[i],Math.ceil((Math.max(da,db)+allowancePt)*1000)/1000));
      }
    }return {version:1,wPt:w,hPt:h,axis,step,values:settle(values,step,depth)};
  }
  function plan(shapes,w,h,prior,allowanceMm=.2,axisOnly){
    if(!(w>0&&h>0&&w<=1420&&h<=1420)||!Array.isArray(shapes)||!shapes.length||!Number.isFinite(allowanceMm)||allowanceMm<.05||allowanceMm>2)throw new Error('Invalid Rose Gold cut plan');
    if(prior)validate(prior,w,h);
    let points=0;for(const s of shapes){if(!s.paths?.length)throw new Error('Missing charm outline');for(const path of s.paths){if(path.length<3)throw new Error('Incomplete charm outline');for(const pt of path){if(++points>120000||pt.length!==2||!pt.every(Number.isFinite)||pt[0]<-.01||pt[1]<-.01||pt[0]>w+.01||pt[1]>h+.01)throw new Error('Charm outline outside Rose Gold sheet');}}}
    // Earlier contours are read with the same pocket rule as new ones, so a
    // new line never retraces a pocket an older line already cut around.
    const base=prior?{...prior,values:settle(prior.values.slice(),prior.step,prior.axis==='x'?w:h)}:null;
    const candidates=(prior?[prior.axis]:axisOnly==='x'?['x']:['x','y']).map(axis=>profile(shapes,w,h,axis,base,allowanceMm/MM+.015+SLIM_MARGIN_PT));
    candidates.sort((a,b)=>area(a)-area(b));const remaining=candidates[0];
    // A layout that leaves no room for even its smallest charm uses the whole
    // sheet: it needs no new green line and leaves no remnant.
    const smallest=Math.min(...shapes.map(s=>{let x0=Infinity,y0=Infinity,x1=-Infinity,y1=-Infinity;for(const path of s.paths)for(const [x,y] of path){x0=Math.min(x0,x);y0=Math.min(y0,y);x1=Math.max(x1,x);y1=Math.max(y1,y);}return Math.min(x1-x0,y1-y0);}));
    const full=room(remaining)<smallest;if(full)remaining.values=remaining.values.map(()=>remaining.axis==='x'?w:h);
    return {version:1,profile:remaining,lines:lines(remaining,base),shapes,allowanceMm,full,removedPt2:area(remaining)-(prior?area(prior):0),remainingPt2:w*h-area(remaining)};
  }
  /* RGHAND (Paul, 27 Nov 2026: "There should be nothing preventing the user from moving the pieces around on a given RG sheets even if the green cut line has already been marked" ... "the pieces must
     use the green cut line as a boundary a barrier of the sheet so that pieces must stay to the left of the green cut line for that particular RG sheet"). A Rose Gold sheet's line stays exactly where it
     was drawn; its charms move, turn and resize by hand on the metal it keeps for them. The two below are that barrier, the same on the page and on the server.
     moved(shape, from, to): a shape of a plan (sheet points, drawn for its charm placed at `from` {cxPt, cyPt, angle (degrees), scale}) where the charm stands at `to` instead: the same outline
     turned, sized and moved as the charm is (shapes() below places an outline at centre + rotate(angle) · scale · outline). */
  function moved(shape,from,to){
    const k=(+to.scale||1)/(+from.scale||1),a=((+to.angle||0)-(+from.angle||0))*Math.PI/180,cos=Math.cos(a)*k,sin=Math.sin(a)*k;
    const f=paths=>(paths||[]).map(path=>path.map(([x,y])=>{const dx=x-from.cxPt,dy=y-from.cyPt;return [+(to.cxPt+dx*cos-dy*sin).toFixed(4),+(to.cyPt+dx*sin+dy*cos).toFixed(4)];}));
    return {...shape,paths:f(shape.paths),ink:f(shape.ink)};
  }
  // Each row of frontier p that the edge a→b meets, widened by pad along the rows: f(i, dMin, dMax), its depth there (as profile() reads an edge).
  function rowsOf(p,a,b,pad,f){
    const x=p.axis==='x',t0=x?a[1]:a[0],t1=x?b[1]:b[0],d0=x?a[0]:a[1],d1=x?b[0]:b[1],n=p.values.length;
    const lo=Math.max(0,Math.floor((Math.min(t0,t1)-pad)/p.step)),hi=Math.min(n-1,Math.floor((Math.max(t0,t1)+pad)/p.step));
    for(let i=lo;i<=hi;i++){
      if(t0===t1){f(i,Math.min(d0,d1),Math.max(d0,d1));continue;}
      const ta=Math.max(Math.min(t0,t1),i*p.step-pad),tb=Math.min(Math.max(t0,t1),(i+1)*p.step+pad),da=d0+(d1-d0)*(ta-t0)/(t1-t0),db=d0+(d1-d0)*(tb-t0)/(t1-t0);
      f(i,Math.min(da,db),Math.max(da,db));
    }
  }
  /* inside(shapes, cut, prior, allowanceMm): the shapes that leave the metal a line keeps for its own sheet. past: an outline nearer the line than the line's own allowance (the very rule profile()
     drew the line by, so the line still runs where it was drawn; where the line reaches the sheet's far edge there is no leftover, and that edge is the sheet's own check); into: an outline on metal
     an earlier cut took (prior; none for a first cut). cut, prior: frontiers (validate). → { past: [id], into: [id] } */
  function inside(shapes,cut,prior,allowanceMm=.2){
    const pad=allowanceMm/MM+.015+SLIM_MARGIN_PT,tol=.0011,depth=cut.axis==='x'?cut.wPt:cut.hPt,past=[],into=[];
    for(const shape of shapes||[]){
      let over=false,under=false;
      for(const path of shape.paths||[])for(let j=0;j<path.length;j++){
        const a=path[j],b=path[(j+1)%path.length];
        if(!over)rowsOf(cut,a,b,pad,(i,lo,hi)=>{if(cut.values[i]<depth-1e-6&&hi+pad>cut.values[i]+tol)over=true;});
        if(prior&&!under)rowsOf(prior,a,b,0,(i,lo)=>{if(lo<prior.values[i]-tol)under=true;});
      }
      if(over)past.push(shape.id);if(under)into.push(shape.id);
    }
    return {past,into};
  }
  function flatten(seg){
    const paths=[];for(const sub of seg?.subpaths||[]){let path=[],cur=null;
      const cubic=(a,b,c,d,depth=0)=>{const len=Math.hypot(d[0]-a[0],d[1]-a[1]);const distance=p=>len?Math.abs((d[0]-a[0])*(a[1]-p[1])-(a[0]-p[0])*(d[1]-a[1]))/len:Math.hypot(p[0]-a[0],p[1]-a[1]);
        if(depth>=18||Math.max(distance(b),distance(c))<.008){path.push(d);return;}const mid=(p,q)=>[(p[0]+q[0])/2,(p[1]+q[1])/2],ab=mid(a,b),bc=mid(b,c),cd=mid(c,d),abc=mid(ab,bc),bcd=mid(bc,cd),m=mid(abc,bcd);cubic(a,ab,abc,m,depth+1);cubic(m,bcd,cd,d,depth+1);};
      for(const op of sub){if(op[0]==='m'){if(path.length>2)paths.push(path);path=[op[1]];cur=op[1];}else if(op[0]==='l'){path.push(op[1]);cur=op[1];}else if(op[0]==='c'&&cur){cubic(cur,op[1],op[2],op[3]);cur=op[3];}}
      if(path.length>2)paths.push(path);
    }return paths;
  }
  function segmentDistance([x,y],[ax,ay],[bx,by]){
    const dx=bx-ax,dy=by-ay,l2=dx*dx+dy*dy,t=l2?Math.max(0,Math.min(1,((x-ax)*dx+(y-ay)*dy)/l2)):0;
    return Math.hypot(x-ax-t*dx,y-ay-t*dy);
  }
  // Douglas-Peucker against segments, not infinite lines, so closed loops are safe.
  function simplify(path,tolerance){
    if(path.length<=3)return path;
    const keep=new Uint8Array(path.length),stack=[[0,path.length-1]];keep[0]=keep[path.length-1]=1;
    while(stack.length){
      const [a,b]=stack.pop();let far=-1,at=-1;
      for(let i=a+1;i<b;i++){const d=segmentDistance(path[i],path[a],path[b]);if(d>far){far=d;at=i;}}
      if(far>tolerance){keep[at]=1;stack.push([a,at],[at,b]);}
    }
    return path.filter((_,i)=>keep[i]);
  }
  function slimPaths(paths,tolerance){return (paths||[]).map(path=>{const round=pts=>pts.map(([x,y])=>[+x.toFixed(3),+y.toFixed(3)]),slim=round(simplify(path,tolerance));return slim.length>=3||path.length<3?slim:round(path);});}
  // Idempotent: already slimmed outlines are returned unchanged.
  function slimShape(s){return s.slim?s:{...s,paths:slimPaths(s.paths,OUTLINE_PT),ink:slimPaths(s.ink,INK_PT),slim:1};}
  function shapes(charms,placements){const byId=new Map(charms.map(c=>[c.id,c]));return placements.map(p=>{const c=byId.get(p.id);if(!c?.outline)throw new Error('Reload the charm vectors before preparing a cut');const angle=p.angle*Math.PI/180,cos=Math.cos(angle),sin=Math.sin(angle),scale=p.scale||(typeof CHARM_SCALE==="number"?CHARM_SCALE:.971);
    const transform=paths=>paths.map(path=>path.map(([x,y])=>{const dx=(x-c.centerPt[0])*scale,dy=(c.centerPt[1]-y)*scale;return [+(p.cxPt+dx*cos-dy*sin).toFixed(4),+(p.cyPt+dx*sin+dy*cos).toFixed(4)];}));
    return slimShape({id:p.id,paths:transform(flatten(c.outline)),ink:transform((c.members||[]).filter(m=>m!==c.outline).flatMap(flatten))});
  });}
  // Synthetic rehearsal artwork. The same vectors and conservative bitmaps
  // are used by the browser worker and the server's independent verifier.
  function demoBatch(batch,prior=null){
    if(!Number.isInteger(batch)||batch<1||batch>3)throw new Error('Choose rehearsal batch 1–3');
    const charms=[],pieces=[],scale=2;
    for(let i=0;i<7;i++){
      const wPt=24+(i%3)*4,hPt=27+((i+batch)%3)*4,n=40,kind=(i+batch)%3;
      const points=Array.from({length:n},(_,j)=>{const a=j*Math.PI*2/n,r=kind===0?1:kind===1?.79+.2*Math.cos(a*5):.8+.18*Math.cos(a*2);return [wPt/2+(wPt/2-1)*r*Math.cos(a),hPt/2+(hPt/2-1)*r*Math.sin(a)];});
      const id='demo-'+batch+'-'+i,outline={subpaths:[[['m',points[0]],...points.slice(1).map(p=>['l',p]),['h']]]};
      charms.push({id,name:['Oval','Flower','Leaf'][kind],outline,centerPt:[wPt/2,hPt/2],members:[]});
      const w=wPt*scale,h=hPt*scale,bits=new Uint8Array(w*h);
      const inside=(x,y)=>{let on=false;for(let a=0,b=points.length-1;a<points.length;b=a++){const p=points[a],q=points[b];if((p[1]>y)!==(q[1]>y)&&x<(q[0]-p[0])*(y-p[1])/(q[1]-p[1])+p[0])on=!on;}return on;};
      // One-pixel outward guard makes the mask conservative for vector edges.
      for(let y=0;y<h;y++)for(let x=0;x<w;x++)if(inside((x+.5)/scale,hPt-(y+.5)/scale))for(let dy=-1;dy<=1;dy++)for(let dx=-1;dx<=1;dx++){const xx=x+dx,yy=y+dy;if(xx>=0&&xx<w&&yy>=0&&yy<h)bits[yy*w+xx]=1;}
      pieces.push({id,w,h,scale,bits,areaPt2:bits.reduce((a,b)=>a+b,0)/(scale*scale)});
    }
    return {charms,job:{sheet:{wPt:100/MM,hPt:50/MM,insetPt:1.5,remnant:prior},pieces,angles:Array.from({length:36},(_,i)=>i*10),clearancePt:.6,fineRes:2,coarseRes:.5,maxFill:.95,maxTrials:3,timeBudgetMs:2500,seed:41+batch,verifyResult:true}};
  }
  return {flatten,shapes,slimShape,simplify,validate,area,frontier,intersects,stamp,plan,lines,room,tidy,moved,inside,MM,EDGE_PT,POCKET_PT,demoBatch,CUT_METALS,cuts,cutCode,cutWord,owesLine,holdsLine};
});
