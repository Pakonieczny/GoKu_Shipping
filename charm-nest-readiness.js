/* One production-readiness policy shared by the Library and the server.
 * Nesting completion alone never grants permission to start the laser. */
(function(root,factory){const api=factory();if(typeof module==='object'&&module.exports)module.exports=api;else root.CharmNestReadiness=api;})(typeof self!=='undefined'?self:this,function(){
  'use strict';
  const idsOf=s=>[...new Set((s.poolIds || []).filter(Boolean))];
  const GREEN=new Set(['rose','gold10k','gold14k']);   // the metals with a green line (charm-nest-rose.js cuts): a sheet of one is in ONE set and ties no two (knownSplit)
  /* A sheet of a metal that has a green line (Rose Gold, 10K, 14K: charm-nest-rose.js cuts(), the one list) that holds a physical sheet but has no
   * calculated line yet waits for it. Looked up when asked, so the page's script order does not matter; a page without that module asks for nothing.
   * The test is charm-nest-rose.js holdsLine, the one the Library flow asks too (GF1): readiness and a move can never read a record differently. */
  const lineMissing=s=>{let R=(typeof self!=='undefined'?self:globalThis).CharmNestRose;if(!R&&typeof require==='function'){try{R=require('./charm-nest-rose');}catch(_){R=null;}}return !!(R&&(typeof R.holdsLine==='function'?R.holdsLine(s):R.cuts(s.metal)&&s.roseStockId&&!s.rosePlanHash));};
  const held=s=>!!(s && s.laserHold && +s.laserHold.at>0);
  /* Review stop (Paul, 12 Oct 2026: "If an order goes for review and is already on a sheet then keep that order on that sheet and just hold the sheet until the user resolves the issue
   * within the Review tab"). An order a person sent to Review (charm-nest-review-mark.js CharmNestReviewMark, the review record of the order) and that is not resolved yet is a HELD
   * piece in the reading below (the same 'held' block a person's hold makes: it stops the sheet wherever the piece sits, and a set with it), worded "In Review". Its pieces are never lifted off
   * the sheet by this. The page's charm-nest-review-hold.js answers reason(rid): '' or one plain line starting "In Review"; looked up when asked, so the script order does not matter, and
   * a reader without that module (the server, a test) reads exactly what it always read. A sheet already cut (laserDoneAt) or cut once before (completedBefore), and a piece a person
   * already released by hand, cannot be held: nothing here touches them. */
  const gl=()=>typeof self!=='undefined'?self:globalThis;
  const swapOf=why=>/^In Review/.test(String(why || ''))?{}:{swap:true};   // (a Review a person answered by a pick whose new drawing is not on the sheet yet: the same stop, other words)
  const reviewWhy=id=>{try{const H=gl().CharmNestReviewHold;return H && typeof H.reason==='function'?String(H.reason(String(id)) || ''):'';}catch(_){return '';}};
  /* Paul, 10 Oct: a Set of Sheets may exist only with at least 1 Completed GF sheet and 1 Completed SS sheet (charm-nest-set-rules.js, the one definition).
   * An uncommitted set without them is not ready, whatever its sheets have done: it waits, and says so. A set already committed, completed or replaced is never
   * blocked afterwards (SetRules.gate says applies:false), nor is one whose records carry no completion mark. Looked up when asked, so script order does not matter. */
  const noRules={applies:false,ok:true,missing:[],reason:'',short:'',line:'',have:{GF:0,SS:0}};
  /* (SETREPAIR, Paul 17 Oct 2026: "I want you to fix it once and for all.") An uncommitted set that breaks the owner's rules (docs/charm-nest/set-rules.md; CharmNestSetInvariants.check, read by
   * charm-nest-set-repair.js) can never be approved for laser cutting. The reader that drew or fetched the set says so with `set.setBreaks` ({ items, line, short }: derived at every drawing, never
   * saved, like cardinalWait); this gate then reads { applies:true, ok:false, short, line, breaks }, so the Approve button, its grey reason, the set's readiness (set, laserGroup) and the Library's
   * plan all answer the same. A set committed, completed or replaced is never blocked (SetRules.exempt); a set with no `setBreaks` reads exactly as it always did. */
  /* (SETFIX A, Paul 17 Oct 2026: a set blocked at approval is never a dead end) the grey reason says exactly what to press (`setBreaks.remedy`, charm-nest-set-repair.js: "Cut RG Sheet 16" or
   * "Rebuild this set correctly"), and `remedy` is handed on so the button under Approve for laser cutting can offer that press. */
  /* (Paul, 26 Oct 2026: "we shouldn't double hold things") a set whose green-line sheet's back engraving is still to approve WAITS for it (set.setWaits, charm-nest-set-repair.js annotate: derived at every
   * drawing, never saved): one plain waiting line, "Waiting for the back engraving approval of RG Sheet 1", Approve grey; never the red line or Rebuild. A break, or a more basic wait of the set, says first. */
  const withWaits=(R,st,g)=>{const w=st && st.setWaits;if(!w || !w.line || !g.ok || !R || (R.exempt && R.exempt(st)))return g;return {...g,applies:true,ok:false,short:w.short || w.line,line:w.line+'.',reason:w.line+'.',waits:w.items || [],holding:true};};
  const withBreaks=(R,st,g)=>{const b=st && st.setBreaks;if(!b || !Array.isArray(b.items) || !b.items.length || !R || (R.exempt && R.exempt(st)))return withWaits(R,st,g);const m=b.remedy && b.remedy.short?b.remedy:null,line=(b.line || 'This set breaks your rules.')+(m && m.say?'. '+m.say.replace(/\.$/,''):'');return {...g,applies:true,ok:false,short:(b.short || 'breaks your rules')+(m?' · '+m.short:''),line,reason:line,breaks:b.items,...(m?{remedy:m}:{})};};
  const setRules=(st,sheets)=>{let R=(typeof self!=='undefined'?self:globalThis).CharmNestSetRules;if(!R&&typeof require==='function'){try{R=require('./charm-nest-set-rules');}catch(_){R=null;}}return R&&R.gate?withBreaks(R,st,R.gate(st,sheets)):noRules;};
  const ruleModule=()=>{let R=(typeof self!=='undefined'?self:globalThis).CharmNestSetRules;if(!R&&typeof require==='function'){try{R=require('./charm-nest-set-rules');}catch(_){R=null;}}return R;};
  /* Paul, 13 Oct: the ONE plain line a sheet in no set gives for why it is not in one. A partial GF or SS sheet (not fully nested) never joins a set; a sheet the page holds out of a set says why
   * (s.setWait: derived by the page at every drawing, never saved: a group waiting for a partial sheet, a set waiting for its other kind); any other draft keeps the line it always had. */
  const draftWhy=s=>{const R=ruleModule();if(s.setWait)return String(s.setWait).replace(/[.\s]+$/,'');if(R&&R.recordPartial&&R.recordPartial(s))return `Not in a set yet: it is not full${R.fillWords(s)}, and a partial sheet never joins a set`;return 'Not in a set yet: it joins a set when it is full or released';};
  const url=x=>typeof x==='string'?x:x?.url;
  /* A piece a person completed by hand (Review → Complete Order, or the QR label printed from Custom Orders: EITHER button, or both, in any order and
   * any number of reprints, releases the piece: both write state 'completed' on the record; Paul, 5 Oct: "this chain only piece
   * obviously does not go on any sheet so I approve that by pressing the complete button ... but it's still blocking this sheet") is RESOLVED:
   * it needs no sheet, waits for nothing and holds no other piece back. Both sides read the same truth, the custom order's own record
   * ({state:'completed', how:'button'|'print', completedAt, completedBy}): the page as a row's spec.customDone, the server as the line's handDone
   * (charmNestLibrary productionReadiness reads its own Charm_Custom_Orders record, never the page's). Reopen (state 'open') takes it back and the
   * piece blocks again; a custom order sent to the sheets with its own designs (how 'sheet') is cut, not completed by hand.
   * Only a line with no pool ids is read this way (the card a person completes by hand was never pooled; the server looks up exactly those lines, one
   * small read each): a pooled line is waiting for the nester and stays a piece, and a copy that sits on a saved sheet is cut there (see readOrders). */
  const isHand=c=>!!c && typeof c==='object' && c.state!=='open' && c.how!=='sheet';
  // (NESTASK, Paul 23 Nov 2026: a piece a person skipped at Release Hold, state "skipped" with no hold: no charm is made for it, so it needs no sheet and holds nothing back, as one completed by hand)
  const handOf=l=>{const c=l && !(Array.isArray(l.poolIds) && l.poolIds.length) && (l.state==='skipped' && !l.hold ? {state:'completed',how:'skip',completedAt:+l.releasedAt || 0,completedBy:l.releasedBy || ''} : l.handDone || l.spec?.customDone);return isHand(c)?c:null;};
  /* ONECOUNT (Paul, 23 Nov 2026: Set-5 · 2026-11-12 said 5 / 5 and 8 / 8 on screen and stood in Laser cutting, and "Mark set completed" was refused: the cloud counted 4 more engravings to approve): a line the
     cloud read as having NOTHING to engrave was written { needed: false, state: 'none', approved: false } by its own summary (46 lines that day), and was counted as waiting. Nothing to engrave waits on nobody. */
  /* SEALFACES (Paul, 27 Nov 2026, Set-1 · 2026-11-24: "Why am I getting this problem when I press approve for laser cutting ... All of the back engravings have been approved"): a piece engraved on its FRONT only
     (4244028423 "Waldo", 4245556382) whose decision was written without its faces read as a back that has no file ("Approved, but its back file is not saved yet"), and the set could never go to the laser.
     The line's approvals say which face each one was (a seal with face "front"; a seal without one at the very time of a front seal is that same approval's line copy): an approved line of ONE piece whose
     approvals were all of its front engraves its front alone. Only an approved decision is read so: a piece still waiting is never let through by this. */
  function sealFaces(row,e,ids){
    if(!e || e.faces || !e.approved || ids.length!==1)return null;
    const seals=(row.engrave && Array.isArray(row.engrave.seals)?row.engrave.seals:[]).filter(x=>x && x.how==='engraveApproved');
    const fronts=seals.filter(x=>x.face==='front'),at=new Set(fronts.map(x=>+x.at));
    if(!fronts.length || seals.some(x=>x.face!=='front' && !at.has(+x.at)))return null;
    return {front:{needed:true,state:e.state,approved:true}};
  }
  function decisions(rows){
    const out={};
    // (a line whose record lost its pool ids is read by the ids the pool gives its copies, "<line key>_<n>", as orderReports reads them)
    for(const row of rows || []){const ids=copyIds(row,lineKeyOf(row));for(const id of ids) {
      // (a line that splits its engraving per ear, `engrave.pieces[poolId] = {needed,state,approved}`: this piece's own decision; every other line: the line's, as always)
      const e=row.engrave && row.engrave.pieces && typeof row.engrave.pieces[id]==='object' && row.engrave.pieces[id] ? row.engrave.pieces[id] : row.engrave;
      // a cancelled order's piece left on a released sheet is cut and set aside, so it waits on no engraving decision
      // A line with no personalization, message or note has nothing to engrave, before its engraving check has run too.
      // The page reads that from the row's reading, the server from the run's line record.
      const candidate=row.spec ? row.spec.engraveCandidate : row.engraveCandidate;
      const fc=e && (e.faces || sealFaces(row,e,ids));
      out[id]=row.state==='gone' && !e?.approved ? {needed:false,state:'none',approved:true} : e ? {needed:!!e.needed,state:e.state,approved:!!e.approved || (!e.needed && ['none','skipped'].includes(e.state)),...(fc?{faces:fc}:{})} : candidate===false ? {needed:false,state:'none',approved:true} : {needed:true,state:'unknown',approved:false};
    }}
    return out;
  }
  const orderIds=s=>[...new Set([...(Array.isArray(s.orders)?s.orders:[]),...idsOf(s).map(id=>String(id).split('_')[0]).filter(id=>/^\d+$/.test(id))].map(String))];
  /** The set a sheet is really in: its setId, unless it is a draft or left out of it (Include off), which are in no set. */
  const setOf=s=>s && s.setId && !s.draft && s.solidIncluded!==false?String(s.setId):null;
  /* FACES (plans/front-back-1011): a piece may have a FRONT engraving beside its back. Its record sits in the same list with `face:'front'` (absent = back); its decision,
     `engraving[id]`, keeps the three fields it always had (the COMBINED decision: approved only when every face is) and, only when a front job exists, `faces:{front,back}`.
     A piece is approved when every face it expects is, and its files are saved when every expected face's file is. A piece with no front is read exactly as before. */
  const recordsOf=(s,sid)=>{
    const backs=new Map(),fronts=new Map();
    for(const b of (s.backPool || s.backs || []))if(b && !b.invalidated && (!b.sheetId || b.sheetId===sid))(b.face==='front'?fronts:backs).set(b.poolId,b);
    return {backs,fronts};
  };
  const faceAccepts=(r,x)=>!!(r?.approvedAt && r.approvedBy) || !!(x?.approved && ['approved','written'].includes(x.state));
  const fileSaved=b=>!!(b?.approvedAt && b.approvedBy && b.verified?.geometry?.ok && b.verified?.file?.ok && b.outputs?.ai?.path && url(b.outputs.ai));
  /** What a piece expects and where each face stands: { b, fr, expB, expF, accepted, saved }. */
  function pieceFaces(d,b,fr){
    const fc=d && d.faces;
    const expF=!!(fc && fc.front && fc.front.needed!==false) || !!fr, expB=fc ? !!(fc.back && fc.back.needed!==false) || !!b : true;
    const aB=expB && faceAccepts(b,fc ? fc.back : d), aF=expF && faceAccepts(fr,fc?.front), sB=expB && fileSaved(b), sF=expF && fileSaved(fr);
    return {b,fr,expB,expF,accepted:(!expB || aB) && (!expF || aF),saved:(!expB || sB) && (!expF || sF),aB,aF,sB,sF};
  }
  // Pending work survives a refresh and can also be newer than a historical cutting seal.
  const drawingPending=s=>+s.filesOwed>0 || +s.artOwed>0 || !!s.filesJob ||
    (s.previewRev!=null && s.layoutRev!=null && +s.previewRev<+s.layoutRev);
  const shopOrder=id=>!/^CUSTOM-\d{8}-\d{1,6}$/.test(id);
  // Match the scanner's decimal and B36 formats, including older numbered segments.
  // Compare encoded IDs without converting a long receipt number through Number.
  function labelsCurrent(s,orders){
    const files=s.label?.files;
    if(!Array.isArray(files) || !files.length)return false;
    const remaining=new Set(orders.filter(shopOrder)),metal=({gold10k:'10k',gold14k:'14k'})[s.metal] || s.metal;
    if(!remaining.size && (files.length!==1 || !orders.length && !(s.poolIds || []).some(id=>!shopOrder(String(id).split('_')[0]))))return false;
    return files.every((f,i)=>{
      if(!f?.path || !f.url || typeof f.payload!=='string' || !Array.isArray(f.orders) ||
        (f.part!=null && +f.part!==i+1) || (f.parts!=null && +f.parts!==files.length))return false;
      const b36=f.payload.startsWith('B36|');
      let codes;
      if(b36){
        const fields=f.payload.split('|');
        if(fields[1]!==metal || !(fields.length===3 || (fields.length===4 && fields[2]===`${i+1}/${files.length}`)))return false;
        const body=fields[fields.length-1];
        codes=body ? body.toLowerCase().split('.') : [];
      }else codes=f.payload.split(',').map(x=>x.trim());
      if(codes.length!==f.orders.length || (!codes.length && (remaining.size || files.length!==1)))return false;
      const actual=new Set(codes);
      for(const value of f.orders){
        const id=String(value);
        if(!/^\d+$/.test(id) || !remaining.delete(id) || !actual.delete(b36?BigInt(id).toString(36):id))return false;
      }
      return !actual.size;
    }) && !remaining.size;
  }
  function sheet(s,options={}){
    const ids=idsOf(s), sid=s.id || s.sheetId, {backs,fronts}=recordsOf(s,sid);
    let approved=0,waiting=0,saved=0,plain=0,anyFront=false,fReq=0,fApp=0,fSaved=0;   // (f* = the same count by ENGRAVING, one per face: only reported when the sheet has a front)
    for(const id of ids){
      const d=s.engraving?.[id],b=backs.get(id),fr=fronts.get(id);
      const noBack=d && d.needed===false && d.approved===true && ['none','skipped'].includes(d.state);
      if(noBack && !b && !fr){plain++;continue;}
      const f=pieceFaces(d,b,fr);
      if(f.accepted)approved++;else waiting++;
      if(f.saved && (b || fr))saved++;
      if(f.expF || fr)anyFront=true;
      fReq+=(f.expB?1:0)+(f.expF?1:0); fApp+=(f.aB?1:0)+(f.aF?1:0); fSaved+=(f.sB?1:0)+(f.sF?1:0);
    }
    // Missing identities are unresolved, never interpreted as plain charms.
    const unidentified=Math.max(0,(+s.placedCount || s.placements?.length || 0)-ids.length);waiting+=unidentified;
    const total=ids.length+unidentified,required=total-plain;
    const orders=orderIds(s);
    const stages={
      layout:total>0 && !lineMissing(s) && s.verification?.ok===true && !s.dirty && !s.saving && !['nesting','finishing','queued','error'].includes(s.status),
      front:!drawingPending(s) && !!url(s.outputs?.ai) && !!(s.preview || url(s.outputs?.preview)),
      approval:total>0 && waiting===0,
      backs:total>0 && saved===required,
      qr:labelsCurrent(s,orders),
      // an order waits for its OTHER pieces only: whatever sits on this sheet is this sheet's own readiness, shown by its own steps
      orders:options.physicalOnly===true || orders.every(id=>forSheet(s.orderReadiness?.[id],sid,setOf(s),s.metal)?.ready===true)
    };
    // a person's hold (Library move back to In progress, LibraryFlow) keeps every approval and seal but takes it out of Laser cutting
    const included=!s.draft && s.solidIncluded!==false && !s.archived && !held(s);
    // a piece with both faces is ONE piece and TWO engravings: the words of a sheet with a front count engravings (`faces`), the gates keep counting pieces
    const faces=anyFront ? {required:fReq+unidentified,approved:fApp,waiting:fReq+unidentified-fApp,saved:fSaved} : null;
    return {total,required,approved,waiting,saved,plain,saving:Math.max(0,approved-saved),stages,included,ready:included && Object.values(stages).every(Boolean),...(faces?{faces}:{})};
  }
  /** The engraving counts a person reads: by engraving (one per face) when a front exists anywhere in `r`, else the piece counts as ever. */
  const engCounts=r=>r.faces || {required:r.required,approved:r.approved,waiting:r.waiting,saved:r.saved};
  function set(s,sheets){
    const unique=[...new Map((sheets || []).map(x=>[x.id || x.sheetId,x])).values()],reports=unique.map(sheet);
    const expected=s.sheetIds || unique.map(x=>x.id || x.sheetId),complete=expected.length>0 && expected.length===unique.length && expected.every(id=>unique.some(x=>(x.id || x.sheetId)===id));
    const stages=Object.fromEntries(['layout','front','approval','backs','qr','orders'].map(k=>[k,complete && reports.every(r=>r.stages[k])]));
    // (R15, Paul 5 Oct: "Only individual sheets that are not already part of a set are allowed to have their own" approval: the Library's group of loose sheets, no setId, is no set, so the set's
    //  GF + SS rule (R1 / R2) is not asked of it; each sheet's own readiness decides. Diagnostic, 26 Oct 2026: an approved loose GF sheet stayed In progress)
    const rules=s && s.setId ? setRules(s,unique) : noRules;
    const faces=reports.some(r=>r.faces) ? Object.fromEntries(['required','approved','waiting','saved'].map(k=>[k,reports.reduce((n,r)=>n+engCounts(r)[k],0)])) : null;
    return {...Object.fromEntries(['total','required','approved','waiting','saved','plain','saving'].map(k=>[k,reports.reduce((n,r)=>n+r[k],0)])),stages,included:complete && reports.every(r=>r.included),ready:complete && reports.every((r,i)=>r.ready || (r.included && !drawingPending(unique[i]) && overridden(unique[i]))) && rules.ok,rules,sheets:unique.length,...(faces?{faces}:{})};
  }
  // Completion is proof that this saved sheet already passed through Laser cutting.
  // Reopening clears its current completion flag, not that approval. Blue readiness seals
  // alone never grant this return path; first-time sheets still pass every intake check.
  /* OVERRIDE (Paul, 23 Nov 2026: "I need the ability to overwrite and approve for laser cutting any given set even though it may contain sheets that are not ready or have orders that are held"): a set the owner approved
   * with his password carries laserOverride, and each of its sheets, for that set (_charmNestSetOverride.js). Such a sheet is read as one that already passed: only a place in its set is still asked. A sheet held back
   * after it, or moved to another set, is read as any other. */
  const overridden=s=>!!(s && s.laserOverride && +s.laserOverride.at>0 && (!s.laserOverride.setId || s.laserOverride.setId===s.setId) && !(held(s) && +s.laserHold.at>=+s.laserOverride.at));
  const cutBefore=s=>+s.laserDoneAt>0 || (s.processSeals || []).some(x=>x.how==='laserDone' && +x.at>0);
  /* NOCUTSPLIT (Paul, 4 Dec 2026: "a cut sheet should never be able to split an order"): the Override approves a set as it stands, and its press is refused when the cut would split
   * an order (_charmNestSplitGuard.js). A piece of one of its orders that lands OUTSIDE the set afterwards (on no sheet, or on a sheet of another set that is no known split) would be
   * split by the cut all the same, so from then on the Override no longer counts as the sheet's approval: its own steps and its orders decide again, and the set leaves Laser cutting
   * until the piece is with it (or that order is off it). Holds the Override released, and a piece listed twice, are read as the Override reads them. The server checks the orders of
   * an overridden sheet not yet cut for this (charmNestLibrary.js productionReadiness asks by cutBefore); a record with no order report keeps its Override. */
  const overrideSplit=s=>{
    if(!overridden(s) || cutBefore(s) || !s.orderReadiness)return false;
    const sid=s.id || s.sheetId;
    return orderIds(s).some(id=>{const r=forSheet(s.orderReadiness[id],sid,setOf(s),s.metal);return !!(r && r.ready!==true && Array.isArray(r.blocks) && r.blocks.some(b=>b.key==='otherSheetNotReady' || (!b.sheetId && !(Array.isArray(b.sheetIds) && b.sheetIds.length) && b.key!=='doubled')));});
  };
  const completedBefore=s=>+s.laserDoneAt>0 || (!drawingPending(s) && (cutBefore(s) || (overridden(s) && !overrideSplit(s))));
  function laserSheet(s){
    const report=sheet(s);
    return {...report,ready:report.included && (completedBefore(s) || report.ready)};
  }
  // Laser work keeps a set together, including when a completed set is reopened.
  // Missing, archived, draft or newly added unfinished members cannot borrow its old approval.
  function laserGroup(s,sheets){
    const unique=[...new Map((sheets || []).filter(x=>!x.archived).map(x=>[x.id || x.sheetId,x])).values()];
    const expected=[...new Set(s.sheetIds || unique.map(x=>x.id || x.sheetId))];
    const complete=expected.length>0 && expected.length===unique.length && expected.every(id=>unique.some(x=>(x.id || x.sheetId)===id));
    const grouped=set(s,unique);
    return {...grouped,ready:complete && unique.every(x=>laserSheet(x).ready) && grouped.rules.ok};
  }
  /* ── Pieces, and what an order waits for (Paul, 5 Oct: "Pooled orders are only truthful when a given order has multi pieces that
   * are spread across 2 or more sheets. Same with the SKU missing issues"). One piece is one copy of a line (a line of quantity 2 is
   * two pieces; their pool ids are "<line key>_<n>"). Where a piece sits is read from the sheets that list its pool id, never from the
   * line's stored state (a line stays 'pooled' in its record until its set is written, and its problems list can be older than its
   * match): a piece listed by a saved sheet is NESTED, and that wins over a stale state or problem.
   * An order is an issue for sheet X only when X holds a piece of it AND some OTHER piece (one not on X) is
   *   · not on any sheet yet ('pooled'), or has no SKU ('noSku'), a SKU no master has ('unmatched') or no design ('noDesign') there, or
   *   · held (a person's hold or an Etsy change waiting for review), or
   *   · on a different sheet that is not ready ('otherSheetNotReady': that sheet's own physical readiness, never its order check, so
   *     two sheets can never wait on each other), BUT ONLY WHEN THAT SHEET IS IN A DIFFERENT SET (round 7, Paul: "it's on both sheets and
   *     both sheets are in the same set"). A set advances as one: a mate sheet of the SAME set that is not ready is the SET's wait (setGate,
   *     said once where the Approve buttons are), never a problem of the order. An order split across two sets stays a real issue
   *     (the cardinal rule: sheets that share a multi-piece order belong to one set).
   * Pieces on X itself never block through the order check (X's own readiness shows through its own steps), single-piece orders are
   * never an issue for what other pieces do (they have none), and cancelled ('gone'), no-design and completed-by-hand pieces (handOf: Review's
   * Complete Order, or the QR label printed from Custom Orders: a resolved piece needs no sheet) are not pieces at all and never block; Reopen
   * makes the piece one again. When the order still waits ONLY for its other, real piece on a sheet that is not ready, that stays the one honest issue and
   * names that piece and that sheet (round 8: a sheet in no set says so, another set is a split); the piece completed by hand is never the one blamed. One exception,
   * because it is a person's or Etsy's explicit stop and not an inference about where pieces are: a HELD piece (a person's hold, or an
   * Etsy change waiting for review) holds the sheet wherever it sits, even a one-piece order on this very sheet (as before). */
  const KEYS=['doubled','pooled','noSku','unmatched','noDesign','held','otherSheetNotReady'];   // which kind names an order that has several
  const PROBLEM_WORDS={unmatchedSku:'SKU not in a master',needsMaterial:'needs material',needsMapping:'needs an option mapped',missingSize:'no design for that size',blockedSku:'SKU is blocked',oversize:'does not fit the plate'};
  const PROBLEM_KEY={needsMaterial:'unmatched',needsMapping:'unmatched',blockedSku:'noDesign',missingSize:'noDesign',oversize:'noDesign'};
  const STAGE_WORDS={layout:'layout needs verification',front:'cutting files are missing',approval:'engraving needs approval',backs:'back engraving files are not saved',qr:'QR labels are missing'};
  const rank=k=>{const i=KEYS.indexOf(k);return i<0?KEYS.length:i;};
  const tailNo=k=>{const m=/_(\d+)$/.exec(String(k||''));return m?+m[1]:0;};
  // (how many pieces a line makes: the intake's explicit count when it wrote one (a mismatched pair makes a left and a right piece per unit: charm-nest-pair.js pieceCountOf), else its quantity as it always was)
  const qtyOf=l=>Math.max(1,Math.floor(+(l.spec?.pieceCount || l.pieceCount || l.spec?.quantity || l.quantity) || 1));
  const groupOf=l=>{const n=Math.floor(+(l.groupSize ?? l.spec?.groupSize) || 0);return n>1 && n<=400?n:0;};
  // which ear a copy is: the line's `sides` (the run's line record) or the intake's spec.pair.sides, indexed by the copy number; null when the line does not say (a necklace, a glued piece, an old record)
  const sideOfCopy=(l,id)=>{const sides=Array.isArray(l.sides)?l.sides:Array.isArray(l.spec?.pair?.sides)?l.spec.pair.sides:null,n=tailNo(id),v=sides && n>0?sides[n-1]:null;return v==='L' || v==='R'?v:null;};
  const EAR_NAME={L:'left earring',R:'right earring'};
  const whoOf=(l,id,of)=>{const e=EAR_NAME[sideOfCopy(l,id)];return e?`the ${e}`:`piece ${tailNo(id)} of ${of}`;};
  const titleOf=l=>String(l.line?.title || l.snap?.title || l.spec?.designSku || l.sku || '').replace(/\s+/g,' ').trim();
  // the copies of a line: its pool ids, and (when the record lost some) the "<line key>_<n>" ids the pool gives them
  function copyIds(l,key){
    const ids=[...new Set((Array.isArray(l.poolIds)?l.poolIds:[]).filter(Boolean).map(String))],q=Math.max(1,Math.floor(+(l.spec?.quantity ?? l.quantity) || 1));
    // the pieces a line made are the pool ids it has: a line pooled before every earring pair made a Left and a Right piece has ONE id per unit and is never "missing" its Right
    // piece. The intake's larger count (pairs: 2 per unit; discs: n) is waited for when the line has no ids yet; with ids, ids are invented only up to its quantity, as before.
    // A line whose pieces SAY they are a group (groupSize: the pool rows of its pieces carry it, the run's line record keeps it) is waited for as that many pieces, even when
    // the record lists fewer ids: a Right earring whose piece record was never written is a piece that is on no sheet, not a piece that does not exist. A line
    // with no groupSize (pooled before the rule, or a record from before it) is read as it always was.
    const want=ids.length?Math.max(ids.length,Math.min(qtyOf(l),q),groupOf(l)):Math.max(qtyOf(l),groupOf(l));
    for(let n=1;key && ids.length<want;n++){const d=`${key}_${n}`;if(!ids.includes(d))ids.push(d);}
    return ids.sort((a,b)=>tailNo(a)-tailNo(b));       // a piece is "piece 2" by its copy number, whatever order the record lists them in (OrderPieces numbers them alike)
  }
  const lineKeyOf=(l,id)=>String(l.key || [id || l.order?.receiptId || l.orderId,l.transactionId || l.line?.transactionId].filter(Boolean).join('_') || '');
  // a line's own problem as a kind: no SKU at all, a SKU no master has, or no design for it
  function problemOf(l){
    const p=Array.isArray(l.problems)?l.problems[0]:null;
    let kind=p && typeof p==='object'?p.kind:p;
    // an older record may carry only the state the page gave the line
    if(!kind){if(l.state==='unmatched')kind='unmatchedSku';else if(l.state==='oversize')kind='oversize';else if(l.state==='held')return {key:'held',why:String(l.reason || 'Held for review')};else return null;}
    let key=PROBLEM_KEY[kind] || 'unmatched';
    if(kind==='unmatchedSku'){
      const sku=String(l.spec?.designSku ?? l.sku ?? l.line?.sku ?? (p && p.sku) ?? '').trim();
      key=!sku || (p && typeof p==='object' && /no SKU/i.test(p.reason || ''))?'noSku':'unmatched';
    }
    return {key,why:p && typeof p==='object' && p.formHold && p.reason?String(p.reason):PROBLEM_WORDS[kind] || String(kind)};   // (HUGGIEGUARD: a line the form guard holds says its own plain reason)
  }
  // a sheet's readiness for another sheet's order: the physical stages only (never its own order check), a cut sheet, or one cut before
  const physicalReady=(s,r)=>+s.laserDoneAt>0 || (r.included && (completedBefore(s) || r.ready));
  function readOrders(rows,sheets,opts){
    const copies=new Map(),phys=new Map(),groups=new Map(),orders=new Map(),removed=new Set();
    // (a copy a cleanup took off a sheet on purpose, named in that sheet's record: it is no piece of its order any more)
    for(const s of sheets || [])for(const id of s.cleanup?.removedPoolIds || [])removed.add(String(id));
    for(const s of sheets || [])if(!s.archived){
      const r=sheet(s,{physicalOnly:true});
      phys.set(s,{ok:physicalReady(s,r),stage:Object.keys(r.stages).find(k=>!r.stages[k]) || (held(s)?'held':r.included?'':'included'),set:setOf(s),setLabel:s.setSeq || s.seq?`Set ${s.setSeq || s.seq}`:''});
      for(const id of idsOf(s)){const xs=copies.get(id)||[];xs.push(s);copies.set(id,xs);}
    }
    for(const row of rows || []){const id=String(row.order?.receiptId || row.orderId || String(row.key || '').split('_')[0] || '');if(!id)continue;const xs=groups.get(id)||[];xs.push(row);groups.set(id,xs);}
    for(const [id,lines] of groups){
      const pieces=[];let customer='',listingId='';
      for(const l of lines.slice().sort((a,b)=>tailNo(a.key)-tailNo(b.key))){
        customer=customer || l.order?.buyer?.name || l.snap?.buyer || '';
        listingId=listingId || String(l.line?.listingId || l.snap?.listingId || '');
        if(l.state==='gone')continue;                                                     // cancelled: cut and set aside, never waited for
        const hold=l.hold || l.changePending?String(l.hold || 'Order changes need review'):'',key=lineKeyOf(l,id) || id,ids=copyIds(l,key);
        const rv=opts && typeof opts.review==='function'?String(opts.review(id) || ''):reviewWhy(id);   // (an order in unresolved Review: a held piece, below; the server passes the ones it read, the page's module answers otherwise)
        // completed by hand: a line on no saved sheet (a copy that sits on one is cut there and is no hand piece: the server never looks such a line up either)
        const hand=ids.some(x=>(copies.get(x) || []).length)?null:handOf(l);
        if(!hand && (l.spec?.noDesign || l.noDesign || l.state==='noDesign'))continue;    // nothing to cut
        const problem=problemOf(l);
        const listed=new Set((Array.isArray(l.poolIds)?l.poolIds:[]).map(String)),made=groupOf(l);
        for(const pid of ids){
          const on=copies.get(pid) || [];
          if(!on.length && removed.has(pid))continue;
          // completed by hand: the piece is resolved (it needs no sheet, waits for nothing and holds nothing: it is not one of the order's pieces),
          // unless the line is held as well (a person's or Etsy's explicit stop holds wherever the piece is)
          if(hand && !hold)continue;
          let block=null;
          if(hold)block={key:'held',why:hold};
          else if(rv && !hand && !(on.length && on.every(x=>+x.laserDoneAt>0)))block={key:'held',review:true,...swapOf(rv),why:rv};   // (a piece on a sheet already cut cannot be held)
          else if(!on.length)block=problem?{key:problem.key,why:problem.why}:made && listed.size && !listed.has(pid)?{key:'pooled',missing:true,why:`${whoOf(l,pid,`${made}`)} is missing: only ${listed.size} of this order's ${made} pieces were made, so it is on no sheet`}:{key:'pooled',why:'A piece is not on a saved sheet yet'};
          // one piece listed by two saved sheets would be cut twice: the order waits until a person takes it off one of them (the sheets are the ones already read: no read of its own)
          else if(on.length>1)block={key:'doubled',why:`${whoOf(l,pid,'this order')} is listed on both ${on.map(sheetLabel).join(' and ')}, so it would be cut twice`};
          else if(!on.some(s=>+s.laserDoneAt>0 || phys.get(s).ok)){
            const s=on.find(x=>!phys.get(x).ok) || on[0],stage=phys.get(s).stage,fr=stage==='backs' && !!sheet(s).faces;   // (fr: that sheet's engraving has a front, so its words say "engraving", not "back engraving")
            // (the sets its holders are in: forSheet drops this wait for a sheet of the very same set, where it is the set's wait, not the order's)
            block={key:'otherSheetNotReady',stage,...(fr?{fr:true}:{}),...(GREEN.has(String(s.metal || ''))?{green:true}:{}),why:`${s.metalLabel || s.metal || 'Sheet'}: ${fr?'engraving files are not saved':STAGE_WORDS[stage] || (stage==='held'?'held back from Laser cutting':stage==='included'?'not in a set yet':'not ready for laser cutting')}`,setId:phys.get(s).set,setLabel:phys.get(s).setLabel,setIds:on.map(x=>phys.get(x).set)};
          }
          const at=on.length?on[0]:null;
          if(block)block.side=sideOfCopy(l,pid);
          pieces.push({index:pieces.length+1,key:pid,poolId:pid,lineKey:key,label:titleOf(l),state:l.state,sheetId:at?(at.id || at.sheetId):null,sheetLabel:at?sheetLabel(at):null,sheetIds:on.map(s=>s.id || s.sheetId),block});
        }
      }
      orders.set(id,{pieces,customer,listingId});
    }
    return orders;
  }
  const head=bs=>{const b=bs.slice().sort((x,y)=>rank(x.key)-rank(y.key))[0];return {key:b.key,why:b.why,line:b.lineKey,...(b.sheetId?{sheetId:b.sheetId,sheetLabel:b.sheetLabel}:{}),...(b.stage?{stage:b.stage}:{}),...(b.side?{side:b.side}:{})};};
  /** orderReports(rows, allSheets): what each order waits for, whichever sheet asks. { [orderId]: {ready:true} | {ready:false, key, why, line, sheetId?, sheetLabel?, stage?,
   *  blocks:[{key,index,label,poolId,lineKey,sheetId|null,sheetLabel|null,why,stage?}], onSheets, pieceCount, customer, listingId} }.
   *  `blocks` are the pieces that hold the order back (see above), each with the sheet it sits on; forSheet() reads them from one sheet. */
  function orderReports(rows,sheets,opts){
    const out={};
    for(const [id,o] of readOrders(rows,sheets,opts)){
      const blocks=o.pieces.filter(p=>p.block).map(p=>({key:p.block.key,index:p.index,label:p.label,poolId:p.poolId,lineKey:p.lineKey,sheetId:p.sheetId,sheetLabel:p.sheetLabel,...(p.block.side?{side:p.block.side}:{}),...(p.block.missing?{missing:true}:{}),...(p.block.review?{review:true}:{}),...(p.block.swap?{swap:true}:{}),...(p.sheetIds.length>1?{sheetIds:p.sheetIds}:{}),why:p.block.why,...(p.block.stage?{stage:p.block.stage}:{}),...(p.block.key==='otherSheetNotReady'?{setId:p.block.setId,setLabel:p.block.setLabel,...(p.block.green?{green:true}:{}),...(p.sheetIds.length>1?{setIds:p.block.setIds}:{})}:{})}));
      out[id]=blocks.length?{ready:false,...head(blocks),blocks,onSheets:[...new Set(o.pieces.flatMap(p=>p.sheetIds))],pieceCount:o.pieces.length,customer:o.customer,listingId:o.listingId}:{ready:true};
    }
    return out;
  }
  /** forSheet(report, sheetId, setId, metal?): an order's report as one sheet reads it (`metal`: the asking sheet's, for a known green-line split, knownSplit). The pieces on that sheet are not its order check (that sheet's own steps show
   *  them), neither is a piece on a not-ready sheet of the SAME set (setOf(sheet): the set's wait, not the order's), and an order it holds nothing of is not its order. {ready:true} when nothing else holds the order back. Reports without blocks (an older record,
   *  or the server's "not verified") are read as they are. */
  // a wait for a piece on a sheet that is not ready, where every sheet holding that piece is in the asking sheet's OWN set: the set's wait
  // (setGate says it once, where the Approve buttons are), not a problem of the order. Reports from before the set was recorded keep their wait.
  const ownSetWait=(b,mySet)=>!!mySet && b.key==='otherSheetNotReady' && Object.prototype.hasOwnProperty.call(b,'setId') && (Array.isArray(b.setIds)?b.setIds:[b.setId]).every(x=>x===mySet);
  /* KNOWN SPLIT (Paul, 26 Oct 2026: "a Rose Gold / 10K / 14K sheet is in ONE set and ties no two sets", and 27 Oct 2026, of a 14K sheet held back by "Pair split from GF Sheet 1" for two orders
   * whose 14K pieces were on it: "I cannot have false positives"). An order with pieces on a green-line sheet (Rose Gold, 10K, 14K) and on a sheet of another metal is split across sets by design:
   * each side is cut with its own set and the order meets again at sorting. So for a sheet IN a set, a piece on a not-ready sheet of ANOTHER set is no issue of its order when either
   * sheet is a green-line one: the asking sheet's metal (`myMetal`), the block's own mark (`green`), or, for a report made before that mark, its sheet's name ("14K Sheet 1"). A split between a GF
   * and an SS sheet stays the real issue it is (the cardinal rule), and a piece on a sheet in NO set keeps its wait ("in no set": where it goes is not decided yet). */
  const GREEN_NAME=/^(RG|10K|14K)\s/;
  const knownSplit=(b,mySet,myMetal)=>!!mySet && b.key==='otherSheetNotReady' && Object.prototype.hasOwnProperty.call(b,'setId') && (GREEN.has(String(myMetal || '')) || b.green===true || GREEN_NAME.test(String(b.sheetLabel || '')))
    && (Array.isArray(b.setIds)?b.setIds:[b.setId]).every(x=>!!x && x!==mySet);
  function forSheet(r,sid,mySet,myMetal){
    if(!r || r.ready===true || !Array.isArray(r.blocks) || !sid)return r;
    if(Array.isArray(r.onSheets) && !r.onSheets.includes(sid))return {ready:true};
    // (a held piece stops the sheet wherever it sits: a person's hold or an Etsy change waiting for review is no inference about where pieces are)
    const mine=r.blocks.filter(b=>b.key==='held' || b.key==='doubled' || (b.sheetId!==sid && !(b.sheetIds && b.sheetIds.includes(sid)) && !ownSetWait(b,mySet) && !knownSplit(b,mySet,myMetal)));
    if(!mine.length)return {ready:true};
    if(mine.length===r.blocks.length)return r;
    return {ready:false,...head(mine),blocks:mine,onSheets:r.onSheets,pieceCount:r.pieceCount,customer:r.customer,listingId:r.listingId};
  }
  /** reviewReport(prev, rid, sheet, why, list): an order's report for `sheet` with its Review stop added (the page's charm-nest-review-hold.js reads a record the cloud answered, which cannot know
   *  the Review): `prev` is the cloud's report for the order (or nothing), `list` = [{poolId,lineKey,label,side,index,sheetId,sheetLabel,sheetIds}] its pieces, `why` the line starting "In Review".
   *  The cloud's own blocks are kept; the stop is one 'held' block per piece (review:true), which forSheet keeps wherever the piece sits. */
  function reviewReport(prev,rid,s,why,list){
    const sid=s.id || s.sheetId,old=prev && Array.isArray(prev.blocks)?prev.blocks.filter(b=>!b.review):[];
    const add=(list || []).map((p,i)=>({key:'held',review:true,...swapOf(why),index:p.index || i+1,label:p.label || '',poolId:p.poolId,lineKey:p.lineKey || '',sheetId:p.sheetId || null,sheetLabel:p.sheetLabel || null,...(p.side?{side:p.side}:{}),...(Array.isArray(p.sheetIds) && p.sheetIds.length>1?{sheetIds:p.sheetIds}:{}),why}));
    const blocks=old.concat(add);
    if(!blocks.length)return prev || {ready:true};
    const onSheets=[...new Set([...((prev && prev.onSheets) || []),sid,...add.flatMap(b=>b.sheetIds || [b.sheetId]).filter(Boolean)])];
    return {ready:false,...head(blocks),blocks,onSheets,pieceCount:Math.max(+(prev && prev.pieceCount) || 0,(list || []).length),customer:(prev && prev.customer) || '',listingId:(prev && prev.listingId) || ''};
  }
  /** reviewHolds(sheet): the orders an unresolved Review holds on this sheet, [{id, why}], read from its orderReadiness (the 'held' blocks marked review). Nothing for a sheet already cut or cut once before. */
  function reviewHolds(s){
    if(!s || s.archived || +s.laserDoneAt>0 || completedBefore(s))return [];
    const sid=s.id || s.sheetId,mine=setOf(s),out=[];
    for(const id of orderIds(s)){
      const r=forSheet(s.orderReadiness?.[id],sid,mine,s.metal),b=r && r.ready!==true && Array.isArray(r.blocks)?r.blocks.find(x=>x.review):null;
      if(b)out.push({id,why:b.why,...(b.swap?{swap:true}:{})});
    }
    return out;
  }
  /** pieces(rows, allSheets): every live piece of every order and where it sits: { [orderId]: [{index,key,poolId,lineKey,label,state,sheetId|null,sheetLabel|null,sheetIds,problem|null,held}] }. */
  function pieces(rows,sheets){
    const out={};
    for(const [id,o] of readOrders(rows,sheets))out[id]=o.pieces.map(({block,...p})=>({...p,problem:block && ['noSku','unmatched','noDesign'].includes(block.key)?block.key:null,held:!!(block && block.key==='held')}));
    return out;
  }
  const orderBlockers=s=>{
    const sid=s.id || s.sheetId;
    return orderIds(s).map(id=>[id,s.orderReadiness?.[id]?forSheet(s.orderReadiness[id],sid,setOf(s),s.metal):{ready:false,why:'Order readiness has not been verified'}]).filter(([,r])=>r.ready!==true).map(([id,r])=>({id,...r}));
  };
  /** blockText(blocker): the words a refusal says for one order that holds a sheet back (orderBlockers' entry). It is the order's own reason, and when the piece
   *  that waits is one ear of a pair it says WHICH ear and where ("the right earring is on GF Sheet 2 (gold: engraving needs approval)"). A line that does not
   *  say its sides (a necklace, a single, an old record) keeps the reason it always had. */
  function blockText(b){
    const bs=Array.isArray(b && b.blocks)?b.blocks.slice().sort((x,y)=>rank(x.key)-rank(y.key)):[],h=bs[0];
    if(!h || !h.side || h.key==='doubled' || h.missing)return String(b && b.why || '');          // (a missing or doubled piece already names its ear)
    const ear=`the ${EAR_NAME[h.side]}`,more=bs.length>1?` (${bs.length-1} more piece${bs.length===2?'':'s'} of this order also wait)`:'';
    if(h.key==='otherSheetNotReady')return `${ear} is on ${h.sheetLabel || 'another sheet'} (${h.why})${more}`;
    if(h.key==='pooled')return `${ear} is not on a saved sheet yet${more}`;
    if(h.key==='held')return h.review?`${ear}: ${h.why}${more}`:`${ear} is held: ${h.why}${more}`;
    return `${ear}: ${h.why}${more}`;
  }
  const filed=s=>+s.laserDoneAt>0 && !s.laserSetPending;
  // These are historical facts, independent of today's readiness or completion flag.
  // Old completion records have an exact signer/time; the former blue icon did not.
  // Keep that missing provenance explicit instead of dating it at a redraw or inventing a signer.
  function processStamps(s={}) {
    const stamps=(Array.isArray(s.processSeals)?s.processSeals:[]).map(x=>({...x}));
    const at=+(s.laserDoneAt || s.archivedLaserDoneAt || (s.kind?s.at:0)),by=s.laserDoneBy || s.archivedLaserDoneBy || s.by || '';
    if(at>0 && !stamps.some(x=>x.how==='laserDone' && +x.at===at)) {
      if(!stamps.some(x=>x.how==='laserReady'))stamps.push({id:'legacy-ready',how:'laserReady',at:0,by:'',legacy:true});
      stamps.push({id:'legacy-done-'+at,how:'laserDone',at,by,legacy:true});
    }
    return stamps;
  }
  /* ── Step times (Paul, 5 Oct 2026 13:16 UTC: "Please add the date and time each step was completed on.") ──────────────────────────
   * The small card over a circle of the Library's step rail (charm-nest-rail-tip.js) says when a DONE step was completed. One reading,
   * the page's and the server's, in this file:
   *   stepFacts(s)      which of the three recorded steps the sheet has passed NOW (the rail's own tests)
   *   stepsRecord(s)    what the server's pass (recordProcessReadiness, the one that already writes the process seals) appends to the sheet
   *   stepStamps(s)     the recorded completions, oldest first (they are NOT seals: they are never drawn, only read by the card)
   *   stepTimes(s)      for every circle of the rail: when it was completed, who did it when a person did, and the first time too
   * What "completed" means, step by step (the exact event, and where its time comes from):
   *   Nesting       the sheet's FINAL layout is verified, its cutting files are saved and it has left Draft for its set (stages.layout and
   *                 stages.front, in a set). Recorded when the pass first sees it; its time is the sheet record's own last update at that moment
   *                 (never later than the pass), because the save that completed it is the write that last touched the record. No person: the
   *                 nester is automatic. A sheet from before this recording has no time (the page's records carry no single time for it).
   *   Engraving     the LAST back engraving of the sheet is approved (stages.approval: every piece decided). Its time is that approval's own time
   *                 (the back's approvedAt, "the approval, not the save") and its person the sorter's typed name on it (approvedBy). A sheet from
   *                 before the recording is read the same way from its backs when every one carries its approval time. A sheet that needs no back
   *                 engraving has nothing to time, so its card shows no time line. Saving the approved backs as files follows the approval and is
   *                 not what is timed.
   *   Order check   this gate (no other piece of an order holds the sheet) cleared: the pass's first sight of it, no person. A sheet from before
   *                 the recording has the moment nothing held it (its latest laserReady seal): by then the gate was clear.
   *   Laser cutting the cut: the sheet marked cut on the laser (op_laserDone: laserDoneAt, laserDoneBy; the latest laserDone seal when the
   *   Completed     record lost the field). Marking a sheet cut is what completes it, one press, so these two circles truly show the same moment.
   * A step that goes back to not-done (a new order lands, an engraving is reopened) and completes again appends a NEW stamp: every stamp is
   * kept, the card shows the most recent, the first stays in the record (stepTimes().first). Nothing here ever removes or rewrites a stamp. */
  const STEP_LOG=['nesting','engraving','orders'],MAX_STEP_STAMPS=300;
  const STEPS_FROM=Date.UTC(2026,9,5,14,30);       // a sheet created from here on is watched from its start; an older one is only watched from the pass that first sees it (no time is made up for what it did before)
  const REAL_FROM=Date.UTC(2020,0,1);             // a time before this is no time (an unset field, a placeholder)
  const msOf=v=>v && typeof v.toMillis==='function'?v.toMillis():+v || 0;
  const person=by=>{by=String(by || '').trim();return /^(system|operator|not recorded)$/i.test(by)?'':by;};
  function stepFacts(s={}){
    const r=sheet(s),joined=!s.archived && !s.draft && s.solidIncluded!==false;
    return {nesting:joined && !!r.stages.layout && !!r.stages.front,engraving:!!r.stages.approval,orders:!!r.stages.orders};
  }
  // the last back engraving's own approval: {at,by}, {plain:true} when the sheet needs no back engraving, null when it is not through or the backs do not carry their times
  function engravedLast(s){
    const r=sheet(s);
    if(!(r.total>0 && r.waiting===0))return null;
    if(r.required===0)return {plain:true};
    let at=0,by='';
    for(const c of copies(s)){
      if(c.plain)continue;
      for(const b of c.faces ? [c.expB && c.back,c.expF && c.front] : [c.back]){
        if(b===false || (c.faces && !b && !(c.expB || c.expF)))continue;   // (a face the piece does not expect asks for nothing)
        if(!(b && msOf(b.approvedAt)>=REAL_FROM && b.approvedBy))return null;
        if(msOf(b.approvedAt)>=at){at=msOf(b.approvedAt);by=person(b.approvedBy);}
      }
    }
    return at>0?{at,by}:null;
  }
  function stepStamps(s={}){
    return (Array.isArray(s.stepStamps)?s.stepStamps:[]).filter(x=>x && STEP_LOG.includes(x.step) && msOf(x.at)>=REAL_FROM).map(x=>({id:x.id?String(x.id):'',step:x.step,at:msOf(x.at),by:person(x.by)})).sort((a,b)=>a.at-b.at);
  }
  function stepEvent(k,s,now,n){
    let at=now,by='';
    if(k==='nesting'){const u=msOf(s.updatedAt);if(u>=REAL_FROM && u<=now)at=u;}
    else if(k==='engraving'){const e=engravedLast(s);if(e && e.plain)return null;if(e && e.at<=now){at=e.at;by=e.by;}}
    return {id:`${k}-${at}-${n}`,step:k,at,by};
  }
  /** stepsRecord(s, now): what the pass writes for a sheet's steps → null (nothing to write) or {state, stamps, added, flipped, baseline}:
   *  state = which steps are done now (stepState), stamps = the sheet's whole stepStamps (the old ones kept as they are, the new ones after them),
   *  added = the new stamps, flipped = a step changed since the last pass (the page asks for a pass soon), baseline = the first sight of an older sheet
   *  (its steps are taken as they stand; no stamp, so no time is made up for what it did before). A sheet already cut has nothing more to record. */
  function stepsRecord(s={},now=Date.now()){
    if(msOf(s.laserDoneAt)>0)return null;
    const facts=stepFacts(s),had=!!s.stepState && typeof s.stepState==='object',log=Array.isArray(s.stepStamps)?s.stepStamps:[],fresh=!had && msOf(s.createdAt)>=STEPS_FROM;
    const state={},added=[];let flipped=false;
    for(const k of STEP_LOG){
      const is=!!facts[k],was=had?!!s.stepState[k]:fresh?false:is;
      state[k]=is;
      if(had && was!==is)flipped=true;
      if(is && !was && log.length+added.length<MAX_STEP_STAMPS){const e=stepEvent(k,s,now,log.length+added.length);if(e)added.push(e);}
    }
    if(had && !added.length && !flipped)return null;
    return {state,stamps:log.concat(added),added,flipped,baseline:!had};
  }
  /** stepTimes(s): for each circle key → {at, by, first, recorded} (when it was completed, the person when one did it, the first completion; recorded:false
   *  = read from the sheet's older records), {plain:true} (nothing to time: no back engraving needed), or null (done, but nothing on record says when). */
  function stepTimes(s={}){
    const log=stepStamps(s),pick=k=>{const xs=log.filter(x=>x.step===k),l=xs[xs.length-1];return l?{at:l.at,by:l.by,first:xs[0].at,recorded:true}:null;};
    const out={nesting:pick('nesting'),engraving:pick('engraving'),orders:pick('orders')};
    if(!out.engraving){const e=engravedLast(s);if(e)out.engraving=e.plain?{plain:true}:{at:e.at,by:e.by,first:e.at,recorded:false};}
    const stamps=processStamps(s),ready=stamps.filter(x=>x.how==='laserReady' && msOf(x.at)>=REAL_FROM).pop();
    if(!out.orders && ready)out.orders={at:msOf(ready.at),by:'',first:msOf(stamps.find(x=>x.how==='laserReady' && msOf(x.at)>=REAL_FROM).at),recorded:false};
    const cuts=stamps.filter(x=>x.how==='laserDone' && msOf(x.at)>=REAL_FROM),cut=cuts[cuts.length-1],at=msOf(s.laserDoneAt)>=REAL_FROM?msOf(s.laserDoneAt):cut?msOf(cut.at):0;
    out.laser=out.completed=at>0?{at,by:person(s.laserDoneBy || cut?.by),first:cuts.length?msOf(cuts[0].at):at,recorded:true}:null;
    return out;
  }
  // Readiness is expressed by the section and saved-back counter, never a preview stamp.
  // Recorded process seals have their own historical row; rendering them here would duplicate them.
  function seal(r,scope='Sheet',source){return '';}
  function counter(r,scope='Sheet',source){
    // A sheet with no engraved backs has nothing to count.
    const e=engCounts(r),what=r.faces?'engravings':'backs';
    return (r.required ? `<span class="backSavedCount" title="${r.faces?'Engravings saved':'Engraved backs saved'}" aria-label="${e.saved} of ${e.required} ${what} saved"><b>${e.saved} / ${e.required}</b></span>` : '')+seal(r,scope,source);
  }
  /* ── explain: why a sheet or set is not in Laser cutting yet, in plain words ──────────────────────────────────────
   * The Library's step rail, its "what is left" line and its checklist read this, and the server may too: it is pure
   * (no network, no page state) and decides nothing itself. Every "done" below is the same stage the gate above reads
   * (sheet(), laserSheet(), laserGroup(), orderReports()), so the words can never say ready where the section says not. */
  const CODE={gold:'GF',silver:'SS',rose:'RG',gold10k:'10K',gold14k:'14K'};
  /* The rail has five steps (round 13, Paul: "These 2 points show the same thing", "this one is also completely unnecessary because the QR code is
   * right there"): the former Back files and QR label steps are folded into the steps that absorb them, and nothing that gates a sheet changed.
   *   Engraving   = every back engraving approved AND every approved back saved as a file (the stage `backs`); while the files are being saved it
   *                 is in progress, "Saving back files: 22 of 25"
   *   Order check = every order's other pieces ready AND the sheet's QR label made (the stage `qr`): the label covers every order on the sheet
   * A record, a link or a test made when the rail had seven steps may still name the two old keys: stepKey() maps them onto the step that took them
   * over, and nothing stored under them is ever read as an error, rewritten or removed (processSeals, flowHistory and stamps never carried a step key). */
  const STEPS=[['nesting','Nesting'],['engraving','Engraving'],['orders','Order check'],['laser','Laser cutting'],['completed','Completed']];
  const GATED=['nesting','engraving','orders'],LISTED=30;   // the steps before Laser cutting · items listed per step (its words count the rest)
  const FOLDED={backFiles:'engraving',qr:'orders'};
  const stepKey=k=>Object.prototype.hasOwnProperty.call(FOLDED,k)?FOLDED[k]:k;
  const stepName=k=>(STEPS.find(t=>t[0]===stepKey(k)) || [k,String(k || '')])[1];
  const sheetNo=s=>s.sheetIndex || +((/_Sheet-(\d+)/.exec(s.folder || s.fileBase || '') || [])[1]) || s.page || 1;
  const SNm=()=>{let N=(typeof self!=='undefined'?self:globalThis).CharmNestSheetName;if(!N&&typeof require==='function'){try{N=require('./charm-nest-sheet-name');}catch(_){N=null;}}return N;};   // the one name and number rule (charm-nest-sheet-name.js)
  const sheetLabel=s=>SNm()?SNm().name(s):`${CODE[s.metal] || s.metalLabel || ''} Sheet ${sheetNo(s)}`.trim();
  const setName=s=>s.name || (s.seq || s.setSeq ? `Set ${s.seq || s.setSeq}` : 'This set');
  const count=(n,one,more)=>`${n} ${n===1?one:(more || one+'s')}`;
  const lower=t=>String(t || '').replace(/^./,c=>c.toLowerCase());
  const sentence=t=>{t=String(t || '').replace(/\s+/g,' ').trim().replace(/[.\s]+$/,'');return t?t[0].toUpperCase()+t.slice(1)+'.':'';};
  const brief=(t,max)=>{t=String(t || '').replace(/\s+/g,' ').trim();return t.length>max?t.slice(0,max-1)+'…':t;};
  // where an order's other piece stands, in words (orderReports names the step that holds it)
  const MISSING={layout:'its layout needs verification',front:'its cutting files are missing',approval:'its engraving needs approval',backs:'its back engraving files are not saved',qr:'its QR labels are missing',held:'it is held back from Laser cutting',included:'it is not in a set yet'};
  // what a piece's engraving still waits for (the page's job states, and the server's)
  const ENGRAVE_WAIT={unknown:'Its engraving has not been read yet',classify:'Its engraving has not been read yet',words:'Its engraving words wait for a decision',review:'Its back engraving waits for approval',blocked:'Its back engraving needs attention first'};
  function names(ctx){
    const buyers=new Map(),pools=new Map();
    for(const row of ctx.rows || []){
      const rid=String(row.order?.receiptId || row.orderId || String(row.key || '').split('_')[0] || '');
      if(rid && !buyers.get(rid))buyers.set(rid,row.order?.buyer?.name || '');
      for(const id of row.poolIds || [])pools.set(id,row);
    }
    const order=id=>`Order ${id}${buyers.get(String(id)) ? ` (${buyers.get(String(id))})` : ''}`;
    const charm=id=>{
      const rid=String(id).split('_')[0],row=pools.get(id),what=brief(row?.line?.title || row?.spec?.designSku || '',48);
      return `${/^\d+$/.test(rid) ? order(rid) : 'A charm'}${what ? ` · ${what}` : ''}`;
    };
    return {order,charm};
  }
  // the same per-copy reading sheet() makes, kept with each copy's id so a checklist can name it
  function copies(s){
    const sid=s.id || s.sheetId,{backs,fronts}=recordsOf(s,sid);
    return idsOf(s).map(id=>{
      const d=s.engraving?.[id],b=backs.get(id) || null,fr=fronts.get(id) || null;
      if(d && d.needed===false && d.approved===true && ['none','skipped'].includes(d.state) && !b && !fr)return {id,plain:true};
      const f=pieceFaces(d,b,fr);
      const out={id,accepted:f.accepted,saved:f.saved && !!(b || fr),back:b,state:d?.state || 'unknown'};
      if(fr || d?.faces)Object.assign(out,{front:fr,faces:true,expB:f.expB,expF:f.expF,sB:f.sB,sF:f.sF});   // (only a piece with a front says more: every other copy reads as it always did)
      return out;
    });
  }
  /** The pieces of a sheet whose engraving is not approved (the count a card says, piece by piece: what an override lists). */
  const waitingPieces=s=>copies(s).filter(c=>!c.plain && !c.accepted).map(c=>c.id);
  // one sheet's own three gated steps: ok[k] (the gate's stage), hard[k] (a problem, not only waiting), items[k], detail[k], short[k]
  function sheetSteps(s,N){
    const id=s.id || s.sheetId,label=sheetLabel(s),r=sheet(s),again=completedBefore(s),cs=copies(s),st=r.stages;
    const items={nesting:[],engraving:[],orders:[]},hard={},ok={},detail={},short={};
    const own=(k,why,isHard)=>{items[k].push({kind:'sheet',id,label,why});if(isHard)hard[k]=true;};
    // Nesting: a layout that is verified, saved cutting files, and a place in a set
    const working=!!(s.dirty || s.saving || ['nesting','finishing','queued'].includes(s.status));
    if(s.archived)own('nesting','This sheet was removed (archived), so it cannot be cut',true);
    else if(s.draft)own('nesting',draftWhy(s));
    else if(s.solidIncluded===false)own('nesting','Not included in its set yet: turn Include on for this metal',true);
    else if(held(s))own('nesting',`Held back from Laser cutting${s.laserHold.by?` by ${s.laserHold.by}`:''} (it was moved back to In progress): press Approve for laser cutting, or move it to Laser cutting, to release it. Its approvals and seals are kept`,true);
    if(again){
      // cut once before: reopening keeps that approval (laserSheet), only a place in a set is still asked
      for(const k of GATED)ok[k]=k==='nesting'?r.included:true;
      for(const k of GATED){hard[k]=k==='nesting' && !r.included && !s.draft;detail[k]=ok[k]?overridden(s)?`Approved for laser cutting by override${s.laserOverride.by?` (${s.laserOverride.by})`:''}.`:'Passed before Laser cutting; it stays on record.':items.nesting[0]?.why || 'Not in a set.';short[k]=lower(items.nesting[0]?.why || 'it is not in a set');}
      return {id,label,r,again,ok,hard,items,detail,short};
    }
    if(r.total===0)own('nesting','No charms are placed on it yet');
    if(lineMissing(s))own('nesting','The green dash line has not been calculated: press Cut Sheet',true);
    if(s.status==='error')own('nesting','Nesting stopped with an error: nest this sheet again',true);
    else if(working)own('nesting',s.saving?'The sheet is still being saved':'The sheet is still being nested or changed');
    if(s.verification?.ok===false)own('nesting','The layout check found a problem: open the sheet and nest it again',true);
    else if(s.verification?.ok!==true && !working && r.total>0)own('nesting','The layout has not been checked yet');
    if(drawingPending(s))own('nesting','Waiting for the updated cutting file and sheet picture');
    if(!url(s.outputs?.ai))own('nesting','The cutting file (.ai) is not saved yet',!working);
    if(!(s.preview || url(s.outputs?.preview)))own('nesting','The sheet picture is not saved yet',!working);
    ok.nesting=r.included && st.layout && st.front;
    detail.nesting=ok.nesting?'Layout verified and cutting files saved.':items.nesting.length?sentence(items.nesting.slice(0,2).map(x=>x.why).join('; ')):'The layout is not ready.';
    short.nesting=lower(items.nesting[0]?.why || 'the layout is not ready');
    // Engraving: every back approved (or the piece needs none) AND every approved back saved as a verified file (the stage `backs`: it was the
    // Back files step until round 13 and gates exactly as before; saving normally takes seconds, so it shows as Engraving in progress)
    const pending=cs.filter(c=>!c.plain && !c.accepted),unknown=Math.max(0,(+s.placedCount || s.placements?.length || 0)-idsOf(s).length);
    for(const c of pending.slice(0,LISTED)){items.engraving.push({kind:'charm',id:c.id,label:N.charm(c.id),why:(ENGRAVE_WAIT[c.state] || 'Its back engraving is not approved yet').replace(c.faces?'back engraving':'\u0000','engraving')});if(c.state==='blocked')hard.engraving=true;}
    if(pending.length>LISTED)items.engraving.push({kind:'sheet',id,label,why:`${count(pending.length-LISTED,'more piece')} also wait for approval`});
    if(unknown)items.engraving.push({kind:'sheet',id,label,why:`${count(unknown,'placed piece')} cannot be matched to an order, so ${unknown===1?'its':'their'} engraving cannot be checked`});
    const unsaved=cs.filter(c=>!c.plain && c.accepted && !c.saved);let failedFile=false;
    for(const c of unsaved.slice(0,LISTED)){
      const bad=r=>!!r && (r.verified?.file?.ok===false || r.verified?.geometry?.ok===false);
      // (SEALFACES: the face named is the one whose file is missing: a front-only piece's front, never a back it does not have)
      const failed=bad(c.back) || bad(c.front), face=bad(c.back) ? 'back' : bad(c.front) ? 'front' : c.faces && c.expF && !c.sF && !(c.expB && !c.sB) ? 'front' : 'back', rec=face==='front' ? c.front : c.back;
      items.engraving.push({kind:'charm',id:c.id,label:N.charm(c.id),part:'files',why:failed?`Its saved ${face} file failed its check: approve the ${face} again`:rec?.approvedAt?`Approved, and its ${face} file is still being saved`:`Approved, but its ${face} file is not saved yet`});
      if(failed){hard.engraving=true;failedFile=true;}
    }
    if(unsaved.length>LISTED)items.engraving.push({kind:'sheet',id,label,part:'files',why:`${count(unsaved.length-LISTED,r.faces?'more file':'more back file')} also wait to be saved`});
    ok.engraving=st.approval && st.backs;
    // (a sheet with a front says "engraving" and counts engravings, one per face; a back-only sheet keeps its words and its piece counts)
    const e=engCounts(r),eng=r.faces?'engraving':'back engraving',bk=r.faces?'file':'back file',aw=r.faces?'that engraving':'that back';
    const saving=`Saving ${r.faces?'':'back '}files: ${e.saved} of ${e.required}`;
    detail.engraving=ok.engraving?(r.required?`Every ${eng} is approved (${e.required} of ${e.required}).`:`No ${eng}s are needed on this sheet.`):!st.approval?`${count(e.waiting,eng)} still ${e.waiting===1?'needs':'need'} approval (${e.approved} of ${e.required} approved).`:failedFile?`A saved ${bk} failed its check: approve ${aw} again (${e.saved} of ${e.required} saved).`:saving+'.';
    short.engraving=!st.approval?`${count(e.waiting,eng)} still ${e.waiting===1?'needs':'need'} approval`:failedFile?`a saved ${bk} failed its check: approve ${aw} again`:lower(saving);
    // Order check: built on issues(): only an order with another piece holding it back is listed (a piece on this sheet, or an order of one piece, never is),
    // and the sheet's QR label (the stage `qr`, the QR label step until round 13): one label that covers every order on the sheet. A missing label is soft (the
    // press of Approve makes it), an incomplete one or one that leaves orders out is hard, exactly as before.
    const files=Array.isArray(s.label?.files)?s.label.files:[],covered=new Set(files.flatMap(f=>f?.orders || []).map(String)),sheetOrders=orderIds(s).filter(shopOrder);
    const uncovered=files.length?sheetOrders.filter(o=>!covered.has(o)):[];
    const qrOwn=(why,isHard)=>{items.orders.push({kind:'sheet',id,label,part:'qr',why});if(isHard)hard.orders=true;};
    if(!files.length)qrOwn('QR label not made yet');
    else{
      if(files.some(f=>!(f?.path && f.url && f.payload)))qrOwn('The QR label is incomplete: make it again',true);
      else if(!st.qr && !uncovered.length)qrOwn('The QR label does not match the sheet. Make it again.',true);
      for(const o of uncovered.slice(0,LISTED))items.orders.push({kind:'order',id:o,label:N.order(o),part:'qr',why:'This order is not on the QR label'});
      if(uncovered.length>LISTED)items.orders.push({kind:'sheet',id,label,part:'qr',why:`${count(uncovered.length-LISTED,'more order')} are not on the QR label either`});
      if(uncovered.length)hard.orders=true;
    }
    const qrDetail=st.qr?'':!files.length?'QR label not made yet.':uncovered.length?`The QR label leaves out ${count(uncovered.length,'order')}.`:'The QR label file is incomplete.';
    const qrShort=st.qr?'':!files.length?'QR label not made yet':uncovered.length?`the QR label must also cover ${count(uncovered.length,'order')}`:'the QR label is incomplete';
    const ids=orderIds(s),checked=!!s.orderReadiness,blockers=checked?sheetIssues(s,{perOrder:true},['orders']).filter(b=>b.orderId):[];
    if(!checked && ids.length)own('orders','Its orders have not been checked yet: they are checked when the Library refreshes');
    else{
      const seen=new Set();
      for(const b of blockers.slice(0,LISTED))items.orders.push({kind:'order',id:b.orderId,label:N.order(b.orderId),why:b.why,...(b.otherSheetId?{sheetId:b.otherSheetId}:{})});
      for(const b of blockers)for(const p of b.pieces)if(p.kind==='otherSheetNotReady' && p.sheetId && p.sheetId!==id && !seen.has(p.sheetId)){
        seen.add(p.sheetId);
        const n=blockers.filter(x=>x.pieces.some(y=>y.sheetId===p.sheetId && y.kind==='otherSheetNotReady')).length;
        items.orders.push({kind:'sheet',id:p.sheetId,label:p.sheetLabel,why:`Holds ${count(n,'order')} of this sheet back: ${p.noSet && p.stage!=='included'?'it is in no set, and ':''}${p.fr?'its engraving files are not saved':MISSING[p.stage] || 'it is not ready'}`});
      }
      if(blockers.length>LISTED)items.orders.push({kind:'sheet',id,label,why:`${count(blockers.length-LISTED,'more order')} also wait for other pieces`});
      if(blockers.length)hard.orders=true;
    }
    ok.orders=st.orders && st.qr;
    const first=items.orders.find(i=>i.part!=='qr' && i.kind==='order'),inRev=checked && blockers.length>0 && blockers.every(x=>x.pieces && x.pieces.length && x.pieces.every(p=>p.review)),inSwap=inRev && blockers.every(x=>x.pieces.every(p=>p.swap));   // (every order that holds it is in Review: the words say that, not "other pieces")
    const waitsDetail=checked?inSwap?`${blockers.length===1?'An order':count(blockers.length,'order')} on it ${blockers.length===1?'has':'have'} a new drawing chosen. It stays on the sheet, and the sheet goes on once the new drawing is swapped on it.`:inRev?`${blockers.length===1?'An order':count(blockers.length,'order')} on it ${blockers.length===1?'is':'are'} in Review. It stays on the sheet, and the sheet goes on once ${blockers.length===1?'it is':'they are'} resolved there.`:`${blockers.length} of ${count(ids.length,'order')} ${blockers.length===1?'waits':'wait'} for other pieces to be ready.`:'Its orders have not been checked yet.';
    const waitsShort=!checked?'its orders have not been checked yet':!blockers.length?'its orders wait for other pieces':inSwap?blockers.length===1?`${N.order(blockers[0].orderId)}: new drawing chosen, swap it on the sheet`:`${count(blockers.length,'order')} have a new drawing chosen, for example ${N.order(blockers[0].orderId)}`:inRev?blockers.length===1?`${N.order(blockers[0].orderId)} is in Review`:`${count(blockers.length,'order')} are in Review, for example ${N.order(blockers[0].orderId)}`:blockers.length===1?`${N.order(blockers[0].orderId)} waits for another piece: ${lower(first.why)}`:`${count(blockers.length,'order')} wait for other pieces, for example ${N.order(blockers[0].orderId)}: ${lower(first.why)}`;
    detail.orders=ok.orders?(ids.length?`All ${count(ids.length,'order')} on this sheet have every other piece ready.`:'No orders to check.'):[qrDetail,st.orders?'':waitsDetail].filter(Boolean).join(' ');
    short.orders=st.qr?waitsShort:st.orders?qrShort:`${qrShort}, and ${waitsShort}`;
    return {id,label,r,again,ok,hard,items,detail,short};
  }
  /* ── issues: only what truly holds a sheet back (the "!" panel, the Order check step, the server's gate all read this) ─────────────
   * Never a finished step, never a back-engraving count. One entry per order that has another piece holding it back (see "Pieces"
   * above), at most one entry for the sheet's own current blocker (no order), and, for a sheet of a set, only real set trouble (a sheet of the set that cannot
   * be found). A set mate that merely is not ready is never listed (round 8): the set's wait is said once, under the Approve button (setGate's reason). Pure: the sheet's own record (its orderReadiness, as the server answers it) or, when ctx.rows and ctx.allSheets are
   * given (the page, or a test), the pieces read from those. */
  const PIECE_PHRASE={pooled:'not on a sheet yet',noSku:'no SKU',held:'held',doubled:'on two sheets'};
  // an order split across two sets (round 7): its other piece sits on a not-ready sheet of ANOTHER set than the asking sheet's. The cardinal rule
  // (sheets that share a multi-piece order belong to one set) says it should not be; it stays a real issue, worded as the split it is.
  const splitFrom=(b,me)=>!!(me && me.setId && b && b.key==='otherSheetNotReady' && (Array.isArray(b.setIds)?b.setIds:[b.setId]).some(x=>x && x!==me.setId));
  const splitWords=(b,me)=>me.setLabel && b.setLabel && me.setLabel!==b.setLabel?`Split between ${me.setLabel} and ${b.setLabel}`:'Split across sets';
  // round 8: its other piece is on a not-ready sheet that is in NO set, while the asking sheet is in one. It is still the one honest wait (a real piece on a real
  // sheet), told as what it is: that sheet has no set (the cardinal rule says sheets sharing a multi-piece order belong to one set). Never a piece completed by hand: those are no pieces.
  const noSetFrom=(b,me)=>!!(me && me.setId && b && b.key==='otherSheetNotReady' && Object.prototype.hasOwnProperty.call(b,'setId') && (Array.isArray(b.setIds)?b.setIds:[b.setId]).every(x=>!x));
  const pieceLine=(b,me)=>b.key==='doubled'?'Listed on two sheets':b.key==='pooled'?(b.missing?'Never made (no piece record)':'Not on a sheet yet'):b.key==='noSku'?'No SKU':b.key==='otherSheetNotReady'?(splitFrom(b,me)?`On ${b.sheetLabel || 'another sheet'}, in another set`:noSetFrom(b,me)?`On ${b.sheetLabel || 'another sheet'}, in no set and not ready yet`:`On ${b.sheetLabel || 'another sheet'}, not ready yet`):sentence(b.why);
  // the words of what holds an order back, from its blocks (older reports without blocks: their own words, as they were mapped before)
  function orderWhy(r,me){
    const bs=Array.isArray(r.blocks)?r.blocks:[];
    if(!bs.length){
      const w=String(r.why || '');
      return /^Not every copy has a saved sheet/i.test(w)?'Not every piece of this order is on a saved sheet yet':/not on a saved sheet/i.test(w)?'One of its other pieces is not on a saved sheet yet':/^(line|piece) is /i.test(w)?`One of its other pieces is still '${w.replace(/^(line|piece) is /i,'')}'`:sentence(w || 'Not checked yet').replace(/\.$/,'');
    }
    if(bs.length===1){
      const b=bs[0];
      return b.key==='doubled'?sentence(b.why).replace(/\.$/,''):b.key==='pooled'?(b.missing?sentence(b.why).replace(/\.$/,''):'Its other piece is not on a sheet yet'):b.key==='noSku'?'Its other piece has no SKU':b.key==='held'?(b.review?sentence(b.why).replace(/\.$/,''):`A piece of this order is held: ${b.why}`):b.key==='otherSheetNotReady'?(noSetFrom(b,me)?`Its other piece is on ${b.sheetLabel || 'another sheet'}, which is in no set${b.stage==='included'?'':`, and ${MISSING[b.stage] || 'it is not ready'}`}`:`${splitFrom(b,me)?`${splitWords(b,me)}: its`:'Its'} other piece is on ${b.sheetLabel || 'another sheet'}, and ${MISSING[b.stage] || 'it is not ready'}`):`Its other piece: ${b.why}`;
    }
    const phrase=b=>(b.review?b.swap?'new drawing chosen':'in Review':PIECE_PHRASE[b.key]) || (b.key==='otherSheetNotReady'?`on ${b.sheetLabel || 'another sheet'}${splitFrom(b,me)?' (another set)':noSetFrom(b,me)?' (in no set)':''}`:b.why);
    return `${bs.length} of its other pieces wait: ${[...new Set(bs.map(phrase))].join(', ')}`;
  }
  // me: the asking sheet's own set ({setId,setLabel}), to tell an order split across sets from a wait inside the sheet's own set
  function orderIssue(id,r,ctx,me){
    const bs=Array.isArray(r.blocks)?r.blocks:[],h=bs.length?head(bs):null,first=h && bs.find(b=>b.key===h.key),sp=bs.find(b=>splitFrom(b,me)),ns=!sp && bs.find(b=>noSetFrom(b,me));
    return {step:'orders',key:h?h.key:'unverified',orderId:id,orderLabel:`Order ${id}`,customer:r.customer || '',listingId:r.listingId || '',thumb:typeof ctx.thumb==='function'?ctx.thumb(id) || null:null,
      pieceCount:r.pieceCount || 0,pieces:bs.map(b=>({index:b.index,key:b.poolId,poolId:b.poolId,label:b.label,kind:b.key,...(b.review?{review:true}:{}),...(b.swap?{swap:true}:{}),...(b.side?{side:b.side}:{}),sheetId:b.sheetId || null,sheetLabel:b.sheetLabel || null,stage:b.stage || '',...(b.fr?{fr:true}:{}),why:pieceLine(b,me),...(splitFrom(b,me)?{split:true,setLabel:b.setLabel || ''}:noSetFrom(b,me)?{noSet:true}:{})})),
      why:orderWhy(r,me),open:{type:'order',id,...(first?{poolId:first.poolId}:{})},...(h && h.sheetId?{otherSheetId:h.sheetId}:{}),...(sp?{split:true,...(me.setLabel && sp.setLabel && me.setLabel!==sp.setLabel?{sets:[me.setLabel,sp.setLabel]}:{})}:ns?{noSet:true}:{})};
  }
  // the sheet's own current blocker: the first of its own steps still behind, as a short label (no counts, no engraving rows)
  function ownIssue(s){
    const id=s.id || s.sheetId,label=sheetLabel(s),r=sheet(s),st=r.stages,mk=(step,key,text)=>({step,key,label:text,sheetId:id,sheetLabel:label,open:{type:'sheet',id}});
    if(s.archived)return mk('nesting','archived','Sheet removed');
    if(held(s))return mk('nesting','held','Held back');
    if(s.draft)return mk('nesting','notInSet','Not in a set yet');
    if(s.solidIncluded===false)return mk('nesting','notInSet','Not included yet');
    if(completedBefore(s))return null;                      // cut once before: reopening keeps that approval, only a place in a set is asked
    if(lineMissing(s))return mk('nesting','roseLine','Green line needed');
    if(!(st.layout && st.front))return mk('nesting','layout',drawingPending(s)?'Waiting for updated cutting files':st.layout && !st.front?'Cutting files missing':'Layout not ready');
    if(!st.approval)return mk('engraving','approvalsNeeded','Approvals needed');
    if(!st.backs)return mk('engraving','backFilesMissing',r.faces?'Saving files':'Saving back files');   // (the Engraving step since round 13: the saved files are part of it)
    if(!st.qr)return mk('orders','qrMissing',s.label?.files?.length?'QR label does not match the sheet':'QR label not made yet');          // (the Order check step since round 13: the label covers every order on the sheet)
    return null;
  }
  const ALL_STEPS=['nesting','engraving','orders','laser'];
  // the reports of one reading of the rows and every sheet, made once for however many sheets of a set ask (the same rows and sheets give the same answer)
  const readings=new WeakMap();
  const reportsOf=ctx=>{let r=readings.get(ctx.allSheets);if(!r || r.rows!==ctx.rows){r={rows:ctx.rows,reps:orderReports(ctx.rows,ctx.allSheets)};readings.set(ctx.allSheets,r);}return r.reps;};
  // a sheet as it reads its own orders from those reports
  const readFrom=(s,reps)=>{const sid=s.id || s.sheetId,mine=setOf(s);return {...s,orderReadiness:Object.fromEntries(orderIds(s).map(id=>[id,forSheet(reps[id],sid,mine,s.metal) || {ready:false,why:'Order readiness has not been verified'}]))};};
  function sheetIssues(s,ctx,steps){
    const sid=s.id || s.sheetId,want=k=>steps.includes(k),out=[],label=sheetLabel(s),reps=ctx.rows && ctx.allSheets?reportsOf(ctx):null;
    // pieces read from the page's rows and every live sheet, instead of the record's own answer
    const rec=reps?readFrom(s,reps):s;
    const own=ownIssue(rec);
    if(own && want(own.step))out.push(own);
    if(want('orders') && !completedBefore(rec) && rec.orderReadiness){
      const unread=[];
      for(const b of orderBlockers(rec)){
        // an order nothing was read for is one entry for the sheet ("not checked yet"), not one for each of its orders
        if(!Array.isArray(b.blocks) && !ctx.perOrder){unread.push(b.id);continue;}
        out.push({...orderIssue(b.id,b,ctx,{setId:setOf(rec),setLabel:rec.setSeq || rec.seq?`Set ${rec.setSeq || rec.seq}`:''}),sheetId:sid,sheetLabel:label});
      }
      if(unread.length)out.push({step:'orders',key:'unverified',label:'Orders not checked yet',orderIds:unread,sheetId:sid,sheetLabel:label,open:{type:'sheet',id:sid}});
    }
    // A set advances as one, and its wait is the SET's, said once where the Approve button is (setGate's reason line): a sheet's list holds only what
    // belongs to that sheet (round 8: "only related items to that particular sheet"), so no entry names a set mate that merely is not ready.
    // Only what is truly wrong with the set stays an issue: a sheet of the set that cannot be found, or the set itself not being loaded (those are
    // asked, as before, of a sheet that is itself ready: it is what then holds it).
    if(want('laser') && !(+s.laserDoneAt>0) && s.setId && !s.draft && s.solidIncluded!==false){
      const itself=sheet(rec).included && (completedBefore(rec) || sheet(rec).ready);
      if(ctx.set){
        if(itself){
          const have=new Set((ctx.sheets || []).filter(m=>!m.archived).map(m=>m.id || m.sheetId));
          for(const i of ctx.set.sheetIds || [])if(i!==sid && !have.has(i))out.push({step:'laser',key:'missingSheet',label:'Sheet missing',sheetId:sid,sheetLabel:label,open:{type:'sheet',id:i}});
        }
      }else if(itself && ctx.setMissing)out.push({step:'laser',key:'setMissing',label:'Set not loaded',sheetId:sid,sheetLabel:label,open:{type:'sheet',id:sid}});
    }
    return out;
  }
  /** issues(sheetOrSet, ctx): the real issues holding a sheet or set back from Laser cutting.
   *  → [{ step:'nesting'|'engraving'|'orders'|'laser', key, sheetId, sheetLabel, ... }]
   *   order issue (step 'orders', one per order): key 'doubled'|'pooled'|'noSku'|'unmatched'|'noDesign'|'held'|'otherSheetNotReady' (the first of these among the pieces holding it),
   *     orderId, orderLabel, customer, listingId, thumb, pieceCount, pieces:[{index,key,poolId,label,kind,sheetId|null,sheetLabel|null,stage,why}] (the OTHER pieces that hold it), why, open:{type:'order',id,poolId}
   *   own blocker (no order): key 'archived'|'held'|'notInSet'|'roseLine'|'layout'|'approvalsNeeded'|'backFilesMissing' (step engraving: "Saving back files")|'qrMissing' (step orders: "QR label not made yet"), label (a few words, no counts), open:{type:'sheet',id}
   *   no set wait: a set mate that merely is not ready is the SET's wait, said once under the Approve button (setGate().reason), never an entry of a sheet's list
   *   set trouble (step 'laser', real): key 'missingSheet'|'setMissing', label, open:{type:'sheet',id}
   *   an order split across sets: an order issue whose pieces name the other set (split:true, setLabel), worded "Split between Set 1 and Set 2"
   *  ctx (all optional): steps (the steps to report, default all) · rows + allSheets (every order row and EVERY live sheet: the pieces are read from these) · sheets/set/setMissing
   *  as explain reads them · thumb(orderId) → url. A cut sheet or set has none. */
  function issues(subject,ctx={}){
    const s=subject || {},steps=Array.isArray(ctx.steps)?[...new Set(ctx.steps.map(stepKey))]:ALL_STEPS,kind=ctx.kind || (s.kind==='set' || (Array.isArray(s.sheetIds) && !s.poolIds && !s.id && !s.sheetId)?'set':'sheet');
    if(kind!=='set')return +s.laserDoneAt>0?[]:sheetIssues(s,ctx,steps);
    if(+s.laserDoneAt>0)return [];
    const raw=[...new Map((ctx.sheets || s.sheets || (ctx.allSheets || []).filter(x=>(s.sheetIds || []).includes(x.id || x.sheetId))).map(x=>[x.id || x.sheetId,x])).values()],live=raw.filter(x=>!x.archived),out=[];
    for(const i of [...new Set(s.sheetIds || live.map(x=>x.id || x.sheetId))])if(!live.some(x=>(x.id || x.sheetId)===i) && steps.includes('nesting'))out.push({step:'nesting',key:'missingSheet',label:'Sheet missing',sheetId:i,sheetLabel:'A sheet of this set',open:{type:'sheet',id:i}});
    for(const m of live)out.push(...issues(m,{...ctx,kind:'sheet',set:s,sheets:raw,steps:steps.filter(k=>k!=='laser')}));
    return out;
  }
  /* ── A set advances as ONE (Paul, 5 Oct, round 7: "you cannot have a green approved button on a single sheet that is part of a
   * set where the other sheets are not ready yet"). ONE truth for the Approve button, its grey reason and the server's refusal:
   * setGate(set, sheets). (Round 8: the set's wait is said there and nowhere else; no sheet's issue list carries it.) Pure (no page, no network): `sheets` are the set's records as the caller reads them
   * (the page: LaserReview's projections; the server: its hydrated records).
   *
   * "Ready to be approved" is a sheet's HARD test, the one the button always used for a lone sheet (approveBlock): back engravings
   * all decided, the layout not being made, the sheet in its set. Everything a press itself does or lists afterwards is soft and
   * never greys a button: the QR label (made by the press), a hold (lifted by it), an order waiting for another piece, a layout
   * check or cutting file still to come, a Rose Gold green line (its own yes). The old same-set "waits on its mate" is no part of
   * a sheet's own test: that wait is the SET's, said once here.
   *   · a sheet that is completed (cut) or already fully ready has nothing left to approve and never blocks;
   *   · a held sheet (a person's hold) is joined to its set: the press lifts the hold;
   *   · a sheet of the set that cannot be found (removed, not loaded) blocks, as laserGroup reads it;
   *   · a loose sheet or a set of one sheet is its own gate: the same test as the lone button.
   * → { ready, blockers:[{sheetId, sheetLabel, step:'engraving'|'nesting', stepLabel, why, counter:{done,of}|null, text}], reason, sheets:[{sheetId,
   *     sheetLabel, state:'past'|'ready'|'open'|'blocked', ...blocker}], toApprove:[sheetId] (not completed), single, setLabel }
   *   reason: one plain line, the first blocking sheet and what it lacks ("SS Sheet 1 · back engravings 7 of 25, and 2 more"). */
  const laying=s=>!!(s.dirty || s.saving || ['nesting','finishing','queued','error'].includes(s.status));
  const joinedNow=s=>!s.draft && s.solidIncluded!==false;   // (a person's hold is no membership problem: Approve lifts it)
  /** approveBlock(sheet): why a press cannot approve this sheet yet, or null (nothing hard stands in the way; also null for a cut or already ready sheet). */
  function approveBlock(s){
    s=s || {};
    const r=laserSheet(s);
    if(s.archived || +s.laserDoneAt>0 || r.ready)return null;
    if(joinedNow(s) && r.waiting){const e=engCounts(r);return {step:'engraving',stepLabel:stepName('engraving'),why:`${r.faces?'':'back '}engravings ${e.approved} of ${e.required}`,counter:{done:e.approved,of:e.required}};}
    if(laying(s))return {step:'nesting',stepLabel:stepName('nesting'),why:'still being laid out',counter:null};
    if(!joinedNow(s))return {step:'nesting',stepLabel:stepName('nesting'),why:s.draft?'still a draft':'not included in a set yet',counter:null};
    const rh=reviewHolds(s);   // an order of this sheet is in Review: the sheet waits for the person's answer there, and proceeds by itself when it comes
    if(rh.length){const who=rh.length===1?'order '+rh[0].id:count(rh.length,'order')+' ('+rh.slice(0,2).map(x=>x.id).join(', ')+(rh.length>2?', and more':'')+')';return {step:'orders',stepLabel:stepName('orders'),why:rh.every(x=>x.swap)?`new drawing chosen, swap it on the sheet: ${who}`:`held in Review: ${who}`,counter:null,review:true};}
    return null;
  }
  /* LASERNOTE (Paul, 11 Nov 2026: "verify ... that they actually appear correctly there there's nothing blocking them ... how the user is informed"). What still keeps a
   * sheet out of Laser cutting that approveBlock leaves soft (above: the press does it, or lists it afterwards, so the button stays green): one plain line, or ''. The
   * Approve button keeps its colour; the line beside it says what is still to come, so a card never sits In progress with a green button and no reason. Reads exactly
   * what laserSheet reads (its stages), in the order a sheet goes through them; what approveBlock already says (engraving, layout being made, membership) is not repeated. */
  function softGap(s){
    s=s || {};
    if(s.archived || +s.laserDoneAt>0 || approveBlock(s))return '';
    const r=laserSheet(s),st=r.stages || {};
    if(r.ready)return '';
    if(held(s))return 'held back (Approve lifts the hold)';
    if(!r.included)return '';
    if(!st.layout)return lineMissing(s)?'green line not cut yet':!r.total?'no charms placed':s.status==='error'?'nesting stopped with an error':s.verification?.ok===false?'the layout check found a problem':'layout not checked yet';
    if(!st.front)return drawingPending(s)?'waiting for the updated cutting file':'cutting file not saved yet';
    if(!st.backs){const E=engCounts(r);return `saving ${r.faces?'':'back '}files: ${Math.min(E.saved,E.required)} of ${E.required}`;}
    if(!st.qr)return s.label?.files?.length?'QR label does not match the sheet':'QR label not made yet';
    if(!st.orders){const sid=s.id || s.sheetId,n=orderIds(s).filter(id=>forSheet(s.orderReadiness?.[id],sid,setOf(s),s.metal)?.ready!==true).length;return n>1?`${n} orders wait for their other pieces`:'an order waits for its other pieces';}
    return '';
  }
  /** softNote(set, sheets): the first sheet of a set (in its own order) with a soft gap, as { sheetId, text } ("GF Sheet 1 · layout not checked yet, and 1 more"), or null. */
  function softNote(set,sheets){
    const st=set || {},idOf=x=>x.id || x.sheetId,live=[...new Map((sheets || []).filter(x=>x && !x.archived).map(x=>[idOf(x),x])).values()];
    const order=[...new Set((Array.isArray(st.sheetIds) && st.sheetIds.length?st.sheetIds:[]).concat(live.map(idOf)))],gaps=[];
    for(const i of order){const m=live.find(x=>idOf(x)===i);const g=m?softGap(m):'';if(g)gaps.push({sheetId:i,text:`${sheetLabel(m)} · ${g}`});}
    return gaps.length?{sheetId:gaps[0].sheetId,text:gaps[0].text+(gaps.length>1?`, and ${gaps.length-1} more`:'')}:null;
  }
  function setGate(set,sheets){
    const st=set || {},idOf=x=>x.id || x.sheetId;
    const raw=[...new Map((sheets || []).filter(Boolean).map(x=>[idOf(x),x])).values()],live=raw.filter(x=>!x.archived);
    const expected=[...new Set(Array.isArray(st.sheetIds) && st.sheetIds.length?st.sheetIds:live.map(idOf))];
    const order=expected.concat(live.map(idOf).filter(i=>!expected.includes(i)));
    const out=[],blockers=[];
    for(const i of order){
      const m=live.find(x=>idOf(x)===i);
      if(!m){
        const b={sheetId:i,sheetLabel:'A sheet of this set',step:'nesting',stepLabel:stepName('nesting'),why:'cannot be found',counter:null};
        b.text=`${b.sheetLabel} · ${b.why}`;blockers.push(b);out.push({...b,state:'blocked',missing:true});continue;
      }
      const label=sheetLabel(m),b=approveBlock(m),done=+m.laserDoneAt>0;
      const row={sheetId:i,sheetLabel:label,state:done?'past':b?'blocked':laserSheet(m).ready?'ready':'open'};
      if(b){Object.assign(row,b,{text:`${label} · ${b.why}`});blockers.push({sheetId:i,sheetLabel:label,...b,text:row.text});}
      out.push(row);
    }
    // the principle (Paul, 10 Oct): an uncommitted set without a completed GF sheet and a completed SS sheet is not ready, and is told first
    const rules=setRules(st,live);
    if(rules.applies && !rules.ok){const b={sheetId:'',sheetLabel:setName(st),step:'nesting',stepLabel:stepName('nesting'),why:rules.short,counter:null,rule:rules.breaks?'setBreaks':rules.waits?'setWait':'setPrinciple'};b.text=`${b.sheetLabel} · ${b.why}`;blockers.unshift(b);}
    const reason=blockers.length?blockers[0].text+(blockers.length>1?`, and ${blockers.length-1} more`:''):'';
    return {ready:order.length>0 && !blockers.length,blockers,reason,rules,sheets:out,toApprove:out.filter(x=>!x.missing && x.state!=='past').map(x=>x.sheetId),single:order.length<2,setLabel:setName(st)};
  }
  // the card the page draws: x[k] = {ok,hard,items,detail,short} for the three gated steps, in the words of a sheet or a set
  function build(kind,id,label,x,ready,done,laserWords,laserShort,laserItems){
    const behind=GATED.filter(k=>!x[k].ok),now=done?'completed':behind[0] || 'laser';
    const steps=STEPS.map(([key,name])=>{
      if(GATED.includes(key))return {key,label:name,state:x[key].ok?'done':x[key].hard?'blocked':'waiting',detail:x[key].detail,items:x[key].items};
      if(key==='laser')return {key,label:name,state:done?'done':'waiting',detail:done?'Cut on the laser.':ready?'Everything is done. Waiting to be cut on the laser.':laserWords,items:ready || done?[]:laserItems || []};
      return {key,label:name,state:done?'done':'waiting',detail:done?'Cut on the laser and marked complete.':'Marked complete after it is cut.',items:[]};
    });
    steps.find(s=>s.key===now).current=true;
    let nextText;
    if(done)nextText=`${label} has been cut on the laser.`;
    else if(ready)nextText='Everything is done: ready for laser cutting.';
    else if(behind.length){const later=behind.slice(1).map(stepName);nextText=sentence(x[behind[0]].short).replace(/\.$/,'')+(later.length?` (then ${later.join(', ')})`:'')+'.';}
    else nextText=sentence(laserShort || laserWords);
    return {kind,id,label,ready,done,step:now,steps,nextText};
  }
  /** explain(sheetOrSet, ctx): where a sheet or set stands on the way to Laser cutting, and what is still needed.
   *  → { kind, id, label, ready, done, step, steps:[{key,label,state:'done'|'waiting'|'blocked',detail,current?,items:[{kind:'order'|'charm'|'sheet',id,label,why}]}], nextText }
   *  ctx (all optional): kind ('sheet'|'set', else read from the record: a set has sheetIds and no pieces) · rows (the page's order
   *  rows: they name the buyer and the piece) · sheets (a set's member records; for a sheet in a set, the set's sheets) · set (the
   *  sheet's set record) · setMissing (the sheet's set is not loaded, so it cannot be released alone). Records are read as laserSheet
   *  and laserGroup read them, so ready is exactly the gate's answer. */
  // ctx.lookup: a names() result, or a function giving one (built once by the caller and only when a name is needed)
  const wrap=ctx=>{const get=()=>typeof ctx.lookup==='function'?ctx.lookup():ctx.lookup;return ctx.lookup?{order:id=>get().order(id),charm:id=>get().charm(id)}:names(ctx);};
  function explain(subject,ctx={}){
    const s=subject || {},N=wrap(ctx),kind=ctx.kind || (s.kind==='set' || (Array.isArray(s.sheetIds) && !s.poolIds && !s.id && !s.sheetId)?'set':'sheet');
    if(kind==='set')return explainSet(s,ctx,N);
    const e=sheetSteps(s,N),done=+s.laserDoneAt>0;
    let ready=e.r.included && (e.again || e.r.ready),laserWords='Starts once the steps before it are done.',laserShort='',laserItems=[];
    // a sheet in a set is cut with the whole set (canCut): its mates, or its set not being loaded, hold it
    if(ready && !done && s.setId && !s.draft && s.solidIncluded!==false){
      if(ctx.set){
        const g=explainSet(ctx.set,{...ctx,sheets:[...(ctx.sheets || []).filter(m=>(m.id || m.sheetId)!==e.id),s]},N);
        ready=g.ready;
        if(!ready){
          laserItems=g.steps.filter(t=>GATED.includes(t.key)).flatMap(t=>t.items.filter(i=>i.kind==='sheet' && i.id!==e.id)).filter((i,n,a)=>a.findIndex(j=>j.id===i.id)===n);
          laserWords=`${setName(ctx.set)} is cut together, so every sheet of it must be ready first.`;
          laserShort=`This sheet is done; ${setName(ctx.set)} is cut together and still waits for ${laserItems.slice(0,3).map(i=>`${i.label} (${lower(i.why)})`).join(', ') || 'its other sheets'}`;
        }
      }else if(ctx.setMissing){ready=false;laserWords=laserShort='The set this sheet belongs to has not been loaded yet, so it cannot be released alone.';}
    }
    return build('sheet',e.id,e.label,Object.fromEntries(GATED.map(k=>[k,{ok:!!e.ok[k],hard:!!e.hard[k],items:e.items[k],detail:e.detail[k],short:e.short[k]}])),ready,done,laserWords,laserShort,laserItems);
  }
  function explainSet(st,ctx,N){
    const id=st.setId || st.id || '',label=setName(st),raw=[...new Map((ctx.sheets || st.sheets || []).map(x=>[x.id || x.sheetId,x])).values()],live=raw.filter(x=>!x.archived);
    const expected=[...new Set(st.sheetIds || live.map(x=>x.id || x.sheetId))],gone=expected.filter(i=>!live.some(x=>(x.id || x.sheetId)===i));
    const parts=live.map(m=>sheetSteps(m,N)),single=parts.length===1 && !gone.length,ready=laserGroup(st,raw).ready,done=+st.laserDoneAt>0;
    const x={},every=parts.length+gone.length;
    for(const k of GATED){
      const behind=parts.filter(p=>!p.ok[k]),lost=k==='nesting'?gone.length:0,n=behind.length+lost;
      let items;
      if(single)items=parts[0].items[k];
      else{
        items=[];
        for(const i of k==='nesting'?gone:[]){const a=raw.find(y=>(y.id || y.sheetId)===i);items.push({kind:'sheet',id:i,label:a?sheetLabel(a):'A sheet of this set',why:a?.archived?'It was removed (archived) but is still listed in this set':'It is listed in this set but cannot be found, so the set is incomplete'});}
        for(const p of behind)items.push({kind:'sheet',id:p.id,label:p.label,why:p.detail[k].replace(/[.\s]+$/,'')});
        if(k==='orders'){const seen=new Set();for(const p of behind)for(const i of p.items.orders)if(i.kind==='order' && !seen.has(i.id)){seen.add(i.id);items.push(i);}}
      }
      x[k]={ok:!n,hard:lost>0 || parts.some(p=>p.hard[k]),items,
        detail:single?parts[0].detail[k]:!n?`All ${count(every,'sheet')} are through this step.`:`${n} of ${count(every,'sheet')} ${n===1?'is':'are'} not through this step.`,
        short:single?parts[0].short[k]:`${behind.map(p=>p.label).concat(Array(lost).fill('a missing sheet')).slice(0,3).join(', ')} ${n===1?'is':'are'} not through ${stepName(k)}`};
    }
    const laserWords=gone.length?`${count(gone.length,'sheet')} of ${label} cannot be found, so the set cannot be cut yet.`:`${label} is cut together, so every sheet of it must be ready first.`;
    const e=build('set',id,label,x,ready,done,laserWords,laserWords);
    // several sheets: name the ones that hold the set back
    if(!ready && !done && !single){
      const holding=parts.filter(p=>!(p.r.included && (p.again || p.r.ready))),bits=holding.slice(0,3).map(p=>`${p.label} (${p.short[GATED.find(k=>!p.ok[k])] || 'not ready'})`);
      const lead=gone.length?`${count(gone.length,'sheet')} of this set cannot be found${holding.length?`, and ${count(holding.length,'sheet')} ${holding.length===1?'is':'are'} not ready`:''}`:holding.length?`${holding.length} of ${parts.length} sheets ${holding.length===1?'is':'are'} not ready: ${bits.join(', ')}${holding.length>3?`, and ${holding.length-3} more`:''}`:'';
      if(lead)e.nextText=sentence(lead);
    }
    // the principle first: a set without a completed GF sheet and a completed SS sheet cannot go on, whatever its sheets have done
    const rules=setRules(st,live);
    if(!done && rules.applies && !rules.ok){e.nextText=sentence(rules.line);e.rules=rules;}
    return e;
  }
  return {idsOf,orderIds,decisions,held,overridden,overrideSplit,waitingPieces,lineMissing,isHand,handOf,setRules,sheet,set,cutBefore,completedBefore,laserSheet,laserGroup,setGate,approveBlock,softGap,softNote,setOf,orderReports,forSheet,pieces,issues,copyIds,orderBlockers,blockText,reviewReport,reviewHolds,filed,processStamps,STEP_LOG,STEPS_FROM,stepFacts,stepStamps,stepsRecord,stepTimes,seal,counter,explain,lookup:names,STEPS:STEPS.map(([key,label])=>({key,label})),stepKey,sheetLabel};
});
