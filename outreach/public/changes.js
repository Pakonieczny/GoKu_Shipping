// Word-level changes, preserving whitespace. Keep large revisions bounded.
function diffWords(before,after){
 const split=s=>String(s||'').match(/\s+|[\p{L}\p{M}\p{N}_]+|[^\s]/gu)||[]
 const a=split(before),b=split(after),out=[]
 function add(kind,t){
  if(!t)return
  if(out.at(-1)?.kind===kind)out.at(-1).text+=t
  else out.push({kind,text:t})
 }
 let lo=0,x=a.length,y=b.length
 while(lo<x&&lo<y&&a[lo]===b[lo])lo++
 while(x>lo&&y>lo&&a[x-1]===b[y-1]){x--;y--}
 add('',a.slice(0,lo).join(''))
 if((x-lo+1)*(y-lo+1)>750000){
  add('del',a.slice(lo,x).join(''));add('ins',b.slice(lo,y).join(''))
 }else{
  const len=y-lo+1,m=new Uint32Array((x-lo+1)*len)
  for(let i=x-1;i>=lo;i--)for(let j=y-1;j>=lo;j--){
   const k=(i-lo)*len+j-lo
   m[k]=a[i]===b[j]?m[k+len+1]+1:Math.max(m[k+len],m[k+1])
  }
  let i=lo,j=lo
  while(i<x||j<y){
   const k=(i-lo)*len+j-lo
   if(i<x&&j<y&&a[i]===b[j]){add('',a[i]);i++;j++}
   else if(j>=y||(i<x&&m[k+len]>=m[k+1]))add('del',a[i++])
   else add('ins',b[j++])
  }
 }
 add('',a.slice(x).join(''))
 return out
}
function showDiff(previous,current){
 return diffWords(previous,current).map(x=>x.kind?'<'+x.kind+'>'+esc(x.text)+'</'+x.kind+'>':esc(x.text)).join('')
}
const writerClass=name=>name==='Paul'?'paul':name==='Mark'?'mark':''
const isRevision=e=>e?.kind==='edit'&&writerClass(e.actor)&&e.previous&&e.current
const sameDraft=(a,b)=>['body','subject'].every(key=>(a[key]||'')===(b[key]||''))
// Project only the old typed sign-off for comparisons. Leave the audit log intact.
function withoutTypedSignature(snapshot){
 const body=snapshot.body.replace(/\n\n(?:Best regards,\n)?[^\n]+(?:\n|, )Co-founder, 1PromptGames\s*$/, '\n\nKind regards,')
 return {...snapshot,body}
}
// Gmail adds the sender's signature after the mailto body.
function composeText(t){
 const links=new Set(Object.values(t.links||{}).filter(u=>url(u)&&!t.body.includes(u)))
 const closing=t.body.match(/\n\n(Kind regards,)\s*$/i)
 const body=closing?t.body.slice(0,closing.index):t.body
 return [body,...links,t.footer,closing?.[1]].filter(Boolean).join('\n\n')
}
// Stop at a fresh outbound draft or a missing snapshot. Earlier versions stay in history.
function draftRevisions(t,log=events(t.id)){
 if(t.cleanView)return []
 const chain=[]
 let expected=t
 for(const e of log){
  if(['draft','received','new'].includes(e.kind))break
  if(e.kind!=='edit')continue
  if(!isRevision(e))break
  const step=e.seq<=t.signoffThrough?{...e,previous:withoutTypedSignature(e.previous),current:withoutTypedSignature(e.current)}:e
  if(!sameDraft(step.current,expected))break
  chain.push(step)
  expected=step.previous
 }
 return chain
}
// Preserve the author of unchanged words through later saves. Deleted original
// words stay visible. Superseded insertions are kept only in their own revision.
function trackedParts(revisions,field){
 if(!revisions.length)return []
 let parts=[{text:revisions.at(-1).previous[field]||'',kind:''}]
 for(const r of [...revisions].reverse()){
  const before=r.previous[field]||'',after=r.current[field]||''
  if(before===after)continue
  const out=[]
  function push(kind,text,actor,seq){
   if(!text)return
   const last=out.at(-1)
   if(last&&last.kind===kind&&last.seq===seq)last.text+=text
   else out.push({kind,text,actor,seq})
  }
  let i=0,offset=0
  function carry(){
   while(parts[i]?.kind==='del')out.push({...parts[i++]})
  }
  for(const piece of diffWords(before,after)){
   carry()
   if(piece.kind==='ins'){
    push('ins',piece.text,r.actor,r.seq)
    continue
   }
   let left=piece.text.length
   while(left){
    carry()
    const p=parts[i],n=Math.min(left,p.text.length-offset)
    const text=p.text.slice(offset,offset+n)
    if(!piece.kind)push(p.kind,text,p.actor,p.seq)
    else if(!p.kind)push('del',text,r.actor,r.seq)
    left-=n
    offset+=n
    if(offset===p.text.length){i++;offset=0}
   }
  }
  carry()
  parts=out
 }
 return parts
}
function markedText(parts,links){
 return parts.map(p=>{
  const html=p.kind==='del'?esc(p.text):linkedText(p.text,links)
  if(!p.kind)return html
  const label=p.actor+(p.kind==='ins'?' added':' removed')
  return '<'+p.kind+' class="'+writerClass(p.actor)+'" data-revision="'+p.seq+'" title="'+label+'" aria-label="'+label+'">'+html+'</'+p.kind+'>'
 }).join('')
}
function trackedMessage(t,revisions){
 const subject=markedText(trackedParts(revisions,'subject'),[])
 const body=markedText(trackedParts(revisions,'body'),Object.entries(t.links||{}).filter(([s,u])=>s&&url(u)))
 return '<div class="tracked">'+(subject?'<h3 class="subject">'+subject+'</h3>':'')+'<div class="message">'+body+'</div>'+
  (t.footer?'<div class="mailfooter">'+esc(t.footer)+'</div>':'')+'</div>'
}
function writerLabel(actor){
 return '<span class="writer '+writerClass(actor)+'">'+esc(actor)+'</span>'
}
function rowChanges(t){
 const latest=draftRevisions(t)[0]
 if(!latest)return ''
 return '<span class="row-edit '+writerClass(latest.actor)+'">'+writerLabel(latest.actor)+' edited · '+dateTime(latest.at,true)+'</span>'
}
function revisionList(revisions){
 return revisions.map(r=>{
  const subject=r.previous.subject!==r.current.subject?'<div class="revSubject">'+showDiff(r.previous.subject,r.current.subject)+'</div>':''
  const body=r.previous.body!==r.current.body?showDiff(r.previous.body,r.current.body):''
  return '<details data-log="'+r.seq+'" class="revision '+writerClass(r.actor)+'"><summary>'+writerLabel(r.actor)+timestamp(r.at)+'</summary><div class="revisionContent">'+subject+body+'</div></details>'
 }).join('')
}
function versionHistory(t){
 const count=events(t.id).filter(isRevision).length
 return count?'<details class="versions"><summary>Version history · '+count+'</summary><div class="entries"></div></details>':''
}
function historyPanel(t){
 const history=versionHistory(t)
 if(!history)return msgHtml(t)
 const revisions=draftRevisions(t)
 if(!revisions.length)return msgHtml(t)+history
 const writers=[...new Set(revisions.map(e=>e.actor))]
 const bar='<div class="changebar"><div class="switcher" role="group" aria-label="Draft view">'+
  '<button data-act="changes" aria-pressed="true">Changes</button>'+
  '<button data-act="text" aria-pressed="false">Final version</button></div>'+
  '<div class="writers">'+writers.map(actor=>{
   const e=revisions.find(r=>r.actor===actor)
   const label='Jump to '+actor+'’s edits'
   return '<button data-act="jump" data-writer="'+actor+'" aria-label="'+label+'" title="'+label+' · '+dateTime(e.at)+'">'+writerLabel(actor)+icon('next')+'</button>'
  }).join('')+'</div></div>'
 return bar+'<div id="changes">'+trackedMessage(t,revisions)+'</div><div id="cleanText" hidden>'+msgHtml(t)+'</div>'+history
}
function showChanges(changes){
 if(!$('#changes'))return
 $('#changes').hidden=!changes
 $('#cleanText').hidden=changes
 for(const b of reading.querySelectorAll('.switcher button'))b.setAttribute('aria-pressed',String(b.dataset.act===(changes?'changes':'text')))
 if(!changes&&$('.versions'))$('.versions').open=false
}
function loadVersions(t){
 const entries=$('.entries')
 if(entries&&!entries.children.length)entries.innerHTML=revisionList(events(t.id).filter(isRevision))
}
function jumpToEdit(t,actor,seq){
 if(t.cleanView)return
 const edits=events(t.id).filter(e=>isRevision(e)&&e.actor===actor)
 const wanted=seq||edits[0]?.seq
 if(!wanted)return
 showChanges(true)
 const versions=$('.versions')
 const marks=[...reading.querySelectorAll('#changes [data-revision]')].filter(el=>el.classList.contains(writerClass(actor)))
 let target=marks.find(m=>m.dataset.revision===String(wanted))
 if(!seq&&marks.length&&target){
  const previous=marks.findIndex(m=>m.hasAttribute('data-jump'))
  if(previous!==-1)target=marks[(previous+1)%marks.length]
 }
 for(const el of reading.querySelectorAll('[data-jump]'))el.removeAttribute('data-jump')
 if(versions&&(!target||(seq&&draftRevisions(t)[0]?.seq!==seq))){
  loadVersions(t)
  versions.open=true
  const item=$('[data-log="'+wanted+'"]')
  if(!item)return
  item.open=true
  target=item.querySelector('ins,del')||item
 }
 if(!target)return
 target.dataset.jump=''
 const scroller=$('#scroll'),bar=$('.changebar'),body=$('#changes')
 if(!scroller||!scroller.clientHeight)return
 const top=scroller.getBoundingClientRect().top
 const rect=target.getClientRects()[0]||target.getBoundingClientRect()
 const height=bar?.offsetHeight||0
 // Keep the toolbar and subject fully visible if the change fits underneath.
 const start=body?.getBoundingClientRect().top-height-22
 const fits=body?.contains(target)&&rect.bottom-start<scroller.clientHeight-36
 scroller.scrollTop+=fits?start-top:rect.top-top-(scroller.clientHeight+height)/2
}
