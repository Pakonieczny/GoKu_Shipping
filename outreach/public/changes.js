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
function historyPanel(t){
 const revisions=events(t.id).filter(e=>e.kind==='edit'&&e.previous&&e.current&&e.actor)
 if(!revisions.length)return msgHtml(t)
 return '<div class="switcher"><button data-act="text" aria-pressed="true">Final version</button>'+
  '<button data-act="changes" aria-pressed="false">Changes <span>'+revisions.length+'</span></button></div>'+
  '<div id="cleanText">'+msgHtml(t)+'</div><div id="changes" hidden></div>'
}
function revisionList(t){
 return events(t.id).filter(e=>e.kind==='edit'&&e.previous&&e.current&&e.actor).map((r,i)=>{
  const subject=r.previous.subject!==r.current.subject?'<div class="revSubject">'+showDiff(r.previous.subject,r.current.subject)+'</div>':''
  return '<details class="revision '+(r.actor==='Paul'?'paul':'mark')+'"'+(i===0?' open':'')+'><summary><span>'+esc(r.actor)+'</span> '+timestamp(r.at)+'</summary><div class="revisionContent">'+subject+showDiff(r.previous.body,r.current.body)+'</div></details>'
 }).join('')
}
