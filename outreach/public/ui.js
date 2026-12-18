'use strict'
const $=s=>document.querySelector(s),app=$('#app'),rail=$('#rail'),rows=$('#rows'),reading=$('#reading'),nav=$('#nav')
const glyphs={
 Reddit:'<circle cx="12" cy="12" r="11" fill="currentColor" stroke="none"/><g stroke="white" stroke-width="1.1"><path d="M12 10l1.1-5 3.8.9"/><circle fill="white" cx="17.6" cy="6.1" r=".9"/><ellipse cx="12" cy="14" rx="7" ry="4.6" fill="white"/><circle cx="5.5" cy="12.3" r="1.6" fill="white"/><circle cx="18.5" cy="12.3" r="1.6" fill="white"/></g><g stroke="currentColor" stroke-width="1.3"><path d="M9.3 13h.1m5.2 0h.1" stroke-width="2.1"/><path d="M9.8 16q2.2 1.5 4.4 0"/></g>',
 Facebook:'<circle cx="12" cy="12" r="11" stroke="none" fill="currentColor"/><path stroke="none" fill="white" d="M10.3 22.9v-8.5H7.6V11h2.7V8.8c0-3.5 1.8-5 4.9-5 .9 0 1.9.2 2.2.3v3h-1.8c-1.3 0-1.7.8-1.7 1.9v2h3.3l-.5 3.4h-2.8v8.5q-1.8.3-3.6 0"/>',
 Discord:'<path stroke="none" fill="currentColor" fill-rule="evenodd" d="M7.9 3.9a19 19 0 0 0-4.6 1.5C1 9 .4 12.7.8 17.6a20 20 0 0 0 6.5 3.1L8.7 18l-2.3-1.2.6-.4q5 2.2 10 0l.6.4-2.3 1.2 1.4 2.7a20 20 0 0 0 6.5-3.1c.4-4.9-.2-8.6-2.5-12.2a19 19 0 0 0-4.6-1.5l-.9 1.8a20 20 0 0 0-6.4 0L7.9 3.9ZM6.3 12.6a2 2.3 0 1 0 4 0 2 2.3 0 1 0-4 0Zm7.4 0a2 2.3 0 1 0 4 0 2 2.3 0 1 0-4 0Z"/>',
 X:'<path d="M3.2 3h5l12.6 18h-5zM3.3 21l7.3-8.5M13.4 10 20 3" stroke-width="1.9"/>',
 Twitch:'<path fill="currentColor" fill-rule="evenodd" stroke="none" d="M4 2h18v13l-5.5 5.2H12L8 24v-3.8H2V6zm1.4 2.4v12.4h4.4v2.4l2.7-2.4h4l3-3V4.4zM10 7h2v6h-2zm5 0h2v6h-2z"/>',
 Shorts:'<rect x="3" y="3" width="18" height="18" rx="5"/><path d="M4 8h16m-12-5 3.5 5m2-5L17 8"/><path fill="currentColor" stroke="none" d="m10 11 5.6 3.2-5.6 3.2z"/>',
 Pages:'<rect x="3" y="3" width="18" height="18" rx="3"/><path d="M3 8h18M7 12h10M7 16h7"/>',
 ProductHunt:'<circle fill="currentColor" stroke="none" cx="12" cy="12" r="11"/><path d="M9.5 17.6V6.4H13a3.5 3.5 0 0 1 0 7H9.5" stroke="white" stroke-width="2.6"/>',

 review:'<rect x="3" y="5" width="18" height="15" rx="3"/><path d="m4 7 7 5a2 2 0 0 0 2 0l7-5"/>',
 approved:'<circle cx="12" cy="12" r="9"/><path d="m8 12 3 3 5-6"/>',
 sent:'<path d="m21 3-7 18-4-7-7-4zM10 14 21 3"/>',
 received:'<path d="m10 5-7 6 7 6v-4c5 0 9 .8 11 6 0-8-3-11-11-11z"/>',
 held:'<circle cx="12" cy="12" r="9"/><path d="M10 9v6m4-6v6"/>',
 updates:'<path d="M3 10a9 9 0 1 1 1 7M3 4v6h6m3-3v5l3 2"/>',
 YouTube:'<path fill="currentColor" stroke="none" d="M2 6c.5-1.8 2.3-2 10-2s9.5.2 10 2c1 3 1 9 0 12-.5 1.8-2.3 2-10 2s-9.5-.2-10-2C1 15 1 9 2 6Z"/><path fill="white" stroke="none" d="M10 8.4 16 12l-6 3.6z"/>',
 Forums:'<path d="M15 11a3 3 0 0 1-3 3H8l-4 3v-4a3 3 0 0 1-2-3V6a3 3 0 0 1 3-3h7a3 3 0 0 1 3 3z"/><path d="M18 8h1a3 3 0 0 1 3 3v9l-4-3h-6"/>',
 Press:'<rect x="3" y="4" width="15" height="16" rx="2"/><path d="M18 8h3v10a2 2 0 0 1-2 2h-5M7 8h7M7 12h7M7 16h3"/>',
 Social:'<circle cx="6" cy="12" r="3"/><circle cx="18" cy="5" r="3"/><circle cx="18" cy="19" r="3"/><path d="m8.5 10.5 7-4m-7 7 7 4"/>',
 find:'<circle cx="10.5" cy="10.5" r="7"/><path d="m16 16 5 5"/>',
 ext:'<path d="M14 4h6v6m0-6L10 14m0-9H6a2 2 0 0 0-2 2v11a2 2 0 0 0 2 2h11a2 2 0 0 0 2-2v-4"/>',
 menu:'<path d="M3 6h18M3 12h18M3 18h18"/>',close:'<path d="m6 6 12 12M18 6 6 18"/>',
 back:'<path d="m11 5-7 7 7 7m-7-7h16"/>',
 prev:'<path d="m6 15 6-6 6 6"/>',next:'<path d="m6 9 6 6 6-6"/>',
 check:'<path d="m5 12 4 4L19 6" stroke-width="2.2"/>',
 edit:'<path d="m4 16 12-12a2.1 2.1 0 0 1 3 0l1 1a2.1 2.1 0 0 1 0 3L8 20l-5 1zM14 6l4 4"/>',
 star:'<path d="M12 2.5 15 9l7 .8-5 5 1.3 7-6.3-3.6-6.3 3.6L7 15 2 9.8 9 9Z"/>',
 flag:'<path d="M5 21V4c5-4 9 4 15 0v10c-6 4-10-4-15 0"/>',
 undo:'<path d="m8 5-5 5 5 5M3 10h12a5 5 0 1 1 0 10h-2"/>',
 play:'<path d="m7 4 13 8-13 8z"/>'
}
function icon(n){return '<svg aria-hidden="true" class="'+('ico brand-'+n)+'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="1.7">'+glyphs[n]+'</svg>'}
function esc(s){return String(s??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'",'&#39;')}
function url(u){try{const a=new URL(u);return a.protocol==='https:'&&!a.username?a.href:''}catch{return ''}}
function link(s,u,cls='source'){return url(u)?'<a class="'+cls+'" target="_blank" rel="noopener noreferrer" href="'+esc(url(u))+'">'+esc(s)+(cls?icon('ext'):'')+'</a>':'<span class="minor">'+esc(s)+'</span>'}
function dateTime(t,short=false){
 const at=new Date(t),today=new Date(),same=today.toDateString()===at.toDateString()
 const date=at.toLocaleDateString('en-US',{month:'short',day:'numeric',year:at.getFullYear()!==today.getFullYear()?'numeric':undefined})
 const time=at.toLocaleTimeString('en-US',{hour:'numeric',minute:'2-digit'})
 return short?(same?time:date):(same?'Today':date)+' · '+time
}
function timestamp(t){return '<time datetime="'+esc(t)+'" title="'+esc(new Date(t).toString())+'">'+dateTime(t)+'</time>'}
const boxes={received:'Replies',review:'To review',approved:'Approved',sent:'Sent',held:'On hold',updates:'Updates'}
const groups={
 YouTube:'YouTube',Reddit:'Reddit',Facebook:'Facebook groups',Discord:'Discord',X:'X',Twitch:'Twitch',
 Forums:'Other forums',Press:'Press & blogs',Shorts:'Short video',Pages:'Page posts',ProductHunt:'Product Hunt'
}
const names={...boxes,...groups}
const channels=Object.keys(groups)
const hashes={Facebook:'facebook-groups',Shorts:'short-video',Pages:'page-posts',ProductHunt:'product-hunt',received:'replies',held:'on-hold'}
const slug=k=>hashes[k]||k.toLowerCase()
const routeView=()=>Object.keys(names).find(k=>slug(k)===location.hash.slice(1).toLowerCase())||'review'
const states={skipped:'Skip',review:'Needs review',approved:'Approved',sent:'Sent',received:'Received',held:'On hold'}
const descriptions={review:'Drafts and suggested replies will appear here.',approved:'Messages you approve will wait here until a send is confirmed.',sent:'Confirmed messages will appear here with their send times.',received:'When replies come in, you’ll see the conversation and any suggested response here.',held:'Drafts waiting on a decision or a contact will appear here.',updates:'Outreach updates will appear here.'}
const types={YouTube:'Creator invitation',Forums:'Forum reply',Facebook:'Group reply',Reddit:'Subreddit reply',Discord:'Server outreach',X:'Post',Twitch:'Creator invitation',Press:'Editorial pitch',Shorts:'Video script',Pages:'Launch post',ProductHunt:'Product listing'}
// A view is a filter on the original thread. It never copies a draft or changes an approval.
function channel(t){
 const p=(t.platform||'').trim().toLowerCase()
 let host='',path=''
 if(url(t.destination)){const u=new URL(t.destination);host=u.hostname.toLowerCase();path=u.pathname}
 const domain=d=>host===d||host.endsWith('.'+d)
 if(t.group==='YouTube')return 'YouTube'
 if(t.group==='Press')return 'Press'
 if(domain('facebook.com')&&path.startsWith('/groups/'))return 'Facebook'
 if(domain('reddit.com')||p.includes('reddit'))return 'Reddit'
 if(domain('discord.gg')||domain('discord.com')||p.includes('discord'))return 'Discord'
 if(domain('x.com')||domain('twitter.com')||/^x(\b|$)/.test(p)||p==='twitter')return 'X'
 if(domain('twitch.tv')||p.includes('twitch'))return 'Twitch'
 if(domain('producthunt.com')||p==='product hunt')return 'ProductHunt'
 if(p.includes('facebook')&&(t.group==='Forums'||p.includes('group')))return 'Facebook'
 if(/tiktok|shorts|reels/.test(p))return 'Shorts'
 if(t.group==='Forums')return 'Forums'
 if(p==='youtube')return 'YouTube'
 return 'Pages'
}
const routeLabels={Facebook:'Open group thread',Reddit:'Open Reddit thread',Discord:'Open server invitation',X:'Open on X',Forums:'Open thread'}
const shared={
 S4:['Short video script','TikTok, Shorts and Reels'],
 S5:['X, Threads and Bluesky','Post for our accounts'],
 S6:['Facebook, LinkedIn and our blog','Post for our pages']
}
function typeOf(t){
 if(t.replyTo)return 'Conversation'
 if(t.draftLabel)return t.draftLabel
 if(t.id==='F6')return 'New topic'
 if(t.id==='S1')return 'Moderator inquiry'
 if(t.id==='S2')return 'Our server'
 if(t.id==='S5'&&!t.destination)return 'Post draft'
 if(t.group==='Press')return t.label
 return types[channel(t)]||t.label
}
function section(t){
 const ch=channel(t)
 if(t.state==='skipped')return 'Skip'
 if(t.sectionLabel)return t.sectionLabel
 if(ch==='Forums')return t.platform
 if(ch==='Discord')return t.id==='S2'?'Our server':'Community servers'
 if(ch==='Facebook')return 'Group conversations'
 if(ch==='Reddit')return 'Subreddit conversations'
 if(ch==='X')return t.group==='Forums'||t.destination?.includes('/communities/')?'Community conversations':'Our posts'
 if(ch==='YouTube'||ch==='Press')return 'Ranked by fit'
 return ''
}
function subtitle(t){
 if(t.assessment?.subscribers)return compactCount(t.assessment.subscribers)+' subs · '+compactCount(t.assessment.average)+' avg views'
 if(t.draftLabel)return t.title||t.label
 if(t.group==='Forums')return t.title||t.topic||t.label
 if(shared[t.id]&&!t.destination)return shared[t.id][1]
 if(t.id==='S1')return 'Moderator inquiry'
 return t.label
}
const leads={
 Discord:[
  ['MasteringAI','AI Game Dev','https://www.masteringai.io/ai-game-dev'],
  ['KilnGuild','Game feedback','https://kilnguild.com/'],
  ['Web Game Dev','Browser game development','https://www.webgamedev.com/'],
  ['Gamedev.js','Web game community','https://gamedevjs.com/community/']
 ],
 X:[['AI Game Dev','AI tools, game projects and feedback','https://x.com/i/communities/1604583065824763904'],['Vibe Coding','Community for r/vibecoding review','https://x.com/i/communities/1898129646782497027']],
 Reddit:[['r/vibecoding','Tool introductions require moderator approval via X','https://www.reddit.com/r/vibecoding/about/']]
}
function communityLinks(){
 const extras=(leads[view]||[]).filter(([name,desc,u])=>!store.threads.some(t=>channel(t)===view&&(t.destination===u||t.name===name))&&(!search||(name+' '+desc).toLowerCase().includes(search)))
 if(!extras.length)return ''
 return '<section class="leads"><div class="groupname">'+(view==='X'?'Joined communities':'Communities to check')+'</div>'+extras.map(([name,desc,href])=>'<a class="candidate" href="'+esc(href)+'" target="_blank" rel="noopener noreferrer"><span><strong>'+esc(name)+'</strong><small>'+esc(desc)+'</small></span>'+icon('ext')+'</a>').join('')+'</section>'
}

const hues={'01':0,'04':1,'12':2,'15':3,'02':4,'03':1,'05':6,'06':5,'07':3,'08':7,'09':2,'10':0,'11':5,'13':1,'14':3,'16':4,'F2':1,'F5':3,'S1':0}
const initials={'01':'SA','02':'T','04':'HW','12':'W','13':'UA','09':'GS','F2':'C','F4':'H5','F5':'GD','F6':'GD','P1':'GJ','P2':'GW','S4':'TT','S5':'X','S6':'FB'}
function avatar(t){
 const txt=initials[t.id]||(t.name.startsWith('@')?t.name.slice(1,3):t.name.split(/\s+/).slice(0,2).map(v=>v[0]).join('')).toUpperCase()
 return '<span aria-hidden="true" class="avatar av'+(hues[t.id]??(t.priority%8))+'">'+esc(txt)+'</span>'
}
let cleanEdition=new URLSearchParams(location.search).get('version')==='2'
function hasSecond(t){
 return t?.second&&!t.stop&&!t.replyTo&&!t.lastSent&&!t.lastReceived&&['review','held'].includes(t.state)
}
function displayed(t){
 if(!t)return t
 if(t.originalCopy&&t.state==='approved')return {...t,cleanView:true}
 if(!cleanEdition||!hasSecond(t))return t
 const {body,subject,links,title,topic,why}=t.second
 return {...t,body,subject,links,title,topic,why,cleanView:true}
}
function editionPicker(t){
 if(!hasSecond(t))return ''
 return '<div class="edition" role="group" aria-label="Draft version">'+
  '<button data-act="first" aria-pressed="'+(!t.cleanView)+'">Original</button>'+
  '<button data-act="second" aria-pressed="'+!!t.cleanView+'">Version 2 · Clean</button></div>'
}
const byid=id=>displayed(store.threads.find(t=>t.id===id)),events=id=>store.events.filter(e=>e.id===id)
let recentApproval=0
let store=null,view=routeView(),sel=null,editing=null,search='',busy=false,timer=null,disconnected=false
let syncing=false,editingLatest=null
const initialThread=new URLSearchParams(location.search).get('thread')
const narrow=()=>matchMedia('(max-width:775px)').matches
const titles={editSecond:'Version 2 saved',prepare:'Opened for sending',cancel:'Returned to approved',approve:'Draft approved',undo:'Approval withdrawn',edit:'Draft saved',hold:'Put on hold',resume:'Returned to review',new:'New conversation',block:'On hold',draft:'New draft',received:'Reply received',sent:'Message sent'}
function title(e){return e.title||(e.actor?e.actor+' · ':'')+(titles[e.kind]||'Update')}
function pickList(v){
 if(v==='updates')return store.events
 let list=store.threads.map(displayed).filter(t=>v==='received'?t.lastReceived:v==='sent'?t.lastSent:channels.includes(v)?channel(t)===v:t.state===v)
 const rec=t=>pendingReply(t)?1:0
 if(v==='received'||v==='sent'){
   const k=v==='sent'?'lastSent':'lastReceived'
   list.sort((a,b)=>(v==='received'?rec(b)-rec(a):0)||b[k].localeCompare(a[k]))
 }else if(v==='YouTube'||v==='Press'){
   list.sort((a,b)=>(b.assessment?.score??-1)-(a.assessment?.score??-1)||a.priority-b.priority)
 }else if(['Forums','Discord','X','Facebook'].includes(v)){
   const order=['Group conversations','Community conversations','Public topic summaries','New group posts','Community posts','Community servers','Moderator inquiries','Our server','Our posts','Skip']
   list.sort((a,b)=>order.indexOf(section(a))-order.indexOf(section(b))||section(a).localeCompare(section(b))||a.priority-b.priority)
 }else if(v==='held'||v==='review'){
   const rank=t=>v==='review'&&rec(t)?-2:channels.indexOf(channel(t))
   list.sort((a,b)=>rank(a)-rank(b)||a.priority-b.priority)
 }else if(v==='approved')list.sort((a,b)=>events(b.id)[0].seq-events(a.id)[0].seq)
 else list.sort((a,b)=>rec(b)-rec(a)||a.priority-b.priority)
 return list
}
function list(){
 let l=pickList(view)
 if(!search)return l
 return l.filter(row=>{
  const t=view==='updates'?(byid(row.id)||{}):row
  return [t.name,t.title,t.topic,t.subject,t.group,t.audit,t.block,t.hint,t.id?names[channel(t)]:'',t.platform,t.label,t.channelname,t.assessment?.audience,t.assessment?.reason,t.destination,t.body,row.text,row.recommendation,view==='updates'?title(row):events(t.id).map(e=>e.text||e.author||'').join(' ')].join(' ').toLowerCase().includes(search)
 })
}
const idFor=t=>view==='updates'?String(t.seq):t.id
function current(){return view==='updates'?byid(store.events.find(e=>String(e.seq)===sel)?.id):byid(sel)}
function latestReply(t){
 return events(t.id).filter(e=>e.kind==='received').sort((a,b)=>b.at.localeCompare(a.at)||b.seq-a.seq)[0]
}
function pendingReply(t){return t.lastReceived&&['review','received'].includes(t.state)&&!t.stop}
function drawNav(){
 const tab=k=>{
  let count=k==='received'?store.threads.filter(pendingReply).length:pickList(k).length
  if(!count&&channels.includes(k)&&view!==k)return ''
  return '<button data-view="'+k+'" aria-label="'+names[k]+(k==='updates'?'':' ('+count+')')+'" class="'+(k===view?'chosen':'')+'" '+(k===view?'aria-current="page"':'')+'>'+icon(k)+names[k]+(k==='updates'?'':'<b>'+count+'</b>')+'</button>'
 }
 nav.innerHTML='<div class="navcap">Outreach</div>'+Object.keys(boxes).map(tab).join('')+'<div class="navbreak"></div><div class="navcap">Channels</div>'+channels.map(tab).join('')
 $('#heading').textContent=names[view]
 $('#replyShortcut')?.remove()
 if(view!=='received'&&store.threads.some(t=>t.lastReceived)){
  const shortcut=document.createElement('button')
  shortcut.id='replyShortcut'
  shortcut.className='mobile btn ghost'
  shortcut.textContent='Replies '+store.threads.filter(pendingReply).length
  shortcut.onclick=()=>{selectView('received');historyReplace(view)}
  $('#find').before(shortcut)
 }
}
function rowHtml(r){
 let act=view==='updates',t=act?byid(r.id):r,name=act?title(r):r.name
 let status='',when='',sub=act?t?.name||r.text:t.label
 if(!act){
   if(view==='Forums'&&t.name===t.platform&&t.channelname)name=t.channelname
   sub=subtitle(t)
   if(view==='sent'){when=r.lastSent;sub=names[channel(t)]+' · '+(t.title||t.subject||t.label)}
   else if(view==='received'){
    const incoming=latestReply(t)
    when=r.lastReceived
    sub=(url(t.destination)?names[channel(t)]:'Email')+' · '+(incoming?.author||t.name).split(' · ')[0]
    if(!pendingReply(t))sub+=' · '+states[t.state]
   }else if(view==='approved')when=events(t.id).find(e=>e.kind==='approve')?.at
   else if(channels.includes(view)&&t.state!=='review')status='<span class="row-flag '+(['skipped','held'].includes(t.state)?'idle':'success')+'">'+esc(t.state==='held'&&t.audit&&t.audit!=='Review'?t.audit:states[t.state])+'</span>'
   if(t.recommendation&&t.state==='review'&&view!=='sent'&&view!=='received'){status='<span title="Suggested reply" class="row-flag">'+icon('flag')+'</span>';if(view==='review')sub=t.recommendation}
   if(view==='approved')sub=names[channel(t)]+' · '+subtitle(t)
   if(!channels.includes(view)&&view!=='received'&&view!=='sent'&&view!=='approved'&&t.recommendation)sub=t.recommendation
 }else when=r.at
 const aid=idFor(r)
 if(t?.assessment&&t.state!=='skipped'&&!act&&(channels.includes(view)||view==='review'||view==='held')){
   const score=t.assessment.score
   status='<span class="fit-score" aria-label="Outreach fit '+esc(score)+' out of 10">'+esc(score)+'<small>/10</small></span>'+status
 }
 const heading=act&&isRevision(r)?writerLabel(r.actor)+' edited':esc(name)
 return '<button class="row" data-item="'+esc(aid)+'" aria-current="'+(sel===aid)+'">'+(t?avatar(t):'<span class="avatar">'+icon('updates')+'</span>')+'<span class="row-info"><span class="row-line"><span class="row-main">'+heading+'</span>'+(when?'<span class="row-time">'+dateTime(when,true)+'</span>':'')+status+'</span><span class="row-sub">'+esc(sub)+'</span>'+(!act&&view!=='received'&&!t.cleanView?rowChanges(t):'')+'</span></button>'
}
function drawList(keep){
 const ls=list()
 if(!ls.some(t=>idFor(t)===sel))sel=ls.length?idFor(ls[0]):null
 let last=''
 rows.innerHTML=ls.map(t=>{
  let group=''
  if(view==='review')group=t.lastReceived?'Suggested replies':names[channel(t)]
  if(view==='held')group=names[channel(t)]
  if(channels.includes(view))group=section(t)
  if(view==='received'&&!search)group=pendingReply(t)?'Needs your review':'Other conversations'
  const head=group!==last?'<div class="groupname">'+esc(group)+'</div>':''
  last=group
  return head+rowHtml(t)
 }).join('')||'<div class="placeholder">'+(search?'No matching conversations.':descriptions[view]||'No conversations yet.')+'</div>'
 if(channels.includes(view))rows.insertAdjacentHTML('beforeend',communityLinks())
 if(!keep)rows.scrollTop=0
}
function linkedText(p,links){
  let s='',start=0
  for(;;){
   let i=-1,match
   for(const [k,v] of links){
    const pos=p.indexOf(k,start)
    if(pos!==-1&&(i===-1||pos<i)){i=pos;match=[k,v]}
   }
   if(i<0)break
   s+=esc(p.slice(start,i))+link(match[0],match[1],'')
   start=i+match[0].length
  }
  return s+esc(p.slice(start))
}
// One layout for the Gmail clipboard and the private review screen.
// Review uses same-origin images and CSS. Gmail needs HTTPS images and inline styles.
const sigAssets={games:'https://lh3.googleusercontent.com/d/1YfP9JEd-63C-0mx-_R7HbJ42XxOnNE8V',cherry:'https://cherry3d.com/brand/cherry-emblem.png'}
function signatureHtml(person,footer='',preview=false){
 const style=(key,css)=>preview?'class="pg-'+key+'"':'style="'+css+'"'
 const logo=(key,w,h,alt)=>'<img src="'+(preview?'/.netlify/functions/outreachDesk?asset='+key+'.png':sigAssets[key])+'" width="'+w+'" height="'+h+'" alt="'+alt+'" '+style('logo','display:block;border:0')+'>'
 const row=(key,css,text)=>'<tr><td '+style(key,css)+'>'+text+'</td></tr>'
 const company='Cherry Technologies Inc.',email='hello@1promptgames.com'
 const contact=style('contact','color:#344056;text-decoration:none')
 const home='<a href="https://1promptgames.com/" '+style('home','color:#171d30;text-decoration:none')+'>'
 const phone=person.phone?'<a href="tel:'+String(person.phone).replace(/[^+0-9]/g,'')+'" '+contact+'>'+esc(person.phone)+'</a><span '+style('dot','color:#9da5b3')+'>&nbsp;&nbsp;·&nbsp;&nbsp;</span>':''
 const table='<table cellpadding="0" cellspacing="0" border="0" role="presentation" '
 const notice='This email and any attachments are confidential and may be privileged. If you received it in error, please notify the sender and delete it.'
 const parts=footer.split(/\s+•\s+/)
 const extra=parts.length===3&&/^[\w.+-]+@[\w.-]+$/.test(parts[1])?esc(parts[0])+'<br><a href="mailto:'+esc(parts[1])+'" '+style('mail','color:#525e77;text-decoration:none')+'>'+esc(parts[1])+'</a>&nbsp; · &nbsp;'+esc(parts[2]):esc(footer)
 return table+style('signature','border-collapse:collapse;color:#171d30;width:330px;max-width:100%;font-family:Arial,sans-serif')+'><tbody>'+
 row('name','font-weight:bold;font-size:16px;line-height:21px;padding:19px 0 2px',esc(person.name))+
 row('role','font-size:13px;line-height:19px;color:#485263;padding:0 0 5px',esc(person.title)+'&nbsp; · &nbsp;'+company)+
 row('info','font-size:13px;line-height:20px;padding:0 0 13px',phone+'<a href="mailto:'+email+'" '+contact+'>'+email+'</a>')+
 row('brand','border-top:1px solid #dce0e8;padding:12px 0 0',table+style('logos','border-collapse:collapse')+'><tbody><tr>'+
 '<td '+style('mark','vertical-align:middle;padding:0 7px 0 0')+'>'+home+logo('games',50,20,'1PG')+'</a></td>'+
 '<td '+style('word','font-size:15px;line-height:20px;font-weight:bold;letter-spacing:-0.45px;vertical-align:middle;padding:0 13px 0 0;border-right:1px solid #dce0e8')+'>'+home+'1PromptGames</a></td>'+
 '<td '+style('by','font-size:11px;line-height:18px;vertical-align:middle;color:#687082;padding:0 5px 0 12px;white-space:nowrap')+'>Powered&nbsp;by</td>'+
 '<td '+style('emblem','vertical-align:middle;padding:0 4px 0 0')+'>'+logo('cherry',17,17,'')+'</td>'+
 '<td '+style('engine','font-weight:bold;font-size:13px;line-height:18px;vertical-align:middle;color:#242938')+'>Cherry</td></tr></tbody></table>')+
 row('notice','padding:14px 0 0;color:#737987;font-size:11px;line-height:15px',notice)+
 (footer?row('footer','padding:15px 0 0;color:#636b7c;font-size:11px;line-height:16px',extra):'')+'</tbody></table>'
}
function formattedLetter(t,preview=false){
 const links=Object.entries(t.links||{}).filter(([s,u])=>s&&url(u))
 const main=t.body.trimEnd().replace(/(?:^|\n+)(?:Kind|Best) regards,?$/i,'')
 const text=linkedText(main,links).replaceAll('\n','<br>')
 return '<div '+(preview?'class="pg-letter"':'style="font:13px/19.5px Arial,sans-serif;color:#222"')+'>'+text+'<br><br><br>Kind regards,</div>'+signatureHtml(t.mailStyle,t.footer,preview)
}
async function copyLetter(t,open){
 try{
  const html=formattedLetter(t)
  const box=document.createElement('div')
  box.innerHTML=html.replace(/<img [^>]*>/g,'').replaceAll('<br>','\n').replaceAll('</tr>','\n').replaceAll('</td>',' ')
  const plain=box.textContent+'\n'+[...new Set(Object.values(t.links||{}))].join('\n')
  const item=new ClipboardItem({'text/html':new Blob([html],{type:'text/html'}),'text/plain':new Blob([plain],{type:'text/plain'})})
  await navigator.clipboard.write([item])
  if(open)location.href='mailto:'+encodeURIComponent(t.destination).replace('%40','@')+'?subject='+encodeURIComponent(t.subject)
  say('Copied. Select the entire Gmail message body and paste once, replacing the automatic signature.')
 }catch{say('Copy failed. Allow clipboard access and use Copy email again.')}
}
function msgHtml(t){
 if(t.mailStyle&&t.footer&&!url(t.destination))return (t.subject?'<h3 class="subject">'+esc(t.subject)+'</h3>':'')+formattedLetter(t,true)
 const links=Object.entries(t.links||{}).filter(([s,u])=>s&&url(u))
 const para=p=>'<p>'+linkedText(p,links)+'</p>'
 return (t.subject?'<h3 class="subject">'+esc(t.subject)+'</h3>':'')+'<div class="message">'+(t.body||'').split(/\n\n/).map(para).join('')+'</div>'+(t.footer?'<div class="mailfooter">'+esc(t.footer)+'</div>':'')
}
function action(code,label,ico,cls=''){
 return '<button data-act="'+code+'" class="btn '+cls+'">'+(ico?icon(ico):'')+label+'</button>'
}
function author(){return store.role==='admin'?'Paul':'Mark'}
function buttons(t){
 const owner=store.role==='admin'
 let html=''
 if(!editing&&['received','sent'].includes(t.state)&&!t.stop&&!t.block&&(t.lastReceived||t.lastSent))
  return '<div class="action">'+action('reply','Reply','received','right primary')+'</div>'
 if(editing)html=action('cancel','Cancel','','ghost')+action('preview',t.cleanView?'Preview':'Preview changes','','')+action('save','Save draft','check','right primary')
 else if(t.state==='review'||(t.state==='held'&&!t.stop)){
  html=action('edit','Edit','edit')
  if(!owner)html+='<span class="spacer statusnote">Paul approves the final version</span>'
  else if(t.state==='review')html+=action('hold','Hold','held','ghost')+action('approve',t.replyTo?'Approve reply':t.cleanView?'Approve version 2':t.second?'Approve original':'Approve draft','check','right primary')
  else if(!t.block)html+=action('resume','Return to review','undo','right')
 }else if(t.state==='approved'){
  if(t.preparedBy===author()){
   if(t.mailStyle&&t.footer&&!url(t.destination))html=action('copyLetter','Copy email','','ghost')+'<span class="statusnote">In Gmail, select the whole message body and paste once.</span>'
   html+=action('release','Cancel','','ghost')+action('confirm','Confirm sent','check','right primary')
  }else{
   if(owner)html=action('undo','Undo approval','undo','ghost')
   if(t.preparedBy)html+='<span class="spacer statusnote">Open with '+esc(t.preparedBy)+'</span>'
   else html+=action('prepare',url(t.destination)||t.mailStyle?'Copy & open':'Open email','ext','right primary')
  }
 }
 return html?'<div class="action">'+html+'</div>':''
}
function compose(t){
 const original=latestReply(t)?.url||events(t.id).find(e=>e.kind==='sent'&&url(e.url))?.url
 if(url(original)){
  if(url(t.destination)&&new URL(original).hostname===new URL(t.destination).hostname){
   navigator.clipboard.writeText(composeText(t)).then(()=>say('Copied. Reply in the original thread.')).catch(()=>say('Copy the final version before posting.'))
   window.open(original,'_blank','noopener,noreferrer')
   return
  }
  if(t.mailStyle&&t.footer&&!url(t.destination)&&new URL(original).origin==='https://mail.google.com'){
   copyLetter(t,false)
   window.open(original,'_blank','noopener,noreferrer')
   return
  }
 }
 if(t.mailStyle&&t.footer&&!url(t.destination))return copyLetter(t,true)
 const text=composeText(t)
 if(url(t.destination)){
  navigator.clipboard.writeText(text).then(()=>say('Copied. Paste in the original conversation.')).catch(()=>say('Copy the final version before posting.'))
  window.open(url(t.destination),'_blank','noopener,noreferrer')
 }else{
  const recipient=encodeURIComponent(t.destination).replace('%40','@')
  location.href='mailto:'+recipient+'?subject='+encodeURIComponent(t.subject)+'&body='+encodeURIComponent(text.replace(/\n/g,'\r\n'))
 }
}
function context(h,s,cls=''){
 return s?'<div class="context '+cls+'"><h4>'+esc(h)+'</h4><p>'+esc(s)+'</p></div>':''
}
function threadHistory(t){
 const h=events(t.id).filter(e=>['sent','received'].includes(e.kind)).sort((a,b)=>a.at.localeCompare(b.at)||a.seq-b.seq)
 const items=h.map((e,i)=>{
  let incoming=e.kind==='received',body=incoming?'<div class="message inbound"><p>'+esc(e.text)+'</p></div>':msgHtml(e.snapshot)
  const head=incoming?'From '+e.author:'Sent by '+e.snapshot.sender
  let article='<div class="history-title"><span>'+esc(head)+'</span>'+timestamp(e.at)+'</div>'
  article+=body
  if(url(e.url))article+=link('Open original',e.url)
  return '<section class="history">'+article+'</section>'
 })
 const latest=items.pop()||''
 return latest+(items.length?'<details class="history"><summary>Earlier messages · '+items.length+'</summary>'+items.join('')+'</details>':'')
}
function route(t){
 if(t.destination?.includes('@')&&!url(t.destination))return link(t.destination,t.source)
 if(t.routeCaption&&url(t.destination||t.source)){
  const href=t.destination||t.source
  const src=url(t.source)&&href!==t.source?link(t.sourceCaption||'Source',t.source):''
  return '<div class="routes">'+link(t.routeCaption,href)+src+'</div>'
 }
 if(url(t.destination)){
  const ch=channel(t)
  const caption=t.id==='F6'?'Open announcements board':routeLabels[ch]||t.routeLabel||'Open destination'
  return link(caption,t.destination)
 }
 if(shared[t.id])return '<span class="minor">'+esc(shared[t.id][1])+'</span>'
 return '<span class="minor">'+esc(t.routeLabel||t.platform)+'</span>'
}
function compactCount(n){
 const unit=n>=1e6?1e6:1e3
 return Number((n/unit).toFixed(unit===1e6?2:1))+(unit===1e6?'M':'K')
}
function assessment(t){
 const data=t.assessment
 if(!data||t.state==='skipped')return ''
 const yt=!!data.subscribers
 const metric=(label,value)=>'<div><dt>'+esc(label)+'</dt><dd>'+esc(value)+'</dd></div>'
 const stats=yt?metric('Subscribers',compactCount(data.subscribers))+metric('Avg views / video','≈'+compactCount(data.average)):''
 const scores=['Audience','Demonstration','Participation','Reach'].map((name,i)=>name+' '+data.parts[i]+'/'+[4,3,2,1][i]).join(' · ')
 const d=new Date(data.asOf+'T12:00:00Z').toLocaleDateString('en-US',{month:'short',day:'numeric',year:'numeric',timeZone:'UTC'})
 const rubric='Fit reflects who would use the engine, whether they can see it in action and how easily they can play, build or give feedback. It does not predict a response.'
 let note=yt?'The 10 most recent public uploads on the Videos tab at least 7 days old, excluding Shorts, streams and members-only videos. The mean uses rounded lifetime views at the time of review. Audience interests are inferred from the content.':'Reach reflects the potential placement. A publication or directory earns 1 point, a group post or session ½, and an individual reply 0. Audience fit is an editorial judgment.'
 let sources=''
 if(yt){
   note+=' Median views were '+compactCount(data.median)+'. Reach earns 1 point from 100K median views, ½ from 25K and 0 below that.'
   const vids=data.videos.map((id,i)=>link(compactCount(data.views[i]),'https://www.youtube.com/watch?v='+id,'')).join(' · ')
   sources='<p>'+link('YouTube videos',t.profile.replace('/about','/videos'),'')+' · Newest to oldest · '+esc(data.ages)+'</p><p class="view-links">'+vids+'</p>'
 }
 const summary=yt?data.audience:t.cleanView&&t.why?t.why:data.reason
 const extra=yt?data.reason:data.audience
 return '<section class="fit" aria-label="Outreach research"><dl>'+metric('Outreach fit',data.score+'/10')+stats+'</dl><p>'+esc(summary)+'</p>'+
   '<details><summary>Why this score <span>· '+esc(d)+'</span></summary><p>'+esc(extra)+'</p><p class="parts">'+esc(scores)+'</p><p>'+esc(rubric)+' '+esc(note)+'</p>'+sources+'</details></section>'
}
function detail(t){
 const hasThread=t.lastReceived||t.lastSent
 const who='<div class="who">'+avatar(t)+'<div class="person"><h2>'+esc(t.name)+'</h2>'+route(t)+'</div><span class="badge '+t.state+'">'+esc(t.state==='held'&&t.audit&&t.audit!=='Review'?t.audit:states[t.state])+'</span></div>'
 let h=who+(!editing?editionPicker(t):'')+(!hasThread&&!editing?assessment(t):'')
 if((t.group==='Forums'||t.topic)&&!hasThread)h+='<div class="context"><h4>'+esc(t.title)+'</h4><p>'+esc(t.topic)+'</p>'+(t.cleanView&&t.assessment?'':'<p>'+esc(t.why)+'</p>')+'</div>'
 if(t.id==='S5'&&!t.destination&&!hasThread)h+=context('Our accounts','This draft can be used on X, Threads or Bluesky. No X conversation has been selected.')
 if(t.audit&&!hasThread){
   const l=t.state==='skipped'?'Why skip':t.block?'Reason for hold':'Posting rules'
   h+=context(l+' · Dec 17, 2026',t.block||t.hint,t.block?'hold':'')
   if(t.rules?.length)h+='<div class="routes">'+t.rules.map(([label,src])=>link(label,src)).join(' ')+'</div>'
 }else if(t.block||(!t.lastReceived&&t.hint))h+=context(t.block?'On hold':'Before sending',t.block||t.hint,t.block?'hold':'')
 if(hasThread)h+=threadHistory(t)
 if(t.recommendation&&!t.lastReceived)h+=context('Why reply',t.recommendation,'reason')
 if(pendingReply(t)&&t.recommendation)h+='<p class="minor">'+esc(t.recommendation)+'</p>'
 if(!['sent','received','skipped'].includes(t.state)&&!t.stop){
   if(editing){
    h+='<div id="incoming" role="status" hidden></div><div class="editor">'+(t.subject?'<label for="subject">Subject</label><input id="subject" maxlength="500" value="'+esc(t.subject)+'">':'')+'<label for="body">Message</label><textarea maxlength="40000" id="body">'+esc(t.body)+'</textarea>'+(t.footer?'<div class="mailfooter">'+esc(t.footer)+'</div>':'')+'</div><div id="preview" hidden></div>'
   }else{
    if(hasThread||t.group==='Forums'||t.draftLabel)h+='<div class="subhead">'+esc(hasThread?'Suggested reply':t.draftLabel||(t.id==='F6'?'Proposed post':'Suggested reply'))+'</div>'
    h+=t.cleanView?msgHtml(t):historyPanel(t)
   }
 }
 if(['sent','received','skipped'].includes(t.state)||t.stop)h+=versionHistory(t)
 if(t.state==='approved'&&!hasThread&&(t.second||t.originalCopy))h+='<div class="minor">'+(t.originalCopy?'Version 2':'Original')+'</div>'
 let approval=events(t.id).find(e=>e.kind==='approve')
 if(t.state==='approved'&&approval)h+='<div class="meta">'+icon('approved')+'Approved '+timestamp(approval.at)+'</div>'
 if(t.state==='approved'&&t.preparedBy===author())h+='<p class="sending-note">Finish sending in '+(url(t.destination)?'the original conversation':'your mail app using '+esc(t.sender))+'. Confirm only after it has been sent.</p>'
 if(t.group==='YouTube'&&!hasThread&&url(t.profile))h+='<div class="meta">From '+esc(t.sender)+' · '+link('View channel',t.profile,'')+'</div>'
 return h
}
function drawReading(){
 const ls=list(),idx=ls.findIndex(t=>idFor(t)===sel),t=current(),event=view==='updates'?ls[idx]:null
 const ctrl='<div class="pagectrl"><span class="position">'+(idx+1)+' of '+ls.length+'</span>'+['prev','next'].map((k,j)=>'<button class="iconbtn" data-act="'+k+'" aria-label="'+(j?'Next':'Previous')+' conversation" '+((j?idx===ls.length-1:idx===0)?'disabled':'')+'>'+icon(k)+'</button>').join('')+'</div>'
 const cat=event?'updates':t?channel(t):view
 let type=event?title(event):t?typeOf(t):''
 let h='<div class="readtop"><button class="iconbtn back" aria-label="Back to list" data-act="back">'+icon('back')+'</button><div class="crumb">'+icon(cat)+'<span>'+esc(cat==='Forums'&&t?t.platform:names[cat])+'</span>'+(type?'<i>/</i><span class="type">'+esc(type)+'</span>':'')+'</div>'+(idx>=0?ctrl:'')+'</div>'
 if(idx<0){
   const msg=search?'Try another search.':descriptions[view]||'There are no conversations here yet.'
   h+='<div class="empty"><span class="illustration">'+icon(view)+'</span><b>'+esc(search?'No matches':({sent:'Nothing sent yet',received:'No replies yet',approved:'No approved drafts',review:'All caught up',held:'Nothing on hold'}[view]||'No messages yet'))+'</b><p>'+esc(msg)+'</p></div>'
 }else{
   h+='<div class="scroll" id="scroll"><article class="paper">'
   if(event)h+='<div class="meta">'+timestamp(event.at)+(event.kind==='edit'&&!isRevision(event)?' · Earlier save. No author or text comparison was recorded.':'')+'</div><br>'
   if(t)h+=detail(editing?.newReply?editing:t)
   else if(event)h+='<h3 class="subject">'+esc(title(event))+'</h3><div class="message"><p>'+esc(event.text)+'</p></div>'
   h+='</article></div>'+(t?buttons(t):'')
 }
 reading.innerHTML=h
 if(editing)$('#body').focus()
 else if(t){
  const versions=$('.versions')
  if(versions)versions.ontoggle=()=>{if(versions.open)loadVersions(t)}
  if(isRevision(event))jumpToEdit(t,event.actor,event.seq)
  else if(t.state==='approved'||t.lastReceived)showChanges(false)
 }
}
function render(keep=false){drawNav();drawList(keep);drawReading()}
function move(id){
 if(!leave())return
 sel=id;app.classList.add('detail');drawList(true);drawReading()
 const b=rows.querySelector('[aria-current=true]');if(b&&!narrow())b.scrollIntoView({block:'nearest'})
}
function leave(){
 if(busy)return false
 if(editing&&($('#body').value!==editing.body||($('#subject')&&$('#subject').value!==editing.subject))&&!confirm('Discard your unsaved changes?'))return false
 editing=null;editingLatest=null;return true
}
function say(s,offer){
 clearTimeout(timer);let toast=$('#toast');toast.hidden=false;toast.textContent=s
 if(offer){
  let bt=document.createElement('button');bt.textContent='Undo';bt.onclick=()=>{toast.hidden=true;offer()};toast.append(bt)
 }
 timer=setTimeout(()=>toast.hidden=true,4500)
}
async function request(payload){
 const headers={'X-Outreach':'desk'}
 let target='/.netlify/functions/outreachDesk',opts={headers,cache:'no-store'}
 if(payload){opts.method='POST';opts.body=JSON.stringify(payload);headers['Content-Type']='application/json'}
 else if(store)target+='?since='+store.version+'&as='+store.role
 const res=await fetch(target,opts)
 if(res.status===401){exitDesk();return null}
 if(res.status===204)return null
 if(!res.ok){const data=await res.json().catch(()=>({}));throw Object.assign(Error(data.error||'Unable to update outreach.'),{status:res.status})}
 return res.json()
}
function draftInput(){
 return {subject:$('#subject')?.value||'',body:$('#body').value}
}
function previewDraft(){
 const panel=$('#preview'),show=panel.hidden
 $('.editor').hidden=show
 panel.hidden=!show
 $('[data-act=preview]').textContent=show?'Keep editing':editing.cleanView?'Preview':'Preview changes'
 if(!show){$('#body').focus();return}
 const current=draftInput()
 if(editing.cleanView){
  panel.innerHTML=msgHtml({...editing,...current})
  panel.scrollIntoView({block:'start'})
  return
 }
 const unsaved={actor:author(),seq:0,previous:editing,current}
 panel.innerHTML='<div class="previewTitle">'+writerLabel(author())+' · Unsaved preview</div>'+
  trackedMessage({...editing,...current},[unsaved,...draftRevisions(editing)])
 panel.scrollIntoView({block:'start'})
}
function newerDraft(latest){
 if(!editing||editingLatest?.rev===latest.rev)return
 editingLatest=latest
 const box=$('#incoming'),revs=draftRevisions(latest)
 const who=revs[0]?writerLabel(revs[0].actor)+' saved a newer draft.':'This conversation has changed.'
 const editable=['held','review'].includes(latest.state)&&!latest.stop&&!!latest.cleanView===!!editing.cleanView
 box.innerHTML='<strong>'+who+'</strong> Your unsaved text is still here.'+
  '<details><summary>Review latest version</summary>'+(revs.length?trackedMessage(latest,revs):msgHtml(latest))+
  '<div class="resolve">'+action('latest','Use latest')+(editable?action('keep','Continue with my text'):'')+'</div></details>'
 box.hidden=false
 $('[data-act=save]').textContent='Review update'
 box.scrollIntoView({block:'nearest'})
}
function reconcile(useLatest){
 if(!editingLatest)return
 if(useLatest){
  if(!leave())return
  render(true)
  return
 }
 // Continue only after an explicit comparison. Saving is still a separate action.
 if(!confirm('Keep your text in the editor? Your next save will replace the latest draft.'))return
 editing=editingLatest
 editingLatest=null
 $('#incoming').hidden=true
 $('[data-act=save]').textContent='Save draft'
 if(!$('#preview').hidden)previewDraft()
 $('#body').focus()
}
async function sync(){
 if(busy||syncing||document.hidden)return
 syncing=true
 try{
  const data=await request()
  $('#notice').hidden=true;disconnected=false
  if(data&&store&&store.role!==data.role){exitDesk();return}
  if(data&&!busy&&(!store||data.version>store.version)){
   const isOwner=data.role==='admin'
   $('#role').textContent=isOwner?'Paul':'Mark'
   $('#mode').textContent=isOwner?'Administrator':'Editor'
   $('#badge').textContent=isOwner?'PK':'M'
   $('#badge').className='me '+(isOwner?'paul':'mark')
   const old=currentSafe(),keep=!!store,prior=store?.version??0
   const fresh=keep&&data.events.filter(e=>e.seq>prior&&isRevision(e)&&e.actor!==author())
   store=data
   if(!keep&&!initialThread&&!location.hash&&data.threads.some(pendingReply))view='received'
   if(!keep&&initialThread&&view!=='updates'&&list().some(t=>t.id===initialThread)){
    sel=initialThread;app.classList.add('detail')
   }
   if(editing){
    const latest=byid(editing.id)
    if(latest&&latest.rev!==editing.rev)newerDraft(latest)
    drawNav()
    if(list().some(r=>idFor(r)===sel))drawList(true)
    return
   }
   const still=old&&current()?.rev===old.rev&&list().some(row=>idFor(row)===sel)
   if(still){
     drawNav();drawList(true)
     const pos=$('.position'),which=list().findIndex(r=>idFor(r)===sel)
     if(pos){pos.textContent=(which+1)+' of '+list().length; $('[data-act=prev]').disabled=which===0; $('[data-act=next]').disabled=which===list().length-1}
   }
   else{
    const offset=$('#scroll')?.scrollTop||0
    render(keep)
    if(old&&old.id===current()?.id&&$('#scroll')&&view!=='updates')$('#scroll').scrollTop=offset
   }
   if(!keep&&initialThread&&current()?.id===initialThread){
    const latest=draftRevisions(current())[0]
    if(latest&&!current().lastReceived)jumpToEdit(current(),latest.actor)
   }
   if(fresh?.length&&!cleanEdition){
    const e=fresh.find(e=>e.id===current()?.id)||fresh[0],thread=byid(e.id)
    if(thread){
     say(e.actor+' edited '+thread.name)
     if(current()?.id===e.id&&view!=='updates'&&draftRevisions(thread)[0]?.seq===e.seq)jumpToEdit(thread,e.actor)
    }
   }
  }
 }catch(e){disconnected=true;$('#notice').hidden=false;$('#notice').textContent='Outreach is unavailable. Reconnecting…'}
 finally{syncing=false}
}
function currentSafe(){return store&&current()}
async function perform(op,t){
 if(!t||busy||!['admin','editor'].includes(store?.role))return
 if(disconnected){await sync();if(disconnected)return}
 if(op==='approve'&&Date.now()-recentApproval<850)return
 const selectedOp=t.newReply&&op==='edit'?'reply':t.cleanView?({edit:'editSecond',approve:'approveSecond'}[op]||op):op
 const packet={id:t.id,action:selectedOp,rev:t.rev}
 if(op==='confirm'){
  if(!confirm('Have you sent this exact message to '+t.name+'? Confirming records delivery in the portal.'))return
  packet.confirmed=true
 }
 if(op==='edit'){
  if(editingLatest){
   $('#incoming details').open=true
   $('#incoming').scrollIntoView({block:'start'})
   return
  }
  if(!editing||editing.id!==t.id)return
  Object.assign(packet,draftInput(),{rev:editing.rev})
 }
 busy=true
 const i=list().findIndex(r=>idFor(r)===sel)
 try{
  const data=await request(packet);if(!data)return;store=data;editing=null;editingLatest=null
  if(op==='approve')recentApproval=Date.now()
  const updated=byid(t.id),visible=list()
  if(op==='edit'&&view==='updates')sel=String(data.version)
  if(!visible.some(r=>idFor(r)===sel)){
    sel=idForOrNull(visible[Math.min(i,visible.length-1)]);app.classList.remove('detail')
  }
  render(true)
  if(op==='edit'&&!t.newReply&&!updated.cleanView&&current()?.id===updated.id&&view!=='updates')jumpToEdit(updated,author())
  if(op==='approve')showChanges(false)
  if(op==='prepare'){compose(updated);return}
  const inverse={approve:'undo',hold:'resume',resume:'hold'}[op]
  say(op==='approve'?'Approved · Nothing sent':op==='confirm'?'Recorded as sent':titles[op],inverse?()=>perform(inverse,updated):null)
 }catch(e){
  say(e.status?e.message:'Could not confirm the save. Check your connection.')
  if(e.status===409){
   if(editing){busy=false;await sync()}
   else {busy=false;await sync();render(true)}
  }
 }finally{busy=false}
}
function idForOrNull(row){return row?idFor(row):null}
function selectView(key){
 if(!store){view=key;return}
 if(!leave()){historyReplace(view);return}
 view=key;sel=null;search='';$('#query').value='';$('#search').hidden=true
 app.classList.remove('drawer','detail');render()
}
function historyReplace(key){
 const u=new URL(location.href);u.searchParams.delete('thread');u.hash=slug(key)
 window.history.replaceState(null,'',u)
}
nav.onclick=e=>{
 const b=e.target.closest('[data-view]');if(!b)return
 selectView(b.dataset.view)
 historyReplace(view)
}
window.addEventListener('hashchange',()=>selectView(routeView()))
rows.onclick=e=>{
 const b=e.target.closest('[data-item]');if(!b)return
 move(b.dataset.item)
 if(view!=='updates'&&!editing&&sel===b.dataset.item&&current()){
  const latest=draftRevisions(current())[0]
  if(latest&&!current().lastReceived)jumpToEdit(current(),latest.actor)
 }
}
reading.onclick=e=>{
 const b=e.target.closest('[data-act]');if(!b||busy)return
 const a=b.dataset.act,t=current()
 if(a==='copyLetter'&&t.state==='approved'&&t.preparedBy===author()&&t.mailStyle){copyLetter(t,false);return}
 if(a==='first'||a==='second'){
  if(editing||!hasSecond(t))return
  cleanEdition=a==='second'
  const u=new URL(location.href)
  if(cleanEdition)u.searchParams.set('version','2')
  else u.searchParams.delete('version')
  u.searchParams.set('thread',t.id)
  window.history.replaceState(null,'',u)
  if(search){search='';$('#query').value='';$('#search').hidden=true}
  const offset=$('#scroll')?.scrollTop||0
  render(true)
  if($('#scroll'))$('#scroll').scrollTop=offset
  return
 }
 if(a==='back'){if(leave()){app.classList.remove('detail');drawReading()}return}
 if(a==='changes'||a==='text'){showChanges(a==='changes');return}
 if(a==='jump'){jumpToEdit(t,b.dataset.writer);return}
 if(a==='preview'){previewDraft();return}
 if(a==='latest'||a==='keep'){reconcile(a==='latest');return}
 if(a==='release'){perform('cancel',t);return}
 if(a==='reply'&&t&&!t.stop&&!t.block&&['sent','received'].includes(t.state)){
  const subject=url(t.destination)?'':/^re:/i.test(t.subject)?t.subject:'Re: '+t.subject
  editing={...t,newReply:true,cleanView:true,state:'review',body:'',links:{},subject,recommendation:''}
  drawReading()
  return
 }
 if(a==='edit'&&['admin','editor'].includes(store.role)){editing=t;drawReading();return}
 if(a==='cancel'){editing=null;editingLatest=null;render(true);sync();return}
 if(a==='prev'||a==='next'){
  const ls=list(),i=ls.findIndex(t=>idFor(t)===sel)+(a==='next'?1:-1);if(ls[i])move(idFor(ls[i]));return
 }
 perform(a==='save'?'edit':a,a==='save'?editing:t)
}
for(const k of ['menu','close','find'])$('#'+k).innerHTML=icon(k)
$('#menu').onclick=()=>app.classList.add('drawer')
$('#shade').onclick=$('#close').onclick=()=>app.classList.remove('drawer')
$('#find').onclick=()=>{
 if(!store||!leave())return
 const bar=$('#search');bar.hidden=!bar.hidden
 if(bar.hidden){search='';$('#query').value='';render(true)}
 else {drawReading();$('#query').focus()}
}
$('#query').oninput=e=>{if(!leave()){e.target.value=search;return}search=e.target.value.trim().toLowerCase();render()}
document.addEventListener('keydown',e=>{
 if(e.key!=='Escape')return
 if(app.classList.contains('drawer'))app.classList.remove('drawer')
 else if(editing){if(leave())drawReading()}
 else if(!$('#search').hidden)$('#find').click()
 else if(narrow())app.classList.remove('detail')
})
window.addEventListener('beforeunload',e=>{if(editing){e.preventDefault();e.returnValue=''}})
function exitDesk(){
 editing=null;store=null;document.body.replaceChildren();location.reload()
}
$('#logout').onclick=async()=>{
 if(!leave())return
 try{await request({action:'logout'});exitDesk()}
 catch{say('Could not sign out. Please retry.')}
}
window.addEventListener('pageshow',e=>{if(e.persisted)exitDesk()})
document.addEventListener('visibilitychange',sync)
window.addEventListener('focus',sync)
sync()
setInterval(sync,6000)
