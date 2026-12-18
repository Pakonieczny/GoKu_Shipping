import { createCipheriv,createDecipheriv,pbkdf2,createHash,createHmac,randomBytes,timingSafeEqual } from 'node:crypto'
import {promisify} from 'node:util'
import { gzipSync,gunzipSync } from 'node:zlib'
import {readFileSync} from 'node:fs'
import {join} from 'node:path'

const host='outreach.goldenspike.app', origin='https://'+host
const cookie='__Host-1pg-outreach', life=8*3600
const keyed=(k,m)=>createHmac('sha256',k).update(m).digest()
const same=(a,b)=>typeof a==='string'&&Buffer.byteLength(a)===Buffer.byteLength(b)&&timingSafeEqual(Buffer.from(a),Buffer.from(b))
const secure={
 'Cache-Control':'private, no-store, max-age=0','Netlify-CDN-Cache-Control':'no-store',
 'Content-Security-Policy':"default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'; object-src 'none'",
 'X-Frame-Options':'DENY','Referrer-Policy':'no-referrer','X-Content-Type-Options':'nosniff',
 'X-Robots-Tag':'noindex, nofollow, noarchive','Cross-Origin-Resource-Policy':'same-origin'
}
function reply(body,status=200,extra={},type='application/json'){
 return new Response(body===null?null:type==='application/json'?JSON.stringify(body):body,
  {status,headers:{...secure,'Content-Type':type+'; charset=utf-8',...extra}})
}
const problem=(status,error)=>reply({error},status)
const expired=()=>problem(401,'Please sign in to continue.')
const denied=()=>problem(403,'This action requires administrator access.')
export const conflict=()=>problem(409,'This version has changed. Refresh to review the latest draft.')
function asset(file){
 const types={html:'text/html',css:'text/css',js:'text/javascript',svg:'image/svg+xml',png:'image/png'}
 return reply(readFileSync(join(process.cwd(),'outreach/public',file)),200,{},types[file.split('.').pop()])
}
function setCookie(value,seconds){
 return {'Set-Cookie':cookie+'='+value+'; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age='+seconds}
}
const derivePassword=promisify(pbkdf2)
const sha=value=>createHash('sha256').update(value).digest('hex')
function credentials(profile){
 const key=Buffer.from(profile.key,'hex')
 const editor=keyed(key,'desk/session')
 const admin=profile.adminTag?keyed(key,'desk/admin/'+profile.paul.proof):editor
 return {data:keyed(key,'desk/records'),sessions:{admin,editor}}
}
const validAccount=t=>t&&typeof t.salt==='string'&&typeof t.proof==='string'&&/^[0-9a-f]{32}$/.test(t.salt)&&/^[0-9a-f]{64}$/.test(t.proof)
const account=t=>({salt:t.salt,proof:t.proof})
async function matches(profile,login,pass){
 const account=login==='paul'?profile.paul:profile.mark
 const proof=await derivePassword(pass,Buffer.from(account.salt,'hex'),600000,32,'sha256')
 return same(proof.toString('hex'),account.proof)&&['mark','paul'].includes(login)
}
function user(req,keys,now){
 const value=(req.headers.get('cookie')||'').split(/;\s*/).find(x=>x.startsWith(cookie+'='))?.slice(cookie.length+1)
 if(!value||value.length>180)return null
 const [role,until,nonce,tag,...extra]=value.split('.')
 if(extra.length||!['admin','editor'].includes(role)||!(+until>now)||+until>now+life)return null
 return same(tag,keyed(keys.sessions[role],[role,until,nonce].join('.')).toString('base64url'))?role:null
}
function issue(role,keys,now){
 const raw=[role,now+life,randomBytes(24).toString('hex')].join('.')
 return setCookie(raw+'.'+keyed(keys.sessions[role],raw).toString('base64url'),life)
}
function seal(snapshot,key){
 const iv=randomBytes(12),cipher=createCipheriv('aes-256-gcm',key,iv)
 const data=Buffer.concat([cipher.update(gzipSync(JSON.stringify(snapshot))),cipher.final()])
 if(data.length>695000) throw new RangeError('Snapshot size')
 return {v:1,iv:iv.toString('base64'),body:data.toString('base64'),tag:cipher.getAuthTag().toString('base64')}
}
function open(rec,key){
 if(!rec)return null
 const dec=createDecipheriv('aes-256-gcm',key,Buffer.from(rec.iv,'base64'))
 dec.setAuthTag(Buffer.from(rec.tag,'base64'))
 return JSON.parse(gunzipSync(Buffer.concat([dec.update(Buffer.from(rec.body,'base64')),dec.final()]),{maxOutputLength:4500000}))
}
function stable(obj){
 if(obj===null||typeof obj!=='object')return JSON.stringify(obj)
 if(Array.isArray(obj))return '['+obj.map(stable).join(',')+']'
 return '{'+Object.keys(obj).sort().map(k=>JSON.stringify(k)+':'+stable(obj[k])).join(',')+'}'
}
const fields='id name group platform sender destination title subject body footer links topic why replyTo'.split(' ')
const payload=t=>Object.fromEntries((t.mailStyle?[...fields,'mailStyle']:fields).map(k=>[k,t[k]??'']))
const digest=p=>createHash('sha256').update(stable(p)).digest('hex')
const isString=(s,n=40000)=>typeof s==='string'&&s.trim().length>0&&s.length<=n
const address=s=>typeof s==='string'&&/^[^\s@<>:/]+@[^\s@<>:/]+\.[^\s@<>:/]+$/.test(s)
function url(s){try{const u=new URL(s);return u.protocol==='https:'&&!u.username&&!u.password&&!/[\s\\]/.test(s)}catch{return false}}
function valid(t,s){
 return !(t.block||t.stop||s.suppressed.includes(t.destination.toLowerCase()))&&isString(t.body)&&
 (url(t.destination)||(address(t.destination)&&isString(t.subject,500)))&&!/[\r\n]/.test(t.subject)&&
 Object.entries(t.links).every(([label,u])=>label&&t.body.includes(label)&&url(u))
}
function acceptable(s){
 return s&&Number.isSafeInteger(s.version)&&s.version>=1&&isString(s.sender,320)&&Array.isArray(s.threads)&&s.threads.length>0&&
 Array.isArray(s.events)&&s.events[0]?.seq===s.version&&Array.isArray(s.suppressed)&&
 new Set(s.threads.map(t=>t.id)).size===s.threads.length&&
 s.threads.every(t=>isString(t.id,90)&&Number.isSafeInteger(t.rev)&&
    (!['review','approved'].includes(t.state)||valid(t,s))&&
    (t.state!=='approved'||digest(payload(t))===t.approval))
}
// Keep one contact and one approval. Only message fields differ between copies.
function copyFields(t){
 return Object.fromEntries(['body','subject','links','title','topic','why'].map(k=>[k,t[k]??(k==='links'?{}:'')]))
}
function selectSecond(t){
 const originalCopy=copyFields(t)
 Object.assign(t,copyFields(t.second),{originalCopy})
 delete t.second
}
function restoreFirst(t){
 const second=copyFields(t)
 Object.assign(t,copyFields(t.originalCopy),{second})
 delete t.originalCopy
}
function change(s,d,role){
 const actor=role==='admin'?'Paul':'Mark'
 if(role!=='admin'&&!['edit','editSecond','reply'].includes(d.action))return denied()
 const t=s.threads.find(t=>t.id===d.id),a=d.action
 if(!t||t.rev!==d.rev||t.stop||t.preparedBy==='Sending'||(t.preparedBy==='Queued'&&a!=='unqueue'))return conflict()
 let meta={}
 const at=new Date().toISOString()
 let kind=a
 if(a==='reply'&&['sent','received'].includes(t.state)&&!t.block&&(t.lastSent||t.lastReceived)){
  if(!isString(d.body)|| (address(t.destination)&&(!isString(d.subject,500)||/[\r\n]/.test(d.subject))))return problem(400,'Check the message and subject.')
  t.body=d.body.trim()
  t.subject=address(t.destination)?d.subject.trim():''
  t.links={}
  t.replyTo=t.replyTo||'sent:'+t.lastSent
  delete t.recommendation
  delete t.originalCopy
  delete t.second
  t.state='review'
  if(!valid(t,s))return conflict()
  kind='draft'
 }else if(a==='editSecond'&&['review','held'].includes(t.state)){
  const v=t.second
  if(!v||t.replyTo||t.lastSent||t.lastReceived)return conflict()
  if(!isString(d.body)||(v.subject&&(!isString(d.subject,500)||/[\r\n]/.test(d.subject))))return problem(400,'Check the message and subject.')
  const body=d.body.trim(),subject=v.subject?d.subject.trim():''
  if(body===v.body&&subject===v.subject)return problem(400,'No changes to save.')
  v.body=body
  v.subject=subject
  v.links=Object.fromEntries(Object.entries(v.links).filter(([label])=>body.includes(label)))
 }else if(a==='edit'&&['review','held'].includes(t.state)){
  if(!isString(d.body)||(t.subject&&(!isString(d.subject,500)||/[\r\n]/.test(d.subject))))return problem(400,'Check the message and subject.')
  const previous={subject:t.subject,body:t.body}
  t.body=d.body.trim()
  if(t.subject)t.subject=d.subject.trim()
  if(t.body===previous.body&&t.subject===previous.subject)return problem(400,'No changes to save.')
  meta={previous,current:{subject:t.subject,body:t.body}}
  t.links=Object.fromEntries(Object.entries(t.links).filter(([label])=>t.body.includes(label)))
 }else if((a==='approve'||a==='approveSecond')&&t.state==='review'){
  if(a==='approveSecond'){
   if(!t.second||t.lastReceived||t.lastSent||t.replyTo)return conflict()
   selectSecond(t)
   kind='approve'
   meta.edition=2
  }
  if(!valid(t,s))return conflict()
  const snapshot=payload(t)
  t.approval=digest(snapshot);t.state='approved'
  meta={...meta,snapshot,digest:t.approval}
 }else if(a==='undo'&&t.state==='approved'){
  delete t.approval;delete t.preparedBy;t.state='review'
  if(t.originalCopy&&!t.lastReceived&&!t.lastSent)restoreFirst(t)
 }else if(a==='queue'&&t.state==='approved'&&!t.preparedBy&&valid(t,s)&&t.approval===digest(payload(t))){
  // Only a new, explicit Paul action can authorize this exact revision.
  t.preparedBy='Queued'
  meta={digest:t.approval,revision:t.rev+1}
 }else if(a==='unqueue'&&t.state==='approved'&&t.preparedBy==='Queued'){
  delete t.preparedBy
 }
 else if(a==='hold'&&t.state==='review')t.state='held'
 else if(a==='resume'&&t.state==='held'&&valid(t,s))t.state='review'
 else return conflict()
 t.rev++
 s.events.unshift({id:t.id,seq:++s.version,kind,actor,at,...meta})
}
function visible(s,role){
 // The operator-only suppression list and receipt IDs are never sent to a browser.
 const {version,sender}=s
 const threads=s.threads.map(({approval,replyTo,...t})=>({...t,replyTo:!!replyTo}))
 const events=s.events.map(({receipt,digest,...e})=>{
  if(e.kind==='approve')delete e.snapshot
  if(e.snapshot){const {replyTo,...snapshot}=e.snapshot;e.snapshot=snapshot}
  return e
 })
 return {version,sender,threads,events,role}
}
export async function serve(req,store,fingerprint,now=Math.floor(Date.now()/1000)){
 const u=new URL(req.url)
 if(u.origin!==origin||!['GET','POST'].includes(req.method))return problem(404,'Not found.')
 const post=req.method==='POST'
 const publicRequest=!post&&req.headers.get('X-Outreach')!=='desk'
 const file=u.searchParams.get('asset')
 if(publicRequest&&['mark.svg','login.js','login.css'].includes(file))return asset(file)
 if(publicRequest&&!file&&!req.headers.get('cookie')?.includes(cookie+'='))return asset('login.html')
 const token=req.headers.get('authorization')||''
 const operator=/^Bearer [A-Za-z0-9_-]{43}$/.test(token)&&same(sha(token.slice(7)),fingerprint)
 if(!operator&&!post&&!publicRequest&&!req.headers.get('cookie')?.includes(cookie+'='))return expired()
 const profile=await store.profile()
 const keys=profile&&credentials(profile)
 const role=keys&&user(req,keys,now)
 if(!post&&req.headers.get('X-Outreach')!=='desk'){
  if(!file)return asset(role?'index.html':'login.html')
  if(!role)return expired()
  return ['ui.css','ui.js','changes.js','games.png','cherry.png'].includes(file)?asset(file):problem(404,'Not found.')
 }
 if(req.headers.get('X-Outreach')!=='desk')return denied()
 if(!operator&&(req.headers.get('sec-fetch-site')||'same-origin')!=='same-origin')return denied()
 let d
 if(post){
  if(!operator&&req.headers.get('origin')!==origin)return denied()
  if(!/^application\/json(?:;|$)/i.test(req.headers.get('Content-Type')||''))return problem(415,'Expected JSON.')
  const body=await req.text()
  if(body.length>(operator?4400000:role?260000:1024))return problem(413,'Request too large.')
  try{d=JSON.parse(body)}catch{return problem(400,'Invalid request.')}
  if(!d||typeof d!=='object'||Array.isArray(d))return problem(400,'Invalid request.')
  if(operator&&d.action==='setup'){
   if(profile||!validAccount(d.mark)||!validAccount(d.paul))return conflict()
   const added=await store.provision({key:randomBytes(32).toString('hex'),mark:account(d.mark),paul:account(d.paul)})
   return added?reply({ready:true}):conflict()
  }
  if(d.action==='rotate-paul'){
   if(!operator||!profile||!isString(d.currentPassword,1024)||!await matches(profile,'paul',d.currentPassword))return denied()
   if(!validAccount(d.next)||d.next.salt===profile.paul.salt)return problem(400,'Invalid replacement login.')
   const saved=await store.replaceAdmin(account(d.next),profile.adminTag)
   return saved?reply({ok:true}):problem(409,'The login has already changed.')
  }
  if(d.action==='login'){
   if(!profile)return problem(503,'Setting up the workspace.')
   const login=typeof d.username==='string'?d.username.trim().toLowerCase():''
   const pass=typeof d.password==='string'?d.password:''
   if(!await matches(profile,login,pass))return problem(401,'Check your username and password.')
   return reply({ok:true},200,issue(login==='paul'?'admin':'editor',keys,now))
  }
  if(d.action==='logout')return reply({ok:true},200,setCookie('',0))
 }
 if(operator&&!profile)return reply({setup:true})
 if(!role&&!operator)return expired()
 if(post&&!operator&&role!=='admin'&&!['edit','editSecond','reply','prepare','cancel','confirm'].includes(d.action))return denied()
 if(!post){
  const s=open(await store.read(),keys.data)
  if(!s)return operator?reply({version:0}):problem(503,'The workspace is being prepared.')
  if(operator)return reply(s)
  if(u.searchParams.get('since')===String(s.version)&&u.searchParams.get('as')===role)return reply(null,204)
  return reply(visible(s,role))
 }
 return store.append(async (record,save)=>{
  let s=open(record,keys.data)
  if(operator){
   if(d.action!=='sync'||d.base!==(s?.version??0)||!acceptable(d.snapshot)||d.snapshot.version<=d.base)return conflict()
   if(s&&(!s.threads.every(t=>d.snapshot.threads.some(z=>z.id===t.id&&z.rev>=t.rev))||
     !s.suppressed.every(v=>d.snapshot.suppressed.includes(v))||
     stable(d.snapshot.events.filter(e=>e.seq<=d.base))!==stable(s.events)))return conflict()
   if(d.snapshot.events.some(e=>e.seq>d.base&&e.kind==='queue'))return denied()
   if(s)for(const t of d.snapshot.threads){
    const prior=s.threads.find(r=>r.id===t.id)
    if(t.state==='approved'&&(!prior||prior.state!=='approved'||prior.approval!==t.approval))return denied()
    if(t.state!=='approved')delete t.preparedBy
    else if(t.preparedBy==='Queued'&&(prior.preparedBy!=='Queued'||t.rev!==prior.rev))return denied()
    else if(t.preparedBy==='Sending'&&prior.preparedBy!=='Sending'&&
      !(prior.preparedBy==='Queued'&&t.rev===prior.rev+1&&d.snapshot.events.some(e=>e.seq>d.base&&e.kind==='pickup'&&e.id===t.id)))return denied()
   }
   s=d.snapshot
  }else{
   if(!s)return conflict()
   const err=change(s,d,role)
   if(err)return err
  }
  save(seal(s,keys.data))
  return reply(operator?{version:s.version}:visible(s,role))
 })
}
export const unavailable=()=>problem(503,'The workspace is temporarily unavailable.')
