import { createCipheriv,createDecipheriv,createHash,createHmac,randomBytes,timingSafeEqual } from 'node:crypto'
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
const conflict=()=>problem(409,'This version has changed. Refresh to review the latest draft.')
function asset(file){
 const types={html:'text/html',css:'text/css',js:'text/javascript',svg:'image/svg+xml'}
 return reply(readFileSync(join(process.cwd(),'outreach/public',file)),200,{},types[file.split('.').pop()])
}
function setCookie(value,seconds){
 return {'Set-Cookie':cookie+'='+value+'; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age='+seconds}
}
function credentials(root){
 if(!/^[a-f0-9]{64}$/.test(root||''))throw Error('Configuration')
 const derive=label=>keyed(Buffer.from(root,'hex'),'outreach/v1/'+label)
 return {password:r=>derive('login/'+r).toString('base64url').slice(0,24),
  sync:derive('operator').toString('base64url'), data:derive('data'),sessions:derive('sessions')}
}
function user(req,keys,now){
 const value=(req.headers.get('cookie')||'').split(/;\s*/).find(x=>x.startsWith(cookie+'='))?.slice(cookie.length+1)
 if(!value||value.length>180)return null
 const [role,until,nonce,tag,...extra]=value.split('.')
 if(extra.length||!['admin','viewer'].includes(role)||!(+until>now)||+until>now+life)return null
 return same(tag,keyed(keys.sessions,[role,until,nonce].join('.')).toString('base64url'))?role:null
}
function issue(role,keys,now){
 const raw=[role,now+life,randomBytes(24).toString('hex')].join('.')
 return setCookie(raw+'.'+keyed(keys.sessions,raw).toString('base64url'),life)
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
const payload=t=>Object.fromEntries(fields.map(k=>[k,t[k]??'']))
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
function change(s,d){
 const t=s.threads.find(t=>t.id===d.id),a=d.action
 if(!t||t.rev!==d.rev||t.stop)return conflict()
 let meta={}
 if(a==='edit'&&['review','held'].includes(t.state)){
  if(!isString(d.body)||(t.subject&&(!isString(d.subject,500)||/[\r\n]/.test(d.subject))))return problem(400,'Check the message and subject.')
  t.body=d.body.trim()
  if(t.subject)t.subject=d.subject.trim()
  t.links=Object.fromEntries(Object.entries(t.links).filter(([label])=>t.body.includes(label)))
 }else if(a==='approve'&&t.state==='review'&&valid(t,s)){
  const snapshot=payload(t)
  t.approval=digest(snapshot);t.state='approved'
  meta={snapshot,digest:t.approval}
 }else if(a==='undo'&&t.state==='approved'){delete t.approval;t.state='review'}
 else if(a==='hold'&&t.state==='review')t.state='held'
 else if(a==='resume'&&t.state==='held'&&valid(t,s))t.state='review'
 else return conflict()
 t.rev++
 s.events.unshift({id:t.id,seq:++s.version,kind:a,at:new Date().toISOString(),...meta})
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
export async function serve(req,root,store,viewerVerifier,now=Math.floor(Date.now()/1000)){
 const u=new URL(req.url)
 if(u.origin!==origin||!['GET','POST'].includes(req.method))return problem(404,'Not found.')
 const keys=credentials(root),post=req.method==='POST',role=user(req,keys,now)
 if(!post&&req.headers.get('X-Outreach')!=='desk'){
  const file=u.searchParams.get('asset')
  if(!file)return asset(role?'index.html':'login.html')
  if(['mark.svg','login.js','login.css'].includes(file))return asset(file)
  if(!role)return expired()
  return ['ui.css','ui.js'].includes(file)?asset(file):problem(404,'Not found.')
 }
 if(req.headers.get('X-Outreach')!=='desk')return denied()
 const operator=same(req.headers.get('Authorization'),'Bearer '+keys.sync)
 if(!operator&&(req.headers.get('sec-fetch-site')||'same-origin')!=='same-origin')return denied()
 let d
 if(post){
  if(!operator&&req.headers.get('origin')!==origin)return denied()
  if(!/^application\/json(?:;|$)/i.test(req.headers.get('Content-Type')||''))return problem(415,'Expected JSON.')
  const body=await req.text()
  if(body.length>(operator?4400000:role==='admin'?260000:1024))return problem(413,'Request too large.')
  try{d=JSON.parse(body)}catch{return problem(400,'Invalid request.')}
  if(!d||typeof d!=='object'||Array.isArray(d))return problem(400,'Invalid request.')
  if(d.action==='login'){
   const login=typeof d.username==='string'?d.username.trim().toLowerCase():''
   const pass=typeof d.password==='string'?d.password:''
   const admin=same(pass,keys.password('admin'))&&login==='paul'
   const viewer=same(keyed(keys.password('viewer'),pass).toString('hex'),viewerVerifier||'')&&login==='mark'
   if(!admin&&!viewer){
    if(!await store.failedLogin(now))return problem(429,'Please wait a few minutes before trying again.')
    return problem(401,'Check your username and password.')
   }
   if(!admin&&await store.locked(now))return problem(429,'Please wait a few minutes before trying again.')
   return reply({ok:true},200,issue(admin?'admin':'viewer',keys,now))
  }
  if(d.action==='logout')return reply({ok:true},200,setCookie('',0))
 }
 if(!role&&!operator)return expired()
 if(post&&role!=='admin'&&!operator)return denied()
 if(!post){
  const s=open(await store.read(),keys.data)
  if(!s)return operator?reply({version:0}):problem(503,'The workspace is being prepared.')
  if(operator)return reply(s)
  if(u.searchParams.get('since')===String(s.version)&&u.searchParams.get('as')===role)return reply(null,204)
  return reply(visible(s,role))
 }
 return store.transaction(async (record,save)=>{
  let s=open(record,keys.data)
  if(operator){
   if(d.action!=='sync'||d.base!==(s?.version??0)||!acceptable(d.snapshot)||d.snapshot.version<=d.base)return conflict()
   if(s&&(!s.threads.every(t=>d.snapshot.threads.some(z=>z.id===t.id&&z.rev>=t.rev))||
     !s.suppressed.every(v=>d.snapshot.suppressed.includes(v))||
     stable(d.snapshot.events.filter(e=>e.seq<=d.base))!==stable(s.events)))return conflict()
   s=d.snapshot
  }else{
   if(!s)return conflict()
   const err=change(s,d)
   if(err)return err
  }
  save(seal(s,keys.data))
  return reply(operator?{version:s.version}:visible(s,role))
 })
}
export const unavailable=()=>problem(503,'The workspace is temporarily unavailable.')
