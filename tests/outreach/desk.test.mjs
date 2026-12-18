import {test} from 'node:test'
import assert from 'node:assert/strict'
import {createHmac,randomBytes,pbkdf2Sync,createHash} from 'node:crypto'
import {archive} from '../../outreach/archive.mjs'
import {serve} from '../../outreach/core.mjs'
const site='https://outreach.goldenspike.app',api='/.netlify/functions/outreachDesk'
const h=(key,v)=>createHmac('sha256',key).update(v).digest(),root=randomBytes(32)
const derive=k=>h(root,'outreach/v1/'+k).toString('base64url')
const mark=randomBytes(8).toString('hex'),paul=derive('login/admin').slice(0,24)
const account=pass=>{const salt=randomBytes(16);return {salt:salt.toString('hex'),proof:pbkdf2Sync(pass,salt,600000,32,'sha256').toString('hex')}}
const fingerprint=createHash('sha256').update(derive('operator')).digest('hex')
const access={key:root.toString('hex'),mark:account(mark),paul:account(paul)}
const worker={Authorization:'Bearer '+derive('operator')}
const entry={id:'01',rev:1,state:'review',sender:'owner@example.test',destination:'https://example.test/',name:'Test',links:{},body:'Private fixture',subject:'',block:''}
const fixture={version:1,threads:[entry],events:[{seq:1,kind:'update'}],suppressed:[],sender:entry.sender}
function setup(){
 const entries=new Map([['access-v1',access]])
 let etag
 const store=archive(()=>({
  get:async k=>entries.get(k),
  getWithMetadata:async k=>entries.has(k)?{data:entries.get(k),etag}:null,
  list:async()=>({blobs:[...entries.keys()].map(key=>({key}))}),
  setJSON:async(k,v,options)=>{
   if(k==='admin-login-v1'&&options.onlyIfMatch){
    if(options.onlyIfMatch!==etag)return {modified:false}
   }else{
    assert.equal(options.onlyIfNew,true)
    if(entries.has(k))return {modified:false}
   }
   if(k==='admin-login-v1')etag=randomBytes(16).toString('hex')
   entries.set(k,v)
   return {modified:true}
  }
 }))
 const call=async(body,headers={},path=api,now=21000,host=site)=>{
  const opts={headers:{Origin:site,'X-Outreach':'desk','Content-Type':'application/json',...headers}}
  if(body)Object.assign(opts,{body:JSON.stringify(body),method:'POST'})
  return serve(new Request(host+path,opts),store,fingerprint,now)
 }
 const auth=async(username,password)=>{
  const res=await call({action:'login',username,password})
  assert.equal(res.status,200)
  const v=res.headers.get('Set-Cookie')
  assert.match(v,/__Host-.*HttpOnly; Secure; SameSite=Strict/)
  return {Cookie:v.split(';')[0]}
 }
 return {call,auth,store}
}
test('only the operator with the current Paul login can replace it, preserving Mark and the campaign',async()=>{
 const {call,auth,store}=setup()
 await call({action:'sync',snapshot:fixture,base:0},worker)
 const before=await store.read(),owner=await auth('Paul',paul),editor=await auth('Mark',mark)
 const next=randomBytes(12).toString('hex')
 const rotate={action:'rotate-paul',currentPassword:paul,next:account(next)}
 for(const other of [{},editor,owner])assert.equal((await call(rotate,other)).status,403)
 assert.equal((await call({...rotate,currentPassword:mark},worker)).status,403)
 assert.equal((await call({...rotate,next:{}},worker)).status,400)
 const attempts=await Promise.all([call(rotate,worker),call(rotate,worker)])
 assert.deepEqual(attempts.map(r=>r.status).sort(),[200,409])
 assert.equal((await call(null,owner)).status,401)
 assert.equal((await call({action:'login',username:'Paul',password:paul})).status,401)
 assert.equal((await call(rotate,worker)).status,403)
 const signed=await auth('Paul',next)
 assert.equal((await (await call(null,signed)).json()).role,'admin')
 const previous=await store.profile()
 assert.equal((await call({...rotate,currentPassword:next,next:account(randomBytes(12).toString('hex'))},worker)).status,200)
 assert.equal(await store.replaceAdmin(rotate.next,previous.adminTag),false)
 assert.equal((await call(null,signed)).status,401)
 assert.equal((await (await call(null,editor)).json()).role,'editor')
 assert.deepEqual((await store.profile()).mark,access.mark)
 assert.deepEqual(await store.read(),before)
 assert.deepEqual(await (await call(null,worker)).json(),fixture)
})
test('domain isolation, authentication and private asset boundary',async()=>{
 const {call,auth}=setup()
 assert.equal((await call()).status,401)
 assert.equal((await call(null,{},api,21000,'https://goldenspike.app')).status,404)
 assert.equal((await call(null,{'X-Outreach':''},api+'?asset=ui.js')).status,401)
 const a=await call(null,{'X-Outreach':''},'/')
 assert.match(await a.text(),/autocomplete="username"/)
 assert.match(a.headers.get('Cache-Control'),/no-store/)
 assert.equal((await call({action:'login',username:'Paul',password:mark})).status,401)
 assert.equal((await call({action:'login',username:'NotMark',password:mark})).status,401)
 const v=await auth('Mark',mark)
 assert.equal((await call(null,{Cookie:v.Cookie.replace('editor','admin')})).status,401)
 assert.equal((await call(null,v,api,60000)).status,401)
 assert.match((await call({action:'logout'},v)).headers.get('set-cookie'),/Max-Age=0/)
})
test('Mark can read but cannot approve, release, import or impersonate Paul',async()=>{
 const {call,auth,store}=setup()
 const init={action:'sync',snapshot:fixture,base:0}
 assert.equal((await call(init,worker)).status,200)
 assert(!JSON.stringify(await store.read()).includes(entry.body))
 const v=await auth('mark',mark)
 const info=await (await call(null,v)).json()
 assert.equal(info.role,'editor');assert.equal(info.threads[0].body,entry.body)
 assert.equal(info.suppressed,undefined)
 for(const action of ['approve','undo','resume','hold','sync','sent','received','new']){
  assert.equal((await call({...init,role:'admin',id:'01',rev:1,action},v)).status,403)
 }
 assert.deepEqual(await (await call(null,worker)).json(),fixture)
 assert.equal((await call(null,v,api+'?since=1&as=editor')).status,204)
})
test('Paul can edit and approve only the latest draft. Approval does not send.',async()=>{
 const {call,auth}=setup()
 const owner=await auth('Paul',paul)
 const change=(action,rev,more)=>call({id:'01',action,rev,...more},owner)
 assert.equal((await call({action:'sync',snapshot:fixture,base:0},worker)).status,200)
 assert.equal((await call({action:'approve',rev:1,id:'01'},{...owner,Origin:'https://other.example'})).status,403)
 assert.equal((await change('edit',1,{body:'Changed'})).status,200)
 assert.equal((await change('approve',1)).status,409)
 const a=await (await change('approve',2)).json()
 assert.equal(a.threads[0].state,'approved')
 assert.equal(a.events[0].kind,'approve')
 assert.equal(a.role,'admin')
 assert.equal((await change('sent',3)).status,409)
 assert.equal((await change('undo',3)).status,200)
 assert.equal((await change('hold',4)).status,200)
 assert.equal((await change('approve',5)).status,409)
 assert.equal((await change('resume',5)).status,200)
 assert.equal((await call({action:'sync',snapshot:fixture,base:0},worker)).status,409)
})
test('blocked contacts and suppressed addresses cannot be approved',async()=>{
 const {call,auth}=setup()
 const hold={...entry,state:'held',block:'Do not contact.'}
 await call({action:'sync',snapshot:{...fixture,threads:[hold],suppressed:[entry.destination]},base:0},worker)
 const owner=await auth('Paul',paul)
 assert.equal((await call({action:'resume',id:'01',rev:1},owner)).status,409)
})
test('edits identify the authenticated writer, final approval belongs to Paul, only Paul can queue or cancel',async()=>{
 const {call,auth}=setup()
 await call({action:'sync',snapshot:fixture,base:0},worker)
 const v=await auth('Mark',mark),p=await auth('Paul',paul)
 const change=(action,rev,who,more={})=>call({action,rev,id:'01',...more},who)
 assert.equal((await change('prepare',1,v)).status,403)
 const item=await (await change('edit',1,v,{actor:'Paul',body:'By Mark'})).json()
 assert.equal(item.events[0].actor,'Mark')
 assert.equal(item.events[0].previous.body,entry.body)
 const fin=await (await change('edit',2,p,{body:'By Paul'})).json()
 assert.equal(fin.events[0].actor,'Paul')
 assert.equal(fin.events[0].previous.body,'By Mark')
 assert.equal((await change('approve',3,v)).status,403)
 assert.equal((await change('approve',3,p)).status,200)
 assert.equal((await change('edit',4,v,{body:'Changed'})).status,409)
 assert.equal((await change('prepare',4,v)).status,403)
 assert.equal((await change('queue',4,v)).status,403)
 assert.equal((await change('queue',3,p)).status,409)
 const queued=await (await change('queue',4,p)).json()
 assert.equal(queued.threads[0].preparedBy,'Queued')
 assert.equal(queued.events[0].actor,'Paul')
 assert.equal(queued.events[0].revision,5)
 assert.equal(queued.threads[0].state,'approved')
 assert.equal((await change('queue',5,p)).status,409)
 assert.equal((await change('confirm',5,p,{confirmed:true})).status,409)
 assert.equal((await change('unqueue',5,v)).status,403)
 assert.equal((await change('unqueue',5,p)).status,200)
 assert.equal((await change('queue',6,p)).status,200)
 const snap=await (await call(null,worker)).json()
 assert.equal(snap.threads[0].approval,snap.events[0].digest)
 snap.threads[0].rev++;snap.threads[0].preparedBy='Sending'
 snap.events.unshift({kind:'pickup',id:entry.id,seq:++snap.version})
 assert.equal((await call({action:'sync',base:snap.version-1,snapshot:snap},worker)).status,200)
 assert.equal((await change('unqueue',8,p)).status,409)
 assert.equal((await change('undo',8,p)).status,409)
})
test('simultaneous saves cannot replace each other',async()=>{
 const {call,auth}=setup()
 await call({action:'sync',snapshot:fixture,base:0},worker)
 const v=await auth('Mark',mark)
 const answers=await Promise.all(['A','B'].map(body=>call({action:'edit',id:'01',rev:1,body},v)))
 assert.deepEqual(answers.map(r=>r.status).sort(),[200,409])
})

import {readFileSync} from 'node:fs'
import {runInNewContext} from 'node:vm'
const changes=runInNewContext(readFileSync(new URL('../../outreach/public/changes.js',import.meta.url),'utf8')+
 '\n;({draftRevisions,trackedParts,composeText})',{url:u=>u.startsWith('https://')})
const draft=(body,subject='')=>({body,subject})
const saved=(seq,actor,previous,current)=>({kind:'edit',seq,actor,previous,current})
const textOf=parts=>parts.filter(p=>p.kind!=='del').map(p=>p.text).join('')
test('both writers remain visible in a single draft while clean text matches the last save',()=>{
 const a=draft('Play my game.','Invitation'),b=draft('Play my new game.','Invitation')
 const c=draft('Try my new game.','Quick invitation')
 const edits=[saved(3,'Paul',b,c),saved(2,'Mark',a,b)]
 const chain=changes.draftRevisions(c,edits)
 const body=changes.trackedParts(chain,'body'),subject=changes.trackedParts(chain,'subject')
 assert.equal(textOf(body),c.body)
 assert.equal(textOf(subject),c.subject)
 assert(body.some(p=>p.kind==='ins'&&p.actor==='Mark'&&p.text.includes('new')))
 assert(body.some(p=>p.kind==='ins'&&p.actor==='Paul'&&p.text==='Try'))
 assert(body.some(p=>p.kind==='del'&&p.actor==='Paul'&&p.text==='Play'))
 assert(subject.some(p=>p.kind==='ins'&&p.actor==='Paul'))
})
test('new drafts, legacy saves and mismatching text are never attributed to an earlier editor',()=>{
 const a=draft('Original'),b=draft('New')
 const edit=saved(2,'Mark',a,b)
 for(const e of [{kind:'draft'},{kind:'received'},{kind:'edit'},saved(3,'unknown',a,b)]){
  assert.equal(changes.draftRevisions(b,[e,edit]).length,0)
 }
 assert.equal(changes.draftRevisions(a,[edit]).length,0)
 assert.equal(changes.draftRevisions(b,[{kind:'approve'},edit]).length,1)
})
test('replacements, removals, punctuation and repeated saves preserve the exact latest text',()=>{
 const log=[]
 let current=draft('Try this game!\n\nHave fun.')
 for(const text of ['Try this new game!\n\nHave fun.','Try this game!\n\nHave fun.','Try it.','Try it 🎮', '🎮', 'New draft.','z '.repeat(1000),'a '.repeat(1000)]){
  const next=draft(text)
  log.unshift(saved(log.length+1,log.length%2?'Paul':'Mark',current,next))
  const parts=changes.trackedParts(log,'body')
  assert.equal(textOf(parts),text)
  assert.equal(parts.filter(p=>p.kind!=='ins').map(p=>p.text).join(''),log.at(-1).previous.body)
  current=next
 }
})

test('two drafts share one approval, retain original edits and restore both copies on undo',async()=>{
 const {call,auth}=setup()
 const owner=await auth('Paul',paul),editor=await auth('Mark',mark)
 const second={subject:'Second subject',body:'Second text',title:'New heading',topic:'New topic',why:'New context',links:{Second:'https://example.org/'}}
 const seed={...fixture,threads:[{...entry,second,subject:'Original subject',title:'Old heading',topic:'Previous',why:'Original context'}]}
 assert.equal((await call({action:'sync',snapshot:seed,base:0},worker)).status,200)
 const action=(action,rev,auth,changes={})=>call({id:'01',action,rev,...changes},auth)
 const original=await (await action('edit',1,editor,{body:'Green text',subject:'First'})).json()
 assert.deepEqual(original.threads[0].second,second)
 assert.equal((await action('editSecond',1,editor,{subject:'Stale',body:'Conflict'})).status,409)
 const edited=await (await action('editSecond',2,editor,{body:'Second revised',subject:'New subject'})).json()
 assert.equal(edited.threads[0].body,'Green text')
 assert.equal(edited.threads[0].second.body,'Second revised')
 assert.equal(edited.events[0].kind,'editSecond')
 assert.deepEqual(edited.events[1],original.events[0])
 assert.equal((await action('approveSecond',3,editor)).status,403)
 const approved=await (await action('approveSecond',3,owner)).json()
 assert.equal(approved.threads.length,1)
 assert.equal(approved.threads[0].body,'Second revised')
 assert.equal(approved.threads[0].subject,'New subject')
 assert.equal(approved.threads[0].title,second.title)
 assert.equal(approved.threads[0].destination,entry.destination)
 assert.equal(approved.threads[0].originalCopy.body,'Green text')
 assert.equal((await action('approve',4,owner)).status,409)
 assert.equal((await action('editSecond',4,editor,{body:'Late',subject:'No'})).status,409)
 const restored=await (await action('undo',4,owner)).json()
 assert.deepEqual(restored.threads[0],{...edited.threads[0],rev:5})
 const first=await (await action('approve',5,owner)).json()
 assert.equal(first.threads[0].body,'Green text')
 assert.equal(first.threads[0].second.body,'Second revised')
 assert.equal((await action('approveSecond',6,owner)).status,409)
 assert.equal(first.events.some(e=>e.kind==='sent'),false)
})
test('a second draft cannot lift a hold, grant approval to an editor or override contact fields',async()=>{
 const {call,auth}=setup()
 const owner=await auth('Paul',paul)
 const second={body:'Other draft',subject:'',links:{},destination:'https://bad.example/',state:'approved'}
 const seed={...fixture,threads:[{...entry,second,state:'held',block:'Needs a destination'}]}
 assert.equal((await call({action:'sync',snapshot:seed,base:0},worker)).status,200)
 assert.equal((await call({action:'approveSecond',rev:1,id:'01'},owner)).status,409)
 const saved=await (await call({action:'editSecond',rev:1,id:'01',body:'Another'},owner)).json()
 assert.equal(saved.threads[0].state,'held')
 assert.equal(saved.threads[0].destination,entry.destination)
 assert.equal(saved.threads[0].block,seed.threads[0].block)
})

test('moving to an automatic signature preserves edits and original history',()=>{
 const old='\n\nTest Sender\nCo-founder, 1PromptGames'
 const a=draft('Play'+old),b=draft('Try\n\nBest regards,'+old.slice(1))
 const current={...draft('Try\n\nKind regards,'),signoffThrough:4}
 const log=[saved(3,'Mark',a,b)]
 const next={...current,body:'Try it\n\nKind regards,'}
 const chain=changes.draftRevisions(next,[saved(5,'Paul',current,next),...log])
 assert.equal(chain.length,2)
 const parts=changes.trackedParts(chain,'body')
 assert.equal(textOf(parts),next.body)
 assert(parts.some(p=>p.actor==='Mark'&&p.text==='Try'))
 assert(parts.some(p=>p.actor==='Paul'&&p.kind==='ins'))
 assert(!parts.some(p=>p.actor&&/Sender|regards/.test(p.text)))
 assert.equal(log[0].previous.body,'Play'+old)
 assert.equal(changes.draftRevisions({...current,signoffThrough:2},log).length,0)
})
test('Gmail receives the closing last, keeping links and opt-out intact',()=>{
 const link='https://example.test/',letter={body:'Hello\n\nKind regards,',links:{site:link,again:link},footer:'Opt out'}
 assert.equal(changes.composeText(letter),'Hello\n\n'+link+'\n\nOpt out\n\nKind regards,')
 assert.equal(changes.composeText({body:letter.body}),letter.body)
 assert.equal(changes.composeText({...letter,body:'Hello'}),'Hello\n\n'+link+'\n\nOpt out')
})

test('formatted email uses a single signature, keeps the footer last and escapes personal fields',()=>{
 const js=readFileSync(new URL('../../outreach/public/ui.js',import.meta.url),'utf8')
 const fn=runInNewContext(js.slice(js.indexOf('function linkedText('),js.indexOf('function msgHtml('))+';formattedLetter',{esc:s=>s.replaceAll('<','&lt;')})
 const t={body:'Hello\n\nKind regards,',mailStyle:{name:'Test <Sender>',title:'Writer'},footer:'Office • sender@example.test • Opt out'}
 const html=fn(t)
 assert.equal(html.split('Kind regards,').length,2)
 assert(html.includes('Hello<br><br><br>Kind regards,'))
 assert(html.includes('Test &lt;Sender>')&&!html.includes('tel:'))
 assert(html.includes('font-size:16px;line-height:21px;padding:19px'))
 assert.equal(html.split('<img ').length,3)
 assert(html.indexOf('Opt out')>html.indexOf('confidential'))
 assert(!fn(t,true).includes('style='))
 assert(fn(t,true).includes('asset=games.png'))
})

test('Reply saves a new draft without rewriting the sent message or inheriting approval',async()=>{
 const {call,auth}=setup()
 const owner=await auth('Paul',paul),editor=await auth('Mark',mark)
 const sent={...entry,state:'sent',lastSent:'2026-01-01T00:00:00Z',originalCopy:{body:'Older wording'}}
 const first={seq:1,id:entry.id,kind:'sent',snapshot:entry}
 assert.equal((await call({action:'sync',base:0,snapshot:{...fixture,threads:[sent],events:[first]}},worker)).status,200)
 const send=(action,rev,extra={},user=owner)=>call({action,id:entry.id,rev,...extra},user)
 assert.equal((await send('reply',1,{body:' '})).status,400)
 const saved=await (await send('reply',1,{body:'New text'},editor)).json()
 assert.equal(saved.threads[0].state,'review')
 assert.equal(saved.events[1].snapshot.body,entry.body)
 assert.equal((await send('reply',1,{body:'Stale'})).status,409)
 assert.equal((await send('approve',2,{},editor)).status,403)
 assert.equal((await send('approve',2)).status,200)
 const undone=await (await send('undo',3)).json()
 assert.equal(undone.threads[0].body,'New text')
})
