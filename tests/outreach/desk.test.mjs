import {test} from 'node:test'
import assert from 'node:assert/strict'
import {createHmac,randomBytes} from 'node:crypto'
import {serve} from '../../outreach/core.mjs'
const site='https://outreach.goldenspike.app',api='/.netlify/functions/outreachDesk'
const h=(key,v)=>createHmac('sha256',key).update(v).digest(),root=randomBytes(32)
const derive=k=>h(root,'outreach/v1/'+k).toString('base64url')
const mark=randomBytes(8).toString('hex'),paul=derive('login/admin').slice(0,24)
const verifier=h(derive('login/viewer').slice(0,24),mark).toString('hex')
const worker={Authorization:'Bearer '+derive('operator')}
const entry={id:'01',rev:1,state:'review',sender:'owner@example.test',destination:'https://example.test/',name:'Test',links:{},body:'Private fixture',subject:'',block:''}
const fixture={version:1,threads:[entry],events:[{seq:1,kind:'update'}],suppressed:[],sender:entry.sender}
function setup(){
 let rec,failed=0
 const store={read:async()=>rec,transaction:async f=>f(rec,x=>{rec=x}),locked:async()=>failed>=6,failedLogin:async()=>++failed<=6}
 const call=async(body,headers={},path=api,now=21000,host=site)=>{
  const opts={headers:{Origin:site,'X-Outreach':'desk','Content-Type':'application/json',...headers}}
  if(body)Object.assign(opts,{body:JSON.stringify(body),method:'POST'})
  return serve(new Request(host+path,opts),root.toString('hex'),store,verifier,now)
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
 assert.equal((await call(null,{Cookie:v.Cookie.replace('viewer','admin')})).status,401)
 assert.equal((await call(null,v,api,60000)).status,401)
 assert.match((await call({action:'logout'},v)).headers.get('set-cookie'),/Max-Age=0/)
})
test('Mark can read, cannot edit, approve, release, import or impersonate Paul',async()=>{
 const {call,auth,store}=setup()
 const init={action:'sync',snapshot:fixture,base:0}
 assert.equal((await call(init,worker)).status,200)
 assert(!JSON.stringify(await store.read()).includes(entry.body))
 const v=await auth('mark',mark)
 const info=await (await call(null,v)).json()
 assert.equal(info.role,'viewer');assert.equal(info.threads[0].body,entry.body)
 assert.equal(info.suppressed,undefined)
 for(const action of ['edit','approve','undo','resume','hold','sync','sent','received','new']){
  assert.equal((await call({...init,role:'admin',id:'01',rev:1,action},v)).status,403)
 }
 assert.deepEqual(await (await call(null,worker)).json(),fixture)
 assert.equal((await call(null,v,api+'?since=1&as=viewer')).status,204)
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
