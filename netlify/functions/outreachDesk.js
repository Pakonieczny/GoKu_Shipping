import {createHash} from 'node:crypto'
import {serve, unavailable} from '../../outreach/core.mjs'
let storage
async function db(){
 if(!storage){
  const {Firestore}=await import('@google-cloud/firestore')
  const fs=new Firestore({projectId:process.env.FIREBASE_PROJECT_ID,credentials:{
   client_email:process.env.FIREBASE_CLIENT_EMAIL,private_key:process.env.FIREBASE_PRIVATE_KEY.replace(/\\n/g,'\n')
  }})
  const ref=fs.collection('OnePromptGamesOutreach').doc('desk-v1')
  const bucket=ip=>fs.collection('OnePromptGamesOutreach').doc('attempt-'+createHash('sha256').update(ip).digest('hex'))
  storage={
    locked:async(ip,now)=>{
      const d=(await bucket(ip).get()).data()
      return !!d&&d.until>now&&d.failures>=6
    },
    failedLogin:(ip,now)=>fs.runTransaction(async tr=>{
      const log=bucket(ip),d=(await tr.get(log)).data()
      if(d&&d.until>now&&d.failures>=6)return false
      tr.set(log,d&&d.until>now?{until:d.until,failures:d.failures+1}:{until:now+600,failures:1})
      return true
    }),
    read:async()=> (await ref.get()).data(),
    transaction:fn=>fs.runTransaction(async tr=>fn((await tr.get(ref)).data(),value=>tr.set(ref,value)))}
 }
 return storage
}
export default async function outreachDesk(request,context){
 try{
  if(context.deploy.context!=='production')return new Response('Not found.',{status:404})
  return await serve(request,Netlify.env.get('ONEPG_DESK_KEY_V1'),{
    read:async()=> (await db()).read(), transaction:async fn=>(await db()).transaction(fn),
    failedLogin:async now=>(await db()).failedLogin(context.ip,now),
    locked:async now=>(await db()).locked(context.ip,now)
  },Netlify.env.get('ONEPG_READ_V1'))
 }catch(e){
  console.error('Outreach request failed',e?.name,typeof e?.code==='number'?e.code:'')
  return unavailable()
 }
}
