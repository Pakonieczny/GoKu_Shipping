import {getStore} from '@netlify/blobs'
import {serve, unavailable} from '../../outreach/core.mjs'
import {archive} from '../../outreach/archive.mjs'

// Verifier of a random 256-bit local operator key. No user password is embedded here.
const operatorFingerprint='3b76e3805ac25d570909d2003ca66fcfee63e7ae1efc5573fa44a73596cdde11'
export default async function outreachDesk(request,context){
 try{
  if(context.deploy.context!=='production')return new Response('Not found.',{status:404})
  return await serve(request,archive(()=>getStore({name:'onepg-outreach-v1',consistency:'strong'})),operatorFingerprint)
 }catch(e){
  console.error('Outreach request failed',e?.name,typeof e?.status==='number'?e.status:'')
  return unavailable()
 }
}
export const config = { rateLimit: {action:'rate_limit',aggregateBy:['ip','domain'],windowLimit:60,windowSize:60} };
