import {conflict} from './core.mjs'

// Immutable, encrypted document versions. Only one writer can create a given
// successor. No mutable "latest" pointer, in-place changes or automatic retries.
export function archive(openStore){
 let store
 const buckets=()=>store??=openStore()
 const read=key=>buckets().get(key,{type:'json',consistency:'strong'})
 const add=async(key,value)=>(await buckets().setJSON(key,value,{onlyIfNew:true})).modified
 async function latest(){
  const {blobs}=await buckets().list({prefix:'editions/'})
  const last=blobs.map(b=>b.key).filter(k=>/^editions\/\d{12}$/.test(k)).sort().at(-1)
  if(!last)return {number:0,record:null}
  const record=await read(last)
  if(!record)throw Error('Missing version')
  return {number:Number(last.split('/')[1]),record}
 }
 // Keep the original encryption key and editor account untouched. A replacement
 // administrator login is a complete verifier, never a patch to the shared key.
 const admin='admin-login-v1'
 return {
  async profile(){
   const [base,login]=await Promise.all([
    read('access-v1'),buckets().getWithMetadata(admin,{type:'json',consistency:'strong'})
   ])
   if(!base||!login)return base
   if(!login.etag||!login.data?.proof||!login.data.salt)throw Error('Invalid login record')
   return {...base,paul:login.data,adminTag:login.etag}
  },
  async replaceAdmin(verifier,tag){
   const condition=tag?{onlyIfMatch:tag}:{onlyIfNew:true}
   return (await buckets().setJSON(admin,verifier,condition)).modified
  },
  provision:value=>add('access-v1',value),
  read:async()=>(await latest()).record,
  async append(fn){
   const {number,record}=await latest()
   let next
   const response=await fn(record,value=>{next=value})
   if(!next)return response
   const added=await add('editions/'+String(number+1).padStart(12,'0'),next)
   return added?response:conflict()
  }
 }
}
