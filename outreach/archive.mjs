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
 return {
  profile:()=>read('access-v1'),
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
