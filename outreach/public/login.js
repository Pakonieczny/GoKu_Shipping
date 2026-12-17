'use strict'
const form=document.querySelector('form'),notice=document.querySelector('#error')
form.addEventListener('submit',async event=>{
 event.preventDefault()
 const button=form.querySelector('button')
 if(button.disabled)return
 notice.hidden=true
 button.disabled=true
 button.textContent='Signing in…'
 try{
  const response=await fetch('/.netlify/functions/outreachDesk',{
   method:'POST',headers:{'Content-Type':'application/json','X-Outreach':'desk'},cache:'no-store',
   body:JSON.stringify({action:'login',username:form.elements.username.value,password:form.elements.password.value})
  })
  const answer=await response.json()
  if(response.ok&&answer.ok){
   form.reset()
   history.replaceState(null,'','/'+location.search+(location.hash||'#x'))
   location.reload()
   return
  }
  notice.textContent=answer.error||'Could not sign in.'
 }catch{notice.textContent='Unable to connect. Please try again.'}
 notice.hidden=false
 button.disabled=false
 button.textContent='Sign in'
 form.elements.password.select()
})
