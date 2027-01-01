// Optional release check. Only synthetic objects under a new random path, never the user's file.
import {randomUUID} from 'node:crypto'
import {get,put,del} from '@vercel/blob'
import {privateCollection} from '../server/collection.mjs'
import {canSync} from '../server/sync.mjs'

if (!canSync(process.env)) throw Error('Private store not configured for release')
const path='checks/'+randomUUID()+'.jwe'
let etag,phase='start'
const test=privateCollection({
  read:(_,opts)=>get(path,opts),
  write:async(_,body,opts)=>{
    const result=await put(path,body,opts)
    etag=result.etag
    return result
  }
})
const check=ok=>{if(!ok)throw Error('Unexpected result')}
try {
  phase='create'
  check((await test({op:'add',ticker:'EXAMPLE',version:0})).status===200)
  phase='read'
  check((await test()).body.items[0]==='EXAMPLE')
  phase='remove'
  check((await test({op:'remove',ticker:'EXAMPLE',version:1})).body.items.length===0)
  phase='stale write'
  check((await test({op:'add',ticker:'STALE',version:1})).status===409)
  phase='restore'
  check((await test({op:'restore',source:1,version:2})).status===200)
  check((await test()).body.items[0]==='EXAMPLE')
} catch { throw Error('Private store release check failed at '+phase) }
finally {
  if(etag){
    try {await del(path,{ifMatch:etag,abortSignal:AbortSignal.timeout(8000)})}
    catch {throw Error('Temporary check object cleanup failed')}
  }
}
console.log('Private store verified: create, read, remove, conflict, restore and cleanup')
