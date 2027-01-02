// Optional release check. Only synthetic objects under a new random path, never the user's file.
import {randomUUID} from 'node:crypto'
import {get,put,del,head} from '@vercel/blob'
import {privateCollection} from '../server/collection.mjs'
import {canSync} from '../server/sync.mjs'
import {limit,retained} from '../src/favorites.mjs'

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
const tickers=Array.from({length:limit},(_,i)=>'EXAMPLE'+String(i).padStart(3,'0')+'.TESTX')
async function compareValidators(label) {
  const options={access:'private',useCache:false,abortSignal:AbortSignal.timeout(7500)}
  const [metadata,previous,identity]=await Promise.all([
    head(path,{abortSignal:AbortSignal.timeout(7500)}),
    get(path,options),
    get(path,{...options,headers:{'accept-encoding':'identity','cache-control':'no-cache'}})
  ])
  try{
    check(previous?.statusCode===200 && identity?.statusCode===200)
    console.log('Private store validators '+label+': bytes='+metadata.size+
      ', legacyMatches='+String(previous.blob.etag===etag)+
      ', legacyEncoding='+(previous.headers.get('content-encoding')??'identity')+
      ', identityMatches='+String(identity.blob.etag===etag)+
      ', metadataMatches='+String(metadata.etag===etag))
    check(identity.blob.etag===etag)
  }finally{
    await Promise.all([previous?.stream?.cancel(),identity?.stream?.cancel()])
  }
}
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
  phase='sequential additions'
  let current=(await test({op:'remove',ticker:'EXAMPLE',version:3})).body
  for(const ticker of tickers.slice(0,20)){
    phase='sequential addition '+(current.items.length+1)
    const expected=[...current.items,ticker]
    const response=await test({op:'add',ticker,version:current.version})
    check(response.status===200 && response.body.items.join()===expected.join())
    current=(await test()).body
    check(current.items.join()===expected.join())
    if([7,12,20].includes(current.items.length))await compareValidators(String(current.items.length))
  }
  phase='100 items'
  const imported=await test({op:'import',items:tickers,version:current.version})
  check(imported.status===200 && imported.body.items.join()===tickers.join())
  current=(await test()).body
  check(current.items.join()===tickers.join())
  check((await test({op:'add',ticker:'EXTRA',version:current.version})).status===422)
  phase='full history'
  for(let i=0;i<retained/2;i++){
    const ticker=tickers.at(-1)
    const before=current.version
    const removed=await test({op:'remove',ticker,version:before})
    check(removed.status===200 && removed.body.items.length===limit-1)
    const added=await test({op:'add',ticker,version:removed.body.version})
    check(added.status===200 && added.body.items.join()===tickers.join())
    current=(await test()).body
    check(current.version===before+2 && current.items.join()===tickers.join())
  }
  await compareValidators('full history')
  phase='restore full history'
  check(current.history.length===retained)
  const restored=await test({op:'restore',source:current.version-1,version:current.version})
  check(restored.status===200 && restored.body.items.length===limit-1)
  const verified=(await test()).body
  check(verified.version===restored.body.version && verified.items.join()===tickers.slice(0,-1).join())
} catch { throw Error('Private store release check failed at '+phase) }
finally {
  if(etag){
    try {await del(path,{ifMatch:etag,abortSignal:AbortSignal.timeout(8000)})}
    catch {throw Error('Temporary check object cleanup failed')}
  }
}
console.log('Private store verified: 20 sequential additions, 100 items, limit, full 10-version history, conflict, restore and cleanup')
