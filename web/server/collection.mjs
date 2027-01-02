import {get,put} from '@vercel/blob'
import {CompactEncrypt,compactDecrypt,base64url} from 'jose'
import {applyChange,fresh,validState} from '../src/favorites.mjs'

// The path never depends on the request. No user data in object names, URLs or errors.
const file='personal/mobile/favorites-v1.jwe'

export function privateCollection({read=get,write=put,key=process.env.MM_FAVORITES_KEY}={}) {
  const seal=state=>new CompactEncrypt(new TextEncoder().encode(JSON.stringify(state)))
    .setProtectedHeader({alg:'dir',enc:'A256GCM',typ:'mm-favorites-v1'}).encrypt(base64url.decode(key))
  async function open(data) {
    const {plaintext,protectedHeader}=await compactDecrypt(data,base64url.decode(key),{
      keyManagementAlgorithms:['dir'],contentEncryptionAlgorithms:['A256GCM']
    })
    if(protectedHeader.typ!=='mm-favorites-v1')throw Error('Invalid type')
    return JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(plaintext))
  }
  const options=()=>({access:'private',abortSignal:AbortSignal.timeout(7500)})
  async function load() {
    // The validator must correspond to the stored bytes, not a compressed
    // HTTP representation. Always bypass the cache and request identity.
    const response=await read(file,{...options(),useCache:false,
      headers:{'accept-encoding':'identity','cache-control':'no-cache'}})
    if(response===null)return {state:fresh(),etag:null}
    if(response.statusCode!==200 || !response.stream || !response.blob.etag || response.blob.size>48000)throw Error('Unavailable')
    const data=await new Response(response.stream).text()
    if(data.length>48000)throw Error('Unavailable')
    const state=await open(data)
    if(!validState(state))throw Error('Invalid favorites state')
    return {state,etag:response.blob.etag}
  }
  return async function request(change) {
    const {state,etag}=await load()
    if(change===undefined)return {status:200,body:state}
    const result=applyChange(state,change)
    if(result.status!==200 || result.body===state)return result
    try {
      const sealed=await seal(result.body)
      await write(file,sealed,{...options(),addRandomSuffix:false,contentType:'application/octet-stream',
        cacheControlMaxAge:60,...(etag?{allowOverwrite:true,ifMatch:etag}:{allowOverwrite:false})})
      return result
    }catch{
      // A concurrent first creation can be a generic "already exists" error.
      // A failed storage precondition does not necessarily imply another
      // revision. Never retry blindly or report a conflict with unchanged data.
      const latest=(await load()).state
      if(JSON.stringify(latest)===JSON.stringify(result.body))return {status:200,body:latest}
      if(latest.version>state.version)return {status:409,body:latest}
      throw Error('Write not confirmed')
    }
  }
}
