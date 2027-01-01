import {get,put,BlobPreconditionFailedError} from '@vercel/blob'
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
    const response=await read(file,{...options(),useCache:false})
    if(response===null)return {state:fresh(),etag:null}
    if(response.statusCode!==200 || !response.stream || !response.blob.etag || response.blob.size>48000)throw Error('Unavailable')
    const state=await open(await new Response(response.stream).text())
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
        ...(etag?{ifMatch:etag}:{allowOverwrite:false})})
      return result
    }catch(error){
      // A concurrent first creation can be a generic "already exists" error.
      // After a timeout the previous write may also have completed. Never retry blindly.
      const latest=(await load()).state
      if(error instanceof BlobPreconditionFailedError || latest.version!==state.version)return {status:409,body:latest}
      throw Error('Write not confirmed')
    }
  }
}
