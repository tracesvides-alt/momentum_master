import {ownerRoute} from '../server/owner.mjs'
import {privateCollection} from '../server/collection.mjs'
import {canSync} from '../server/sync.mjs'

export function favoritesEndpoint(env,collection,clock=Date.now) {
  return ownerRoute({env,clock},async req=>{
    if(!canSync(env))return {status:503}
    if(req.method==='GET')return collection()
    if(req.headers['content-type']?.split(';')[0]!=='application/json')return {status:415}
    if(Number(req.headers['content-length'])>4096)return {status:413}
    let body
    try {
      body=typeof req.body==='string'?JSON.parse(req.body):req.body
      if(!body || typeof body!=='object' || Array.isArray(body))return {status:400}
      if(Buffer.byteLength(JSON.stringify(body))>4096)return {status:413}
    } catch {return {status:400}}
    return collection(body)
  })
}

export default favoritesEndpoint(process.env,privateCollection())
