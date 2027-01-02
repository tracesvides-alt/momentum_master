import {canSync} from '../server/sync.mjs'
import {ownerRoute} from '../server/owner.mjs'
import {makeReader} from '../server/source.mjs'
import initial from '../server/initial.mjs'

export function endpoint(env,read,clock=Date.now) {
  return ownerRoute({env,clock,session:true},async(req,expires)=>({
    status:200,body:{...await read(),expires,syncedFavorites:canSync(env)}
  }))
}

export default endpoint(process.env,makeReader({initial}))
