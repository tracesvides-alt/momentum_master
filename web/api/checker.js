import {priceReader} from '../server/price-analysis.mjs'
import {profileReader} from '../server/profile.mjs'
import {ownerRoute} from '../server/owner.mjs'
import {canSync} from '../server/sync.mjs'
import {makeReader} from '../server/source.mjs'
import {privateCollection} from '../server/collection.mjs'
import {checkerService} from '../server/checker.mjs'
import initial from '../server/initial.mjs'

export function checkerEndpoint(env,run) {
  return ownerRoute({env},async req=>{
    if(env.MM_CHECKER==='disabled')return {status:404}
    if(req.method!=='PUT')return {status:405}
    if(req.headers['content-type']?.split(';')[0]!=='application/json' ||
      Number(req.headers['content-length'])>512)return {status:400}
    let input
    try {
      const raw=typeof req.body==='string'?req.body:JSON.stringify(req.body)
      if(Buffer.byteLength(raw)>512)return {status:400}
      input=JSON.parse(raw)
    }catch{return {status:400}}
    if(input?.context==='personal' && !canSync(env))return {status:404}
    const view=req.headers['x-mm-view']
    if(view && !['prices','profile'].includes(view))return {status:400}
    return run(input,view==='prices'?'prices':view==='profile')
  })
}

const lookup=process.env.MM_CHECKER_PROFILE==='disabled'?null:profileReader()
export default checkerEndpoint(process.env,checkerService({
  market:makeReader({initial}),collection:privateCollection(),
  lookup,prices:process.env.MM_CHECKER_PRICES==='disabled'?null:priceReader({profile:lookup}),
  privateQuotes:process.env.MM_PRIVATE_QUOTES==='enabled'
}))
