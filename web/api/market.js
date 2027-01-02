import {canSync} from '../server/sync.mjs'
import {ownerRoute} from '../server/owner.mjs'
import {parseArchive} from '../server/discovery.mjs'
import {makeReader,weeklySource} from '../server/source.mjs'
import initial from '../server/initial.mjs'

export function endpoint(env,read,clock=Date.now,archive=weeklySource) {
  return ownerRoute({env,clock,session:true},async(req,expires)=>{
    const market=await read()
    if(req.headers['x-mm-view']==='weekly') {
      const {generation_id:id,trading_date:date}=market.current
      return {status:200,body:{generation:id,...parseArchive(await archive(id),date)}}
    }
    return {status:200,body:{...market,expires,checkerEnabled:env.MM_CHECKER!=='disabled',syncedFavorites:canSync(env),
      pricesEnabled:env.MM_CHECKER_PRICES!=='disabled',personalPrices:canSync(env)&&env.MM_PRIVATE_QUOTES==='enabled'}}
  })
}

export default endpoint(process.env,makeReader({initial}))
