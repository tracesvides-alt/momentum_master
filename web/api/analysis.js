import {timingSafeEqual} from 'node:crypto'
import {ownerRoute} from '../server/owner.mjs'
import {canSync} from '../server/sync.mjs'
import {analysisService} from '../server/analysis.mjs'

export function analysisEndpoint(env,run){
  const enabled=()=>canSync(env)&&env.MM_PRIVATE_QUOTES==='enabled'
  const owner=ownerRoute({env},async req=>{
    if(req.method!=='PUT')return {status:405}
    if(!enabled())return {status:200,body:{disabled:true}}
    return {status:200,body:await run(false)}
  })
  return async(req,res)=>{
    if(req.method!=='GET')return owner(req,res)
    // Cron never returns owner data. No query parameters or arbitrary ticker input.
    res.setHeader('Cache-Control','private, no-store')
    const auth=Buffer.from(req.headers.authorization||'')
    const expected=Buffer.from('Bearer '+env.CRON_SECRET)
    if(!enabled() || !env.CRON_SECRET || env.CRON_SECRET.length<32 ||
      req.headers.host!=='momentum-master-self.vercel.app' || req.url.includes('?') ||
      auth.length!==expected.length || !timingSafeEqual(auth,expected)){
      res.statusCode=404
      return res.end()
    }
    try{
      const result=await run(true)
      res.statusCode=result.pending||Object.values(result.items).some(x=>x.status==='failed')?503:204
    }catch{res.statusCode=503}
    res.end()
  }
}

export default analysisEndpoint(process.env,analysisService())
