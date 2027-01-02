import {timingSafeEqual} from 'node:crypto'
import {refreshListings} from '../server/listings.mjs'

export function listingsEndpoint(env,refresh){
  return async(req,res)=>{
    res.setHeader('Cache-Control','private, no-store')
    const auth=Buffer.from(req.headers.authorization||'')
    const expected=Buffer.from('Bearer '+env.CRON_SECRET)
    if(env.VERCEL_ENV!=='production'||!env.BLOB_READ_WRITE_TOKEN||
      req.headers.host!=='momentum-master-self.vercel.app'||req.method!=='GET'||req.url!=='/api/listings'||
      !env.CRON_SECRET||env.CRON_SECRET.length<32||auth.length!==expected.length||!timingSafeEqual(auth,expected)){
      res.statusCode=404
      return res.end()
    }
    try{
      const result=await refresh()
      if(result.updated)console.log('US directory refreshed',result.sourceDate,result.counts.total,result.supplement)
      res.statusCode=204
    }catch{
      console.error('US directory refresh failed')
      res.statusCode=503
    }
    res.end()
  }
}
export default listingsEndpoint(process.env,refreshListings)
