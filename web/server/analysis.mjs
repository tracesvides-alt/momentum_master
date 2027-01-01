import {get,put} from '@vercel/blob'
import {CompactEncrypt,compactDecrypt,base64url} from 'jose'
import {quote} from './quote.mjs'
import {privateCollection} from './collection.mjs'
import {makeReader,referenceData} from './source.mjs'
import initial from './initial.mjs'

const path='personal/mobile/analysis-v1.jwe'
const type='mm-analysis-v1'
const options=()=>({access:'private',abortSignal:AbortSignal.timeout(7000)})

export function analysisService({market=makeReader({initial}),collection=privateCollection(),
  key=process.env.MM_FAVORITES_KEY,read=get,write=put,lookup=quote,reference=referenceData,clock=Date.now}={}){
  async function load(){
    const response=await read(path,{...options(),useCache:false,headers:{'accept-encoding':'identity','cache-control':'no-cache'}})
    if(response===null)return {items:{}}
    if(response.statusCode!==200 || !response.blob.etag || response.blob.size>160000)throw Error('Cache unavailable')
    const {plaintext,protectedHeader}=await compactDecrypt(await new Response(response.stream).text(),
      base64url.decode(key),{keyManagementAlgorithms:['dir'],contentEncryptionAlgorithms:['A256GCM']})
    if(protectedHeader.typ!==type)throw Error('Unexpected payload')
    return {...JSON.parse(new TextDecoder().decode(plaintext)),etag:response.blob.etag}
  }

  async function run(scheduled){
    const {body:list}=await collection()
    const {current}=await market()
    const date=current.trading_date
    const missing=list.items.filter(t=>!current.stocks[t])
    const cache=await load()
    const items={},queue=[]
    for(const t of missing){
      const old=cache.items[t]
      if(cache.date===date && cache.generation===current.generation_id && old && (!['ready','short'].includes(old.status)||old.returns) && (old.status!=='failed'||clock()-old.at<300000))items[t]=old
      else queue.push(t)
    }
    const batch=queue.slice(0,scheduled?100:4)
    const deadline=clock()+(scheduled?220000:11000)
    let index=0
    async function worker(){
      while(index<batch.length && clock()<deadline){
        const ticker=batch[index++]
        try{items[ticker]=await lookup(ticker,date)}
        catch{items[ticker]={status:'failed',at:clock()}}
      }
    }
    const [info]=await Promise.all([batch.length?reference(current.generation_id):{},worker(),worker()])
    for(const ticker of batch.slice(0,index)){
      const result=items[ticker]
      if(!result.price)continue
      const earnings=info.earnings?.[ticker]
      const industry=info.companies?.[ticker]?.industry
      result.earnings=typeof earnings==='string' && /^\d{4}-\d{2}-\d{2}$/.test(earnings) && earnings>=date?earnings:null
      result.industry=typeof industry==='string'?industry.slice(0,60):null
    }
    if(index || Object.keys(cache.items).some(t=>!missing.includes(t))){
      // Never persist results against a list edited during a slow fetch.
      if((await collection()).body.version!==list.version)throw Error('List changed')
      const bytes=new TextEncoder().encode(JSON.stringify({date,generation:current.generation_id,items}))
      const encrypted=await new CompactEncrypt(bytes).setProtectedHeader({alg:'dir',enc:'A256GCM',typ:type})
        .encrypt(base64url.decode(key))
      await write(path,encrypted,{...options(),addRandomSuffix:false,contentType:'application/octet-stream',
        cacheControlMaxAge:60,...(cache.etag?{allowOverwrite:true,ifMatch:cache.etag}:{allowOverwrite:false})})
    }
    return {date,version:list.version,items,pending:queue.length-index}
  }
  let pending
  return scheduled=>{
    if(scheduled)return run(true)
    pending??=run(false).finally(()=>{pending=null})
    return pending
  }
}
