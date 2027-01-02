import {isTicker} from '../src/favorites.mjs'

// No quote symbols, provider cookies or provider failures in logs.
const silent=()=>{}
const hosts=new Set(['finance.yahoo.com','query1.finance.yahoo.com','query2.finance.yahoo.com'])
let client
async function provider(ticker,signal) {
  const {default:YahooFinance}=await import('yahoo-finance2')
  client??=new YahooFinance({versionCheck:false,
    logger:{info:silent,warn:silent,error:silent,log:silent,debug:silent,dir:silent}})
  const guarded=async(input,options)=>{
    const url=new URL(input)
    if(url.protocol!=='https:' || !hosts.has(url.host) || url.username || url.password)
      throw Error('Unexpected provider')
    const response=await fetch(url,{...options,signal,cache:'no-store',redirect:'manual'})
    if(Number(response.headers.get('content-length'))>4000000)throw Error('Oversize')
    return response
  }
  return client.quoteSummary(ticker,{modules:['price','assetProfile','summaryDetail',
    'defaultKeyStatistics','calendarEvents']},{validateResult:false,fetch:guarded})
}

const text=(s,n)=>typeof s==='string'?s.replace(/[\u0000-\u001f]/g,' ').trim().slice(0,n):''
const positive=n=>Number.isFinite(n)&&n>0?n:null
const ny=new Intl.DateTimeFormat('en-CA',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit'})
const session=d=>d instanceof Date && Number.isFinite(d.getTime())?ny.format(d):null

export function normalizeProfile(ticker,raw,now) {
  const {price,assetProfile:info,summaryDetail:metrics,defaultKeyStatistics:stats,calendarEvents}=raw
  if(price?.symbol!==ticker || price.currency!=='USD' || !['EQUITY','ETF'].includes(price.quoteType))
    throw Error('Unavailable')
  const retrievedAt=new Date(now).toISOString()
  if(price.quoteType==='ETF')return {etf:true,retrievedAt}
  const yieldRatio=metrics?.dividendYield
  const earnings=calendarEvents?.earnings?.earningsDate
  const summary=text(info?.longBusinessSummary,2500)
  const dates=Array.isArray(earnings)?earnings.map(session).filter(Boolean).sort():[]
  return {retrievedAt,summary:summary.length>600?summary.slice(0,600)+'…':summary||null,
    sector:text(info?.sector,80)||null,industry:text(info?.industry,100)||null,
    cap:positive(price.marketCap),forwardPE:positive(metrics?.forwardPE),
    trailingPE:positive(metrics?.trailingPE),pbr:positive(stats?.priceToBook),
    dividendPct:Number.isFinite(yieldRatio)&&yieldRatio>=0&&yieldRatio<=1?yieldRatio*100:null,
    earnings:dates.find(d=>d>session(new Date(now)))||null}
}

// Process-local and bounded. Verify membership on every call, before looking in this cache.
export function profileReader({load=provider,clock=Date.now,timeout=12000}={}) {
  const cache=new Map()
  let active=0
  return async (ticker,scope)=>{
    if(!isTicker(ticker))return null
    const key=scope+'|'+ticker,now=clock(),old=cache.get(key)
    if(old && old.until>now)return old.result
    if(active>=3)return null
    for(const [k,v] of cache)if(v.until<=now)cache.delete(k)
    if(cache.size>=100)cache.delete(cache.keys().next().value)
    const item={until:Infinity}
    active++
    const controller=new AbortController()
    const deadline=new Promise(resolve=>{
      item.timer=setTimeout(()=>{controller.abort();resolve(null)},timeout)
    })
    const lookup=Promise.resolve().then(()=>load(ticker,controller.signal))
      .then(raw=>normalizeProfile(ticker,raw,clock())).catch(()=>null)
    item.result=Promise.race([lookup,deadline]).then(result=>{
      clearTimeout(item.timer)
      active--
      item.until=clock()+(result?900000:15000)
      return result
    })
    cache.set(key,item)
    return item.result
  }
}
