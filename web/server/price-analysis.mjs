import {priceHistory} from './quote.mjs'
import {previous} from './sessions.mjs'
import {analyzePrices} from '../src/price-analysis.mjs'

const sectors=new Map(Object.entries({
  Technology:'XLK','Financial Services':'XLF',Healthcare:'XLV','Consumer Cyclical':'XLY',
  'Consumer Defensive':'XLP',Energy:'XLE',Industrials:'XLI','Basic Materials':'XLB',
  'Real Estate':'XLRE',Utilities:'XLU','Communication Services':'XLC'
}))
const offset=(date,n)=>new Date(Date.parse(date)+86400000*n).toISOString().slice(0,10)

// Friday holidays can close a week on Thursday. Never include a partial trading week.
export function completedWeek(date){
  const saturday=offset(date,6-new Date(date).getUTCDay())
  const end=previous(saturday)
  return end<=date?end:previous(offset(saturday,-7))
}

// Keep the continuous suffix only. Older sessions outside the app calendar
// use SPY's actual session dates. Never fill a missing price with a prior close.
export function contiguous(rows,benchmark){
  let start=rows.length-1
  while(start>0){
    const day=rows[start].day,prior=rows[start-1].day
    const index=(benchmark?.length??0)-(rows.length-start)
    if(day>'2026-01-02'){
      if(previous(day)!==prior)break
    }else if(benchmark && index>0 && (benchmark[index]?.day!==day || benchmark[index-1]?.day!==prior))break
    else if(Date.parse(day)-Date.parse(prior)>5*86400000)break
    start--
  }
  return rows.slice(start)
}

export function priceReader({history=priceHistory,profile,clock=Date.now}={}){
  const cache=new Map()
  let active=0
  function read(ticker,date,scope){
    const key=scope+'|'+date+'|'+ticker
    const now=clock(),old=cache.get(key)
    if(old && old.until>now)return old.result
    if(active>=8)return Promise.resolve(null)
    for(const [k,v] of cache)if(v.until<=now)cache.delete(k)
    if(cache.size>=48)cache.delete(cache.keys().next().value)
    const item={until:Infinity}
    active++
    item.result=Promise.resolve().then(()=>history(ticker,date)).catch(()=>null).then(rows=>{
      active--
      const valid=rows?.length && rows.at(-1).day===date
      item.until=clock()+(valid?900000:15000)
      return valid?rows:null
    })
    cache.set(key,item)
    return item.result
  }

  return async ({ticker,date,scope,expected,theme})=>{
    const benchmark=t=>read(t,date,'benchmark')
    const group=async()=>{
      if(theme || !profile)return {}
      const info=await profile(ticker,scope).catch(()=>null)
      const etf=sectors.get(info?.sector)
      return etf?{etf,sector:await benchmark(etf)}:{}
    }
    const [raw,market,{etf,sector}]=await Promise.all([
      read(ticker,date,scope),benchmark('SPY'),group()
    ])
    if(!raw)return null
    if(expected && Math.abs(raw.at(-1).close/expected-1)>.005)return null
    const spy=market?contiguous(market):null
    const bars=contiguous(raw,spy)
    const report=analyzePrices({bars,weekEnd:completedWeek(date),spy,
      sector:sector?contiguous(sector,spy):null,etf})
    return {...report,gap:bars.length<raw.length,spyMissing:!spy,sectorMissing:!!etf&&!sector}
  }
}
