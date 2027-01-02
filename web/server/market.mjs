import {universe} from './universe.mjs'
import {parse} from 'csv-parse/sync'
import {groups,periods} from '../src/market.mjs'
import {persistentLeaders} from '../src/persistence.mjs'
import {latestClose,previous} from './sessions.mjs'

const etfs=new Set(universe.themes.map(v=>v.ticker))
const fields=Object.keys(periods)
const horizons=fields.filter(key=>key!=='YTD')
const benchmark=['^GSPC','^NDX','^DJI','^RUT']
const assets=[...benchmark,'BTC-USD','GC=F']
const metrics=['Price','RVOL','RSI','DailyPct','BullScore','SMA50Dist','ADX','High50','MACD','MACD_Signal','Chandelier_Exit']
const map=(keys,fn)=>Object.fromEntries(keys.map(k=>[k,fn(k)]))
const requireValid=ok=>{if(!ok)throw Error('Invalid market data')}
function number(value) {
  if(typeof value==='string' && /^[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?$/.test(value)) value=Number(value)
  requireValid(Number.isFinite(value))
  return value
}

export function readStocks(csv) {
  const rows=parse(csv,{bom:true,skip_empty_lines:true,max_record_size:10000,columns:header=>{
    requireValid(new Set(header).size===header.length && ['Ticker','Price','RVOL','RSI',...fields].every(k=>header.includes(k)))
    return header
  }})
  requireValid(rows.length>=636 && rows.length<=3000)
  const stocks=Object.create(null)
  for(const row of rows) {
    const t=row.Ticker
    requireValid(/^[A-Z0-9^][A-Z0-9._=-]{0,31}$/.test(t) && !stocks[t] && number(row.Price)>0)
    stocks[t]={price:number(row.Price),rvol:number(row.RVOL),rsi:row.RSI===''?null:number(row.RSI),
      returns:map(fields,key=>number(row[key]))}
    if(etfs.has(t))stocks[t].flags=(row.Signal??'').slice(0,48).replace(/[^⚡🐂🛒🐻🔥🧊✨💀🤐🚀]/gu,'')
  }
  // Same consistency rule as momentum_views.rank_stocks. Preserve CSV order for ties.
  const rankings=map(fields,key=>{
    const shorter=key==='YTD'?[]:horizons.slice(0,horizons.indexOf(key))
    const diff=(a,b)=>stocks[a].returns[key]-stocks[b].returns[key]
    const top=Object.keys(stocks).filter(t=>shorter.every(s=>stocks[t].returns[s]<=stocks[t].returns[key]))
    return {top:top.sort((a,b)=>diff(b,a)),bottom:Object.keys(stocks).sort(diff)}
  })
  const ties=map(fields,key=>{
    const sorted=rankings[key].bottom
    const equal=(t,i)=>stocks[t].returns[key]===stocks[sorted[i]]?.returns[key]
    return sorted.filter((t,i)=>equal(t,i-1)||equal(t,i+1))
  })
  return {stocks,rankings,ties}
}

export function readSignals(raw,stocks) {
  requireValid(Object.keys(raw).length===Object.keys(groups).length)
  return map(Object.keys(groups),group=>{
    const seen=new Set()
    requireValid(Array.isArray(raw[group]))
    return raw[group].map(row=>{
      const t=row.Ticker
      requireValid(typeof t==='string' && !!stocks[t] && !seen.has(t))
      seen.add(t)
      requireValid(typeof row.Reason==='string' && row.Reason.trim() && row.Reason.length<=240)
      requireValid(Math.abs(number(row.Price)-stocks[t].price)<1e-6 && Math.abs(number(row.DailyPct)-stocks[t].returns['1d'])<1e-6)
      return {Ticker:t,Reason:row.Reason,...map(metrics,k=>number(row[k]))}
    })
  })
}

export function readDay(stamp,raw,revision,now) {
  const text=stamp.trim()
  requireValid(/^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d$/.test(text))
  const generated_at=text.replace(' ','T')+'+09:00'
  const ms=Date.parse(generated_at)
  requireValid(ms<=now+60000 && Math.abs(ms-Date.parse(revision.commit.committer.date))<3600000)
  requireValid(new Date(ms+32400000).toISOString().slice(0,19)===generated_at.slice(0,19))
  const trading_date=latestClose(ms)
  const indices=map(assets,k=>{
    const item=raw[k]
    requireValid(item.error===false && number(item.price)>0 && typeof item.name==='string' && item.name.length<=40)
    return {name:item.name,price:number(item.price),returns:map(fields,p=>number(item.returns[p])),
      as_of:benchmark.includes(k)?trading_date:null}
  })
  return {schema_version:1,generation_id:revision.sha,generated_at,trading_date,previous_trading_date:previous(trading_date),indices}
}

function consecutive(a,b) {
  if(a.trading_date!==b.previous_trading_date)return false
  return benchmark.every(k=>{
    const old=a.indices[k],today=b.indices[k]
    return Math.abs((today.price/old.price-1)*100-today.returns['1d'])<0.05
  })
}

// Legacy stock 5d spans four intervals. Compound the preceding session's
// legacy 5d return with the following 1d return for a true five-interval return.
export function sectorStrength(day,priorDay,olderDay,stocks,prior,older) {
  if(!priorDay || !olderDay || !prior || !older ||
    priorDay.trading_date!==day.previous_trading_date ||
    olderDay.trading_date!==priorDay.previous_trading_date ||
    !consecutive(priorDay,day) || !consecutive(olderDay,priorDay))return null
  const benchmark=day.indices['^GSPC']?.returns['5d']
  const previousBenchmark=priorDay.indices['^GSPC']?.returns['5d']
  if(!Number.isFinite(benchmark)||!Number.isFinite(previousBenchmark))return null
  const continuous=(a,b)=>a && b && b.price>0 &&
    Number.isFinite(a.returns?.['1d']) &&
    Math.abs((a.price/b.price-1)*100-a.returns['1d'])<0.1
  const rows=universe.sectors.map(sector=>{
    const members=[]
    for(const ticker of new Set(sector.tickers)){
      const a=stocks[ticker],b=prior.stocks[ticker],c=older.stocks[ticker]
      if(!continuous(a,b)||!continuous(b,c)||
        !Number.isFinite(b.returns['5d'])||!Number.isFinite(c.returns['5d']))continue
      const compound=(daily,four)=>( (1+daily/100)*(1+four/100)-1 )*100
      members.push({ticker,current:compound(a.returns['1d'],b.returns['5d']),
        previous:compound(b.returns['1d'],c.returns['5d'])})
    }
    const count=members.length
    if(count<2)return {name:sector.name,count,change:null,previous:null,delta:null}
    const change=members.reduce((sum,m)=>sum+m.current,0)/count-benchmark
    const previous=members.reduce((sum,m)=>sum+m.previous,0)/count-previousBenchmark
    return {name:sector.name,count,change,previous,delta:change-previous}
  })
  return {date:day.trading_date,previousDate:priorDay.trading_date,benchmark,previousBenchmark,rows}
}

export function assemble(days,metricsToday,signalsRaw,metadata,prior,older=null) {
  const [day,...history]=days
  const {stocks,rankings,ties}=metricsToday
  const signals=readSignals(signalsRaw,stocks)
  const qualified=signals.Buy_Reversal.filter(s=>s.BullScore>=100)
  const reversal_candidates=(qualified.length>=10?qualified:signals.Buy_Reversal.slice(0,10)).map(s=>s.Ticker)
  const priorDay=history.find(v=>v.trading_date===day.previous_trading_date)
  let before=null
  if(prior && priorDay && consecutive(priorDay,day)) {
    const match=Object.keys(stocks).filter(t=>prior.stocks[t] &&
      Math.abs((stocks[t].price/prior.stocks[t].price-1)*100-stocks[t].returns['1d'])<0.1)
    if(match.length>=0.9*Object.keys(stocks).length) {
      before={schema_version:1,trading_date:priorDay.trading_date,rankings:prior.rankings,ties:prior.ties,changes:Object.fromEntries(Object.entries(prior.stocks).map(([t,s])=>[t,s.returns['1d']])),comparable:match}
    }
  }
  // US benchmarks have one point per estimated session. Other assets use actual run dates.
  const indices=map(assets,k=>{
    const us=benchmark.includes(k)
    const points=new Map()
    for(const item of days) {
      const label=us?item.trading_date:item.generated_at.slice(0,10)
      if (!points.has(label))points.set(label,{label,price:item.indices[k].price,change:item.indices[k].returns['1d']})
    }
    return {...day.indices[k],points:[...points.values()].reverse()}
  })
  const company=map(Object.keys(stocks),t=>{
    const item=metadata?.[t]
    const string=s=>typeof s==='string'?s.trim().slice(0,100):''
    return {name:string(item?.name)||t,sector:etfs.has(t)?'テーマETF':string(item?.industry)||'業種未登録'}
  })
  const olderDay=priorDay && history.find(v=>v.trading_date===priorDay.previous_trading_date)
  const strength=sectorStrength(day,priorDay,olderDay,stocks,prior,older)
  const persistence=priorDay && olderDay && consecutive(priorDay,day) && consecutive(olderDay,priorDay)
    ? persistentLeaders(metricsToday,prior,older,[olderDay.trading_date,priorDay.trading_date,day.trading_date]) : null
  return {current:{...day,universe,indices,stocks,rankings,ties,signals,reversal_candidates,sectorStrength:strength,persistence},company,before}
}
