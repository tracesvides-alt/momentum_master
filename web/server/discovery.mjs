import {previous} from './sessions.mjs'
import {states,reasons} from '../src/discovery.mjs'
import {isTicker} from '../src/favorites.mjs'
import {universe} from './universe.mjs'

function check(ok) { if(!ok)throw Error('Invalid weekly data') }
const day=d=>typeof d==='string' && /^\d{4}-\d{2}-\d{2}$/.test(d) &&
  Number.isFinite(Date.parse(d)) && new Date(d).toISOString().slice(0,10)===d
const text=(s,n)=>typeof s==='string' && Array.from(s).length<=n && !/[\u0000-\u001f]/.test(s)
const number=n=>Number.isFinite(n) && Math.abs(n)<1e12
function candidate(r,date) {
  check(isTicker(r.ticker) && r.kind==='stock' && ['daily','directory'].includes(r.source))
  check(text(r.name,100) && text(r.industry,80) && day(r.first) && r.first<=date)
  check(Object.hasOwn(states,r.state) && typeof r.state==='string' && Number.isSafeInteger(r.streak) && r.streak>=1)
  check(r.stage2===null || typeof r.stage2==='boolean')
  check(Array.isArray(r.reasons) && r.reasons.length && new Set(r.reasons).size===r.reasons.length &&
    r.reasons.every(k=>typeof k==='string' && Object.hasOwn(reasons,k)))
  check(number(r.price) && r.price>=5 && number(r.adv20) && r.adv20>=1e7)
  for(const k of ['ret1m','ret3m','ret6m','spyDiff','rvol','sma200','high52Prior'])
    check(r[k]===null || number(r[k]))
  check(!r.reasons.includes('recentTrading') || (day(r.firstTrade) && r.firstTrade<=date))
  const theme=universe.sectors.filter(s=>s.tickers.includes(r.ticker)).map(s=>s.name).join('・')
  const {ticker,name,industry,price,stage2,reasons:why,first,state,streak,source,ret1m,ret3m,ret6m,
    spyDiff,sma200,rvol,high52Prior,adv20}=r
  return {ticker,name,industry,theme,price,stage2,reasons:why,first,state,streak,source,ret1m,ret3m,ret6m,
    spyDiff,sma200,rvol,high52Prior,adv20,firstTrade:why.includes('recentTrading')?r.firstTrade:null}
}

export function parseArchive(raw,asOf) {
  if(raw===null)return {status:'pending',weeks:[]}
  const data=JSON.parse(raw)
  check(data.schema===1 && Array.isArray(data.weeks) && data.weeks.length>=1 && data.weeks.length<=13)
  let last=''
  const weeks=data.weeks.map(({date,friday,eligible,bulkComplete,rows,benchmark,spy21})=>{
    check(day(friday) && new Date(friday).getUTCDay()===5 && friday>last && day(date) && date<=asOf)
    check(date===previous(new Date(Date.parse(friday)+86400000).toISOString().slice(0,10)))
    const scope=data.weeks.find(w=>w.friday===friday)?.selectionScope
    check(scope===undefined || scope==='outside_daily')
    check(benchmark==='SPY' && number(spy21) && typeof bulkComplete==='boolean' &&
      Number.isSafeInteger(eligible) && (scope==='outside_daily'?eligible>=1 && eligible<=120:eligible>=200 && eligible<=100000))
    check(Array.isArray(rows) && rows.length<=30 && new Set(rows.map(r=>r.ticker)).size===rows.length)
    last=friday
    if(scope==='outside_daily')check(rows.every(r=>r.source==='directory'))
    return {date,friday,eligible,bulkComplete,spy21,scope:scope??'mixed',rows:rows.map(r=>candidate(r,date))}
  })
  // A missing Friday publication must not look like a fresh selection.
  const stale=Date.parse(asOf)>=Date.parse(last)+7*86400000
  return {status:stale?'stale':'ready',weeks:weeks.reverse()}
}
