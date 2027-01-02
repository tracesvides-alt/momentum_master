import {extend,mergeSignals} from './extension.mjs'
import {assemble,readDay,readStocks,readSignals,sectorStrength} from './market.mjs'
import {latestClose} from './sessions.mjs'
import {readStage2,attachPrevious} from './stage2.mjs'
import {readRegime} from './regime.mjs'

const repo='tracesvides-alt/momentum_master'
const history='https://api.github.com/repos/'+repo+'/commits?sha=main&path=data%2Flast_updated.txt&per_page=8'
const limits={'last_updated.txt':100,'indices_cache.json':32000,'momentum_cache.csv':1800000,
  'daily_signals_cache.json':1000000,'metadata_cache.json':2500000,'stage2_indicators.json':1500000,
  'market_regime.json':4096,'mobile_extension.json':1500000}

async function read(url,limit,fetcher,signal,optional=false) {
  const response=await fetcher(url,{signal,redirect:'error',cache:'no-store',headers:{'User-Agent':'momentum-master-reader'}})
  if(optional && response.status===404)return null
  if(!response.ok || Number(response.headers.get('content-length'))>limit)throw Error('Source unavailable')
  const decoder=new TextDecoder('utf-8',{fatal:true})
  let text='',size=0
  for await (const chunk of response.body) {
    size+=chunk.length
    if(size>limit)throw Error('Source too large')
    text+=decoder.decode(chunk,{stream:true})
  }
  return text+decoder.decode()
}

// One commit per run, including metadata, so an update mid-request cannot mix generations.
export async function download({fetcher=fetch,now=Date.now(),known=null}={}) {
  const signal=AbortSignal.timeout(11000)
  const list=JSON.parse(await read(history,160000,fetcher,signal))
  if(!Array.isArray(list) || !list.length || list.length>8 || list.some(r=>!/^[0-9a-f]{40}$/.test(r.sha)))throw Error('Invalid history')
  if(known?.current.generation_id===list[0].sha && known.before && known.current.sectorStrength && known.current.persistence && !known.retryIndicators && !known.failed && !known.missingNames)return known
  const file=(id,name)=>{
    if(!Object.hasOwn(limits,name) || !/^[0-9a-f]{40}$/.test(id))throw Error('Invalid source')
    return read('https://raw.githubusercontent.com/'+repo+'/'+id+'/data/'+name,limits[name],fetcher,signal,
      name==='mobile_extension.json' || name==='stage2_indicators.json' || name==='market_regime.json')
  }
  const metrics=id=>file(id,'momentum_cache.csv').then(text=>({...readStocks(text),text}))
  const extension=day=>day?file(day.generation_id,'mobile_extension.json').catch(()=>undefined):null
  const indicators=id=>file(id,'stage2_indicators.json').catch(()=>undefined)
  const day=async revision=>{
    const [stamp,indices]=await Promise.all([file(revision.sha,'last_updated.txt'),file(revision.sha,'indices_cache.json')])
    return readDay(stamp,JSON.parse(indices),revision,now)
  }
  // Isolate incomplete optional history from a valid latest batch.
  const records=await Promise.all(list.map(r=>day(r).catch(()=>null)))
  for(let i=0;i<Math.min(list.length,3);i++) {
    const current=records[i]
    if(!current)continue
    const older=records.slice(i+1).filter(v=>v && v.generated_at<current.generated_at)
    const prior=older.find(v=>v.trading_date===current.previous_trading_date)
    const previousPrior=prior && older.find(v=>v.trading_date===prior.previous_trading_date)
    const id=current.generation_id
    try {
      const [csv,signals,metadata,before,previousBefore,stage2Raw,priorRaw,regimeRaw,extra,prevExtra,olderExtra]=await Promise.all([
        metrics(id),file(id,'daily_signals_cache.json').then(JSON.parse),
        file(id,'metadata_cache.json').then(JSON.parse).catch(()=>null),
        prior?metrics(prior.generation_id).catch(()=>null):null,
        previousPrior?metrics(previousPrior.generation_id).catch(()=>null):null,
        indicators(id),prior?indicators(prior.generation_id):null,
        file(id,'market_regime.json').catch(()=>undefined),
        extension(current),extension(prior),extension(previousPrior)
      ])
      if(before && Object.keys(csv.stocks).length < 0.9*Object.keys(before.stocks).length)throw Error('Coverage drop')
      // Independently verify the base. Added symbols cannot mask missing rows or signals.
      const validSignals=readSignals(signals,csv.stocks)
      const today=extend(csv,current,extra)
      const yesterday=before && extend(before,prior,prevExtra)
      const olderMetrics=previousBefore && extend(previousBefore,previousPrior,olderExtra)
      const samePool=(a,b)=>Boolean(a?.added)===Boolean(b?.added)
      const comparable=samePool(today,yesterday)?yesterday:null
      const third=comparable && samePool(comparable,olderMetrics)?olderMetrics:null
      const data=assemble([current,...older],today,mergeSignals(validSignals,today),
        {...metadata,...today.metadata},comparable,third)
      // Sector comparison already uses a fixed intersection of verified members.
      if((before && !comparable) || (previousBefore && !third))
        data.current.sectorStrength=sectorStrength(current,prior,previousPrior,today.stocks,yesterday,olderMetrics)
      data.current.added=today.added||0
      data.current.poolChanged=!!before && !samePool(today,yesterday)
      data.current.stage2=today.stage || (stage2Raw?readStage2(stage2Raw,csv.text,current,csv.stocks):null)
      data.current.stage2Status=data.current.stage2?'ready':stage2Raw===null?'pending':'invalid'
      data.current.regime=regimeRaw?readRegime(regimeRaw,csv.text,current):null
      data.current.regimeStatus=data.current.regime?.status || (regimeRaw===null?'pending':'invalid')
      if(data.current.stage2 && data.before && (comparable.stage || priorRaw)){
        const priorStage=comparable.stage || readStage2(priorRaw,comparable.text,prior,comparable.stocks)
        attachPrevious(data.current,data.before,priorStage,comparable.stocks)
      }
      if(extra===undefined || prevExtra===undefined || olderExtra===undefined || stage2Raw===undefined || priorRaw===undefined || regimeRaw===undefined)data.retryIndicators=true
      return {...data,failed:i>0,missingNames:!metadata}
    }catch { /* Try the preceding complete generation, never a mixture. */ }
  }
  throw Error('No complete generation')
}

// A small in-process cache coalesces simultaneous reads. HTTP responses are never cached.
export function makeReader({load=download,clock=Date.now,initial=null}={}) {
  let last=initial,until=0,pending=null
  async function refresh(now) {
    try {
      const result=await load({now,known:last})
      if(last && result.current.generated_at<last.current.generated_at)throw Error('Older data')
      last=result
      until=now+(last.failed || !last.before?60000:300000)
    }catch {
      if(!last)throw Error('Source unavailable')
      last={...last,failed:true}
      until=now+60000
    }
  }
  return async()=>{
    const now=clock()
    if(now>=until) {
      pending??=refresh(now).finally(()=>{pending=null})
      await pending
    }
    return {...last,late:last.current.trading_date<latestClose(now)}
  }
}

// Both files are public, generation-pinned and fetched whole. No private symbols in the URL.
export async function referenceData(id,fetcher=fetch,timeout=4000){
  if(!/^[0-9a-f]{40}$/.test(id))return {}
  const base='https://raw.githubusercontent.com/'+repo+'/'+id+'/data/'
  const signal=AbortSignal.timeout(timeout)
  const file=(name,limit)=>read(base+name,limit,fetcher,signal).then(JSON.parse).catch(()=>null)
  const [earnings,companies]=await Promise.all([file('earnings_cache.json',250000),file('metadata_cache.json',2500000)])
  return {earnings,companies}
}

// The weekly archive can be published after the daily generation. Resolve its own
// immutable commit, then let the reader validate its dates against the daily session.
let weeklyCommit=null,weeklyUntil=0
export async function weeklySource(id,fetcher=fetch,timeout=8000) {
  if(!/^[0-9a-f]{40}$/.test(id))throw Error('Invalid source')
  const signal=AbortSignal.timeout(timeout)
  let sha=fetcher===fetch && Date.now()<weeklyUntil?weeklyCommit:undefined
  if(sha===undefined) {
    const history=JSON.parse(await read('https://api.github.com/repos/'+repo+
      '/commits?sha=main&path=data%2Fweekly_discovery.json&per_page=1',160000,fetcher,signal))
    if(!Array.isArray(history) || history.length>1 || (history.length && !/^[0-9a-f]{40}$/.test(history[0]?.sha)))
      throw Error('Invalid weekly history')
    sha=history[0]?.sha??null
    if(fetcher===fetch){weeklyCommit=sha;weeklyUntil=Date.now()+60000}
  }
  if(!sha)return null
  return read('https://raw.githubusercontent.com/'+repo+'/'+sha+'/data/weekly_discovery.json',
    1500000,fetcher,signal)
}

// Fetch only public, version-pinned inputs. No symbol appears in the GitHub request.
export async function checkerCSV(id,fetcher=fetch) {
  if(!/^[0-9a-f]{40}$/.test(id))throw Error('Invalid source')
  return read('https://raw.githubusercontent.com/'+repo+'/'+id+'/data/momentum_cache.csv',
    limits['momentum_cache.csv'],fetcher,AbortSignal.timeout(10000))
}

export const driverVersion='3ad4d25a5cfbb919ff075e5d49b2642e2bec67b5'
export async function driverSource(fetcher=fetch) {
  return read('https://raw.githubusercontent.com/tracesvides-alt/kobetsu/'+driverVersion+
    '/growth_drivers_db.json',1500000,fetcher,AbortSignal.timeout(10000))
}
