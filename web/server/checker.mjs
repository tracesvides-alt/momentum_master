import {parse} from 'csv-parse/sync'
import {isTicker} from '../src/favorites.mjs'
import {parseArchive} from './discovery.mjs'
import {checkerCSV,driverSource,driverVersion,referenceData,weeklySource} from './source.mjs'
import {universe} from './universe.mjs'

const themes=new Set(universe.themes.map(t=>t.ticker))
const text=(value,max)=>typeof value==='string'?value.replace(/[\u0000-\u001f]/g,' ').trim().slice(0,max):''
const positive=value=>Number.isFinite(value)&&value>0?value:null
function date(value) {
  return typeof value==='string' && /^\d{4}-\d{2}-\d{2}$/.test(value) &&
    Number.isFinite(Date.parse(value)) && new Date(value).toISOString().slice(0,10)===value
}

export function validRequest(input) {
  if(!input || typeof input!=='object' || Array.isArray(input) ||
     Object.keys(input).length!==4 || !isTicker(input.ticker) ||
     typeof input.generation!=='string' || !/^[a-f0-9]{40}$/.test(input.generation))return false
  return input.context==='weekly'?date(input.snapshotDate):
    ['personal','daily'].includes(input.context) && input.snapshotDate===null
}

export function readFundamentals(csv) {
  const data=new Map()
  const rows=parse(csv,{bom:true,skip_empty_lines:true,max_record_size:10000,columns:keys=>{
    if(new Set(keys).size!==keys.length || !['Ticker','Price','ForwardPE','MarketCap'].every(k=>keys.includes(k)))
      throw Error('Bad columns')
    return keys
  }})
  if(!rows.length)throw Error('Missing rows')
  for(const row of rows) {
    if(data.has(row.Ticker))throw Error('Duplicate row')
    data.set(row.Ticker,{price:positive(+row.Price),cap:positive(+row.MarketCap),forwardPE:positive(+row.ForwardPE)})
  }
  return data
}

function readDrivers(raw) {
  const db=JSON.parse(raw)
  if(!db || typeof db!=='object' || Array.isArray(db))throw Error('No driver data')
  return db
}

// Single-generation caches are limited to public source files. Retry partial reads quickly.
function shared(load,clock,ttl=3600000) {
  let last
  return id=>{
    if(!last || last.id!==id || clock()>=last.until) {
      const item={id,until:Infinity}
      item.result=Promise.resolve().then(()=>load(id)).catch(()=>null).then(value=>{
        const failed=!value || value.earnings===null || value.companies===null
        item.until=clock()+(failed?15000:ttl)
        return value
      })
      last=item
    }
    return last.result
  }
}

export function checkerService({market,collection,
  archive=id=>weeklySource(id,fetch,15000),reference=id=>referenceData(id,fetch,10000),
  csv=checkerCSV,drivers=driverSource,clock=Date.now,lookup,prices,privateQuotes=false}) {
  const fundamentals=shared(async id=>readFundamentals(await csv(id)),clock)
  const metadata=shared(reference,clock)
  // The weekly view and the supplement must both check the selected week's membership.
  // Reuse only the public archive, never a previous authorization result.
  const weekly=shared(archive,clock,60000)
  const growth=shared(async()=>readDrivers(await drivers()),clock)
  return async (request,extra=false)=>{
    if(!validRequest(request))return {status:400}
    const {ticker:t,generation:id,context,snapshotDate}=request
    const [{current},rawWeek]=await Promise.all([market(),context==='weekly'?weekly(id):null])
    const asOf=current.trading_date
    if(id!==current.generation_id)return {status:409}
    const daily=Object.hasOwn(current.stocks,t)
    if(context==='daily' && !daily)return {status:404}
    if(context==='weekly'){
      if(!rawWeek)return {status:503}
      const week=parseArchive(rawWeek,asOf).weeks.find(w=>w.date===snapshotDate)
      if(!week?.rows.some(r=>r.ticker===t))return {status:404}
    }
    if(context==='personal'){
      const list=await collection()
      if(list.status!==200 || !list.body.items.includes(t))return {status:404}
    }
    const row=current.stage2?.rows[t]
    const range=daily && row?.status==='ready' && row.asOf===asOf && row.low52>0 &&
      row.high52>=row.low52?[row.low52,row.high52]:null
    const base={...request,schema:1,asOf,range,drivers:[],issues:[]}
    if(extra==='prices'){
      if(!prices || (context==='personal' && !privateQuotes))return {status:404}
      const analysis=await prices({ticker:t,date:asOf,expected:daily?current.stocks[t].price:null,
        theme:themes.has(t),scope:(context==='personal'?'private:':'public:')+id})
      return analysis?{status:200,body:{...base,analysis}}:{status:503}
    }
    if(themes.has(t))return {status:200,body:{...base,etf:true}}
    const enabled=!!lookup && (context!=='personal' || privateQuotes)
    if(extra){
      if(!enabled)return {status:404}
      const profile=await lookup(t,(context==='personal'?'private:':'public:')+id)
      return profile?{status:200,body:{...base,profile}}:{status:503}
    }
    const [refs,values,db]=await Promise.all([metadata(id),daily?fundamentals(id):null,growth(driverVersion)])
    const profile=refs?.companies?.[t]
    const candidate=refs?.earnings?.[t]
    const metrics=values?.get(t)
    const match=daily && metrics?.price===current.stocks[t].price
    const drivers=Array.isArray(db?.[t])?db[t].slice(0,12).map(r=>({
      theme:text(r?.theme,120),impact:text(r?.impact,400)
    })).filter(r=>r.theme&&r.impact):[]
    if(!db)base.issues.push('drivers')
    if(!refs?.companies || !refs?.earnings || (daily && !values))base.issues.push('daily')
    return {status:200,body:{...base,drivers,driverVersion,canProfile:enabled,
      summary:text(profile?.summary,350)||null,
      earnings:date(candidate)&&candidate>asOf?candidate:null,
      cap:match?metrics.cap:null,forwardPE:match?metrics.forwardPE:null}}
  }
}
