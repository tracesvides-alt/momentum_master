// Monthly US listing observations. Never read holdings or the ranking universe.
import {get,put} from '@vercel/blob'
import {gzipSync,gunzipSync} from 'node:zlib'
import {createHash} from 'node:crypto'

const directory='https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt'
const sec='https://www.sec.gov/files/company_tickers_exchange.json'
const path='market/us/listings-v1.json.gz'
const maxBytes=8_000_000
const stamp=d=>new Date(d).toISOString().slice(0,10)
const normalize=s=>s.trim().toUpperCase().replaceAll('.','-')
function check(ok,code){if(!ok)throw Error(code)}

function kind(name,etf,next){
  if(etf==='Y'||next==='Y')return 'etf'
  if(/\b(warrants?|rights?|units?|preferred|preference|notes?|debentures?|bonds?|ETN|subordinated debt)\b/i.test(name))return 'other'
  if(/\b(American depositary|American depository|ADRs?|ADSs?)\b/i.test(name))return 'adr'
  if(/\b(common (stock|shares?)|ordinary shares?|shares? of common stock|common voting shares?)\b/i.test(name))return 'stock'
  return 'unknown'
}

export function parseDirectory(raw,now){
  const lines=raw.trim().split(/\r?\n/)
  const header=lines.shift().replace(/^\uFEFF/,'').split('|').map(x=>x.trim())
  const required=['Symbol','Security Name','Listing Exchange','ETF','Test Issue','NextShares']
  check(new Set(header).size===header.length && required.every(k=>header.includes(k)),'header')
  const m=/^File Creation Time:\s*(\d{2})(\d{2})(\d{4})(\d{2}):?(\d{2})\|+$/.exec(lines.pop())
  check(m,'footer')
  const sourceDate=m[3]+'-'+m[1]+'-'+m[2]
  const ms=Date.parse(sourceDate+'T00:00:00Z')
  check(Number.isFinite(ms)&&stamp(ms)===sourceDate&&+m[4]<24&&+m[5]<60&&
    sourceDate<=stamp(now)&&sourceDate>=stamp(now-7*86400000),'date')
  const rows=Object.create(null)
  for(const line of lines){
    const cells=line.split('|')
    check(cells.length===header.length,'columns')
    const [symbol,name,exchange,etf,test,next]=required.map(k=>cells[header.indexOf(k)].trim())
    if(test==='Y')continue
    check(test==='N'&&/^[YN]$/.test(etf)&&/^[YN]$/.test(next)&&/^[A-Z]$/.test(exchange)&&
      name.length>0&&name.length<=600&&/^[A-Z0-9][A-Z0-9.\-$+^/=*@#%~!]{0,30}$/.test(symbol),'row')
    const ticker=normalize(symbol)
    // Keep the exact source symbol. Only plain tickers and class shares are quote candidates.
    const type=kind(name,etf,next)
    const quote=/^[A-Z][A-Z0-9]{0,9}(-[A-Z])?$/.test(ticker)&&['stock','adr','etf'].includes(type)
    const row={symbol,exchange,type,quote,nameId:createHash('sha256').update(name.toUpperCase().replace(/\s+/g,' ')).digest('hex').slice(0,24)}
    if(rows[ticker])check(JSON.stringify(row)===JSON.stringify(rows[ticker]),'duplicate')
    rows[ticker]=row
  }
  return {sourceDate,rows}
}

function counts(rows){
  const totals={total:0,nasdaq:0,nyse:0,etf:0,stock:0}
  for(const r of Object.values(rows)){
    totals.total++
    if(r.exchange==='Q')totals.nasdaq++
    if(r.exchange==='N')totals.nyse++
    if(r.type==='etf')totals.etf++
    if(r.type==='stock')totals.stock++
  }
  return totals
}
const floors={total:7000,nasdaq:2000,nyse:1200,etf:1000,stock:2000}
function validate(rows,previous){
  const current=counts(rows),prior=previous?counts(previous):null
  for(const [key,min] of Object.entries(floors)){
    check(current[key]>=min&&(!prior||current[key]>=prior[key]*0.90),'coverage')
  }
  if(previous)check(Object.keys(previous).filter(t=>rows[t]).length>=prior.total*0.9,'turnover')
  return current
}

// CIK identifies the issuer, not a share class. Never automatically retarget a holding.
function enrich(rows,raw){
  const {fields,data}=JSON.parse(raw)
  const ti=fields.indexOf('ticker'),ci=fields.indexOf('cik'),ei=fields.indexOf('exchange')
  check(Math.min(ti,ci,ei)>=0&&Array.isArray(data),'sec')
  const ids=new Map()
  for(const entry of data){
    if(!entry[ei]||!Number.isSafeInteger(entry[ci])||entry[ci]<=0||typeof entry[ti]!=='string')continue
    const t=normalize(entry[ti])
    if(!Object.hasOwn(rows,t))continue
    ids.set(t,ids.has(t)&&ids.get(t)!==entry[ci]?null:entry[ci])
  }
  for(const [t,id] of ids)if(id)rows[t].cik=id
}

export function reconcile(previous,parsed,now){
  const {sourceDate,rows}=parsed
  const month=stamp(now).slice(0,7)
  if(previous)check(previous.sourceDate<sourceDate&&previous.month<month,'rollback')
  const old=previous?.rows??{},missing=previous?.missing??{}
  const changes={added:[],restored:[],missing:[],possiblyDelisted:[],symbolCandidates:[],changed:[]}
  const absent=Object.create(null)
  for(const [t,row] of Object.entries(rows)){
    const last=old[t]??missing[t]?.row
    row.firstSeen=last?.firstSeen??sourceDate
    if(last?.cik&&!row.cik&&row.nameId===last.nameId)row.cik=last.cik
    if(!previous)continue
    if(missing[t])changes.restored.push(t)
    else if(!last)changes.added.push(t)
    if(last&&(last.exchange!==row.exchange||last.type!==row.type||last.nameId!==row.nameId||
      (last.cik&&row.cik&&last.cik!==row.cik)))changes.changed.push(t)
  }
  for(const [t,row] of Object.entries(old)){
    if(rows[t])continue
    absent[t]={row,since:sourceDate}
    changes.missing.push(t)
  }
  // Two separate monthly observations. Absence is never proof of delisting.
  for(const t of Object.keys(missing))if(!rows[t])changes.possiblyDelisted.push(t)
  function unique(table){
    const byId=new Map()
    for(const [t,r] of Object.entries(table)){
      if(!['stock','adr'].includes(r.type))continue
      const id=r.type+':'+(r.cik?'cik'+r.cik:'name'+r.nameId)
      byId.set(id,byId.has(id)?null:t)
    }
    return byId
  }
  const priorIds=unique(old),nextIds=unique(rows),added=new Set(changes.added)
  for(const [id,from] of priorIds){
    const to=nextIds.get(id)
    if(from&&to&&absent[from]&&added.has(to))changes.symbolCandidates.push({from,to})
  }
  return {schema:1,month,sourceDate,rows,missing:absent,changes}
}

async function download(url,agent,fetcher){
  const response=await fetcher(url,{redirect:'error',signal:AbortSignal.timeout(15000),
    headers:{'user-agent':agent}})
  check(response.ok&&!(Number(response.headers.get('content-length'))>maxBytes),'download')
  const chunks=[]
  let size=0
  for await(const chunk of response.body){
    size+=chunk.length
    check(size<=maxBytes,'size')
    chunks.push(chunk)
  }
  const bytes=Buffer.concat(chunks)
  try{return new TextDecoder('utf-8',{fatal:true}).decode(bytes)}
  catch{return new TextDecoder('windows-1252').decode(bytes)}
}
const options=()=>({access:'private',abortSignal:AbortSignal.timeout(12000)})
export async function loadListings(read=get){
  const response=await read(path,{...options(),useCache:false,headers:{'accept-encoding':'identity','cache-control':'no-cache'}})
  if(response===null)return null
  check(response.statusCode===200&&response.blob.etag&&response.blob.size<=maxBytes,'storage')
  const bytes=Buffer.from(await new Response(response.stream).arrayBuffer())
  const data=JSON.parse(gunzipSync(bytes,{maxOutputLength:16_000_000}).toString('utf8'))
  check(data.schema===1&&/^\d{4}-\d\d$/.test(data.month)&&stamp(data.sourceDate)===data.sourceDate&&
    data.missing&&data.changes,'state')
  validate(data.rows)
  return {data,etag:response.blob.etag}
}

export async function refreshListings({read=get,write=put,fetcher=fetch,now=Date.now(),
  contact=process.env.MM_SEC_CONTACT}={}){
  const old=await loadListings(read)
  if(old?.data.month===stamp(now).slice(0,7))return {updated:false,counts:counts(old.data.rows)}
  const parsed=parseDirectory(await download(directory,'MomentumMaster/1.0',fetcher),now)
  const totals=validate(parsed.rows,old?.data.rows)
  let supplement='disabled'
  if(contact&&/^[\w.+-]+@[\w.-]+\.[a-z]+$/i.test(contact)){
    try{
      enrich(parsed.rows,await download(sec,'MomentumMaster/1.0 '+contact,fetcher))
      supplement='loaded'
    }catch{supplement='unavailable'}
  }
  const next=reconcile(old?.data,parsed,now)
  next.supplement=supplement
  const json=Buffer.from(JSON.stringify(next))
  check(json.length<=16_000_000,'size')
  const blob=gzipSync(json)
  check(blob.length<=maxBytes,'size')
  await write(path,blob,{...options(),addRandomSuffix:false,contentType:'application/octet-stream',
    cacheControlMaxAge:60,...(old?{allowOverwrite:true,ifMatch:old.etag}:{allowOverwrite:false})})
  return {updated:true,counts:totals,sourceDate:next.sourceDate,supplement}
}
