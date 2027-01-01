import {groups} from './market.mjs'

export const limit=100
export const retained=10
export const fresh=()=>({schema:1,version:0,updated:null,items:[],history:[]})
export const isTicker=t=>typeof t==='string' && /^[A-Z0-9]{1,10}(?:[.-][A-Z0-9]{1,5})?$/.test(t) && /[A-Z]/.test(t)
const record=x=>x && typeof x==='object' && !Array.isArray(x)
const keys=(x,names)=>record(x) && Object.keys(x).length===names.length && names.every(k=>Object.hasOwn(x,k))
const validItems=items=>Array.isArray(items) && items.length<=limit && items.every(isTicker) && new Set(items).size===items.length
const timestamp=x=>typeof x==='string' && Number.isFinite(Date.parse(x)) && new Date(x).toISOString()===x
const revision=x=>Number.isSafeInteger(x) && x>=0
const validSlice=x=>revision(x.version) && validItems(x.items) &&
  (x.version>0?timestamp(x.updated):x.updated===null && !x.items.length)

export function validState(x) {
  return keys(x,['schema','version','updated','items','history']) && x.schema===1 && validSlice(x) &&
    Array.isArray(x.history) && x.history.length===Math.min(retained,x.version) &&
    x.history.every((h,i)=>keys(h,['version','updated','items']) && validSlice(h) && h.version===x.version-1-i)
}

export function backup(items) {
  return {format:'momentum-master-favorites-v1',items}
}

export function readBackup(raw) {
  const x=JSON.parse(raw)
  if(!keys(x,['format','items']) || x.format!==backup([]).format || !validItems(x.items))throw Error('Invalid backup')
  return x.items
}

// Enforce the same validation in the sample, in tests and in the authenticated API.
export function applyChange(state,change,now=Date.now()) {
  const invalid={status:400}
  if(!record(change) || !revision(change.version))return invalid
  if(change.version!==state.version)return {status:409,body:state}
  const {version,updated,items}=state
  const {op,ticker}=change
  let next
  if(op==='add'||op==='remove') {
    if(!keys(change,['op','version','ticker']) || !isTicker(ticker))return invalid
    const includes=items.includes(ticker)
    if(includes===(op==='add'))return {status:200,body:state}
    if(op==='add' && items.length>=limit)return {status:422}
    next=includes?items.filter(t=>t!==ticker):[...items,ticker]
  }else if(op==='restore') {
    if(!keys(change,['op','version','source']) || !revision(change.source))return invalid
    next=state.history.find(h=>h.version===change.source)?.items
    if(!next)return invalid
  }else if(op==='import') {
    if(!keys(change,['op','version','items']) || !validItems(change.items))return invalid
    next=change.items
  }else return invalid
  if(next.length===items.length && items.every((t,i)=>t===next[i]))return {status:200,body:state}
  return {status:200,body:{schema:1,version:version+1,updated:new Date(now).toISOString(),items:next,
    history:[{version,updated,items},...state.history].slice(0,retained)}}
}

export function personalRows(items,{current,company}) {
  const events=new Map(items.map(t=>[t,[]]))
  for(const group of Object.keys(groups)) {
    for(const {Ticker,Reason} of current.signals[group]) {
      if(events.has(Ticker) && current.stocks[Ticker])events.get(Ticker).push({group,reason:Reason})
    }
  }
  return items.map(ticker=>({ticker,name:company[ticker]?.name||ticker,stock:current.stocks[ticker]??null,
    signals:events.get(ticker)}))
}

export function suggestions(query,{current,company}) {
  const key=query.trim().toUpperCase()
  if(!key)return []
  const score=t=>t===key?0:t.startsWith(key)?1:t.includes(key)?2:company[t]?.name?.toUpperCase().includes(key)?3:4
  return Object.keys(current.stocks).map(t=>[t,score(t)]).filter(([,s])=>s<4)
    .sort(([a,x],[b,y])=>x-y || a.localeCompare(b)).slice(0,8).map(([t])=>t)
}
