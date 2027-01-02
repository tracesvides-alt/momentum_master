import {createHash} from 'node:crypto'
import {readStocks,readSignals} from './market.mjs'
import {readStage2} from './stage2.mjs'

// The legacy CSV, regime and notification inputs remain authoritative for the base.
export function extend(base,day,raw) {
  if(!raw)return base
  try{
    const data=JSON.parse(raw)
    const size=Object.keys(base.stocks).length
    if(data.schema!==1 || data.date!==day.trading_date || size>=1000 ||
      data.base!==createHash('sha256').update(base.text).digest('hex') ||
      typeof data.tail!=='string' || !base.text.endsWith('\n') ||
      Object.keys(data.members).length!==1000-size)return base
    const text=base.text+data.tail
    const metrics=readStocks(text)
    if(Object.keys(metrics.stocks).length!==1000)return base
    const extra=Object.create(null),metadata=Object.create(null)
    for(const [t,m] of Object.entries(data.members)){
      const stock=metrics.stocks[t]
      if(!/^[A-Z][A-Z0-9]{0,9}(-[A-Z])?$/.test(t) || base.stocks[t] || !stock ||
        stock.price<5 || !Number.isFinite(m.adv20) || m.adv20<10000000 ||
        typeof m.name!=='string' || typeof m.industry!=='string' ||
        data.stage.rows[t]?.status!=='ready')return base
      extra[t]=stock
      metadata[t]={name:m.name,industry:m.industry}
    }
    const stage=readStage2(JSON.stringify(data.stage),text,day,metrics.stocks)
    if(!stage)return base
    return {...metrics,text,stage,metadata,added:1000-size,signals:readSignals(data.signals,extra)}
  }catch{return base}
}

export function mergeSignals(base,extension){
  if(!extension.signals)return base
  return Object.fromEntries(Object.entries(base).map(([group,rows])=>{
    const combined=rows.concat(extension.signals[group])
    if(group!=='Sell')combined.sort((a,b)=>b.BullScore-a.BullScore)
    return [group,combined]
  }))
}
