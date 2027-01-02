import {technical} from './technical.mjs'
import {isTicker} from '../src/favorites.mjs'
import {previous} from './sessions.mjs'

const valid=x=>Number.isFinite(x)&&x>0&&x<1e10
async function readSeries(ticker,date,fetcher,long){
  if(!isTicker(ticker))throw Error('Invalid ticker')
  const days=long?1096:400
  const end=Date.parse(date)/1000+86400
  const url='https://query1.finance.yahoo.com/v8/finance/chart/'+ticker+
    '?interval=1d&period1='+(end-days*86400)+'&period2='+end+'&includeAdjustedClose=true'
  const response=await fetcher(url,{redirect:'error',cache:'no-store',signal:AbortSignal.timeout(long?10000:4500)})
  if(!response.ok && response.status!==404)throw Error('Provider unavailable')
  let size=0,text=''
  const decoder=new TextDecoder()
  for await(const part of response.body){
    size+=part.length
    if(size>512000)throw Error('Oversize')
    text+=decoder.decode(part,{stream:true})
  }
  const {chart}=JSON.parse(text+decoder.decode())
  if(response.status===404 && chart?.error?.code==='Not Found')return {status:'invalid'}
  const {meta,timestamp,indicators}=chart.result[0]
  if(!response.ok || meta.symbol!==ticker || meta.currency!=='USD' ||
    meta.exchangeTimezoneName!=='America/New_York' || !['EQUITY','ETF'].includes(meta.instrumentType) ||
    !Array.isArray(timestamp)||!timestamp.length||timestamp.length>(long?800:300))throw Error('Unsupported series')
  const q=indicators.quote[0],adjusted=indicators.adjclose[0].adjclose
  const bars=timestamp.map((t,i)=>{
    const day=new Date(t*1000).toISOString().slice(0,10)
    const open=q.open[i],high=q.high[i],low=q.low[i],close=q.close[i],volume=q.volume[i]
    if(!Number.isSafeInteger(t)|| (i && t<=timestamp[i-1]) ||
      ![open,high,low,close,adjusted[i]].every(valid)||high<low||close<low||close>high||
      !Number.isSafeInteger(volume)||volume<0)throw Error('Invalid observation')
    const ratio=adjusted[i]/close
    return {day,open:open*ratio,high:high*ratio,low:low*ratio,close:adjusted[i],volume}
  })
  if(bars.at(-1).day!==date || !bars.at(-1).volume ||
    (bars.length>1 && bars.at(-2).day!==previous(date)))throw Error('Stale observation')
  if(long){
    for(const [i,b] of bars.entries()){
      if((i && b.day<=bars[i-1].day) || [0,6].includes(new Date(b.day).getUTCDay()) ||
        b.open<b.low || b.open>b.high || Date.parse(b.day)/1000<end-days*86400)throw Error('Invalid session')
    }
  }
  return {bars,meta}
}

export async function priceHistory(ticker,date,fetcher=fetch){
  const {bars}=await readSeries(ticker,date,fetcher,true)
  if(!bars)throw Error('No history')
  return bars
}

export async function quote(ticker,date,fetcher=fetch){
  const {bars,meta}=await readSeries(ticker,date,fetcher,false)
  if(!bars)return {status:'invalid'}
  const name=meta.longName||meta.shortName
  return {...technical(bars),date,name:typeof name==='string'?name.slice(0,100):ticker}
}
