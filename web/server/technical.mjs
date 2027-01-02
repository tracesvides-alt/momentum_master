// Signal priority and cooldown follow market_logic.get_todays_signals.
// Inputs are chronological, split/dividend-adjusted daily bars.
const mean=xs=>xs.reduce((s,x)=>s+x,0)/xs.length
const ema=(old,x,n)=>old==null?x:old+(x-old)*2/(n+1)
const sma=(xs,n)=>xs.length>=n?mean(xs.slice(-n)):null

export function technical(bars) {
  const closes=[],volumes=[],highs=[],moves=[],ranges=[],rows=[]
  let fast,slow,signal,tr,plus,minus,adx
  for(const [i,b] of bars.entries()){
    const {open,high,low,close,volume}=b,prev=bars[i-1]??b
    closes.push(close)
    volumes.push(volume)
    highs.push(high)
    moves.push(close-prev.close)
    const last=moves.slice(-14)
    const gain=mean(last.map(x=>Math.max(x,0))),loss=mean(last.map(x=>Math.max(-x,0)))
    const rsi=100*gain/(gain+loss)
    fast=ema(fast,close,12)
    slow=ema(slow,close,26)
    const macd=fast-slow
    signal=ema(signal,macd,9)
    const range=Math.max(high-low,Math.abs(high-prev.close),Math.abs(low-prev.close))
    ranges.push(range)
    const up=high-prev.high,down=prev.low-low
    tr=ema(tr,range,27)
    plus=ema(plus,up>down&&up>0?up:0,27)
    minus=ema(minus,down>up&&down>0?down:0,27)
    if(tr && plus+minus)adx=ema(adx,100*Math.abs(plus-minus)/(plus+minus),27)
    const ma20=sma(closes,20),ma50=sma(closes,50)
    const std=Math.sqrt(closes.slice(-20).reduce((s,x)=>s+(x-ma20)**2,0)/19)
    const band=close>ma20+2*std
    const vol=volume/sma(volumes,20),hist=macd-signal
    const cross=hist>0 && rows.at(-1)?.hist<=0
    const breakout=(close>ma50||close>ma20) && (band||close>=Math.max(...highs.slice(-50))*.98)
      && vol>1.1 && (hist>0||macd>0) && rsi<80
    const exit=Math.max(...highs.slice(-22))-5*sma(ranges,14)
    rows.push({open,close,rsi,ma20,ma50,band,vol,hist,cross,breakout,exit,adx})
  }
  const row=rows.at(-1)
  const result={price:row.close,change:rows.length>1?(row.close/rows.at(-2).close-1)*100:null,
    ma20:row.ma20,ma50:row.ma50,ma200:sma(closes,200),signals:[]}
  const price=closes.at(-1)
  const ret=n=>closes.length>=n?(price/closes.at(-n)-1)*100:null
  const year=bars.at(-1).day?.slice(0,4)
  const prior=bars.filter(b=>b.day && b.day.slice(0,4)<year).at(-1)?.close
  const first=bars.find(b=>b.day && b.day.slice(0,4)===year)
  const base=prior??first?.open
  result.returns={'1d':ret(2),'5d':ret(5),'1mo':ret(21),'3mo':ret(63),'6mo':ret(126),
    YTD:base>0?(price/base-1)*100:null,'1y':ret(252)}
  // Derive private inputs from the existing adjusted series. No extra provider request.
  const end=Date.parse(bars.at(-1).day)
  const full=closes.length>=245 && end-Date.parse(bars[0].day)>=357*86400000
  const lastYear=bars.filter(b=>Date.parse(b.day)>=end-364*86400000).map(b=>b.close)
  const past=sma(closes.slice(0,-20),200)
  result.stageInputs={asOf:bars.at(-1).day,status:full?'ready':'history_short',
    sma50:result.ma50,sma150:sma(closes,150),sma200:result.ma200,sma200_20d_ago:past,
    sma200_slope_pct:past?(result.ma200/past-1)*100:null,
    high52:full?Math.max(...lastYear):null,low52:full?Math.min(...lastYear):null,
    return_1y:full?ret(Math.min(252,closes.length)):null}
  result.previousChange=closes.length>=3?(closes.at(-2)/closes.at(-3)-1)*100:null
  result.rsi=Number.isFinite(row.rsi)?row.rsi:null
  result.rvol=Number.isFinite(row.vol)?row.vol:null
  if(rows.length<55)return {...result,status:'short'}
  const {close,open,rsi,ma50,vol,hist,cross,breakout,band,exit}=row
  const p=rows.at(-2)
  const rising=hist>p.hist && p.hist>rows.at(-3).hist
  const down=close<ma50
  let event
  if(breakout)event=['Buy_Breakout',band?'BB Break':'50日高値圏']
  else if(down && rsi<55 && (cross||p.cross))event=['Buy_Reversal','MACD GC']
  else if(down && rsi<55 && rising && hist<0 && vol>1)event=['Buy_Reversal','Early Turn (Hist↑)']
  else if(down && close>open*1.03 && vol>1.2)event=['Buy_Reversal','Big Bounce']
  else if(adx>15 && close>ma50 && rsi>40 && rsi<60 && (cross||rising))event=['Buy_Reentry','Dip Buy (押し目)']
  else if(close<exit && p.close>=p.exit)event=['Sell','Stop Loss (Chandelier)']
  else if(rsi>90 && p.rsi<=90)event=['Sell','RSI Climax ('+Math.round(rsi)+')']
  else if(hist<0 && p.hist>=0 && rsi<60 && rows.slice(-10).some(x=>x.rsi>70))event=['Sell','Profit Take (MACD DC)']
  // Python range(-5,-1) checks the four prior rows.
  const cooling=rows.slice(-5,-1).some(x=>x.breakout || (x.close<x.ma50 && x.rsi<55 && x.cross))
  if(event && (event[0]==='Sell'||!cooling))result.signals.push({group:event[0],reason:event[1]})
  return {...result,status:'ready'}
}
