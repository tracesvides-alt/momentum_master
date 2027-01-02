import {periods} from './market.mjs'

// Match the legacy opportunity alert using the unfiltered return ranks.
// A tie spanning the 10th position cannot be assigned a reliable membership.
function topPositions(stocks,period) {
  const sorted=Object.entries(stocks)
    .filter(([,s])=>Number.isFinite(s.returns?.[period]))
    .sort((a,b)=>b[1].returns[period]-a[1].returns[period])
  const boundary=sorted[9]?.[1].returns[period]
  const ambiguous=boundary!=null && sorted[10]?.[1].returns[period]===boundary
  const positions=new Map()
  let rank=0,last
  for(let i=0;i<Math.min(10,sorted.length);i++){
    const [ticker,stock]=sorted[i],value=stock.returns[period]
    if(i===0 || value!==last)rank=i+1
    last=value
    if(!ambiguous || value!==boundary)positions.set(ticker,rank)
  }
  return positions
}

function continuous(newer,older) {
  return newer && older && Number.isFinite(newer.price) && newer.price>0 &&
    Number.isFinite(older.price) && older.price>0 && Number.isFinite(newer.returns?.['1d']) &&
    Math.abs((newer.price/older.price-1)*100-newer.returns['1d'])<0.1
}

export function persistentLeaders(today,prior,older,dates) {
  if(!today?.stocks || !prior?.stocks || !older?.stocks || !dates || dates.length!==3 ||
    !(dates[0]<dates[1] && dates[1]<dates[2]))return null
  const a=today.stocks,b=prior.stocks,c=older.stocks
  const linked=(newer,previous)=>Object.keys(newer).filter(t=>continuous(newer[t],previous[t]))
  const ab=new Set(linked(a,b)),bc=new Set(linked(b,c))
  if(ab.size<0.9*Object.keys(a).length || bc.size<0.9*Object.keys(b).length ||
    !Object.keys(a).length || !Object.keys(b).length)return null
  const results=Object.fromEntries(Object.keys(periods).map(period=>{
    const x=topPositions(a,period),y=topPositions(b,period),z=topPositions(c,period)
    const rows=[]
    for(const [ticker,rank] of x){
      const stock=a[ticker]
      if(y.has(ticker) && z.has(ticker) && ab.has(ticker) && bc.has(ticker) &&
        Number.isFinite(stock.rvol) && stock.rvol>=2){
        rows.push({ticker,ranks:[z.get(ticker),y.get(ticker),rank],rvol:stock.rvol,
          change:stock.returns[period]})
      }
    }
    return [period,rows]
  }))
  return {dates,periods:results}
}
