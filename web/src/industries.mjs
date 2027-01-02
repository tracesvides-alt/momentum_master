// These views use all available returns, independent of the consistency filter for stocks.
export function themeTable(current,period,side) {
  const byTicker=new Map((current.universe?.themes??[]).map(t=>[t.ticker,t]))
  let rows=[]
  for(const [ticker,stock] of Object.entries(current.stocks)) {
    const theme=byTicker.get(ticker)
    const change=stock.returns[period]
    if(theme && Number.isFinite(change))rows.push({...theme,change})
  }
  rows.sort((a,b)=>b.change-a.change)
  if(side==='bottom') {
    // Like rank_themes, take the tail first, then reorder that slice from weakest up.
    const tail=rows.splice(-10)
    const ascending=(a,b)=>a.change-b.change
    rows=[...tail.sort(ascending),...rows.sort(ascending)]
  }
  return rows.map((item,i)=>({...item,rank:i+1}))
}

export function sectorTable(current,period) {
  const rows=[]
  const order=new Map(Object.keys(current.stocks).map((ticker,i)=>[ticker,i]))
  for(const sector of current.universe?.sectors??[]) {
    const tickers=new Set(sector.tickers)
    const members=[]
    let total=0,winners=0
    for(const ticker of tickers) {
      const change=current.stocks[ticker]?.returns?.[period]
      if(!Number.isFinite(change))continue
      members.push({ticker,change})
      total+=change
      if(change>0)winners++
    }
    if(!members.length)continue
    members.sort((a,b)=>b.change-a.change || order.get(a.ticker)-order.get(b.ticker))
    rows.push({name:sector.name,english:sector.english,change:total/members.length,
      winners,members,missing:tickers.size-members.length})
  }
  return rows.sort((a,b)=>b.change-a.change).map((item,i)=>({...item,rank:i+1}))
}

export const normalize=value=>value.normalize('NFKC').trim().toUpperCase()
export function matchesGroup(row,key,company) {
  if(!key || normalize(row.name).includes(key) || normalize(row.english??'').includes(key))return true
  const matches=t=>t.includes(key) || normalize(company[t]?.name??'').includes(key)
  return row.ticker?matches(row.ticker):row.members.some(m=>matches(m.ticker))
}

// Display only markers emitted by the legacy daily calculation.
const markers={'⚡':'出来高増','🐂':'上昇基調','🛒':'押し目','🐻':'下降基調','🔥':'RSI 70超',
  '🧊':'RSI 30未満','✨':'ゴールデンクロス','💀':'デッドクロス','🤐':'値幅縮小','🚀':'52週高値圏'}
export const markerLabels=stock=>Array.from(stock.flags??'').map(m=>markers[m]).filter(Boolean)
