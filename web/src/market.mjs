export const periods = { '1d':'1日', '5d':'5日', '1mo':'1か月', '3mo':'3か月', '6mo':'6か月', YTD:'年初来', '1y':'1年' }
export const groups = {
  Buy_Breakout: ['ブレイク', '高値を更新した銘柄', 'jade'],
  Buy_Reversal: ['反転', '下落後に反転の兆しがある銘柄', 'blue'],
  Buy_Reentry: ['再上昇', '上昇トレンドの押し目から戻した銘柄', 'violet'],
  Sell: ['売り', '下落リスクが高まった銘柄', 'rose']
}
export const usd = n => Number.isFinite(n) ? n.toLocaleString('en-US', { minimumFractionDigits:2, maximumFractionDigits:2 }) : '―'
export const percent = n => Number.isFinite(n) ? (n > 0 ? '+' : '') + n.toFixed(2) + '%' : '―'
export const tone = n => n > 0 ? 'up' : n < 0 ? 'down' : ''
export const shortDate = d => d.slice(5,10).replace('-', '/')

// Only the immediately preceding US session, with the same schema, is comparable.
export function ranking(now, before, period, side) {
  const prior = before?.trading_date === now.previous_trading_date &&
    before?.trading_date < now.trading_date && before?.schema_version === now.schema_version
    ? before.rankings?.[period]?.[side] : null
  const ranks = new Map((prior ?? []).map((t, i) => [t, i+1]))
  const comparable=before?.comparable && new Set(before.comparable)
  const tied=new Set([...(before?.ties?.[period]??[]),...(now.ties?.[period]??[])])
  return (now.rankings[period]?.[side] ?? []).map((ticker, i) => {
    const rank = i+1
    const old = tied.has(ticker) || (comparable && !comparable.has(ticker)) ? null : ranks.get(ticker) ?? null
    return { ticker, rank, old, delta: old == null ? null : old-rank,
      entered: old != null && old > 10 && rank <= 10, change: now.stocks[ticker].returns[period] }
  })
}

export function signalList(data, group, candidatesOnly = false) {
  const rows = data.signals[group] ?? []
  if (group !== 'Buy_Reversal' || !candidatesOnly) return rows
  const byTicker = new Map(rows.map(r => [r.Ticker, r]))
  return data.reversal_candidates.map(t => byTicker.get(t)).filter(Boolean)
}

export function referenceRank(data,current,before){
  const change=data.returns?.['1d']
  if(!Number.isFinite(change))return null
  function position(value,changes){
    if(!Number.isFinite(value) || !changes)return null
    const values=Object.values(changes).filter(Number.isFinite)
    if(!values.length || values.some(v=>Math.abs(v-value)<1e-9))return null
    return 1+values.filter(v=>v>value).length
  }
  const rank=position(change,Object.fromEntries(Object.entries(current.stocks).map(([t,s])=>[t,s.returns['1d']])))
  if(rank==null)return null
  const old=before?.trading_date===current.previous_trading_date?position(data.previousChange,before.changes):null
  return {rank,old,delta:old==null?null:old-rank}
}
