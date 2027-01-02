export const reasons={
  high52:'52週高値更新',near52:'52週高値に接近',ret1m:'1か月上位',ret3m:'3か月上位',
  volume:'出来高急増',cross200:'200日線突破',spyDiff:'対SPY上位',recentTrading:'上場候補'
}
export const states={new:'新規',continuing:'継続',returning:'再登場',unknown:'比較なし'}
export function matches(rows,filter,reason,query) {
  const key=query.trim().toLowerCase()
  return rows.filter(r=>(filter==='all' || (filter==='stage'?r.stage2===true:r.state===filter)) &&
    (!reason || r.reasons.includes(reason)) &&
    (!key || [r.ticker,r.name,r.industry,r.theme].some(s=>s?.toLowerCase().includes(key))))
}
