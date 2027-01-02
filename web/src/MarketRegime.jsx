import React from 'react'
import {Gauge} from 'lucide-react'
import {useMarket} from './Access.jsx'
import {regimeLabels} from './regime.mjs'
import {usd} from './market.mjs'
import './regime.css'

const tones={extreme_greed:'strong',greed:'positive',neutral:'neutral',fear:'negative',extreme_fear:'severe'}
const reasons={spy_unavailable:'SPYの価格または移動平均を確認できません。',
  vix_unavailable:'同じ取引日のVIXを取得できません。'}

export function MarketRegime() {
  const {current,live}=useMarket()
  const regime=current.regime
  const ready=regime?.status==='ready'
  return <section className="regime-panel panel" aria-label="相場判定">
    <div className="regime-head"><h2><Gauge size={19}/>相場判定</h2>
      {ready && <span className={'regime-badge '+tones[regime.key]}>{regimeLabels[regime.key]}</span>}</div>
    {ready?<>
      <p className="regime-date">{!live && 'サンプル · '}米国 {regime.date} 終値基準</p>
      <div className="regime-values">
        {[['VIX',regime.vix.toFixed(2)],['SPY','$'+usd(regime.spy)],
          ['SPY 50日線','$'+usd(regime.sma50)],['SPY 200日線','$'+usd(regime.sma200)]].map(([label,value])=>
          <div key={label}><small>{label}</small><b>{value}</b></div>)}
      </div>
    </>:<p className="regime-date" role="status">{reasons[regime?.reason] ||
      (current.regimeStatus==='pending'?'次回の日次集計待ちです。':'判定用データを確認できません。')}</p>}
    <details className="regime-help"><summary>判定条件を見る</summary>
      <p>上から順に最初に一致した条件を採用します。</p>
      <ol><li>極端な強気　VIX &lt; 15、かつ SPY &gt; 50日線</li>
        <li>強気　VIX &lt; 20、かつ SPY &gt; 50日線</li>
        <li>極端な弱気　VIX &gt; 30、または SPY &lt; 200日線</li>
        <li>弱気　VIX &gt; 25、または SPY &lt; 50日線</li>
        <li>中立　上記の条件に該当しない場合</li></ol>
      <p>必要なデータがそろわない場合は判定を表示しません。</p>
    </details>
  </section>
}
