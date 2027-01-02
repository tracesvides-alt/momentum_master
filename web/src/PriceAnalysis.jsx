import React,{useEffect,useState} from 'react'
import {useMarket} from './Access.jsx'
import {stageChecks} from './stage2.mjs'
import {checkerRequest,matchesChecker} from './checker.mjs'
import {analyzePrices} from './price-analysis.mjs'
import {percent,usd,tone} from './market.mjs'
import './price-analysis.css'

const money=n=>Number.isFinite(n)?'$'+usd(n):'—'
const point=n=>Number.isFinite(n)?percent(n).replace('%','pt'):'—'
const times=n=>Number.isFinite(n)?n.toFixed(2)+'倍':'—'
const passed=checks=>checks.filter(Boolean).length
const count=checks=>checks.includes(null)?'判定保留':passed(checks)+' / '+checks.length
const stageName=['','底固め','上昇','天井圏','下降']
const phaseName={early:'初期',mid:'中期',late:'後期'}
const entryName={breakout:'上放れ候補',pullback:'押し目候補',avoid:'見送り',watch:'監視'}
const dailyName={breakout:'上放れ',pullback:'押し目反発',broken:'崩れ',extended:'過熱',watch:'条件待ち'}
const shortName={candidate:'仕掛け候補',pullback:'押し待ち',pass:'見送り',watch:'監視'}

function Facts({rows}) {
  return <dl className="price-facts">{rows.map(([label,value])=>
    <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}</dl>
}

function Checks({checks,labels}){
  return <ul className="price-checks">{labels.map(([label,detail],i)=>
    <li key={label}><div>{label}<small>{detail}</small></div>
      <b data-pass={checks[i]}>{checks[i]==null?'未判定':checks[i]?'達成':'未達'}</b></li>)}</ul>
}

function Weekly({week:w,weekEnd}) {
  return <details>
    <summary>週足ステージ<span>{w?'第'+w.stage+'段階・'+phaseName[w.phase]:'履歴不足'}</span></summary>
    <p className="subnote">確定週の最終取引日　{weekEnd}（米国）</p>
    {w?<><Facts rows={[
      ['判定',stageName[w.stage]+'・'+phaseName[w.phase]],['週末終値',money(w.price)],
      ['30週線',money(w.ma)],['4週前からの変化',percent(w.slope)],['30週線との乖離',percent(w.distance)],
      ['終値が30週線'+(w.price>w.ma?'より上':'以下'),w.streak+'週連続'],
      ['直前10週の最高終値',money(w.peak)],['週足RSI（14週）',w.rsi.toFixed(1)],
      ['出来高 / 52週平均',times(w.volumeRatio)],['52週高値からの差',percent(w.highDistance)]]}/>
      <p className="subnote">30週線の4週間の変化が±0.5%以内なら横ばい。終値の位置、直前高値、乖離率、RSIで段階を分けます。</p></>:
      <p className="hint">確定週が40週以上、日足が200本以上必要です。</p>}
  </details>
}

function Sepa({data:s,price:p}){
  return <details>
    <summary>SEPAの8条件<span>{count(s.checks)}</span></summary>
    <p className="subnote">既存のステージ2は5条件です。SEPAは安値からの上昇率、200日線の比較期間、相対強度の基準が異なります。</p>
    <Checks checks={s.checks} labels={[
      ['終値が150日線・200日線より上','150日 '+money(s.ma150)+' ／ 200日 '+money(s.ma200)],
      ['150日線が200日線より上',money(s.ma150)+' ／ '+money(s.ma200)],
      ['200日線が80営業日前より上','現在 '+money(s.ma200)+' ／ 当時 '+money(s.prior)],
      ['50日線が150日線・200日線より上','50日線 '+money(s.ma50)],
      ['終値が50日線より上',money(p)+' ／ '+money(s.ma50)],
      ['52週安値から25%以上上昇',s.bottom?money(s.bottom)+' から '+percent((p/s.bottom-1)*100):'252本必要'],
      ['52週高値から25%以内',s.top?money(s.top)+' から '+percent((p/s.top-1)*100):'252本必要'],
      ['252営業日の騰落率がSPYを上回る','対SPY差 '+point(s.excess)]
    ]}/>
    <p className="subnote">52週は直近252本の調整終値で計算。未判定の条件がある場合は合否を保留します。</p>
  </details>
}

function Relative({rs,etf}){
  return <details>
    <summary>相対強度（RS）<span>{rs.score==null?'判定保留':(rs.score>=65?'強い':rs.score>=35?'中立':'弱い')+'・'+rs.score+'点'}</span></summary>
    <table className="rs-table"><thead><tr><th>営業日</th><th>騰落率</th><th>対SPY</th>{etf&&<th>対{etf}</th>}</tr></thead>
      <tbody>{rs.periods.map(r=><tr key={r.days}><th>{r.days}日</th>
        <td className={tone(r.stock)}>{percent(r.stock)}</td><td className={tone(r.vsSpy)}>{point(r.vsSpy)}</td>
        {etf&&<td className={tone(r.vsSector)}>{point(r.vsSector)}</td>}</tr>)}</tbody></table>
    <p className="subnote">同じ取引日の騰落率の差をポイント（pt）で表示。{etf?'業種の比較先は'+etf+'です。':'比較できるセクターETFがないため総合点は保留します。'}</p>
    <Facts rows={[[ '対SPY比率が直近20日で年高値',rs.newHigh==null?'未判定':rs.newHigh?'到達':'未到達' ]]}/>
    <p className="subnote">対SPYの各期間で上回ると順に10・20・20・15点。業種の63日・126日は15・10点。対SPY比率の高値到達で10点。65点以上が「強い」です。</p>
  </details>
}

function Entry({day:d,timing:t,vcp,short}){
  return <details>
    <summary>エントリー判定<span>{t?entryName[t.status]+'・'+t.score+'点':'判定保留'}</span></summary>
    {t?<p className="check-note">{t.bonus>0?'週足と日足が整合':t.bonus<0?'週足と日足が不整合':'週足と日足が部分整合'}<br/>
      週足 {t.weekly}点 × 55% ＋ 日足 {d.score}点 × 45% {t.bonus>0?'＋10点':t.bonus<0?'−15点':''}</p>:
      <p className="hint">確定週の判定と55本以上の日足が必要です。</p>}
    {d&&<>
      <Facts rows={[[ '日足の型',dailyName[d.setup]],['20日線 / 50日線',money(short.ma20)+' ／ '+money(d.ma50)],
        ['出来高 / 当日込み20日平均',times(d.ratio)],['日足RSI / ATR（14日）',d.rsi.toFixed(1)+' ／ '+money(d.atr)]]}/>
      <p className="subnote">日足は50点から加減算。{d.points.map((v,i)=>v?
        ['50日線','20日線','移動平均の並び','直前20日高値','押し目反発','過熱','直前20日安値割れ','出来高'][i]+(v>0?'＋':'−')+Math.abs(v):'').filter(Boolean).join('、')}。</p>
    </>}
    {vcp&&<>
      <h4>値幅の収縮（VCP）</h4>
      <p>{vcp.contracting?'収縮傾向':'拡大または不規則'}</p>
      <p className="subnote">5営業日ごとの終値の値幅率（古い順）<br/>{vcp.widths.map(n=>n.toFixed(1)+'%').join(' ／ ')}</p>
      <Facts rows={[[ '252日最高終値',money(vcp.pivot)],['節目から7%下の参考値',money(vcp.stop)]]}/>
    </>}
  </details>
}

function ShortTerm({data:s}){
  if(!s)return <details><summary>短期の監視条件<span>判定保留</span></summary><p className="hint">直近25営業日の価格と有効な出来高が必要です。</p></details>
  const names=['直前20日の高値を更新','出来高が直前20日平均の1.2倍以上','終値が簡易基準価格より上','5日線 ＞ 10日線 ＞ 20日線','終値が始値以上']
  const missing=names.filter((_,i)=>!s.checks[i])
  return <details>
    <summary>短期の監視条件<span>{count(s.checks)}・{shortName[s.setup]}</span></summary>
    <Facts rows={[
      ['監視優先度',{high:'高',medium:'中',low:'低'}[s.priority]+'・'+s.score+'点'],
      ['20日高値の判定',{confirmed:'ブレイク候補',near:'高値接近',watch:'監視',weak:'見送り'}[s.breakout]],
      ['20日線に対する方向',{up:'上向き',down:'下向き',flat:'横ばい'}[s.trend]],
      ['前日比 / 寄り付きギャップ',percent(s.change)+' ／ '+percent(s.gap)],
      ['当日の値動き',{strong:'窓開け後も強い',gap:'窓開けを監視',weak:'失速',flat:'中立'}[s.condition]],
      ['簡易基準価格からの差',percent(s.distance)]]}/>
    <Checks checks={s.checks} labels={names.map((name,i)=>[name,
      [money(s.peak),times(s.ratio),money(s.typical),[s.ma5,s.ma10,s.ma20].map(money).join(' ／ '),money(s.open)][i]])}/>
    <p className="subnote">短期スコアは {s.points.map((v,i)=>['高値','当日の値動き','方向','出来高','窓開け後の強さ'][i]+(v>0?'＋':'')+v).join('、')}。75点以上が仕掛け候補です。</p>
    <p className="subnote">簡易基準価格は当日の高値・安値・終値の平均です。出来高による加重はありません。ブレイク候補は高値更新、出来高1.2倍超、移動平均の並びで判定します。</p>
    <h4>次の確認点</h4>
    <p>{missing.length?'未達の条件　'+missing.join('、'):'5条件がそろっています。高値と出来高の維持を確認。'}</p>
    <p className="subnote">上値は当日高値 {money(s.high)} の更新、下値は当日安値 {money(s.low)}、5日線 {money(s.ma5)}、20日線 {money(s.ma20)} の割り込みを監視します。終値時点の判定のみです。</p>
  </details>
}

export function PriceReport({data:a,current,request,sample,retry}){
  const {ticker,snapshotDate}=request
  const checks=stageChecks(current.stocks[ticker]?.price,current.stage2?.rows[ticker],current.trading_date)
  return <section className="checker price-report" aria-label="値動きと短期分析">
    <p className="subnote">{sample?'サンプル・架空データ':'米国調整終値'}　{current.trading_date}　{money(a.price)}</p>
    {snapshotDate&&<p className="check-note">発掘日 {snapshotDate} の判定と区別して最新の値動きを表示しています。</p>}
    {(a.gap||a.spyMissing||a.sectorMissing)&&<div className="check-note" role="status">
      {a.gap?'欠損後の連続した履歴のみ使用。':''}{a.spyMissing?'SPYを取得できませんでした。':''}{a.sectorMissing?'セクターETFを取得できませんでした。':''}
      <button onClick={retry}>再試行</button></div>}
    <div className="price-lead">
      <div><small>週足ステージ</small><strong>{a.week?'第'+a.week.stage+'段階・'+stageName[a.week.stage]:'判定保留'}</strong></div>
      <div><small>エントリー判定</small><strong>{a.timing?entryName[a.timing.status]:'判定保留'}</strong></div>
    </div>
    <p className="subnote">現行ステージ2　{checks?count(checks)+' 達成':'比較不可'}　／　日足 {a.count}本</p>
    <Weekly week={a.week} weekEnd={a.weekEnd}/>
    <Sepa data={a.sepa} price={a.price}/>
    <Relative rs={a.rs} etf={a.etf}/>
    <Entry {...a}/>
    <ShortTerm data={a.short}/>
    <p className="subnote">Kobetsuの条件による機械判定です。各項目をタップすると判定根拠を確認できます。</p>
  </section>
}

// Disconnected, deterministic example. All prices are synthetic, including benchmarks.
function example(current,ticker){
  const end=current.trading_date,price=current.stocks[ticker]?.price||100
  const dates=[]
  for(let time=Date.parse(end);dates.length<300;time-=86400000){
    const day=new Date(time)
    if(![0,6].includes(day.getUTCDay()))dates.unshift(day.toISOString().slice(0,10))
  }
  const generate=rate=>dates.map((day,i)=>{
    const age=299-i,close=price*Math.exp(-age*rate)*(1+Math.sin(age*.37)*.027)
    return {day,close,open:close*.99,high:close*1.01,low:close*.98,volume:age?1000:1350}
  })
  return analyzePrices({bars:generate(.002),spy:generate(.001),sector:generate(.0015),etf:'XLK',weekEnd:end})
}

export function PriceAnalysis({request}){
  const {current,live}=useMarket()
  const [state,set]=useState(null)
  const [attempt,tick]=useState(0)
  const {ticker,generation,context,snapshotDate}=request
  const date=current.trading_date
  useEffect(()=>{
    if(!live)return
    const controller=new AbortController()
    const input=checkerRequest(ticker,generation,context,snapshotDate)
    async function load(){
      try{
        const response=await fetch('/api/checker',{method:'PUT',mode:'same-origin',credentials:'same-origin',
          cache:'no-store',redirect:'error',headers:{'Content-Type':'application/json','X-MM-View':'prices'},
          signal:AbortSignal.any([controller.signal,AbortSignal.timeout(42000)]),body:JSON.stringify(input)})
        if(!response.ok)throw response.status
        const data=await response.json()
        if(!matchesChecker(data,input,date) || !data.analysis)throw 409
        if(!controller.signal.aborted)set({report:data.analysis})
      }catch(error){if(!controller.signal.aborted)set({error})}
    }
    load()
    return ()=>controller.abort()
  },[ticker,generation,context,snapshotDate,date,live,attempt])
  const retry=()=>{set(null);tick(n=>n+1)}
  if(!live)return <PriceReport data={example(current,ticker)} current={current} request={request} sample/>
  if(!state)return <p className="hint" role="status">値動きと比較データを確認中…</p>
  if(state.report)return <PriceReport data={state.report} current={current} request={request} retry={retry}/>
  const message={401:'再接続してください。',404:'この銘柄の価格分析は現在利用できません。',409:'日次データが更新されました。一覧を更新してください。'}
  return <div className="check-note" role="status">{message[state.error]||'同じ基準日の株価を取得できませんでした。'}<button onClick={retry}>再試行</button></div>
}
