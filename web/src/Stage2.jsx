import React,{useState} from 'react'
import {ChevronRight,Check,Minus,ScanLine} from 'lucide-react'
import {useMarket} from './Access.jsx'
import {stageList,stageResult} from './stage2.mjs'
import {percent,tone,usd,shortDate} from './market.mjs'
import './stage2.css'

const labels={new:'新規',continuing:'継続',unknown:'比較不可',outside:'条件未達',short:'履歴不足',unavailable:'判定不可'}
const rules=['終値 ＞ 50日線 ＞ 150日線 ＞ 200日線','200日線が20営業日前を上回る',
  '終値が52週安値の1.30倍以上','終値が52週高値の75%以上','独自RSが90以上']
const filters=['all','new','continuing','unknown']
const waiting=status=>status==='pending'?'次回の日次集計待ちです。':'指標を確認できません。'
const badge=state=><span className={'stage-badge '+state}>{labels[state]}</span>

export function StageScreen({detail}) {
  const {current,company,live}=useMarket()
  const [filter,select]=useState('all')
  const {rows,unavailable}=stageList(current)
  const data=current.stage2
  const options=filters.map(key=>({key,name:key==='all'?'すべて':labels[key],
    items:key==='all'?rows:rows.filter(r=>r.state===key)}))
  const visible=options.find(o=>o.key===filter).items
  return <section className="page stage-page">
    <h1>銘柄分析</h1>
    <div className="section-title"><h2><ScanLine size={19}/>ステージ2候補</h2>
      <span className="stage-date">{!live && 'サンプル · '}{current.trading_date}</span></div>
    <p className="hint">上昇トレンドと相対強度の5条件を満たした銘柄です。</p>
    {!data?<div className="panel empty" role="status">{waiting(current.stage2Status)}</div>:<>
      <div className="segments stage-tabs" role="group" aria-label="ステージ2の区分">
        {options.map(({key,name,items})=><button key={key} aria-pressed={filter===key} onClick={()=>select(key)}>
          {name}<b>{!data.previousDate && ['new','continuing'].includes(key)?'―':items.length}</b></button>)}
      </div>
      <div className="list-summary"><b>独自RS順</b>
        <span>{data.previousDate?shortDate(data.previousDate)+' → '+shortDate(data.date)+'（米国）':'前営業日の判定なし'}</span></div>
      <div className="panel">
        {visible.map(({ticker,rs,state})=>{
          const change=current.stocks[ticker].returns['1d']
          return <button className="stage-stock" key={ticker} onClick={()=>detail(ticker,'stage2')}>
            <span className="name"><b>{ticker}</b>{badge(state)}<small>{company[ticker]?.name}</small></span>
            <span className="quote"><strong>RS {rs.toFixed(1)}</strong>
              <small><span className={tone(change)}>前日比 {percent(change)}</span></small></span>
            <ChevronRight className="chev" size={16}/>
          </button>
        })}
        {!visible.length && <p className="empty">{!data.previousDate && ['new','continuing'].includes(filter)?
          '前営業日の判定がそろうと区分を表示します。':'該当する銘柄はありません。'}</p>}
      </div>
      <p className="subnote">日次対象 {data.universeCount}銘柄のうち、判定済み {data.universeCount-unavailable}銘柄、履歴不足などで未判定 {unavailable}銘柄。</p>
      <p className="subnote">前営業日に条件未達なら「新規」、両日とも達成なら「継続」です。初回や価格がつながらない場合は「比較不可」に含めます。</p>
    </>}
    <details className="stage-help"><summary>判定に使う5条件</summary>
      <ol>{rules.map(rule=><li key={rule}>{rule}</li>)}</ol>
      <p>52週高安は調整済み終値で計算します。独自RSは日次対象のうち十分な履歴がある銘柄の1年騰落率を順位化した値です。</p>
    </details>
  </section>
}

function Mark({pass}) {
  if(pass==null)return <span aria-label="判定不可">―</span>
  return <span className={pass?'up':'stage-miss'}>{pass?<Check size={15}/>:<Minus size={15}/>}{pass?'達成':'未達'}</span>
}

export function Stage2Inputs({row,status,count,price,reference=false}) {
  const {current}=useMarket()
  if(!row && !status)return null
  const {state,checks,previous}=stageResult(price,row,current)
  const money=n=>Number.isFinite(n)?'$'+usd(n):'―'
  const last=shortDate(current.previous_trading_date)
  const today=shortDate(current.trading_date)
  return <section className="stage2-inputs">
    <h3>ステージ2用の指標</h3>
    {!row?<p className="hint">{waiting(status)}</p>:<>
      {checks?<div className="stage-verdict">
        <div className="stage-score"><b>{reference?'参考判定':'ステージ2'}　{checks.filter(Boolean).length} / 5</b>
          {reference?<span>{state==='outside'?'条件未達':'条件達成'}</span>:badge(state)}</div>
        <table><thead><tr><th>判定条件</th>{!reference && <th>{last}</th>}<th>{today}</th></tr></thead>
          <tbody>{rules.map((rule,i)=><tr key={rule}><th scope="row">{rule}</th>
            {!reference && <td><Mark pass={previous?.[i]}/></td>}<td><Mark pass={checks[i]}/></td></tr>)}</tbody>
        </table>
        {reference?<p className="subnote">日次対象にこの銘柄を加えた場合の参考RSです。候補一覧と新規・継続の集計には含めません。</p>:
          !previous && <p className="subnote">前営業日の判定または価格の連続性を確認できないため、前日比較はできません。</p>}
      </div>:<p className="hint">{row.status==='stale'?'株価の更新待ち':labels[state]}</p>}
      <div className="stage2-grid">
        {[['50日線',money(row.sma50)],['150日線',money(row.sma150)],['200日線',money(row.sma200)],
          ['20営業日前の200日線',money(row.sma200_20d_ago)],['200日線の20日変化',percent(row.sma200_slope_pct)],
          ['終値',money(price)],['52週高値',money(row.high52)],['52週安値',money(row.low52)],
          [reference?'参考RS':'独自RS',Number.isFinite(row.rs_rating)?row.rs_rating.toFixed(2)+' / 99':'―'],
          ['RS算出対象',count==null?'―':count+'銘柄']].map(([label,value])=>
          <div key={label}><small>{label}</small><b>{value}</b></div>)}
      </div>
      <p className="subnote">基準日 {row.asOf||'―'}。52週高安は終値ベースです。判定には丸める前の数値を使います。</p>
    </>}
  </section>
}
