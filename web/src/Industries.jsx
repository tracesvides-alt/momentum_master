import React,{useState} from 'react'
import {ChevronDown,ChevronRight,ChevronUp} from 'lucide-react'
import {useMarket} from './Access.jsx'
import {periods,percent,tone,usd} from './market.mjs'
import {themeTable,sectorTable,matchesGroup,markerLabels} from './industries.mjs'
import './industries.css'

function Expand({expanded,onClick,children}) {
  const Icon=expanded?ChevronUp:ChevronDown
  return <button className="show-middle" aria-expanded={expanded} onClick={onClick}>
    {expanded?'折りたたむ':children}<Icon size={16}/></button>
}

export function Themes({period,side,query,detail}) {
  const {current,company}=useMarket()
  const [all,expand]=useState(false)
  const rows=themeTable(current,period,side)
  const visible=query?rows.filter(r=>matchesGroup(r,query,company)):all?rows:rows.slice(0,10)
  const unavailable=(current.universe?.themes?.length??0)-rows.length
  return <>
    <div className="list-summary"><b>{query?'検索結果':periods[period]+'の'+(side==='top'?'上位':'下位')} {visible.length}本</b>
      <span>集計対象 {rows.length}本</span></div>
    <div className="panel theme-table">
      {visible.map(row=>{
        const stock=current.stocks[row.ticker]
        const flags=markerLabels(stock)
        return <button className="group-line theme-item" key={row.ticker} onClick={()=>detail(row.ticker)}>
          <b className={'place '+(row.rank<4?'podium':'')}>{row.rank}</b>
          <span className="group-title"><b>{row.name}</b>
            <small><strong>{row.ticker}</strong>{flags.length>0 && <span className="flag">{flags[0]}{flags.length>1?' ＋'+(flags.length-1):''}</span>}</small></span>
          <span className="quote"><strong className={tone(row.change)}>{percent(row.change)}</strong>
            <small>${usd(stock.price)}</small></span>
          <ChevronRight className="chev" size={16}/>
        </button>
      })}
      {!visible.length && <div className="empty">{rows.length?'該当するテーマETFはありません。':'この集計にはテーマETFがありません。'}</div>}
      {!query && rows.length>10 && <Expand expanded={all} onClick={()=>expand(!all)}>全{rows.length}本を表示</Expand>}
    </div>
    <p className="subnote">選んだ期間の騰落率で順位を付けています。{unavailable>0 && '日次データにない'+unavailable+'本は集計対象外です。'}</p>
  </>
}

export function ThemePosition({ticker,period,side}) {
  const {current}=useMarket()
  const rows=themeTable(current,period,side)
  const item=rows.find(row=>row.ticker===ticker)
  if(!item)return null
  const labels=markerLabels(current.stocks[ticker])
  return <div className="theme-position">
    <div><span className="theme-caption">{item.name}{item.english && <small>{item.english}</small>}</span>
      <span>{periods[period]}・{side==='top'?'上位':'下位'} <b>{item.rank}位</b> / {rows.length}本</span>
    </div>
    {labels.length>0 && <div className="flag-list">{labels.map(label=><span key={label}>{label}</span>)}</div>}
  </div>
}

function Breadth({rows,period}) {
  const positive=rows.filter(r=>r.change>0).length
  const negative=rows.filter(r=>r.change<0).length
  const counts=[['up','上昇',positive],['even','横ばい',rows.length-positive-negative],['down','下落',negative]]
  return <div className="breadth">
    <div className="breadth-text"><b>{periods[period]}の業種平均</b>
      {counts.map(([color,label,count])=><span key={color} className={color}>{label} <b>{count}</b></span>)}</div>
    <div className="breadth-bar" aria-hidden="true">{counts.map(([color,,count])=>count>0 &&
      <span key={color} className={color} style={{flex:count}}/>)}</div>
  </div>
}

function Sector({item,company,scale,detail,open,toggle,period}) {
  const {name,rank,members,change,winners,missing}=item
  const Icon=open?ChevronUp:ChevronDown
  const leader=members[0]
  return <div className="industry">
    <button className="group-line sector-item" onClick={toggle} aria-expanded={open}>
      <b className={'place '+(rank<4?'podium':'')}>{rank}</b>
      <span className="group-title"><b>{name}</b>
        <small>上昇 {winners}/{members.length}銘柄<span className="leader">首位 <strong>{leader.ticker}</strong></span></small>
      </span>
      <span className={'quote '+tone(change)}>
        <strong>{percent(change)}</strong>
        <span className="avg-meter" aria-hidden="true"><i style={{width:Math.abs(change)/scale*100+'%'}}/></span>
      </span>
      <Icon className="chev" size={16}/>
    </button>
    {open && <div className="members">
      <div className="members-header"><b>構成銘柄 {members.length}件</b><span>{periods[period]}の騰落率順</span></div>
      {members.map(({ticker,change})=>
        <button key={ticker} className="member" onClick={()=>detail(ticker)}>
          <span className="name"><b>{ticker}</b><small>{company[ticker]?.name||ticker}</small></span>
          <strong className={tone(change)}>{percent(change)}</strong><ChevronRight className="chev" size={15}/>
        </button>)}
      {missing>0 && <p className="subnote">日次データにない{missing}銘柄は平均に含めていません。</p>}
    </div>}
  </div>
}

function RelativeStrength({data}) {
  const [all,expand]=useState(false)
  const [order,sort]=useState('change')
  if(!data)return <div className="strength-panel"><h3>セクター相対強度</h3>
    <p className="hint">連続する3営業日のデータを確認できないため、前日比較はできません。</p></div>
  const valid=data.rows.filter(r=>Number.isFinite(r.delta))
    .sort((a,b)=>b[order]-a[order] || a.name.localeCompare(b.name,'ja'))
  const missing=data.rows.length-valid.length
  return <section className="strength-panel">
    <h3>セクター相対強度</h3>
    <p className="subnote">5取引日の業種平均 − S&P 500指数。前営業日と共通の構成銘柄で比較します。</p>
    <p className="subnote">{data.previousDate} → {data.date}（米国） · 比較不可 {missing}業種</p>
    <div className="segments strength-sort" role="group" aria-label="相対強度の並び順">
      {[['change','現在の強さ'],['delta','改善幅']].map(([id,label])=>
        <button key={id} aria-pressed={order===id} onClick={()=>sort(id)}>{label}</button>)}
    </div>
    <div className="panel strength-list">
      {valid.slice(0,all?valid.length:5).map(r=><div key={r.name} className="strength-row">
        <span className="name"><b>{r.name}</b><small>共通 {r.count}銘柄</small></span>
        <span className="quote"><strong className={tone(r.change)}>{percent(r.change)}</strong>
          <small className={tone(r.delta)}>前日差 {r.delta>0?'+':''}{r.delta.toFixed(2)}pt</small></span>
      </div>)}
      {!valid.length && <p className="hint">共通銘柄が2件以上ある業種がありません。</p>}
      {valid.length>5 && <Expand expanded={all} onClick={()=>expand(!all)}>全{valid.length}業種を表示</Expand>}
    </div>
  </section>
}

export function Sectors({period,query,detail}) {
  const {current,company}=useMarket()
  const [all,expand]=useState(false)
  const [opened,setOpened]=useState(()=>new Set())
  function toggle(name) {
    setOpened(previous=>{
      const next=new Set(previous)
      if(next.has(name))next.delete(name)
      else next.add(name)
      return next
    })
  }
  const rows=sectorTable(current,period)
  const visible=query?rows.filter(row=>matchesGroup(row,query,company)):rows
  const scale=Math.max(0,...rows.map(r=>Math.abs(r.change)))||1
  const render=item=><Sector key={item.name} item={item} company={company} period={period} detail={detail}
    scale={scale} open={opened.has(item.name)} toggle={()=>toggle(item.name)}/>
  return <>
    {!!rows.length && !query && <Breadth rows={rows} period={period}/>}
    {!!query && <div className="list-summary"><b>検索結果 {visible.length}業種</b><span>全{rows.length}業種中の順位</span></div>}
    <div className="panel sector-table">
      {!visible.length && <div className="empty">{rows.length?'一致する業種や構成銘柄はありません。':'この集計には業種データがありません。'}</div>}
      {query || rows.length<=10?visible.map(render):<>
        {rows.slice(0,5).map(render)}
        <Expand expanded={all} onClick={()=>expand(!all)}>6〜{rows.length-5}位を表示</Expand>
        {all && rows.slice(5,-5).map(render)}
        {rows.slice(-5).map(render)}
      </>}
    </div>
    <p className="subnote">各業種の騰落率は、集計できた構成銘柄の単純平均です。複数の業種に含まれる銘柄があります。</p>
    {!query && <RelativeStrength data={current.sectorStrength}/>}
  </>
}
