import React, {useState} from 'react'
import {ArrowUpRight, ArrowDownRight, Check, ChevronDown, ChevronRight, Clock3, Grid2X2} from 'lucide-react'
import {useMarket} from './Access.jsx'
import {usd, percent, tone, shortDate} from './market.mjs'

export function Status({online}) {
  const {current,live}=useMarket()
  const dt = current.generated_at
  const weekday = '日月火水木金土'[new Date(current.trading_date).getUTCDay()]
  return <div className="status">
    <span><b className="market-dot"/>{live?'米国':'米国市場'} <b>{shortDate(current.trading_date)}</b>（{weekday}）{live && <small>推定</small>}</span>
    <span><Clock3 size={13}/>{online ? shortDate(dt) + ' ' + dt.slice(11,16) + ' 更新' : 'オフライン'} {online && <small>JST</small>}</span>
  </div>
}

function Area({path, cursor, select, daily}) {
  const high = Math.max(...path), low = Math.min(...path)
  const positions = path.map((v,i) => [4+332*i/(path.length-1), 89-79*(v-low)/(high-low||1)])
  const d = positions.map(([x,y],i) => (i?'L':'M')+x.toFixed(2)+','+y.toFixed(2)).join(' ')
  const [x,y] = positions[cursor ?? path.length-1]
  function move(e) {
    const box = e.currentTarget.getBoundingClientRect()
    const n = Math.round(((e.clientX-box.left)/box.width*340-4)/332*(path.length-1))
    select(Math.min(path.length-1,Math.max(0,n)))
  }
  return <svg className="chart" viewBox="0 0 340 101" preserveAspectRatio="none" aria-label={(daily?'日次':'日中')+'の値動き。タッチで価格を確認'} role="img"
    onPointerDown={e=>{e.currentTarget.setPointerCapture(e.pointerId);move(e)}}
    onPointerMove={e=>{if(e.buttons || e.pointerType==='mouse')move(e)}}
    onPointerLeave={()=>select(null)} onPointerUp={()=>select(null)} onPointerCancel={()=>select(null)}>
    <defs><linearGradient id="shade" x1="0" x2="0" y1="0" y2="1">
      <stop offset="0%" stopColor="currentColor" stopOpacity=".36"/>
      <stop offset="100%" stopColor="currentColor" stopOpacity=".01"/>
    </linearGradient></defs>
    {[15,50,85].map(n=><path key={n} d={'M4 '+n+' H336'} stroke="#aac7de" opacity=".17" strokeDasharray="3,4"/>)}
    <path d={d+' L336,101 H4 Z'} fill="url(#shade)"/>
    <path d={d} fill="none" stroke="currentColor" strokeWidth="2.4" vectorEffect="non-scaling-stroke" strokeLinecap="round" strokeLinejoin="round"/>
    {cursor!=null && <path d={'M'+x+' 0 V101'} stroke="currentColor" strokeDasharray="3,3"/>}
    <circle cx={x} cy={y} r="8" fill="currentColor" opacity=".16"/>
    <circle cx={x} cy={y} r="3.6" fill="currentColor" stroke="#10232d" strokeWidth="1.4"/>
  </svg>
}

export function Hero({index, open}) {
  const {current:{indices}}=useMarket()
  const {name,price,returns,points}=indices[index]
  const path=points?.map(p=>p.price)??indices[index].path
  const [cursor, select] = useState(null)
  const value = path[cursor] ?? price
  const focus=points?.[cursor ?? points.length-1]
  const move = focus?.change ?? (cursor == null ? returns['1d'] : (value/path[0]-1)*100)
  const Icon = move < 0 ? ArrowDownRight : ArrowUpRight
  const asset = index === 'BTC-USD' || index === 'GC=F'
  const t = points?0:Math.round(cursor*(asset?1440:390)/(path.length-1))+(asset?0:570)
  const clock = [Math.floor(t/60),t%60].map(x=>String(x).padStart(2,'0')).join(':')
  return <section className={'hero '+tone(move)} aria-label="主要指数">
    <div className="hero-head">
      <button onClick={open} className="asset">{name}<ChevronDown size={17}/></button>
      <button onClick={open} className="all-index"><Grid2X2 size={14}/>指数一覧</button>
    </div>
    <div className="price-line"><strong>{usd(value)}</strong><span><Icon size={16} strokeWidth={2.6}/>{percent(move)}</span></div>
    {points?<><div className="chart-caption">{shortDate(focus.label)} {asset?'集計（JST）':'取引分（推定）'}<span>前日比・日次推移</span></div>
      {path.length>1?<><Area path={path} cursor={cursor} select={select} daily/>
        <div className="axis days">{points.map(({label},i)=><span key={label} style={{left:i/(points.length-1)*100+'%'}}>
          {points.length<=5 || (i%2===0 && i<points.length-2) || i===points.length-1?shortDate(label):''}</span>)}</div></>:
        <p className="chart-caption">推移を表示できる履歴がありません。</p>}</>:<>
    <div className="chart-caption">{cursor!=null ? clock : shortDate(indices[index].as_of)+' の値動き'}<span>{asset?'参考時刻':'米国東部時間'}</span></div>
    <Area path={path} cursor={cursor} select={select}/>
    <div className="axis">{(asset?['00:00','06:00','12:00','18:00','24:00']:['09:30','11:00','12:30','14:00','16:00']).map(t=><span key={t}>{t}</span>)}</div>
    </>}
  </section>
}

export function IndexList({index,choose}) {
  const {current:{indices,generated_at},live}=useMarket()
  return <div className="index-list">{Object.entries(indices).map(([id,row])=>
    <button key={id} className="index-line" aria-pressed={id===index} onClick={()=>choose(id)}>
      <span><b>{row.name}</b><small>{row.as_of?shortDate(row.as_of)+(live?' 取引分（推定）':' 取引分'):shortDate(generated_at)+' 集計（JST）'}</small></span>
      <b>{usd(row.price)}</b><strong className={tone(row.returns['1d'])}>{percent(row.returns['1d'])}</strong>
      {index===id?<Check className="up" size={17}/>:<ChevronRight size={16}/>}
    </button>)}
  </div>
}
