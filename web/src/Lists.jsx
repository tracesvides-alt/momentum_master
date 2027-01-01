import React, {useState} from 'react'
import {ArrowUp, ArrowDown, ChevronRight, ChartNoAxesColumn, TrendingDown, CornerRightUp, Zap, Search, X, ChartCandlestick, Layers, Factory} from 'lucide-react'
import {Themes,Sectors,ThemePosition} from './Industries.jsx'
import {normalize} from './industries.mjs'
import {StarControl} from './MyStocks.jsx'
import {useMarket} from './Access.jsx'
import {groups,periods,ranking,signalList,usd,percent,tone,shortDate} from './market.mjs'

const symbols = {Buy_Breakout:Zap, Buy_Reversal:CornerRightUp, Buy_Reentry:ChartNoAxesColumn, Sell:TrendingDown}

function Empty({children}) {
  return <div className="empty">{children}</div>
}

export function SignalsBar({group,choose}) {
  const {current}=useMarket()
  return <div className="tiles">{Object.entries(groups).map(([key,[title,,color]])=>{
    const Icon = symbols[key]
    return <button key={key} onClick={()=>choose(key)} className={'tile '+color} aria-pressed={group===key}>
      <span><Icon size={17} strokeWidth={2.3}/><b>{current.signals[key].length}</b></span>{title}
    </button>
  })}</div>
}

export function SignalScreen({group,choose,detail}) {
  const {current}=useMarket()
  const [only,filter] = useState(false)
  const [name,desc,color] = groups[group]
  const selected = signalList(current,group,only)
  const Icon = symbols[group]
  return <section className="page">
    <h1>売買シグナル</h1>
    <SignalsBar group={group} choose={choose}/>
    <div className="section-title">
      <h2>{name}<span className="counter">{selected.length}件</span></h2>
      {group==='Buy_Reversal' && <button className="toggle" aria-pressed={only} onClick={()=>filter(!only)}>反転候補のみ<span/></button>}
    </div>
    <p className="hint">{desc}{only && group==='Buy_Reversal'?'のうち、反転候補を表示':''}</p>
    <div className="panel">{selected.length ? selected.map(({Ticker:t,Reason, BullScore})=>
      <button className="signal-line" key={t} onClick={()=>detail(t)}>
        <span className={'glyph '+color}><Icon size={19}/></span>
        <span className="flex-name"><b>{t}</b><small>{Reason}</small></span>
        <span className="quote"><strong className={tone(current.stocks[t].returns['1d'])}>{percent(current.stocks[t].returns['1d'])}</strong>
          <small>{group==='Buy_Reversal' ? '反転点 '+BullScore.toFixed(1) : '$'+usd(current.stocks[t].price)}</small></span>
        <ChevronRight className="chev" size={15}/>
      </button>):<Empty>該当するシグナルはありません。</Empty>}</div>
  </section>
}

function Change({item}) {
  if (item.delta==null) return <small className="compare-na">比較不可</small>
  if (item.delta===0) return <span className="same">―</span>
  const Icon = item.delta>0 ? ArrowUp : ArrowDown
  return <span className={'delta '+tone(item.delta)}><Icon size={13} strokeWidth={2.6}/>{Math.abs(item.delta)}</span>
}

function StockRows({rows,detail,side}) {
  const {current,company}=useMarket()
  return <div className="panel ranks">
    <div className="rank-label line"><span>順位</span><span>銘柄</span><span>前日差</span><span>騰落率</span><span/></div>
    {rows.map(r=>{
      const t=r.ticker
      return <button key={t} className="line rank-item" onClick={()=>detail(t)}>
        <b className={'place '+(r.rank<4?'podium':'')}>{r.rank}</b>
        <span className="name"><b>{t}</b>{r.entered && <em title="前営業日は11位以下">新規</em>}
          <small>{company[t].name}</small></span>
        <Change item={r}/>
        <span className="quote"><strong className={tone(r.change)}>{percent(r.change)}</strong><small>${usd(current.stocks[t].price)}</small></span>
        <ChevronRight className="chev" size={15}/>
      </button>
    })}
    {!rows.length && <Empty>一致する銘柄がありません。</Empty>}
    {rows.length>0 && side==='bottom' && <p className="subnote">下位側の順位差は、下落率が大きい順での変化です。</p>}
  </div>
}

export function HomeRanks({go,detail}) {
  const {current,before}=useMarket()
  return <section className="home-ranks">
    <div className="section-title"><h2>上昇ランキング<span className="tag">1日</span></h2>
      <button className="more" onClick={go}>すべて見る<ChevronRight size={16}/></button></div>
    <StockRows rows={ranking(current,before,'1d','top').slice(0,5)} detail={detail}/>
  </section>
}

const rankTypes = {
  stocks:['個別銘柄',ChartCandlestick,'ティッカー・社名で検索','銘柄を検索'],
  themes:['テーマETF',Layers,'テーマ名・ティッカーで検索','テーマETFを検索'],
  sectors:['業種',Factory,'業種名・ティッカー・社名で検索','業種を検索']
}

export function RankScreen({period,side,kind='stocks',change,detail}) {
  const [query,search]=useState('')
  const [,,placeholder,label]=rankTypes[kind]
  const key=normalize(query)
  const view={period,side,query:key,detail}
  return <section className="page rank-page">
    <div className="rank-heading"><h1>ランキング</h1>
      {kind!=='sectors' && <div className="segments rank-side">{[['top','上位'],['bottom','下位']].map(([id,name])=>
        <button key={id} aria-pressed={side===id} onClick={()=>change({side:id})}>{name}</button>)}</div>}
    </div>
    <div className="segments rank-types" role="group" aria-label="ランキングの種類">
      {Object.entries(rankTypes).map(([id,[name,Icon]])=>
        <button key={id} aria-pressed={kind===id} onClick={()=>{if(kind!==id){search('');change({kind:id})}}}>
          <Icon size={16} aria-hidden="true"/>{name}</button>)}
    </div>
    <div className="periods" role="group" aria-label="集計期間">{Object.entries(periods).map(([id,name])=>
      <button key={id} aria-pressed={id===period} onClick={()=>change({period:id})}>{name}</button>)}</div>
    <div className="search"><Search size={17}/><input type="search" enterKeyHint="search" autoComplete="off" maxLength={90}
      placeholder={placeholder} aria-label={label} value={query} onChange={e=>search(e.target.value)}/>
      {query && <button aria-label="検索をクリア" onClick={()=>search('')}><X size={16}/></button>}</div>
    {kind==='themes'?<Themes {...view}/>:kind==='sectors'?<Sectors {...view}/>:<StockRanking {...view}/>}
  </section>
}

function StockRanking({period,side,query,detail}) {
  const {current,before,company}=useMarket()
  const rows=ranking(current,before,period,side)
  const visible=query?rows.filter(({ticker})=>normalize(ticker+' '+company[ticker].name).includes(query)):rows.slice(0,10)
  return <>
    <div className="list-summary"><b>{periods[period]}の{side==='top'?'上位':'下位'} {visible.length}件</b><span>{before?'前日差は'+shortDate(before.trading_date)+'比':'前営業日の比較なし'}</span></div>
    <StockRows rows={visible} side={side} detail={detail}/>
    <p className="subnote">「新規」は前営業日の11位以下から10位以内に入った銘柄です。前日の順位や価格を確認できない場合、同率で順序が定まらない場合は比較不可と表示します。</p>
    {!query && side==='top' && <Persistence period={period} data={current.persistence} company={company} detail={detail}/>}
  </>
}

function Persistence({period,data,company,detail}) {
  return <section className="strength-panel">
    <h3>連続ランク入り</h3>
    <p className="subnote">{periods[period]}の騰落率で3営業日連続して上位10位以内、当日の相対出来高が2倍以上の銘柄です。</p>
    {!data?<p className="hint">連続する3営業日の価格を確認できないため、判定できません。</p>:<>
      <p className="subnote">{data.dates.map(shortDate).join(' → ')}（米国）</p>
      <div className="panel strength-list">
        {data.periods[period].map(({ticker,ranks,rvol,change})=>
            <button key={ticker} className="strength-row persistence-row" onClick={()=>detail(ticker,'persistence')}>
            <span className="name"><b>{ticker}</b><small>{company[ticker]?.name||ticker}</small>
              <small>{ranks.map(r=>r+'位').join(' → ')}</small></span>
            <span className="quote"><strong className={tone(change)}>{percent(change)}</strong><small>出来高 {rvol.toFixed(1)}倍</small></span>
            <ChevronRight className="chev" size={15}/>
          </button>)}
        {!data.periods[period].length && <p className="hint">条件を満たす銘柄はありません。</p>}
      </div>
      <p className="subnote">全収録銘柄の騰落率で判定します。価格が連続しない銘柄と10位の境界で同率の銘柄は除外します。</p>
    </>}
  </section>
}

export function StockDetail({ticker:t,period,side,kind,context}) {
  const {current,before,company}=useMarket()
  const stock=current.stocks[t]
  if(!stock)return <Empty>この集計に該当する銘柄はありません。</Empty>
  const item=kind==='themes' || context==='persistence'?null:ranking(current,before,period,side).find(r=>r.ticker===t)
  const persistence=context==='persistence'?current.persistence?.periods[period]?.find(r=>r.ticker===t):null
  const notice=persistence?<div className="comparison">
    <div><small>{periods[period]}・連続ランク入り</small><b>{persistence.ranks.map(r=>r+'位').join(' → ')}</b></div>
    <div><small>当日の相対出来高</small><b>{persistence.rvol.toFixed(1)}倍</b></div>
  </div>:null
  const events=Object.entries(current.signals).flatMap(([key,items])=>items.filter(v=>v.Ticker===t).map(v=>({...v,key})))
  return <DetailContent ticker={t} stock={stock} name={company[t].name} sector={company[t].sector}
    item={item} period={period} side={side} kind={kind} events={events} notice={notice}
    stage2={current.stage2?.rows[t]} stage2Status={current.stage2Status} stage2Count={current.stage2?.rsCount}
    theme={kind==='themes'?<ThemePosition ticker={t} period={period} side={side}/>:null}/>
}

function Stage2Inputs({row,status,count}) {
  if(!row && !status)return null
  const price=n=>Number.isFinite(n)?'$'+usd(n):'―'
  const labels={history_short:'履歴不足',stale:'株価の更新待ち',invalid:'データを確認できません'}
  return <section className="stage2-inputs">
    <h3>ステージ2用の指標</h3>
    {!row?<p className="hint">{status==='pending'?'次回の日次集計待ちです。':'指標を確認できません。'}</p>:<>
      {row.status!=='ready' && <p className="hint">{labels[row.status]||'判定不可'}</p>}
      <div className="stage2-grid">
        {[['50日線',price(row.sma50)],['150日線',price(row.sma150)],['200日線',price(row.sma200)],
          ['20営業日前の200日線',price(row.sma200_20d_ago)],['200日線の20日変化',percent(row.sma200_slope_pct)],
          ['52週高値',price(row.high52)],['52週安値',price(row.low52)],
          ['独自RS',Number.isFinite(row.rs_rating)?row.rs_rating.toFixed(1)+' / 99':'―'],
          ['RS算出対象',count+'銘柄']].map(([label,value])=>
          <div key={label}><small>{label}</small><b>{value}</b></div>)}
      </div>
      <p className="subnote">基準日 {row.asOf||'―'}。52週高安は終値ベース、RSは履歴が十分な日次対象の1年騰落率順位です。</p>
    </>}
  </section>
}

export function DetailContent({ticker:t,stock,name,sector,item,period='1d',side='top',kind='stocks',events,theme,notice,signalStatus,stage2,stage2Status,stage2Count}) {
  const max=Math.max(1,...Object.values(stock.returns).filter(Number.isFinite).map(Math.abs))
  return <>
    <p className="info-line">{name}　/　{sector||'業種未登録'}</p>
    <StarControl ticker={t}/>
    <div className="detail-price">${usd(stock.price)}<span className={tone(stock.returns['1d'])}>{percent(stock.returns['1d'])} <small>前日比</small></span></div>
    {theme}
    {notice}
    {item && <div className="comparison">
      <div><small>{kind==='sectors'?'全体の':''}{periods[period]}・{side==='top'?'上位':'下位'}順位</small><b>{item.old ? item.old+'位 → ':''}{item.rank}位</b></div>
      <div><small>前営業日からの変化</small><b className={tone(item.delta)}>{item.delta==null?'比較不可':item.delta===0?'変化なし':Math.abs(item.delta)+(item.delta>0?'位上昇':'位下降')}</b></div>
      {item.entered && <em>10位以内に新規ランクイン</em>}
    </div>}
    <h3>期間別の騰落率</h3>
    <div className="bars">{Object.entries(periods).map(([p,label])=>{
      const value=stock.returns[p]
      return <div key={p}><span>{label}</span><div className="track"><i className={tone(value)} style={{width:(Number.isFinite(value)?Math.abs(value)/max*50:0)+'%',left:(value<0?50+value/max*50:50)+'%'}}/></div>
        <strong className={tone(value)}>{percent(value)}</strong></div>
    })}</div>
    <div className="facts"><span>RSI <b>{stock.rsi?.toFixed(1) ?? '―'}</b></span><span>相対出来高 <b>{Number.isFinite(stock.rvol)?stock.rvol.toFixed(1):'―'}倍</b></span></div>
    <Stage2Inputs row={stage2} status={stage2Status} count={stage2Count}/>
    <h3>売買シグナル</h3>
    {events.length ? events.map(e=><div key={e.key} className={'reason '+groups[e.key][2]}><b>{groups[e.key][0]}</b>{e.Reason}</div>):<p className="hint">{signalStatus||'この日のシグナルはありません。'}</p>}
  </>
}
