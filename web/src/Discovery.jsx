import {CheckerTabs} from './Checker.jsx'
import React,{useEffect,useState} from 'react'
import {ChevronRight,RefreshCw,Search,Star,CalendarDays,SlidersHorizontal,X,Radar} from 'lucide-react'
import {useCollection,SyncNotice} from './Collection.jsx'
import {StarControl} from './MyStocks.jsx'
import {useMarket} from './Access.jsx'
import {sampleWeeks} from './demo.mjs'
import {matches,reasons,states} from './discovery.mjs'
import {tone,percent,usd} from './market.mjs'
import './discovery.css'

function useArchive(access) {
  const {current,live}=useMarket()
  const [archive,set]=useState(null)
  const [attempt,tick]=useState(0)
  const generation=current.generation_id
  const {reset,refresh}=access
  useEffect(()=>{
    if(!live)return
    const controller=new AbortController()
    const timer=setTimeout(()=>controller.abort(),25000)
    let active=true
    async function load(){
      try {
        const response=await fetch('/api/market',{headers:{'X-MM-View':'weekly'},credentials:'same-origin',
          cache:'no-store',mode:'same-origin',redirect:'error',signal:controller.signal})
        if(!active)return
        if(response.status===401)return reset('ログインの期限が切れました。もう一度接続してください。')
        if(!response.ok)throw Error()
        const data=await response.json()
        if(!active)return
        if(data.generation!==generation || !Array.isArray(data.weeks)){
          set({generation,status:'changed'})
          return
        }
        set(data)
      }catch{if(active)set({generation,status:'error'})}
      finally{clearTimeout(timer)}
    }
    load()
    return ()=>{active=false;clearTimeout(timer);controller.abort()}
  },[generation,live,attempt,reset])
  const data=!live?sampleWeeks:archive?.generation===generation?archive:null
  return [data,async()=>{
    set(null)
    if(data?.status!=='error')await refresh()
    tick(v=>v+1)
  }]
}

const label=r=>[r.theme,r.industry].filter(Boolean).join(' / ')||'業種・テーマ未取得'
const stage=r=>r.stage2==null?'ステージ2 未判定':r.stage2?'ステージ2 達成':'ステージ2 未達'
const point=n=>Number.isFinite(n)?percent(n).replace('%','pt'):'―'
const money=n=>Number.isFinite(n)?'$'+usd(n):'―'
const times=n=>Number.isFinite(n)?n.toFixed(2)+'倍':'―'
const tag=r=>r.state==='continuing'?r.streak+'週連続':states[r.state]
function Returns({row}) {
  return <span className="week-returns">{[['1か月',row.ret1m],['3か月',row.ret3m],['6か月',row.ret6m]].map(([name,n])=>
    <span key={name}>{name}<strong className={tone(n)}>{percent(n)}</strong></span>)}</span>
}

function Snapshot({week,row:r,detail}) {
  const {live,current}=useMarket()
  if(!r)return <p className="hint">この週のデータを確認できません。一覧から選び直してください。</p>
  const values={high52:'従来の最高終値 '+money(r.high52Prior),near52:'最高終値 '+money(r.high52Prior)+' の2%圏内',
    ret1m:'21営業日 '+percent(r.ret1m),ret3m:'63営業日 '+percent(r.ret3m),
    volume:'直前20日平均の'+times(r.rvol),cross200:'200日線 '+money(r.sma200)+' を上抜け',
    spyDiff:'21営業日でSPY比 '+point(r.spyDiff),recentTrading:'初回取引日 '+r.firstTrade+'（IPO未確認）'}
  return <div className="week-detail">
    <p className="hint">{r.name}　/　{label(r)}</p>
    <StarControl ticker={r.ticker}/>
    <CheckerTabs ticker={r.ticker} context="weekly" snapshotDate={week.date}>
    <p className="hint">{!live && 'サンプル · '}発掘時の終値　{week.date}（米国）</p>
    <div className="detail-price">{money(r.price)}<span className="stage-badge">{tag(r)}</span></div>
    <Returns row={r}/>
    <h3>発掘理由</h3>
    <dl>{r.reasons.map(k=><div key={k}><dt>{reasons[k]}</dt><dd>{values[k]}</dd></div>)}</dl>
    <h3>選定時のデータ</h3>
    <dl>{[['初回選定日',r.first],['調査対象',r.source==='daily'?'日次対象':'日次対象外'],['ステージ2',stage(r).split(' ')[1]],
      ['SPYの1か月騰落率',percent(week.spy21)],['対SPY差',point(r.spyDiff)],['相対出来高',times(r.rvol)],
      ['200日線',money(r.sma200)],['20日平均売買代金',money(r.adv20)]].map(([k,v])=>
      <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>
    {current.stocks[r.ticker]?<button className="week-link" onClick={()=>detail(r.ticker)}>日次の詳細を見る（{current.trading_date}）<ChevronRight size={16}/></button>:
      <p className="subnote">現在の日次集計には含まれていません。マイ銘柄には登録できます。</p>}
    </CheckerTabs>
  </div>
}

const messages={pending:'初回の週次集計を待っています。米国市場の週末の終値をもとに、毎週最大30銘柄を表示します。',
  changed:'市場データが更新されました。再読み込みしてください。',error:'週次データを取得できませんでした。通信状態を確認してください。'}
const filters=[['all','すべて'],['new','新規'],['continuing','継続'],['returning','再登場'],['stage','ステージ2達成']]
export function Discovery({route,change,detail,Sheet,close,access}) {
  const {live}=useMarket()
  const [data,retry]=useArchive(access)
  const {value,disabled,add,sync}=useCollection()
  const [filter,select]=useState('all'),[reason,choose]=useState(''),[query,search]=useState('')
  const [open,toggle]=useState(false)
  const weeks=data?.weeks||[]
  const week=weeks.find(w=>w.date===route.weekDate)||weeks[0]
  const snapshot=weeks.find(w=>w.date===route.snapshotDate)
  const rows=week?matches(week.rows,filter,reason,query):[]
  const active=filter!=='all'||reason||query
  const clear=()=>{select('all');choose('');search('')}
  const reload=<button className="week-link" disabled={access.busy} onClick={retry}><RefreshCw size={15}/>再読み込み</button>
  return <section className="discovery">
    <div className="section-title"><h2><Radar size={19}/>週次の発掘候補</h2>
      <span className="stage-date">{live?'米国市場':'サンプル'} · 週末更新</span></div>
    {!week?<div className="panel empty" role="status">{messages[data?.status]||'週次データを読み込んでいます…'}{data && reload}</div>:<>
      {week.scope==='mixed' && live && <p className="hint">旧方式の履歴です。日次対象の銘柄も含まれます。</p>}
      {data.status==='stale' && <div role="status" className="hint">最新週の集計が届いていません。{weeks[0].date} までの履歴を表示しています。{reload}</div>}
      <div className="week-tools">
        <label><CalendarDays size={17}/><select aria-label="基準日を選択" value={week.date} onChange={e=>change({weekDate:e.target.value})}>
          {weeks.map((w,i)=><option key={w.date} value={w.date}>{w.date} {i===0?'（最新）':'基準'}</option>)}
        </select></label>
        <button aria-expanded={open} onClick={()=>toggle(!open)}><SlidersHorizontal size={16}/>絞り込み{active?'中':''}</button>
      </div>
      {open && <div className="week-filters">
        <label className="search"><Search size={17}/><input type="search" aria-label="発掘銘柄を検索" placeholder="銘柄・社名・業種・テーマ" value={query} onChange={e=>search(e.target.value)}/>
          {query && <button aria-label="検索をクリア" onClick={()=>search('')}><X size={16}/></button>}</label>
        <select aria-label="選定区分" value={filter} onChange={e=>select(e.target.value)}>{filters.map(([v,l])=><option key={v} value={v}>{l}</option>)}</select>
        <select aria-label="発掘理由" value={reason} onChange={e=>choose(e.target.value)}><option value="">すべての理由</option>
          {Object.entries(reasons).map(([v,l])=><option key={v} value={v}>{l}</option>)}</select>
      </div>}
      <div className="list-summary" role="status"><b>{active?rows.length+' / '+week.rows.length+'件を表示':week.rows.length+'件を選定'}</b>
        {active?<button className="week-clear" onClick={clear}>条件を解除</button>:<span>評価対象 {week.eligible.toLocaleString('ja-JP')}銘柄</span>}</div>
      {!week.bulkComplete && <p className="hint">一括取得が不完全なため、日次外の候補は前週分と上場一覧から調べました。</p>}
      {week.rows.length>0 && week.rows.every(r=>r.state==='unknown') && <p className="hint">前週の記録がないため、新規・継続は未判定です。</p>}
      {!sync && <p className="hint">{live?'マイ銘柄は一時保存です。':'サンプルの登録内容は本番に保存されません。'}</p>}
      <SyncNotice/>
      <div className="week-list">
      {rows.map(r=>{
        const saved=!!value?.items.includes(r.ticker)
        return <article className="panel week-card" key={r.ticker}>
          <button className="week-open" aria-label={r.ticker+' の発掘詳細'} onClick={()=>detail(r.ticker,'weekly',week.date)}>
            <span className="week-heading"><b>{r.ticker}</b><span className={'stage-badge '+r.state}>{tag(r)}</span></span>
            <span className="week-name">{r.name}</span>
            <span className="week-sector">{label(r)}</span>
            <span className="week-tags">{r.reasons.map(k=><span key={k}>{reasons[k]}</span>)}</span>
            <Returns row={r}/>
            <span className="week-foot"><span className={r.stage2?'up':''}>{stage(r)}</span>詳細<ChevronRight size={15}/></span>
          </button>
          <button className="week-star" aria-label={r.ticker+(saved?' 登録済み':' をマイ銘柄に追加')} disabled={disabled||saved}
            data-saved={saved} onClick={()=>add(r.ticker)}><Star size={20} fill={saved?'currentColor':'none'}/></button>
        </article>
      })}
      {!rows.length && <p className="panel empty">{week.rows.length?'絞り込み条件に一致する銘柄はありません。':'この週は条件に該当する銘柄がありません。'}</p>}
      </div>
    </>}
    <details className="stage-help"><summary>選定条件と数値の見方</summary>
        日次集計の対象外から米国の普通株候補を最大120銘柄調査します。株価5ドル以上、当日出来高20万株以上、20日平均売買代金1,000万ドル以上が対象です。市場全体の順位ではありません。
        <p>52週高値の更新・2%以内への接近、出来高2倍以上、200日線突破、取引開始から90日以内の上場候補を調べます。騰落率と対SPY差の上位はプラスかつ上位10%です。</p>
        <p>終値は調整済みで、騰落率は21・63・126営業日前との比較です。履歴不足は「―」で示します。発掘理由の多い順に毎週最大30件、直近13週を表示します。</p>
    </details>
    {route.overlay && route.detailContext==='weekly' && <Sheet title={route.overlay} close={close}>
      <Snapshot week={snapshot} row={snapshot?.rows.find(r=>r.ticker===route.overlay)} detail={detail}/>
    </Sheet>}
  </section>
}
