import React,{useEffect,useRef,useState} from 'react'
import {ArrowRight,Check,ChevronRight,FileDown,FileUp,History,Plus,RefreshCw,Search,Star,Trash2,X} from 'lucide-react'
import {useMarket} from './Access.jsx'
import {useCollection,SyncNotice} from './Collection.jsx'
import {backup,isTicker,limit,personalRows,readBackup,retained,suggestions} from './favorites.mjs'
import {groups,percent,tone,usd} from './market.mjs'
import {PrivateRow,useAnalysis} from './PrivateAnalysis.jsx'
import './favorites.css'

function dateTime(time,seconds=false) {
  const dt=new Date(new Date(time).getTime()+9*3600000).toISOString()
  return dt.slice(5,10).replace('-','/')+' '+dt.slice(11,seconds?19:16)
}

export function StarControl({ticker}) {
  const {value,disabled,confirm,add,sync,live}=useCollection()
  const selected=value?.items.includes(ticker)
  return <div className="star-block">
    <button className="star-action" aria-pressed={!!selected} disabled={disabled}
      onClick={()=>selected?confirm({op:'remove',ticker}):add(ticker)}>
      <Star size={16} fill={selected?'currentColor':'none'}/>{selected?'マイ銘柄に登録済み':'マイ銘柄に追加'}
    </button>
    {!sync && <small>{live?'一時保存':'試用中'}</small>}
    <SyncNotice/>
  </div>
}

function SearchStocks() {
  const market=useMarket()
  const {value,add,disabled}=useCollection()
  const [query,setQuery]=useState('')
  const [saved,setSaved]=useState('')
  const input=useRef()
  useEffect(()=>{
    if(!saved)return
    const timeout=setTimeout(()=>setSaved(''),3500)
    return ()=>clearTimeout(timeout)
  },[saved])
  const key=query.trim().toUpperCase(),found=suggestions(key,market)
  const unknown=isTicker(key) && !market.current.stocks[key]
  const exact=found[0]===key
  async function save(ticker) {
    if(await add(ticker)) {
      setSaved(ticker)
      setQuery('')
      input.current?.blur()
    }
  }
  function clear(){setQuery('');setSaved('');input.current?.focus()}
  return <div className="find-stock">
    <div className="search"><Search size={17}/><input type="search" ref={input} autoComplete="off" maxLength={70}
      placeholder="ティッカー・社名で追加" aria-label="マイ銘柄を検索" value={query}
      onChange={e=>{setSaved('');setQuery(e.target.value)}} onKeyDown={e=>{if(e.key==='Escape')clear()}}/>
      {query && <button aria-label="入力をクリア" onClick={clear}><X size={16}/></button>}
    </div>
    {key && <div className="panel matches">{[...found,...(unknown?[key]:[])].map(t=>{
      const item=market.company[t],has=value?.items.includes(t)
      return <div className="match" key={t}><span className="name"><b>{t}</b>
        <small>{item?.name || '登録後に自動集計します'}</small></span>
        <button disabled={disabled || has} className="add-symbol" onClick={()=>save(t)} aria-label={t+(has?' 登録済み':' を追加')}>
          {has?<><Check size={14}/>登録済み</>:<><Plus size={15}/>{item?'追加':'追加'}</>}</button></div>
    })}
    {!found.length && !unknown && <p className="empty">該当なし。ティッカーは半角英数字で入力してください。</p>}
    {found.length===8 && !exact && <p className="subnote">先頭8件を表示しています。入力を続けて絞り込めます。</p>}</div>}
    {saved && value?.items.includes(saved) && <div role="status" className="just-added"><Check size={15}/>{saved} を追加しました</div>}
  </div>
}

function StockRow({row,detail}) {
  const {confirm,disabled}=useCollection()
  const {ticker,name,stock,signals}=row
  const Tag='button'
  return <div className="personal-row">
    <Tag className="row-main" onClick={()=>detail(ticker)}>
      {!stock?<PrivateRow ticker={ticker} data={row.analysis}/>:<span className="row-prices">
        <span className="name"><b>{ticker}</b><small>{stock?name:'日次データに未収録'}</small></span>
        {stock && <span className="quote"><strong className={tone(stock.returns['1d'])}>{percent(stock.returns['1d'])}</strong><small>${usd(stock.price)}</small></span>}
        {stock && <ChevronRight className="chev" size={15}/>}
      </span>}
      {stock && !signals.length && <span className="signal-off">シグナルなし</span>}
      {signals.map(({group,reason})=><span key={group} className={'my-reason '+groups[group][2]}><em>{groups[group][0]}</em>{reason}</span>)}
    </Tag>
    <button className="remove-stock" disabled={disabled} aria-label={ticker+' を外す'} onClick={()=>confirm({op:'remove',ticker})}><Trash2 size={17}/></button>
  </div>
}

export function MyStocks({detail,history,goRank,openSettings}) {
  const market=useMarket(),ctx=useCollection()
  const {value,sync,live,busy,time,refresh,online}=ctx
  const [filter,choose]=useState('all')
  const analysis=useAnalysis(ctx,market.current)
  const rows=personalRows(value?.items??[],market).map(row=>{
    if(row.stock)return row
    const result=analysis(row.ticker)
    return {...row,analysis:result,signals:result.signals??[]}
  })
  const matches=rows.filter(row=>row.signals.length)
  const missing=rows.filter(row=>!row.stock && !['ready','short'].includes(row.analysis?.status))
  const visible=filter==='all'?rows:filter==='signals'?matches:missing
  return <section className="page my-stocks">
    <div className="my-head"><h1>マイ銘柄<span className="counter">{value?rows.length+'件':'―'}</span></h1>
      <button className="more" disabled={!value} onClick={history}><History size={16}/>バックアップ</button></div>
    <div className="sync-line">
      {sync?<><span>{time?'最終同期　'+dateTime(time,true)+' JST':'本人用リスト'}</span>
        <button className="refresh" disabled={busy||!online} onClick={refresh}><RefreshCw size={13}/>{busy?'同期中…':'同期'}</button></>:
        live?<span>一時保存中です。再読み込みや終了の前にファイルへ保存してください。</span>:
        <><span>サンプルで試用中・変更は保存されません</span><button onClick={openSettings}>設定</button></>}
    </div>
    <SyncNotice/>
    <SearchStocks/>
    {value && rows.length>0 && <>
      <div className="segments stock-filters">{[['all','すべて',rows],['signals','シグナル',matches],['missing','集計待ち',missing]].map(([key,label,list])=>
        <button key={key} aria-pressed={filter===key} onClick={()=>choose(key)}>{label} <b>{list.length}</b></button>)}</div>
      <div className="panel personal-list">
        {visible.map(row=><StockRow key={row.ticker} row={row} detail={detail}/>)}
        {!visible.length && <div className="empty">{filter==='missing'?'集計待ちの銘柄はありません。':'該当するシグナルはありません。'}</div>}
      </div>
      <p className="subnote">登録順に表示しています。騰落率は前日比です。マイ銘柄は毎日自動集計します。</p>
    </>}
    {value && rows.length===0 && <div className="panel start-list">
      <span><Star size={27}/></span>
      <h2>気になる銘柄をまとめて確認</h2>
      <p className="hint">上の検索欄から追加すると、前日比や売買シグナルの理由をここで確認できます。銘柄詳細の星からも登録できます。</p>
      <button onClick={goRank}>ランキングから探す<ArrowRight size={16}/></button>
    </div>}
  </section>
}

export function Backups({close}) {
  const {value,disabled,confirm,sync,live}=useCollection()
  const input=useRef()
  const [error,setError]=useState('')
  if(!value)return <SyncNotice/>
  function download() {
    const url=URL.createObjectURL(new Blob([JSON.stringify(backup(value.items),null,2)],{type:'application/json'}))
    const a=document.createElement('a')
    a.href=url
    a.download='momentum-master-'+(live?'':'sample-')+'favorites-'+new Date().toISOString().slice(0,10)+'.json'
    a.click()
    setTimeout(()=>URL.revokeObjectURL(url),30000)
  }
  async function restore(e) {
    const file=e.target.files?.[0]
    e.target.value=''
    if(!file)return
    setError('')
    try{
      if(file.size>8192)throw Error()
      const items=readBackup(await file.text())
      confirm({op:'import',items},close)
    }catch {setError('このファイルは復元できません。アプリから保存したJSONを選択してください。')}
  }
  return <div className="backups">
    <p className="hint">登録中の{value.items.length}件をJSONファイルに保存できます。ファイルには銘柄コードが含まれます。復元前に内容を確認できます。</p>
    <div className="backup-actions">
      <button onClick={download}><FileDown size={17}/>ファイルへ保存</button>
      <button disabled={disabled} onClick={()=>input.current?.click()}><FileUp size={17}/>ファイルから復元</button>
      <input ref={input} type="file" hidden accept="application/json,.json" onChange={restore}/>
    </div>
    {error && <p className="connection-error" role="alert">{error}</p>}
    <SyncNotice/>
    <h3>変更前のリスト</h3>
    <p className="hint">直近{retained}回の変更前の状態を残します。{!sync?'この履歴は再読み込みでリセットされます。':''}登録上限は{limit}件です。</p>
    {!value.history.length && <div className="empty">まだ変更履歴がありません。</div>}
    {value.history.map(item=><div key={item.version} className="prior-list">
      <span className="name"><b>{item.updated?dateTime(item.updated,true)+' JST':'登録前'}　{item.items.length}件</b>
        <small>{item.items.join(' · ') || '空のリスト'}</small></span>
      <button disabled={disabled} onClick={()=>confirm({op:'restore',source:item.version},close)}>復元</button>
    </div>)}
  </div>
}
