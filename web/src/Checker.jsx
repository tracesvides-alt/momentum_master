import {PriceAnalysis} from './PriceAnalysis.jsx'
import React,{useEffect,useState} from 'react'
import {useMarket} from './Access.jsx'
import {checkerRequest,matchesChecker,sampleCheck,withProfile} from './checker.mjs'
import {usd} from './market.mjs'
import './checker.css'

const ratio=n=>Number.isFinite(n)?n.toLocaleString('ja-JP',{maximumFractionDigits:2})+'倍':'—'
const cap=n=>Number.isFinite(n)?(n/1e8).toLocaleString('ja-JP',{maximumFractionDigits:2})+'億ドル':'—'

function Drivers({items}) {
  const cards=rows=>rows.map(({theme,impact},i)=><div className="driver" key={i}>
    <strong>{theme}</strong><p>{impact}</p>
  </div>)
  return <>
    <h3>成長材料</h3>
    {items.length?<>{cards(items.slice(0,2))}
      {items.length>2 && <details><summary>残りの{items.length-2}件を表示</summary>{cards(items.slice(2))}</details>}
      <p className="subnote">Kobetsu 登録情報・確認日不明。最新の状況は企業の開示資料でご確認ください。</p>
    </>:<p className="hint">登録された成長材料はありません。</p>}
  </>
}

function Report({data,sample,retry}) {
  const {range,drivers,summary,earnings,profile}=data
  const facts=data.etf?[]:[['時価総額',cap(data.cap)],['予想PER',ratio(data.forwardPE)],
    ['次回決算候補',earnings||'未確認']]
  if(!data.etf && profile){
    facts.push(['実績PER',ratio(profile.trailingPE)],['PBR',ratio(profile.pbr)],
      ['配当利回り',Number.isFinite(profile.dividendPct)?profile.dividendPct.toFixed(2)+'%':'—'])
  }
  facts.push(['52週終値レンジ',range?'$'+usd(range[0])+' – $'+usd(range[1]):'—'])
  return <section className="checker">
    <p className="subnote">{sample?'サンプル・架空の数値　':''}日次基準日　{data.asOf}（米国）</p>
    {data.snapshotDate && <p className="check-note">発掘日 {data.snapshotDate} の判定とは別に、最新の情報を表示します。</p>}
    {data.loading && <p className="check-note" role="status">追加の企業情報を取得中…</p>}
    {data.profileError && <div className="check-note" role="status">追加情報の取得に失敗しました。少し待ってから再試行してください。<button onClick={retry}>再試行</button></div>}
    {!!data.issues?.length && <div className="check-note" role="status">一部の情報を取得できませんでした。<button onClick={retry}>再試行</button></div>}
    {data.etf?<p className="hint">ETFのため企業向け指標は対象外です。</p>:<>
    <h3>事業概要</h3>
    {(profile?.sector || profile?.industry) && <p className="check-industry">{[profile.sector,profile.industry].filter(Boolean).join(' ／ ')}</p>}
    {summary?<p className="check-summary">{summary}</p>:<p className="hint">{data.loading?'読み込み中…':'事業概要を取得できていません。'}</p>}
    {!sample && summary && <p className="subnote">{data.summaryAdded?'Yahoo Finance':'日次データ'}・原文抜粋</p>}
    {data.issues?.includes('drivers')?<p className="hint">成長材料の取得に失敗しました。</p>:<Drivers items={drivers}/>}
    </>}
    <h3>主要指標</h3>
    <div className="check-facts">{facts.map(([label,value])=><div key={label}><small>{label}</small><b>{value}</b></div>)}</div>
    {!sample && profile && !data.etf && <p className="subnote">Yahoo Finance　{new Date(profile.retrievedAt).toLocaleString('ja-JP',{timeZone:'Asia/Tokyo',dateStyle:'short',timeStyle:'short'})} JST 取得<br/>
      {['実績PER','PBR','配当利回り',...data.added].join('・')}は追加取得分です。</p>}
    <p className="subnote">「—」は値を確認できない項目です。決算日は変更される場合があります。</p>
  </section>
}

function Connected({request,date}) {
  const [state,set]=useState(null)
  const [attempt,retry]=useState(0)
  const {ticker,generation,context,snapshotDate}=request
  useEffect(()=>{
    const controller=new AbortController()
    const input=checkerRequest(ticker,generation,context,snapshotDate)
    async function read(extra=false) {
      const headers={'Content-Type':'application/json'}
      if(extra)headers['X-MM-View']='profile'
      const result=await fetch('/api/checker',{method:'PUT',mode:'same-origin',credentials:'same-origin',
        cache:'no-store',redirect:'error',headers,signal:AbortSignal.any([controller.signal,AbortSignal.timeout(32000)]),
        body:JSON.stringify(input)})
      if(!result.ok)throw result.status
      const data=await result.json()
      if(!matchesChecker(data,input,date))throw 409
      return data
    }
    async function load(){
      let base
      try{
        base=await read()
        if(controller.signal.aborted)return
        set({data:{...base,loading:base.canProfile}})
        if(!base.canProfile)return
        const {profile}=await read(true)
        if(!profile)throw 503
        if(!controller.signal.aborted)set({data:withProfile(base,profile)})
      }catch(error){
        if(controller.signal.aborted)return
        if(base && ![401,403,404,409].includes(error))set({data:{...base,profileError:true}})
        else set({error:typeof error==='number'?error:503})
      }
    }
    load()
    return ()=>controller.abort()
  },[ticker,generation,context,snapshotDate,date,attempt])
  const again=()=>{set(null);retry(n=>n+1)}
  if(!state)return <p className="hint" role="status">企業情報を取得中…</p>
  if(state.data)return <Report data={state.data} retry={again}/>
  const reasons={401:'接続の期限が切れました。設定から再接続してください。',409:'日次データが更新されました。一覧を更新してください。',
    404:'現在はこの銘柄を確認できません。一覧を更新してください。'}
  return <div className="check-note" role="status">{reasons[state.error]||'企業情報を取得できませんでした。'}
    <button onClick={again}>再試行</button></div>
}

function CheckerView({request,children}) {
  const {current,live,pricesEnabled,personalPrices}=useMarket()
  const [open,set]=useState(false)
  const [prices,selectPrices]=useState(false)
  const weekly=request.context==='weekly'
  const available=!live || (pricesEnabled!==false && (request.context!=='personal' || personalPrices!==false))
  return <>
    <div className="segments check-tabs" role="group" aria-label="銘柄詳細の表示">
      <button aria-pressed={!open} onClick={()=>set(false)}>{weekly?'発掘時':'現況'}</button>
      <button aria-pressed={open} onClick={()=>set(true)}>{weekly?'最新の個別チェック':'個別チェック'}</button>
    </div>
    {open && available && <div className="check-sections" role="group" aria-label="個別チェックの項目">
      <button aria-pressed={!prices} onClick={()=>selectPrices(false)}>企業情報</button>
      <button aria-pressed={prices} onClick={()=>selectPrices(true)}>値動き・短期</button>
    </div>}
    {!open?children:available && prices?<PriceAnalysis request={request}/>:live?<Connected request={request} date={current.trading_date}/>:
      <Report data={sampleCheck(request,current)} sample/>}
  </>
}

export function CheckerTabs({ticker,context='daily',snapshotDate=null,children}) {
  const {live,current,checkerEnabled}=useMarket()
  if(live && !checkerEnabled)return children
  const request=checkerRequest(ticker,current.generation_id,context,snapshotDate)
  return <CheckerView key={JSON.stringify(request)} request={request}>{children}</CheckerView>
}
