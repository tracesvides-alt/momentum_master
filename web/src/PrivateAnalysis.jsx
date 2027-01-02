import React,{useEffect,useState} from 'react'
import {percent,tone,usd,referenceRank} from './market.mjs'
import {ChevronRight} from 'lucide-react'

export function useAnalysis({value,time,sync,online},current){
  const [state,set]=useState(null)
  const version=value?.version,date=current.trading_date
  const enabled=sync && value?.items.some(t=>!current.stocks[t])
  useEffect(()=>{
    if(!enabled||!online)return
    const controller=new AbortController()
    let timer
    async function update(){
      try{
        const res=await fetch('/api/analysis',{method:'PUT',mode:'same-origin',credentials:'same-origin',
          redirect:'error',cache:'no-store',signal:AbortSignal.any([controller.signal,AbortSignal.timeout(45000)])})
        if(!res.ok)throw Error()
        const data=await res.json()
        if(controller.signal.aborted)return
        if(data.disabled){set({version,date,status:'disabled'});return}
        if(data.version!==version || data.date!==date){set({version,date,status:'stale'});return}
        set(data)
        if(data.pending)timer=setTimeout(update,500)
      }catch{
        if(!controller.signal.aborted)set(old=>({version,date,status:'failed',
          items:old?.version===version&&old.date===date?old.items:{}}))
      }
    }
    update()
    return ()=>{controller.abort();clearTimeout(timer)}
  },[enabled,version,date,time,online])
  const active=state?.version===version && state?.date===date?state:null
  return t=>active?.items?.[t]??{status:!enabled?'sample':!online?'offline':active?.status||'pending'}
}

const labels={sample:'サンプルにデータなし',pending:'集計待ち',offline:'オフライン · 集計待ち',
  disabled:'自動集計は未設定',invalid:'銘柄無効の可能性 · コードを確認してください',
  failed:'取得失敗 · 時間をおいて同期してください',stale:'更新あり · 再同期してください'}

export function PrivateRow({ticker,data}){
  if(!['short','ready'].includes(data.status))return <span className="name"><b>{ticker}</b>
    <small className="analysis-label">{labels[data.status]}</small></span>
  return <>
    <span className="row-prices">
      <span className="name"><b>{ticker}</b><small>{data.name}</small></span>
      <span className="quote"><strong className={tone(data.change)}>{percent(data.change)}</strong><small>${usd(data.price)}</small></span>
      <ChevronRight className="chev" size={15}/>
    </span>
    {data.status==='short'?<span className="signal-off">履歴不足 · 判定待ち</span>:
      !data.signals.length && <span className="signal-off">シグナルなし</span>}
  </>
}

import {useCollection} from './Collection.jsx'
import {useMarket} from './Access.jsx'
import {referenceInputs} from './stage2.mjs'
import {DetailContent} from './Lists.jsx'

export function PrivateDetail({ticker}){
  const market=useMarket(),collection=useCollection()
  const analysis=useAnalysis(collection,market.current)
  const data=analysis(ticker)
  if(!['ready','short'].includes(data.status))return <DetailContent ticker={ticker} reference pending={
    <p className="hint" role="status">{labels[data.status]||'取得待ち'}</p>
  }/>
  const item=referenceRank(data,market.current,market.before)
  const stage=market.current.stage2
  const row=referenceInputs(data.stageInputs,stage)
  const events=data.signals.map(s=>({key:s.group,Reason:s.reason}))
  return <DetailContent ticker={ticker} name={data.name} sector={data.industry} stock={data}
    stage2={row} stage2Status={market.current.stage2Status} reference
    stage2Count={stage?stage.rsCount+(row?.status==='ready'?1:0):null}
    item={item} events={events} signalStatus={data.status==='short'?'履歴不足のため判定できません。':undefined}
    notice={<p className="hint">基準日 {data.date} 米国。順位は日次対象にこの銘柄を加えた場合の参考値です。{!item?' 順位は比較不可です。':''}</p>}/>
}
