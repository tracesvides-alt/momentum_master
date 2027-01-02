import React,{createContext,useCallback,useContext,useEffect,useRef,useState} from 'react'
import {CircleAlert,RefreshCw} from 'lucide-react'
import {applyChange,fresh,validState} from './favorites.mjs'

const Context=createContext(null)
export const useCollection=()=>useContext(Context)

export function Collection({access,online,visible,children}) {
  const live=access.data.live
  const sync=live && access.data.syncedFavorites===true
  const [value,setValue]=useState(()=>sync?null:fresh())
  const [busy,setBusy]=useState(false),[blocked,setBlocked]=useState(false)
  const [message,setMessage]=useState('')
  const [time,setTime]=useState(null)
  const [prompt,setPrompt]=useState(null)
  const request=useRef(null),state=useRef(value),loaded=useRef(0)
  const {reset}=access
  const transact=useCallback(async(change)=>{
    if(request.current)return false
    if(!sync && !change)return true
    const controller=new AbortController()
    request.current=controller
    setBusy(true)
    setMessage('')
    const timer=setTimeout(()=>controller.abort(),18000)
    try {
      let status,body
      if(sync) {
        const res=await fetch('/api/favorites',{method:change?'PUT':'GET',mode:'same-origin',
          credentials:'same-origin',cache:'no-store',redirect:'error',signal:controller.signal,
          ...(change?{headers:{'Content-Type':'application/json'},body:JSON.stringify(change)}:{})})
        if(request.current!==controller)return false
        if(res.status===401){reset('ログインの期限が切れました。もう一度接続してください。');return false}
        status=res.status
        if(status===200 || status===409)body=await res.json()
      }else {
        const result=applyChange(state.current,change)
        status=result.status
        body=result.body
      }
      if(request.current!==controller)return false
      if(status===422){setMessage('登録できるのは100件までです。');return false}
      if(status===400){setMessage('入力内容を確認してください。');return false}
      if(!validState(body) || body.version<(state.current?.version??0))throw Error('Missing revision')
      state.current=body
      setValue(body)
      setBlocked(false)
      loaded.current=Date.now()
      if(sync)setTime(loaded.current)
      if(status===409){
        setMessage('リストが更新されています。最新の内容を確認してから、もう一度操作してください。')
        return false
      }
      return true
    }catch {
      if(request.current!==controller)return false
      setBlocked(true)
      setMessage(change?'変更の保存を確認できませんでした。再読み込みして登録内容を確認してください。':
        'マイ銘柄を同期できませんでした。通信状態を確認してください。')
      return false
    }finally{
      clearTimeout(timer)
      if(request.current===controller){request.current=null;setBusy(false)}
    }
  },[sync,reset])

  useEffect(()=>()=>{
    request.current?.abort()
    request.current=null
  },[])
  useEffect(()=>{
    if(!sync || !online)return
    const check=()=>{if(!document.hidden && !request.current)transact()}
    check()
    document.addEventListener('visibilitychange',check)
    return ()=>document.removeEventListener('visibilitychange',check)
  },[sync,online,transact])
  useEffect(()=>{
    if(!visible || !sync || !online)return
    if(Date.now()-loaded.current>15000)transact()
    const timer=setInterval(()=>{if(!document.hidden && !request.current)transact()},300000)
    return ()=>clearInterval(timer)
  },[visible,sync,online,transact])

  const disabled=!value || busy || blocked || (sync && !online)
  function add(ticker){
    if(disabled)return Promise.resolve(false)
    return transact({op:'add',version:state.current.version,ticker})
  }
  function confirm(change,done) {
    if(disabled)return
    setPrompt({change:{...change,version:value.version},done})
  }
  async function proceed() {
    if(disabled || request.current)return
    const {change,done}=prompt
    const ok=await transact(change)
    setPrompt(null)
    if(ok)done?.()
  }
  return <Context.Provider value={{value,sync,live,time,busy,disabled,add,confirm,message,blocked,online,refresh:()=>transact()}}>
    {children}
    {prompt && <Confirmation change={prompt.change} cancel={()=>setPrompt(null)} busy={busy} disabled={disabled} proceed={proceed}/>}
  </Context.Provider>
}

function Confirmation({change,cancel,busy,disabled,proceed}) {
  const ref=useRef()
  useEffect(()=>{
    const el=ref.current
    el.showModal()
    return ()=>el.close()
  },[])
  const {value,blocked,online,sync}=useCollection()
  const remove=change.op==='remove'
  const next=change.items??value.history.find(h=>h.version===change.source)?.items
  const stale=value.version!==change.version
  const unavailable=stale || blocked || (sync && !online)
  return <dialog ref={ref} className="confirm-list" onCancel={e=>{e.preventDefault();if(!busy)cancel()}} aria-labelledby="confirm-title">
    <h2 id="confirm-title">{remove?change.ticker+' をリストから外す':'マイ銘柄を復元'}</h2>
    <p className="hint">{unavailable?'現在の一覧を再確認してください。':remove?'変更前の一覧はバックアップから復元できます。':
      '現在の'+value.items.length+'件をこの'+next.length+'件に置き換えます。変更前の一覧も履歴に残ります。'}</p>
    {!unavailable && !remove && <p className="backup-tickers">{next.join(' · ') || '空のリスト'}</p>}
    <div className="confirm-buttons"><button disabled={busy} onClick={cancel}>キャンセル</button>
      <button disabled={disabled || stale} className={remove?'danger':''} onClick={proceed}>{busy?'保存中…':remove?'外す':'復元する'}</button></div>
  </dialog>
}

export function SyncNotice() {
  const {message,blocked,refresh,busy,online,sync,value}=useCollection()
  if(!sync && !message)return null
  const text=sync && !online?'オフラインの間はマイ銘柄の変更はできません。':message || (!value?'マイ銘柄を読み込んでいます…':'')
  if(!text)return null
  return <div className="sync-message" role="status"><CircleAlert size={15}/><span>{text}</span>
    {blocked && online && <button disabled={busy} onClick={refresh}><RefreshCw size={13}/>再読込</button>}</div>
}
