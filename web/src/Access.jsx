import React,{createContext,useCallback,useContext,useEffect,useRef,useState} from 'react'
import {LockKeyhole,RefreshCw,LogOut} from 'lucide-react'
import {current,before,company} from './demo.mjs'

const demo={current,before,company,live:false}
export const Market=createContext(demo)
export const useMarket=()=>useContext(Market)
export const canLogin=location.origin==='https://momentum-master-self.vercel.app' ||
  ['localhost','127.0.0.1'].includes(location.hostname)
const flag='mm-connected'
function remembered() {
  try{return canLogin && localStorage.getItem(flag)==='yes'}catch{return false}
}
function remember(on) {
  try {if(on)localStorage.setItem(flag,'yes');else localStorage.removeItem(flag)}catch{}
}

async function api(method,code) {
  const response=await fetch('/api/market',{method,mode:'same-origin',credentials:'same-origin',cache:'no-store',
    redirect:'error',signal:AbortSignal.timeout(18000),
    ...(code?{headers:{'Content-Type':'application/json'},body:JSON.stringify({code})}:{})})
  if (!response.ok)throw new Error(String(response.status))
  return response.json()
}

export function useAccess() {
  const [active,setActive]=useState(remembered)
  const [data,setData]=useState(null)
  const [busy,setBusy]=useState(false)
  const [error,setError]=useState('')
  const [expires,setExpires]=useState(0)
  const lock=useRef(0),version=useRef(0),last=useRef(0)
  const reset=useCallback((message='')=>{
    ++version.current
    lock.current=0
    remember(false)
    setBusy(false)
    setActive(false)
    setError(message)
    setData(null)
    setExpires(0)
  },[])
  const refresh=useCallback(async(method='GET',code)=>{
    if(!canLogin || lock.current)return
    const seq=++version.current
    lock.current=seq
    setBusy(true)
    setError('')
    let action=method
    try {
      if(action==='DELETE') {
        await api(action)
        if(seq===version.current)reset()
        return true
      }
      if(action==='POST') {
        const result=await api(action,code)
        if(seq!==version.current)return
        remember(true)
        setActive(true)
        setExpires(result.expires)
        action='GET'
      }
      const result=await api('GET')
      if(seq!==version.current)return
      if(!result.current?.stocks || !result.expires)throw Error('invalid')
      last.current=Date.now()
      setData({...result,live:true})
      setExpires(result.expires)
      return true
    } catch(err) {
      if(seq!==version.current)return
      if(action==='GET' && err.message==='401')reset('ログインの期限が切れました。もう一度接続してください。')
      else if(action==='POST')setError(err.message==='401'?'接続コードを確認してください。':'接続できませんでした。通信状態を確認して再度お試しください。')
      else if(action==='DELETE')setError('ログアウトできませんでした。オンラインでやり直してください。')
      else setError('日次データを取得できませんでした。')
    } finally {
      if(lock.current===seq){lock.current=0;setBusy(false)}
    }
  },[reset])
  useEffect(()=>{
    if(remembered())refresh()
    const sync=e=>{
      if (e.key!==flag)return
      if (!remembered())reset()
      else {setActive(true);refresh()}
    }
    window.addEventListener('storage',sync)
    return ()=>window.removeEventListener('storage',sync)
  },[refresh,reset])
  useEffect(()=>{
    if (!active)return
    const check=(force=false)=>{
      if(expires && Date.now()>=expires){reset('ログインの期限が切れました。もう一度接続してください。');return}
      if(!document.hidden && navigator.onLine && (force || Date.now()-last.current>300000))refresh()
    }
    const visible=()=>check(true)
    const timer=setInterval(()=>check(),60000)
    document.addEventListener('visibilitychange',visible)
    window.addEventListener('online',visible)
    window.addEventListener('pageshow',visible)
    return ()=>{
      clearInterval(timer)
      document.removeEventListener('visibilitychange',visible)
      window.removeEventListener('online',visible)
      window.removeEventListener('pageshow',visible)
    }
  },[active,expires,refresh,reset])
  return {data:data??demo,busy,error,active,refresh,reset}
}

export function Connection({access,close}) {
  const {active,busy,error,refresh,data}=access
  const field=useRef()
  if(!canLogin)return null
  async function submit(e) {
    e.preventDefault()
    const code=field.current.value.trim()
    field.current.value=''
    if(await refresh('POST',code) && history.state?.overlay==='settings')close()
  }
  return <section className="connection">
    <h3 className="with-icon"><LockKeyhole size={17}/>{active?'本人用の接続':'実データで使う'}</h3>
    {active?<>{data.live && <p className="hint">{Object.keys(data.current.stocks).length}銘柄を集計　・　{data.current.generated_at.slice(0,16).replace('T',' ')} JST</p>}
      <div className="connections">
        <button disabled={busy} onClick={()=>refresh()}><RefreshCw size={15}/>{busy?'通信中…':'更新を確認'}</button>
        <button disabled={busy} onClick={async()=>{if(await refresh('DELETE'))close()}}><LogOut size={15}/>ログアウト</button>
      </div></>:
      <form onSubmit={submit}>
        <p className="hint">Vercelで確認した接続コードを入力すると、この端末で30日間利用できます。</p>
        <input type="password" ref={field} required autoComplete="off" maxLength={90} aria-label="接続コード" placeholder="接続コード" spellCheck={false} autoCapitalize="none"/>
        <button disabled={busy} className="unlock">{busy?'接続中…':'実データを開く'}</button>
      </form>}
    {error && <p className="connection-error" role="alert">{error}</p>}
  </section>
}

export function UpdateNotice({access,online,show}) {
  const {active,data,error,busy,refresh}=access
  const offline=data.live?'オフラインです。接続が戻るまで取得済みのデータを表示します。':
    active?'オフラインです。再接続すると自動で取得します。':'オフラインです。保存済みのサンプルを表示しています。'
  if(!online)return <div className="offline" role="status">{offline}</div>
  if(!active)return error?<div className="offline" role="status">{error}<button onClick={show}>接続</button></div>:null
  if(!error && !data.failed && !data.late && data.live && data.current.poolChanged)
    return <div className="offline" role="status">集計対象の切り替えに伴い、前日と同じ条件で比較できるまで順位差を非表示にしています。</div>
  const text=error || (data.failed?'最新分の取得に失敗しました。':data.late?'最新の取引分はまだ集計されていません。':
    data.live && !data.before?'前営業日と照合できないため順位差を非表示にしています。':
    !data.live?'日次データを読み込んでいます…':'')
  return text?<div className="offline" role="status"><span>{text}{(error || data.failed) && data.live?' 取得済みの集計を表示しています。':''}</span>
    {(!busy || data.live) && <button disabled={busy} onClick={()=>refresh()}>{busy?'確認中':'再試行'}</button>}</div>:null
}
