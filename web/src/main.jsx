import React, {useEffect, useRef, useState} from 'react'
import {createRoot} from 'react-dom/client'
import {House,ListOrdered,Activity,ScanLine,Star,Settings2,Moon,Sun,Monitor,Smartphone,ChevronRight,X,Download,Check,Info,LockKeyhole,ChevronDown} from 'lucide-react'
import {Discovery} from './Discovery.jsx'
import {StageScreen} from './Stage2.jsx'
import {MyStocks,Backups} from './MyStocks.jsx'
import {Collection} from './Collection.jsx'
import {PrivateDetail} from './PrivateAnalysis.jsx'
import {Hero,Status,IndexList} from './Market.jsx'
import {MarketRegime} from './MarketRegime.jsx'
import {HomeRanks,RankScreen,SignalsBar,SignalScreen,StockDetail} from './Lists.jsx'
import {Market,Connection,useAccess,UpdateNotice,canLogin} from './Access.jsx'
import '@fontsource-variable/dm-sans'
import './theme.css'

const nav = [['home','ホーム',House],['rank','ランキング',ListOrdered],['signals','シグナル',Activity],['analysis','銘柄分析',ScanLine],['favorites','マイ銘柄',Star]]
const media = matchMedia('(prefers-color-scheme: dark)')
const standalone = matchMedia('(display-mode: standalone)')
const views = {home:'ホーム', rank:'ランキング', signals:'シグナル', analysis:'銘柄分析', favorites:'マイ銘柄'}
const defaultRoute = {page:'home', kind:'stocks', period:'1d', side:'top', group:'Buy_Breakout', overlay:null}
const saved = history.state?.page in views ? {...history.state,overlay:null} : defaultRoute
history.replaceState(saved,'')
history.scrollRestoration='manual'
let pendingPrompt
window.addEventListener('beforeinstallprompt',e=>{
  e.preventDefault()
  pendingPrompt=e
  window.dispatchEvent(new Event('installready'))
})
function readMode() {
  try {const m = localStorage.getItem('mm-mode'); if(['dark','light','auto'].includes(m))return m} catch {}
  return 'auto'
}

function Sheet({title,close,children}) {
  const dialog=useRef()
  useEffect(()=>{
    const el=dialog.current
    el.showModal()
    document.documentElement.classList.add('modal-open')
    return ()=>{el.close();document.documentElement.classList.remove('modal-open')}
  },[])
  return <dialog ref={dialog} aria-labelledby="dialog-label" onCancel={e=>{e.preventDefault();close()}}
    onClick={e=>{if(e.target===dialog.current)close()}}>
    <div className="sheet">
      <div className="sheet-header"><h2 id="dialog-label">{title}</h2><button className="icon-btn" aria-label="閉じる" onClick={close}><X size={21}/></button></div>
      {children}
    </div>
  </dialog>
}

function Settings({mode,setMode,access,close}) {
  const {current,live,before}=access.data
  const [canInstall,update]=useState(!!pendingPrompt)
  const [installed,done]=useState(standalone.matches)
  useEffect(()=>{
    const ready=()=>update(true),finish=()=>done(true)
    window.addEventListener('installready',ready)
    window.addEventListener('appinstalled',finish)
    return ()=>{window.removeEventListener('installready',ready);window.removeEventListener('appinstalled',finish)}
  },[])
  async function install() {
    if (!pendingPrompt) return
    const p=pendingPrompt
    pendingPrompt=null
    update(false)
    try { await p.prompt(); if ((await p.userChoice).outcome==='accepted') done(true) } catch {}
  }
  return <>
    <Connection access={access} close={close}/>
    <h3>表示テーマ</h3>
    <div className="modes">{[['auto','端末に合わせる',Monitor],['light','ライト',Sun],['dark','ダーク',Moon]].map(([id,label,Icon])=>
      <button key={id} aria-pressed={mode===id} onClick={()=>setMode(id)}><Icon size={20}/>{label}</button>)}</div>
    <h3 className="with-icon"><Smartphone size={18}/>ホーム画面から起動</h3>
    {installed?<p className="hint"><Check size={15}/> アプリとして起動できます。</p>:<>
      {canInstall && <button className="install" onClick={install}><Download size={17}/>ホーム画面に追加</button>}
      <p className="hint">Android の Chrome で右上のメニューを開き、「ホーム画面に追加」から「インストール」を選びます。iPhone は Safari の共有メニューから追加できます。</p>
    </>}
    {live?<div className="demo-info">
      <h3 className="with-icon"><Info size={17}/>日次データについて</h3>
      <p>米国株の基準日は日次の集計日時と取引カレンダーから推定しています。ビットコインと金は日本時間の集計日で表示します。</p>
      <p>米国株　{before?before.trading_date+' → ':''}{current.trading_date}（推定）<br/>更新日時　{current.generated_at.slice(0,16).replace('T',' ')}（日本時間）</p>
      {access.data.missingNames && <p>社名データを取得できないため、ティッカーのみ表示しています。</p>}
    </div>:!access.active && <div className="demo-info"><h3 className="with-icon"><Info size={17}/>サンプルデータで試用中</h3>
      <p>銘柄・価格・順位・シグナルは動作確認用の架空のデータです。実際の株価や投資判断には利用できません。</p>
      <p>比較日　{current.previous_trading_date} → {current.trading_date}<br/>更新日時　{current.generated_at.slice(0,16).replace('T',' ')}（日本時間）</p>
    </div>}
  </>
}

function App() {
  const access=useAccess()
  const available=!access.active || access.data.live
  const [route,setRoute]=useState(saved)
  const {page,overlay,period,side,group,kind='stocks'}=route
  const weekly=page==='analysis' && route.analysis==='weekly'
  const [mode,setMode]=useState(readMode)
  const [isDark,dark]=useState(media.matches)
  const [index,changeIndex]=useState('^GSPC')
  const [online,connect]=useState(navigator.onLine)
  const theme=mode==='auto'?(isDark?'dark':'light'):mode
  useEffect(()=>{
    const toggle=()=>dark(media.matches)
    const check=()=>connect(navigator.onLine)
    const pop=e=>{
      const next=e.state?.page in views?e.state:defaultRoute
      setRoute(next)
      if (!next.overlay) requestAnimationFrame(()=>window.scrollTo(0,next.y??0))
    }
    window.addEventListener('popstate',pop)
    window.addEventListener('offline',check)
    window.addEventListener('online',check)
    media.addEventListener('change',toggle)
    return ()=>{
      window.removeEventListener('popstate',pop)
      window.removeEventListener('offline',check)
      window.removeEventListener('online',check)
      media.removeEventListener('change',toggle)
    }
  },[])
  useEffect(()=>{
    document.documentElement.dataset.theme=theme
    document.querySelector('meta[name="theme-color"]').content=theme==='dark'?'#0a111b':'#f3f6f9'
    try {localStorage.setItem('mm-mode',mode)} catch {}
  },[mode,theme])
  useEffect(()=>{document.title=views[page]+'｜Momentum Master'},[page])
  function push(patch) {
    const next={...route,...patch,y:0}
    history.replaceState({...route,y:window.scrollY},'')
    history.pushState(next,'')
    setRoute(next)
    if(!next.overlay)window.scrollTo(0,0)
  }
  function replace(patch) {
    const next={...route,...patch}
    setRoute(next)
    history.replaceState(next,'')
  }
  const close=()=>{if(history.state?.overlay)history.back()}
  const show=(ticker,detailContext=null,snapshotDate=null)=>push({overlay:ticker,detailContext,snapshotDate})
  const pick=id=>page==='signals'?replace({group:id}):push({page:'signals',group:id})
  const title=overlay==='settings'?'設定':overlay==='backups'?'バックアップ':overlay==='indices'?'主要指数・資産':overlay
  return <Market.Provider value={access.data}>
    <Collection key={access.data.live?(access.data.syncedFavorites?'synced':'portable'):'demo'} access={access} online={online} visible={page==='favorites'||weekly}>
    <header><div className="frame topbar">
      <button className="brand" onClick={()=>page==='home'?window.scrollTo(0,0):push({page:'home'})}><img src="/icon.svg" alt=""/>Momentum Master</button>
      <div className="head-tools"><button className="demo-badge" onClick={()=>show('settings')} data-live={access.active}>{access.active?<><LockKeyhole size={12}/>本人用</>:<>サンプル{canLogin && <ChevronDown size={12}/>}</>}</button>
        <button className="icon-btn" aria-label="設定" onClick={()=>show('settings')}><Settings2 size={21}/></button></div>
    </div></header>
    <main className={'frame '+(page!=='home'?'narrow':'')}>
      <UpdateNotice access={access} online={online} show={()=>show('settings')}/>
      {available && <React.Fragment key={access.data.live?'personal':'demo'}>
      <Status online={online}/>
      {page==='home' && <div className="home">
        <div><h1 className="sr">米国市場の概要</h1>
          <Hero key={index+access.data.current.generated_at} index={index} open={()=>show('indices')}/>
          <MarketRegime/>
          <section><div className="section-title">
            <h2>売買シグナル</h2><button className="more" onClick={()=>pick('Buy_Breakout')}>一覧を見る<ChevronRight size={16}/></button>
          </div><SignalsBar choose={pick}/></section>
        </div>
        <HomeRanks detail={show} go={()=>push({page:'rank',kind:'stocks',period:'1d',side:'top'})}/>
      </div>}
      {page==='rank' && <RankScreen period={period} side={side} kind={kind} change={replace} detail={show}/>}
      {page==='signals' && <SignalScreen group={group} choose={pick} detail={show}/>}
      {page==='analysis' && <div className="page stage-page">
        <h1>銘柄分析</h1>
        <div className="segments analysis-switch" role="group" aria-label="分析メニュー">
          <button aria-pressed={!weekly} onClick={()=>replace({analysis:'stage'})}>ステージ2候補</button>
          <button aria-pressed={weekly} onClick={()=>replace({analysis:'weekly'})}>新規発掘</button>
        </div>
        {weekly?<Discovery {...{route,access,Sheet,close}} change={replace} detail={show}/>:<StageScreen detail={show}/>}
      </div>}
      {page==='favorites' && <MyStocks detail={show} history={()=>show('backups')} openSettings={()=>show('settings')}
        goRank={()=>push({page:'rank',kind:'stocks',period:'1d',side:'top'})}/>}
      </React.Fragment>}
    </main>
    <nav aria-label="メインメニュー"><div className="frame navbar">{nav.map(([id,label,Icon])=>
      <button key={id} aria-current={page===id?'page':undefined} onClick={()=>page===id?window.scrollTo(0,0):push({page:id})}>
        <span><Icon size={21} strokeWidth={2.1}/></span>{label}
      </button>)}</div></nav>
    {overlay && !(weekly && route.detailContext==='weekly' && available) && <Sheet key={overlay+route.detailContext} title={title} close={close}>
      {overlay==='settings'?<Settings mode={mode} setMode={setMode} access={access} close={close}/>:!available?<p className="hint">データを読み込めません。設定から再試行できます。</p>:overlay==='backups'?<Backups close={close}/>:overlay==='indices'?
        <IndexList index={index} choose={id=>{changeIndex(id);close()}}/>:
        (page==='favorites' && !access.data.current.stocks[overlay])?<PrivateDetail ticker={overlay}/>:<StockDetail ticker={overlay} period={page==='rank'?period:'1d'} kind={page==='rank'?kind:'stocks'} context={route.detailContext} side={page==='rank' && kind!=='sectors'?side:'top'}/>}
    </Sheet>}
    </Collection>
  </Market.Provider>
}

createRoot(document.getElementById('root')).render(<App/>)
if ('serviceWorker' in navigator && import.meta.env.PROD) {
  const controlled=!!navigator.serviceWorker.controller
  let reloading=false
  navigator.serviceWorker.addEventListener('controllerchange',()=>{
    if(controlled && !reloading){reloading=true;location.reload()}
  })
  navigator.serviceWorker.register('/sw.js',{updateViaCache:'none'}).then(registration=>{
    document.addEventListener('visibilitychange',()=>{
      if(!document.hidden && navigator.onLine)registration.update().catch(()=>{})
    })
  }).catch(()=>console.warn('Offline shell unavailable'))
}
