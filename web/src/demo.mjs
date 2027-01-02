// Synthetic fixtures only. Never import an actual cache, notification or private data into a preview.
import { periods } from './market.mjs'
import { persistentLeaders } from './persistence.mjs'
import {classifyRegime} from './regime.mjs'

const universe = [
  ['AERX','エアロニクス','宇宙',148.25,8.42,8],
  ['LUMQ','ルミナ・フォトニクス','光通信',86.14,6.78,12],
  ['NXVR','ネクスベクター','ロボティクス',204.56,5.92,2],
  ['VOLTQ','ボルタ・グリッド','電力',67.38,5.57,5],
  ['KELO','ケルビン・オプティクス','光通信',132.7,4.80,13],
  ['MNIX','ミニックス','半導体',93.4,4.27,6],
  ['QANT','クアント・セキュア','セキュリティ',58.28,3.64,9],
  ['ROVO','ロボ・モーション','ロボティクス',46.5,3.13,1],
  ['DENQ','デンティス','医療',23.72,2.74,11],
  ['STAX','スタック・ラボ','ストレージ',114.9,2.52,3],
  ['FBRQ','ファイバーリンク','光通信',61.71,2.05,4],
  ['ZENX','ゼノ・クラウド','クラウド',177.2,1.87,7],
  ['SORAQ','ソラ・システムズ','宇宙',20.21,1.76,10],
  ['GRVA','グラヴィタ','産業機械',77.05,1.12,16],
  ['SYNV','シンバイオ','医療',96.27,0.69,14],
  ['ENVT','エンベクト','電力',36.48,0.38,19],
  ['WAVQ','ウェーブ・エナジー','蓄電池',50.79,-0.13,17],
  ['MIRAQ','ミラー・メディカル','医療',102.94,-0.46,20],
  ['OTRX','オルテックス','半導体',27.93,-1.19,15],
  ['DLTQ','デルタ・コア','データセンター',76.45,-1.98,23],
  ['NEAQ','ネア・コンピュート','クラウド',210.82,-2.19,18],
  ['COVX','コーバス','半導体',88.25,-2.86,24],
  ['PLYQ','ポリネクスト','素材',37.06,-3.67,25],
  ['MTRQ','メテオ・ドライブ','産業機械',22.32,-4.38,22],
  ['AXNX','アクシオン','電力',55.4,-5.16,21],
  ['HLIX','ヘリカル・バイオ','医療',19.9,-6.87,null]
]

export const company = Object.fromEntries(universe.map(([symbol, name, sector]) => [symbol, {name, sector}]))
const demoSectors = [...new Set(universe.map(row=>row[2]))].map(name=>({
  name,tickers:universe.filter(row=>row[2]===name).map(row=>row[0])
}))
const demoThemes = ['光通信','宇宙開発','産業ロボット','次世代電力','半導体装置','医療機器','情報セキュリティ',
  'クラウド','ストレージ','蓄電池','データセンター','先端素材','自動運転','バイオ','フィンテック',
  '小売','インフラ','リサイクル','旅行','水資源','次世代燃料','輸送'].map((name,i)=>{
  const ticker='F'+String(i+1).padStart(2,'0')+'Q'
  company[ticker]={name:name+' ETF（サンプル）',sector:'テーマETF'}
  return {ticker,name}
})
const benchmarks = [
  ['^GSPC','S&P 500',6284.15,1.28],
  ['^NDX','NASDAQ 100',22376.82,1.86],
  ['^DJI','NYダウ',44305.62,0.42],
  ['^RUT','ラッセル 2000',2195.36,-0.65],
  ['BTC-USD','ビットコイン',97685.43,2.33],
  ['GC=F','金先物',3241.80,-0.84]
]
const wave = [0,.12,.05,.22,.19,.23,.12,.07,.17,.11,.05,.17,.14,.28,.36,.33,.42,.38,.55,.51,.57,.49,.53,.47,.4,.43,.50,.54,.49,.55,.67,.63,.77,.72,.78,.68,.64,.60,.66,.72,.71,.81,.74,.76,.9,.85,.91,.89,.95,.86,.79,.84,.82,.91,.95,.94,1.04,1.07,1.0]
export const indices = Object.fromEntries(benchmarks.map(([id,name,price,move], n) => {
  const start = price / (1 + move/100)
  const path = wave.map((v,i) => start + (price-start) * (v + .16*Math.sin(n*i*.63)*Math.sin(Math.PI*i/(wave.length-1))))
  return [id,{name,price,as_of:id==='BTC-USD'?'2027-01-01':'2026-12-31', returns:{'1d':move}, path}]
}))

function fixture(prior) {
  const date = prior ? '2026-12-30' : '2026-12-31'
  const stocks = {}
  const keys = Object.keys(periods)
  for (const [i, [symbol,,,price,change,old]] of universe.entries()) {
    if (prior && !old) continue
    const base = prior ? old-1 : i
    const daily = prior ? universe[base][4] : change
    const values = [daily, 11 - base*.56 + Math.sin(i*4 + (prior?1:0))*4,
      22 - base*1.13 + Math.cos(i*7 + (prior?1:0))*9, 35 - base*1.85 + Math.sin(i*3 + (prior?1:0))*11,
      50 - base*2.65 + Math.cos(i*4 + .6)*19, 68 - base*3.12 + Math.sin(i*2 + .9)*21, 75 - base*3.7 + Math.cos(i*5)*20]
    stocks[symbol] = { price:prior?price/(1+change/100):price, as_of:date,
      returns:Object.fromEntries(keys.map((k,j) => [k,Math.round(values[j]*100)/100])),
      rvol:Math.round((1+((i*7+13)%29)*.1)*10)/10, rsi:Math.max(18,72-i*2+((i*7)%9)) }
  }
  for(const [i,{ticker}] of demoThemes.entries()) {
    const returns=Object.fromEntries(keys.map((p,k)=>{
      // Keep the sample ETF daily changes below the original top twelve stocks.
      const v=(10.5-i)*.105+Math.sin(i*4.1+k+(prior?1:0))*.66
      return [p,Math.round(v*(1+2*k)*100)/100]
    }))
    stocks[ticker]={price:56.18+i,returns,rvol:1.07,rsi:55-i,flags:i%4===1?'🤐':''}
  }
  const rankings = {}
  const horizons = keys.filter(k => k !== 'YTD')
  for (const p of keys) {
    const ordered = Object.keys(stocks).sort((a,b) => stocks[b].returns[p] - stocks[a].returns[p])
    const shorter = p === 'YTD' ? [] : horizons.slice(0,horizons.indexOf(p))
    rankings[p] = { top:ordered.filter(t => shorter.every(s=> stocks[t].returns[s] <= stocks[t].returns[p])),
      bottom:[...ordered].reverse() }
  }
  return { schema_version:1, trading_date:date, previous_trading_date:prior?'2026-12-29':'2026-12-30',
    generated_at:prior?'2026-12-31T08:20:00+09:00':'2027-01-01T08:20:00+09:00', rankings, stocks }
}

const makeSignals = (ids,reason) => ids.map((i,j) => ({Ticker:universe[i][0], Reason:reason, BullScore:122-j*2.5}))
export const before = fixture(true)
export const current = {
  ...fixture(false), indices, universe:{themes:demoThemes,sectors:demoSectors},
  signals:{
    Buy_Breakout: makeSignals([0,1,3,4,6,8,9,11], '出来高を伴って直近の高値を更新'),
    Buy_Reversal: makeSignals([2,5,7,10,12,13,14,15,11,8,6,9], '直近安値から反発し、短期の勢いが改善'),
    Buy_Reentry: makeSignals([1,4,5,7,10], '押し目を形成した後、再び上昇'),
    Sell: makeSignals([25,23,21,20,22,24,18], '終値が直近の下値支持線を下回った')
  }
}
current.reversal_candidates = current.signals.Buy_Reversal.slice(0,10).map(r=>r.Ticker)
const sampleRegime={vix:17.8,spy:592.4,sma50:581.3,sma200:554.2}
current.regime={...sampleRegime,status:'ready',date:current.trading_date,key:classifyRegime(sampleRegime)}
current.regimeStatus='ready'

// Synthetic prior sessions for the three-session opportunity display.
function earlier(snapshot,factor) {
  return {stocks:Object.fromEntries(Object.entries(snapshot.stocks).map(([t,s])=>{
    const returns=Object.fromEntries(Object.entries(s.returns).map(([p,v])=>[p,v*factor]))
    return [t,{...s,price:s.price/(1+s.returns['1d']/100),returns}]
  }))}
}
const samplePrior=earlier(current,.8),sampleOlder=earlier(samplePrior,.9)
current.persistence=persistentLeaders(current,samplePrior,sampleOlder,['2026-12-29','2026-12-30','2026-12-31'])

// Synthetic Stage 2 inputs for the offline sample only.
const sampleAnnual=Object.entries(current.stocks).sort((a,b)=>a[1].returns['1y']-b[1].returns['1y'])
const sampleStage2Rows=Object.fromEntries(sampleAnnual.map(([ticker,s],i)=>{
  const sma200=s.price*.9,previous=s.price*.89
  return [ticker,{status:'ready',asOf:current.trading_date,bars:252,sma50:s.price*.97,sma150:s.price*.94,
    sma200,sma200_20d_ago:previous,sma200_slope_pct:(sma200/previous-1)*100,
    high52:s.price*1.25,low52:s.price*.7,return_1y:s.returns['1y'],rs_rating:(i+1)/sampleAnnual.length*99}]
}))
current.stage2={date:current.trading_date,universeCount:sampleAnnual.length,rsCount:sampleAnnual.length,rows:sampleStage2Rows}
current.stage2Status='ready'
current.stage2.previousDate=before.trading_date
for(const [symbol,row] of Object.entries(sampleStage2Rows)){
  if(symbol==='FBRQ')continue
  row.previousChecks=[symbol!=='AERX',true,true,true,row.rs_rating>=90 && symbol!=='MNIX']
}

// Fictional selections only for the disconnected sample.
function picks(date,items) {
  return {date,eligible:universe.length,bulkComplete:true,spy21:2.4,rows:items.map(([ticker,state,reasons],i)=>{
    const stock=current.stocks[ticker],r=stock.returns
    const price=date===current.trading_date?stock.price:stock.price*.91
    return {ticker,name:company[ticker].name,industry:company[ticker].sector,price,
      ret1m:r['1mo'],ret3m:r['3mo'],ret6m:r['6mo'],state,reasons,source:'daily',
      stage2:current.stage2.rows[ticker].rs_rating>=90,spyDiff:r['1mo']-2.4,
      rvol:i===0?2.8:1.2,sma200:price*.89,high52Prior:price*(i===0?.98:1.014),adv20:74000000,
      first:state==='continuing'?'2026-12-24':date,streak:state==='continuing'?2:1}
  })}
}
export const sampleWeeks={status:'ready',weeks:[
  picks('2026-12-31',[['AERX','new',['high52','volume']],['LUMQ','continuing',['near52','ret1m','spyDiff']],
    ['MNIX','new',['ret3m']],['ROVO','new',['cross200']]]),
  picks('2026-12-24',[['LUMQ','unknown',['volume']],['NXVR','unknown',['near52']]])
]}
