// 3-5: exercise all three sides of decision boundaries, with offline data.
import {test} from 'node:test'
import assert from 'node:assert/strict'
import {createHash} from 'node:crypto'
import {stageChecks,stageList} from '../src/stage2.mjs'
import {classifyRegime} from '../src/regime.mjs'
import {readStocks,assemble} from '../server/market.mjs'
import {readStage2} from '../server/stage2.mjs'
import {persistentLeaders} from '../src/persistence.mjs'
import {periods,groups,ranking,signalList} from '../src/market.mjs'
import {download} from '../server/source.mjs'

const date='2027-01-04', previous='2026-12-31'
const inputs={status:'ready',asOf:date,sma50:110,sma150:100,sma200:90,sma200_20d_ago:89,
  low52:90,high52:160,rs_rating:90}
const offsets=[-0.001,0,0.001]
test('ステージ2: 全7境界で直前・一致・直後の期待結果を固定',()=>{
  const cases=[
    ['sma50',120,0,[true,false,false],120],
    ['sma150',110,0,[true,false,false],120],
    ['sma200',100,0,[true,false,false],120],
    ['sma200_20d_ago',90,1,[true,false,false],120],
    ['low52',100,2,[true,true,false],130],
    ['high52',160,3,[true,true,false],120],
    ['rs_rating',90,4,[false,true,true],120]
  ]
  for(const [key,threshold,index,expected,price] of cases){
    for(const [i,offset] of offsets.entries()){
      const row={...inputs,[key]:threshold+offset}
      if(key==='sma200')row.sma200_20d_ago=80
      const checks=stageChecks(price,row,date)
      assert.ok(checks, key)
      assert.deepEqual(checks, Array.from({length:5},(_,j)=>j===index?expected[i]:true),
        key+' '+offset)
    }
  }
})
test('相場判定: VIX 4閾値とSPYの50/200日線の両側、優先順を固定',()=>{
  const vixCases=[[15,['extreme_greed','greed','greed']],
    [20,['greed','neutral','neutral']],[25,['neutral','neutral','fear']],
    [30,['fear','fear','extreme_fear']]]
  for(const [cut,expected] of vixCases)for(const [i,offset] of offsets.entries())
    assert.equal(classifyRegime({vix:cut+offset,spy:110,sma50:100,sma200:90}),expected[i])
  for(const [cut,expected] of [[100,['fear','neutral','neutral']],[90,['extreme_fear','fear','fear']]])
    for(const [i,offset] of offsets.entries())
      assert.equal(classifyRegime({vix:22,spy:cut+offset,sma50:100,sma200:90}),expected[i])
  for(const [vix,expected] of [[14,'extreme_greed'],[18,'greed'],[22,'extreme_fear'],[31,'extreme_fear']])
    assert.equal(classifyRegime({vix,spy:95,sma50:90,sma200:100}),expected)
})

const fields=Object.keys(periods)
const csv=(n,price=100)=>['Ticker,Price,RVOL,RSI,'+fields.join(','),
  ...Array.from({length:n},(_,i)=>['T'+i,price,2,50,...fields.map(p=>p==='1d'?0:i/100)].join(','))].join('\n')
test('日次CSV: 635件を拒否し、636・637件を許可',()=>{
  assert.throws(()=>readStocks(csv(635)))
  for(const n of [636,637])assert.equal(Object.keys(readStocks(csv(n)).stocks).length,n)
})

const dates=['2026-12-30',previous,date]
const indices=Object.fromEntries(['^GSPC','^NDX','^DJI','^RUT','GC=F','BTC-USD'].map(k=>
  [k,{name:k,price:100,returns:Object.fromEntries(fields.map(p=>[p,0]))}]))
const day=(trading_date,previous_trading_date)=>({schema_version:1,trading_date,previous_trading_date,
  generated_at:trading_date+'T22:00:00Z',indices})
const days=[day(date,previous),day(previous,dates[0]),day(dates[0],'2026-12-29')]
const emptySignals=Object.fromEntries(Object.keys(groups).map(k=>[k,[]]))
test('価格連続性: 640件中575/576/577件で前日比較と連続ランクを検証',()=>{
  for(const n of [575,576,577]){
    const a=readStocks(csv(640)), b=readStocks(csv(640)), c=readStocks(csv(640))
    for(let i=n;i<640;i++)a.stocks['T'+i].price=200
    assert.equal(Boolean(assemble(days,a,emptySignals,{},b,c).before),n>=576)
    assert.equal(Boolean(persistentLeaders(a,b,c,dates)),n>=576)
  }
})
test('連続ランク入り: RVOL 1.999/2/2.001で全7期間を検証',()=>{
  // Unique 1d ranks with prices consistent across the three sessions.
  for(const [i,offset] of offsets.entries()){
    const states=[0,1,2].map(()=>({stocks:{}}))
    for(let j=0;j<12;j++){
      const change=12-j
      states.forEach((s,k)=>s.stocks['T'+j]={price:100*(1+change/100)**k,
        rvol:j===0?2+offset:0,returns:Object.fromEntries(fields.map(p=>[p,change]))})
    }
    const result=persistentLeaders(states[2],states[1],states[0],dates)
    for(const p of fields)assert.equal(result.periods[p].some(r=>r.ticker==='T0'),i>=1,p)
  }
})

function stageFile(raw,session,n){
  const stocks=readStocks(raw).stocks
  const rows=Object.fromEntries(Object.entries(stocks).map(([t,s],i)=>[t,{
    status:'ready',as_of:session,bars:252,price:s.price,sma50:90,sma150:80,sma200:70,
    sma200_20d_ago:60,sma200_slope_pct:(70/60-1)*100,high52:120,low52:70,
    return_1y:s.returns['1y'],rs_rating:(i+1)/n*99
  }]))
  return {schema_version:1,trading_date:session,csv_sha256:createHash('sha256').update(raw).digest('hex'),
    universe_count:n,rs_count:n,rows}
}
test('ステージ2の読み込み: 89/90/91%の有効日足',()=>{
  const raw=csv(100),stocks=readStocks(csv(636)).stocks
  const small=Object.fromEntries(Object.entries(stocks).slice(0,100))
  // readStocks has a 636-row minimum; validate the optional file with a 100-row
  // synthetic universe using the first 100 rows of a full dataset.
  const full=stageFile(csv(636),date,636)
  for(const fresh of [89,90,91]){
    const data={...full,universe_count:100,rs_count:fresh,
      csv_sha256:createHash('sha256').update(raw).digest('hex'),rows:{}}
    for(let i=0;i<100;i++){
      const row={...full.rows['T'+i],rs_rating:(i+1)/fresh*99}
      if(i>=fresh)Object.assign(row,{status:'stale',as_of:previous,return_1y:null,rs_rating:null})
      data.rows['T'+i]=row
    }
    assert.equal(Boolean(readStage2(JSON.stringify(data),raw,{trading_date:date},small)),fresh>=90)
  }
})
test('ステージ2: 追加指標の有無や世代不整合で既存順位・シグナルを変更しない',async()=>{
  const n=636,raw=csv(n)
  const revisions=['2027-01-05','2027-01-01','2026-12-31'].map((d,i)=>
    ({sha:String(i).repeat(40),commit:{committer:{date:d+'T01:00:00Z'}}}))
  const signal={Ticker:'T635',Reason:'Synthetic',Price:100,DailyPct:0,RVOL:2,RSI:50,
    BullScore:101,SMA50Dist:0,ADX:20,High50:100,MACD:1,MACD_Signal:0.5,Chandelier_Exit:80}
  const signals={...emptySignals,Buy_Reversal:[signal]}
  async function run(mode){
    return download({now:Date.parse('2027-01-05T03:00:00Z'),fetcher:async url=>{
      if(url.startsWith('https://api.github.com/'))return Response.json(revisions)
      const i=Number(url.split('/')[5][0]),name=url.split('/').at(-1)
      const session=dates[2-i]
      if(name==='last_updated.txt')return new Response(revisions[i].commit.committer.date.slice(0,10)+' 10:00:00')
      if(name==='indices_cache.json')return Response.json(Object.fromEntries(Object.entries(indices).map(([k,v])=>[k,{...v,error:false}])))
      if(name==='momentum_cache.csv')return new Response(raw)
      if(name==='daily_signals_cache.json')return Response.json(signals)
      if(name==='metadata_cache.json')return Response.json({})
      if(mode==='absent')return new Response(null,{status:404})
      if(name==='stage2_indicators.json'){
        const data=stageFile(raw,session,n)
        if(mode==='mismatched')data.csv_sha256='0'.repeat(64)
        return Response.json(data)
      }
      if(name==='market_regime.json')return Response.json({
        schema_version:1,trading_date:session,csv_sha256:mode==='mismatched'?'0'.repeat(64):createHash('sha256').update(raw).digest('hex'),
        status:'ready',vix:18,spy:100,sma50:90,sma200:80})
      throw Error('unexpected URL')
    }})
  }
  const base=await run('absent'),valid=await run('valid'),invalid=await run('mismatched')
  assert.equal(valid.current.trading_date,date)
  assert.equal(valid.current.stage2.previousDate,previous)
  assert.ok(stageList(valid.current).rows.length>0)
  assert.equal(valid.current.regime.key,'greed')
  assert.equal(invalid.current.stage2Status,'invalid')
  assert.equal(invalid.current.regimeStatus,'invalid')
  for(const data of [valid,invalid]){
    for(const key of ['stocks','rankings','ties','signals','reversal_candidates','persistence','sectorStrength'])
      assert.deepEqual(data.current[key],base.current[key],key)
    assert.deepEqual(data.before,base.before)
    for(const p of fields)for(const side of ['top','bottom'])
      assert.deepEqual(ranking(data.current,data.before,p,side),ranking(base.current,base.before,p,side))
    for(const group of Object.keys(groups))
      assert.deepEqual(signalList(data.current,group),signalList(base.current,group))
  }
})
