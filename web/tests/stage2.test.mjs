import {test} from 'node:test'
import assert from 'node:assert/strict'
import {createHash} from 'node:crypto'
import {readStage2} from '../server/stage2.mjs'

const csv='synthetic CSV\n'
const day={trading_date:'2026-12-31'}
const stocks={A:{price:120,returns:{'1y':20}},B:{price:110,returns:{'1y':10}},C:{price:100,returns:{'1y':10}}}
function fixture(){
  const row=(price,annual,rating)=>({status:'ready',as_of:day.trading_date,bars:252,price,
    sma50:100,sma150:95,sma200:90,sma200_20d_ago:80,sma200_slope_pct:12.5,
    high52:130,low52:60,return_1y:annual,rs_rating:rating})
  return {schema_version:1,trading_date:day.trading_date,csv_sha256:createHash('sha256').update(csv).digest('hex'),
    universe_count:3,rs_count:3,rows:{A:row(120,20,99),B:row(110,10,49.5),C:row(100,10,49.5)}}
}
test('CSVと同世代の指標と同率RSを確認する',()=>{
  const data=readStage2(JSON.stringify(fixture()),csv,day,stocks)
  assert.equal(data.rsCount,3)
  assert.equal(data.rows.B.rs_rating,49.5)
  assert.equal(data.rows.A.sma200_slope_pct,12.5)
})
test('世代違い、欠損、順位・価格・傾きの不一致を拒否する',()=>{
  for(const mutate of [
    d=>d.csv_sha256='b'.repeat(64),d=>d.trading_date='2026-12-30',
    d=>delete d.rows.C,d=>d.rows.A.price=121,d=>d.rows.A.sma200_slope_pct=null,
    d=>d.rows.A.rs_rating=90,d=>d.rows.A.return_1y=21,d=>d.rs_count=2,
    d=>d.rows.A.as_of='2026-12-30',d=>d.rows.A.low52=0
  ]){
    const data=fixture();mutate(data)
    assert.equal(readStage2(JSON.stringify(data),csv,day,stocks),null)
  }
  assert.equal(readStage2(JSON.stringify(fixture()),csv+'changed',day,stocks),null)
})
test('履歴不足と古いデータはRSの母集団に含めない',()=>{
  const data=fixture()
  Object.assign(data.rows.C,{status:'history_short',bars:180,return_1y:null,rs_rating:null,
    sma200:null,sma200_20d_ago:null,sma200_slope_pct:null,high52:null,low52:null})
  data.rs_count=2
  data.rows.B.rs_rating=49.5
  assert.equal(readStage2(JSON.stringify(data),csv,day,stocks).rows.C.status,'history_short')
  Object.assign(data.rows.C,{status:'stale',as_of:'2026-12-30'})
  assert.equal(readStage2(JSON.stringify(data),csv,day,stocks),null)
})

import {stageChecks,stageResult,stageList,referenceInputs} from '../src/stage2.mjs'
import {attachPrevious} from '../server/stage2.mjs'
import {technical} from '../server/technical.mjs'

const today='2027-01-04',prior='2026-12-31'
const inputs={status:'ready',asOf:today,sma50:110,sma150:100,sma200:90,sma200_20d_ago:89,
  low52:90,high52:160,rs_rating:90}
const session={trading_date:today,previous_trading_date:prior,schema_version:1,stage2:{date:today,previousDate:prior}}
const ok=[true,true,true,true,true]
test('5条件は未丸め値を使い、移動平均は厳密な大小、52週高安とRSは閾値を含む',()=>{
  assert.deepEqual(stageChecks(120,inputs,today),ok)
  assert.deepEqual(stageChecks(130,{...inputs,low52:100},today),ok)
  for(const [patch,index] of [[{sma50:120},0],[{sma150:110},0],[{sma200:100},0],
    [{sma200_20d_ago:90},1],[{low52:92.31},2],[{high52:160.001},3],[{rs_rating:89.9999},4]]){
    const expected=ok.slice()
    expected[index]=false
    assert.deepEqual(stageChecks(120,{...inputs,...patch},today),expected)
  }
  for(const key of ['sma50','sma150','sma200','sma200_20d_ago','low52','high52','rs_rating']){
    assert.equal(stageChecks(120,{...inputs,[key]:null},today),null)
  }
})
test('年末年始をまたいだ新規・継続・比較不可を区別し、同日再実行で結果は変わらない',()=>{
  const symbols=['NEW','HELD','INITIAL','SHORT','SPLIT','OUT','MISSING']
  const rows=Object.fromEntries(symbols.map(t=>[t,{...inputs}]))
  rows.OUT.rs_rating=89
  rows.MISSING.status='history_short'
  const current={...session,stocks:Object.fromEntries(symbols.map(t=>[t,{price:120}])),stage2:{date:today,rows}}
  const before={schema_version:1,trading_date:prior,comparable:symbols.filter(t=>t!=='SPLIT')}
  const old={date:prior,rows:Object.fromEntries(symbols.map(t=>[t,{...inputs,asOf:prior}]))}
  old.rows.NEW.rs_rating=89.9
  old.rows.SHORT.status='history_short'
  delete old.rows.INITIAL
  const state=t=>stageResult(120,rows[t],current).state
  assert.equal(state('HELD'),'unknown')
  attachPrevious(current,before,{...old,date:today},current.stocks)
  assert.equal(state('NEW'),'unknown')
  for(let i=0;i<2;i++){
    attachPrevious(current,before,old,current.stocks)
    assert.deepEqual(symbols.map(state),['new','continuing','unknown','unknown','unknown','outside','short'])
    assert.equal(stageList(current).rows.length,5)
    assert.equal(stageList(current).unavailable,1)
  }
  for(const previousDate of [today,'2026-12-30',null]){
    assert.equal(stageResult(120,rows.NEW,{...session,stage2:{previousDate}}).state,'unknown')
  }
  for(const status of ['invalid','stale','history_short']){
    assert.equal(stageResult(120,{...inputs,status},session).checks,undefined)
  }
})
test('非公開の参考RSは本人用1銘柄だけを仮に加え、日次の順位を変えない',()=>{
  const bars=Array.from({length:261},(_,i)=>({
    day:new Date(Date.parse(today)-(260-i)*1.4*86400000).toISOString().slice(0,10),
    open:100+i,high:101+i,low:99+i,close:100+i,volume:1000}))
  const raw=technical(bars).stageInputs
  assert.equal(raw.sma150,285.5)
  assert.equal(raw.sma200_20d_ago,240.5)
  assert.equal(technical(bars.slice(-200)).stageInputs.status,'history_short')
  const market={date:today,rsCount:2,rows:{A:{status:'ready',return_1y:raw.return_1y},B:{status:'ready',return_1y:0}}}
  const original=structuredClone(market)
  assert.equal(referenceInputs(raw,market).rs_rating,82.5)
  assert.equal(referenceInputs(raw,{...market,date:prior}),null)
  assert.deepEqual(market,original)
})
