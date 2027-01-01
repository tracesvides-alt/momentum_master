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
