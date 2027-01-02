import {test} from 'node:test'
import assert from 'node:assert/strict'
import {createHash} from 'node:crypto'
import {classifyRegime} from '../src/regime.mjs'
import {readRegime} from '../server/regime.mjs'

const inputs=(vix,spy=110,sma50=100,sma200=90)=>({vix,spy,sma50,sma200})

test('旧版と同じ優先順と境界値で5段階を判定する',()=>{
  for(const [data,expected] of [
    [inputs(14.99),'extreme_greed'],[inputs(15),'greed'],[inputs(19.99),'greed'],
    [inputs(20),'neutral'],[inputs(25),'neutral'],[inputs(25.01),'fear'],
    [inputs(30),'fear'],[inputs(30.01),'extreme_fear'],
    [inputs(22,99),'fear'],[inputs(22,89),'extreme_fear'],
    [inputs(14,95,90,100),'extreme_greed'],[inputs(18,95,90,100),'greed'],
    [inputs(20,100,100,90),'neutral'],[inputs(20,90,100,90),'fear'],
    [inputs(0),null],[inputs(NaN),null],[inputs(20,110,0),null]
  ])assert.equal(classifyRegime(data),expected)
})

test('同じ日・CSVの入力だけを受け入れ、取得失敗を中立としない',()=>{
  const csv='Ticker,Price\nSPY,110\n',day={trading_date:'2026-12-31'}
  const data={schema_version:1,trading_date:day.trading_date,
    csv_sha256:createHash('sha256').update(csv).digest('hex'),status:'ready',...inputs(18)}
  const read=overrides=>readRegime(JSON.stringify({...data,...overrides}),csv,day)
  assert.equal(read({}).key,'greed')
  assert.equal(read({trading_date:'2026-12-30'}),null)
  assert.equal(read({csv_sha256:'0'.repeat(64)}),null)
  assert.equal(read({vix:null}),null)
  assert.deepEqual(read({status:'unavailable',reason:'vix_unavailable'}),
    {status:'unavailable',date:day.trading_date,reason:'vix_unavailable'})
  assert.equal(read({status:'unavailable',reason:'other'}),null)
})
