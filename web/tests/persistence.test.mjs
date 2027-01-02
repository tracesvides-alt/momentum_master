import {test} from 'node:test'
import assert from 'node:assert/strict'
import {periods} from '../src/market.mjs'
import {persistentLeaders} from '../src/persistence.mjs'
import {current} from '../src/demo.mjs'

const dates=['2026-12-24','2026-12-28','2026-12-29']
function fixture() {
  const today={stocks:{}},prior={stocks:{}},older={stocks:{}}
  for(let i=0;i<12;i++){
    const ticker='T'+i
    const returns=Object.fromEntries(Object.keys(periods).map(p=>[p,12-i]))
    const price=100+i
    today.stocks[ticker]={price,returns:{...returns},rvol:i===0?2:i===1?1.99:3}
    const p=price/(1+returns['1d']/100)
    prior.stocks[ticker]={price:p,returns:{...returns},rvol:0.5}
    older.stocks[ticker]={price:p/(1+returns['1d']/100),returns:{...returns},rvol:0.5}
  }
  return {today,prior,older}
}
test('休日を挟む3営業日、当日RVOL 2.0以上だけを全期間で照合する',()=>{
  const {today,prior,older}=fixture()
  const result=persistentLeaders(today,prior,older,dates)
  assert.deepEqual(result.dates,dates)
  for(const rows of Object.values(result.periods)){
    assert.equal(rows.length,9)
    assert.deepEqual(rows[0],{ticker:'T0',ranks:[1,1,1],rvol:2,change:12})
    assert.ok(!rows.some(r=>r.ticker==='T1'))
  }
  assert.ok(current.persistence?.periods['1d'].length>0)
})
test('前日か前々日の上位から外れた銘柄と境界の同率を除外する',()=>{
  const {today,prior,older}=fixture()
  prior.stocks.T0.returns['5d']=-1
  older.stocks.T2.returns['5d']=-1
  // T9 and T10 tie across the cutoff in the current session.
  today.stocks.T10.returns['5d']=today.stocks.T9.returns['5d']
  const rows=persistentLeaders(today,prior,older,dates).periods['5d']
  for(const t of ['T0','T2','T9','T10'])assert.ok(!rows.some(r=>r.ticker===t))
  assert.ok(rows.some(r=>r.ticker==='T3'))
})
test('個別の欠損・分割は除外し、価格連続性が90%未満なら判定しない',()=>{
  const {today,prior,older}=fixture()
  older.stocks.T0.price=1
  let result=persistentLeaders(today,prior,older,dates)
  assert.ok(result && !result.periods['1d'].some(r=>r.ticker==='T0'))
  delete prior.stocks.T2
  delete prior.stocks.T3
  assert.equal(persistentLeaders(today,prior,older,dates),null)
  assert.equal(persistentLeaders(today,prior,null,dates),null)
  assert.equal(persistentLeaders(today,prior,older,[dates[0],dates[1],dates[1]]),null)
})
test('同率が上位10位の境界をまたがなければ競技順位を表示する',()=>{
  const {today,prior,older}=fixture()
  for(const s of [today,prior,older])s.stocks.T1.returns['5d']=s.stocks.T0.returns['5d']
  today.stocks.T1.rvol=2
  const rows=persistentLeaders(today,prior,older,dates).periods['5d']
  assert.deepEqual(rows.find(r=>r.ticker==='T1').ranks,[1,1,1])
})
