import {test} from 'node:test'
import assert from 'node:assert/strict'
import {current,before} from '../src/demo.mjs'
import {periods,ranking,signalList,groups,shortDate,percent} from '../src/market.mjs'

test('7期間の上位・下位それぞれでリストの順序を保つ', ()=>{
  assert.equal(Object.keys(periods).length,7)
  for (const p of Object.keys(periods)) for (const side of ['top','bottom']) {
    const list=ranking(current,before,p,side)
    assert.ok(list.length >= 10)
    assert.deepEqual(list.map(r=>r.ticker),current.rankings[p][side])
    assert.equal(new Set(list.map(r=>r.ticker)).size,list.length)
    for (const row of list) {
      assert.equal(row.change,current.stocks[row.ticker].returns[p])
      if (row.old) assert.equal(row.old,1+before.rankings[p][side].indexOf(row.ticker))
    }
  }
})
test('前日8位から1位は7位上昇。12位から2位は新たな上位10入り', ()=>{
  const [first,second] = ranking(current,before,'1d','top')
  assert.equal(first.delta,7)
  assert.equal(first.entered,false)
  assert.equal(second.delta,10)
  assert.equal(second.entered,true)
})
test('同日再実行、欠損、日付の飛び、形式違いは比較不可', ()=>{
  for (const prior of [undefined,current,{...before,trading_date:'2026-12-28'},{...before,schema_version:0}]) {
    const list=ranking(current,prior,'1d','top')
    assert.ok(list.every(r=>r.old===null && r.delta===null && r.entered===false))
  }
  const item=ranking(current,before,'1d','bottom')[0]
  assert.equal(item.delta,null)
  assert.equal(item.entered,false)
})
test('4分類のシグナルのうち反転候補だけを絞り込める', ()=>{
  assert.deepEqual(Object.keys(groups),Object.keys(current.signals))
  assert.equal(Object.keys(current.indices).length,6)
  assert.equal(signalList(current,'Buy_Reversal').length,12)
  assert.equal(signalList(current,'Buy_Reversal',true).length,10)
  assert.equal(signalList(current,'Sell',true).length,7)
})
test('日時と比率の表示にタイムゾーンやNaNが混ざらない', ()=>{
  assert.equal(shortDate(current.generated_at),'01/01')
  assert.equal(shortDate(current.trading_date),'12/31')
  assert.equal(percent(1.3),'+1.30%')
  assert.equal(percent(null),'―')
})
