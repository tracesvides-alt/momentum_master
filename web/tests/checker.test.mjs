import {test} from 'node:test'
import assert from 'node:assert/strict'
import {checkerRequest,matchesChecker,sampleCheck} from '../src/checker.mjs'
import {current} from '../src/demo.mjs'

test('個別チェックは選択銘柄・世代・週と日次基準日を区別する',()=>{
  const request=checkerRequest('LUMQ','a','weekly','2026-12-24')
  const sample=sampleCheck(request,current)
  assert.equal(sample.drivers.length,2)
  assert.ok(matchesChecker(sample,request,current.trading_date))
  for(const change of [{ticker:'AERX'},{generation:'b'},{snapshotDate:null},{context:'daily'},
    {schema:2},{drivers:null},{asOf:request.snapshotDate}])
    assert.equal(matchesChecker({...sample,...change},request,current.trading_date),false)
})

test('サンプル未収録の銘柄に架空の業績・成長材料を割り当てない',()=>{
  const data=sampleCheck(checkerRequest('FOO',null,'personal'),current)
  assert.equal(data.summary,null)
  assert.equal(data.range,null)
  assert.deepEqual(data.drivers,[])
})
