import {test} from 'node:test'
import assert from 'node:assert/strict'
import {profileReader,normalizeProfile} from '../server/profile.mjs'
import {withProfile} from '../src/checker.mjs'

const now=Date.parse('2027-01-02T12:00:00Z')
const stock={price:{symbol:'ABC',currency:'USD',quoteType:'EQUITY',marketCap:1200000},
  assetProfile:{longBusinessSummary:'Example',sector:'Materials',industry:'Chemicals',companyOfficers:['omit']},
  summaryDetail:{trailingPE:34,forwardPE:19,dividendYield:0.0125},
  defaultKeyStatistics:{priceToBook:2.1},
  calendarEvents:{earnings:{earningsDate:[new Date('2026-12-12'),new Date('2027-02-03T01:00:00Z')]}}}

test('外部の会社情報を必要列に限定し、利回りの単位と決算の米国日付を検証する',()=>{
  const profile=normalizeProfile('ABC',stock,now)
  assert.equal(profile.earnings,'2027-02-02')
  assert.equal(profile.dividendPct,1.25)
  assert.equal(profile.pbr,2.1)
  assert.equal(profile.trailingPE,34)
  assert.ok(!JSON.stringify(profile).includes('omit'))
  const base={cap:150,summary:'Stored',drivers:[],forwardPE:null}
  const merged=withProfile(base,profile)
  assert.equal(merged.cap,150)
  assert.equal(merged.forwardPE,19)
  assert.equal(merged.summary,'Stored')
  assert.deepEqual(merged.added,['予想PER','次回決算候補'])
  assert.equal(withProfile({...base,summary:null},profile).summary,'Example')
})

test('別銘柄・外貨は採用せず、ETF、赤字、ゼロ配当、欠損を区別する',()=>{
  for(const change of [{symbol:'DEF'},{currency:'JPY'},{quoteType:'FUTURE'}])
    assert.throws(()=>normalizeProfile('ABC',{...stock,price:{...stock.price,...change}},now))
  const etf=normalizeProfile('ABC',{price:{...stock.price,quoteType:'ETF'}},now)
  assert.equal(etf.etf,true)
  assert.equal(etf.trailingPE,undefined)
  const missing=normalizeProfile('ABC',{price:stock.price},now)
  assert.equal(missing.dividendPct,null)
  assert.equal(missing.summary,null)
  const result=normalizeProfile('ABC',{...stock,summaryDetail:{trailingPE:-1,dividendYield:0}},now)
  assert.equal(result.trailingPE,null)
  assert.equal(result.dividendPct,0)
})

test('同じ表示元の連打をまとめ、個人・公開・異なる世代を分離し、期限後に再取得する',async()=>{
  let count=0,t=now
  const read=profileReader({load:async()=>{count++;return stock},clock:()=>t})
  await Promise.all([read('ABC','public:a'),read('ABC','public:a')])
  await read('ABC','public:a')
  assert.equal(count,1)
  await read('ABC','private:a')
  await read('ABC','public:b')
  t+=901000
  await read('ABC','public:b')
  assert.equal(count,4)
})

test('外部障害、タイムアウト時には中断して短い待機後に復旧する',async()=>{
  let calls=0,t=now,aborted=false
  const read=profileReader({timeout:15,clock:()=>t,load:async(_,signal)=>{
    calls++
    if(calls===1)return new Promise(resolve=>signal.addEventListener('abort',()=>{aborted=true;resolve(null)}))
    if(calls===2)throw Error('offline')
    return stock
  }})
  assert.equal(await read('ABC','public'),null)
  assert.equal(aborted,true)
  assert.equal(await read('ABC','public'),null)
  assert.equal(calls,1)
  t+=16000
  assert.equal(await read('ABC','public'),null)
  t+=16000
  assert.equal((await read('ABC','public')).summary,'Example')
})
