import {test} from 'node:test'
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {quote} from '../server/quote.mjs'
import {previous} from '../server/sessions.mjs'
import {analysisService} from '../server/analysis.mjs'
import {analysisEndpoint} from '../api/analysis.js'
import {endpoint} from '../api/market.js'

const date='2026-12-31'
const key=()=>randomBytes(32).toString('base64url')
function series(n){
  const days=[date]
  while(days.length<n)days.unshift(previous(days[0]))
  const close=days.map((_,i)=>100+i%8)
  return {meta:{symbol:'TEST',instrumentType:'EQUITY',currency:'USD',exchangeTimezoneName:'America/New_York'},
    timestamp:days.map(d=>Date.parse(d)/1000+54000),
    indicators:{quote:[{open:close,high:close,low:close,close,volume:close}],adjclose:[{adjclose:close}]}}
}
const analyze=x=>quote('TEST',date,async()=>Response.json({chart:{result:[x]}}))

test('1日・54日・55日・200日。欠損をゼロやシグナルなしにしない',async()=>{
  const first=await analyze(series(1))
  assert.equal(first.change,null)
  assert.equal(first.ma20,null)
  assert.equal((await analyze(series(54))).status,'short')
  const result=await analyze(series(55))
  assert.equal(result.status,'ready')
  assert.equal(result.ma200,null)
  assert.equal(result.returns['5d'],(106/102-1)*100)
  assert.equal(result.returns['1y'],null)
  assert.ok(Number.isFinite(result.rsi) && Number.isFinite(result.rvol))
  assert.equal((await analyze(series(200))).ma200,103.5)
  const bad=series(60)
  bad.indicators.quote[0].close[0]=null
  await assert.rejects(analyze(bad))
  const stale=series(60)
  stale.timestamp.pop()
  await assert.rejects(analyze(stale))
  const wrong=series(60)
  wrong.meta.symbol='OTHER'
  await assert.rejects(analyze(wrong))
  await assert.rejects(quote('TEST',date,async()=>new Response(null,{status:429})))
  assert.equal((await quote('TEST',date,async()=>Response.json({chart:{error:{code:'Not Found'}}},{status:404}))).status,'invalid')
})

function mock(items){
  let data,version=1,now=0,writes=0
  const seen=[]
  const run=analysisService({key:key(),market:async()=>({current:{trading_date:date,stocks:{INCLUDED:{}}}}),
    collection:async()=>({body:{version,items}}),clock:()=>now,
    read:async()=>data?{statusCode:200,blob:{size:data.length,etag:String(writes)},stream:new Response(data).body}:null,
    write:async(path,text,opts)=>{
      assert.equal(opts.access,'private')
      assert.equal(opts.ifMatch,data?String(writes):undefined)
      assert.equal(path,'personal/mobile/analysis-v1.jwe')
      assert.ok(!text.includes('EXCLUDED'))
      writes++
      data=text
    },
    lookup:async t=>{
      seen.push(t)
      if(t==='FAILED')throw Error('provider')
      if(t==='CONCURRENT')version++
      return {status:'ready',price:8,returns:{'1d':1},previousChange:0}
    }})
  return {run,seen,writes:()=>writes,advance:()=>{now+=300001}}
}
test('収録済みを除き、部分障害を隔離。暗号化キャッシュ、再試行、削除を確認',async()=>{
  const items=['INCLUDED','EXCLUDED','FAILED']
  const a=mock(items)
  const result=await a.run(false)
  assert.deepEqual(a.seen,['EXCLUDED','FAILED'])
  assert.equal(result.items.EXCLUDED.price,8)
  assert.equal(result.items.FAILED.status,'failed')
  await a.run(true)
  assert.equal(a.writes(),1)
  a.advance()
  items.splice(1,1)
  const refreshed=await a.run(true)
  assert.deepEqual(Object.keys(refreshed.items),['INCLUDED','FAILED'])
  assert.equal(refreshed.items.INCLUDED.source,'daily')
  assert.equal(refreshed.items.FAILED.source,'personal')
  assert.deepEqual(a.seen,['EXCLUDED','FAILED','FAILED'])
  assert.equal(a.writes(),2)
  const b=mock(['CONCURRENT'])
  await assert.rejects(b.run(false))
  assert.equal(b.writes(),0)
})
test('100件まで分割、同時要求を集約し日次で残りを処理',async()=>{
  const a=mock(Array.from({length:100},(_,i)=>'X'+i))
  const [first]=await Promise.all([a.run(false),a.run(false)])
  assert.equal(first.pending,96)
  assert.equal(a.seen.length,4)
  assert.equal((await a.run(true)).pending,0)
  assert.equal(a.seen.length,100)
})
test('本人認証と定期実行の分離。定期実行は銘柄情報を返さない',async()=>{
  const env={VERCEL_ENV:'production',MM_DEVICE_CODE:key(),MM_SESSION_SECRET:key(),MM_FAVORITES_KEY:key(),
    BLOB_READ_WRITE_TOKEN:'mock',CRON_SECRET:key(),MM_PRIVATE_QUOTES:'enabled'}
  const host='momentum-master-self.vercel.app'
  const calls=[]
  const handle=analysisEndpoint(env,async cron=>{calls.push(cron);return {items:{EXCLUDED:{status:'ready'}}}})
  async function request(method,headers={},fn=handle){
    const res={setHeader(k,v){this[k]=v},end(data){this.body=data}}
    await fn({method,headers:{host,origin:'https://'+host,'content-type':'application/json',...headers},
      url:'/api/analysis',body:{code:env.MM_DEVICE_CODE}},res)
    return res
  }
  assert.equal((await request('GET')).statusCode,404)
  assert.equal((await request('PUT')).statusCode,401)
  const cookie=(await request('POST',{},endpoint(env,async()=>({}))))['Set-Cookie'].split(';')[0]
  assert.equal((await request('PUT',{cookie})).statusCode,200)
  const auth={authorization:'Bearer '+env.CRON_SECRET}
  const cron=await request('GET',auth)
  assert.equal(cron.statusCode,204)
  assert.equal(cron.body,undefined)
  delete env.MM_PRIVATE_QUOTES
  assert.equal((await request('GET',auth)).statusCode,404)
  assert.ok(JSON.parse((await request('PUT',{cookie})).body).disabled)
  assert.deepEqual(calls,[false,true])
})

import {referenceRank} from '../src/market.mjs'
test('参考順位は同率と前営業日不足を区別する',()=>{
  const current={previous_trading_date:'2026-12-30',stocks:{A:{returns:{'1d':3}},B:{returns:{'1d':1}}}}
  const before={trading_date:'2026-12-30',changes:{A:2,B:1}}
  assert.deepEqual(referenceRank({returns:{'1d':2},previousChange:3},current,before),{rank:2,old:1,delta:-1})
  assert.deepEqual(referenceRank({returns:{'1d':2}},current,null),{rank:2,old:null,delta:null})
  assert.equal(referenceRank({returns:{'1d':3}},current,before),null)
  assert.equal(referenceRank({returns:{'1d':null}},current,before),null)
})

test('画面を開かなくても登録全件を日次保存し、世代更新と削除に追従する',async()=>{
  const items=['PUBLIC','PRIVATE']
  let generation=1,stored=null,etag=0
  const requests=[]
  const run=analysisService({key:key(),collection:async()=>({body:{version:1,items}}),
    market:async()=>({current:{trading_date:date,generation_id:String(generation),
      stocks:{PUBLIC:{price:100+generation,returns:{'1d':generation}}},
      signals:{Buy_Breakout:[{Ticker:'PUBLIC',Reason:'高値圏'}]}},company:{PUBLIC:{name:'Public'}}}),
    reference:async()=>({}),lookup:async(t)=>{requests.push(t);return {status:'ready',price:10+generation,returns:{'1d':1}}},
    read:async()=>stored?{statusCode:200,blob:{size:stored.length,etag:String(etag)},stream:new Response(stored).body}:null,
    write:async(_,body,opts)=>{assert.equal(opts.access,'private');stored=body;etag++}})
  const first=await run(true)
  assert.equal(first.items.PUBLIC.source,'daily')
  assert.equal(first.items.PUBLIC.signals[0].reason,'高値圏')
  assert.equal(first.items.PRIVATE.source,'personal')
  assert.deepEqual(requests,['PRIVATE'])
  generation++
  const next=await run(true)
  assert.equal(next.items.PUBLIC.price,102)
  assert.equal(next.items.PRIVATE.price,12)
  assert.deepEqual(requests,['PRIVATE','PRIVATE'])
  items.pop()
  assert.deepEqual(Object.keys((await run(true)).items),['PUBLIC'])
})

test('日次データが遅延・失敗している場合は定期集計を成功扱いしない',async()=>{
  for(const flag of ['late','failed']){
    let writes=0
    const run=analysisService({key:key(),collection:async()=>({body:{version:1,items:[]}}),
      market:async()=>({current:{trading_date:date,stocks:{}},[flag]:true}),
      write:async()=>{writes++}})
    await assert.rejects(run(true),/Daily source not ready/)
    assert.equal(writes,0)
  }
})
