import {test} from 'node:test'
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {checkerService,validRequest,readFundamentals} from '../server/checker.mjs'
import {checkerRequest} from '../src/checker.mjs'
import {checkerEndpoint} from '../api/checker.js'
import {endpoint} from '../api/market.js'

const id='a'.repeat(40),asOf='2026-12-31'
const daily=checkerRequest('ABC',id,'daily')
const weekly=checkerRequest('XYZ',id,'weekly',asOf)
const archive=async()=>JSON.stringify({schema:1,weeks:[{date:asOf,friday:'2027-01-01',
  selectionScope:'outside_daily',eligible:1,bulkComplete:true,benchmark:'SPY',spy21:1,
  rows:[{ticker:'XYZ',source:'directory',kind:'stock',name:'Sample',industry:'',first:asOf,
    state:'new',streak:1,stage2:null,reasons:['volume'],price:10,adv20:20000000,ret1m:1,ret3m:2,
    ret6m:null,spyDiff:0,rvol:3,sma200:null,high52Prior:null}]}]})
const deps={
  market:async()=>({current:{generation_id:id,trading_date:asOf,stocks:{ABC:{price:10},SMH:{price:20}},
    stage2:{rows:{ABC:{status:'ready',asOf,low52:5,high52:20}}}}}),
  collection:async()=>({status:200,body:{items:['XYZ']}}),archive,
  csv:async()=> 'Ticker,Price,ForwardPE,MarketCap\nABC,10,21.4,9000000000',
  reference:async()=>({earnings:{ABC:'2027-01-15'},companies:{ABC:{summary:' Example '},XYZ:{summary:'Other'}}}),
  drivers:async()=>JSON.stringify({ABC:[{theme:'Demand',impact:'Growth',extra:'hidden'}]})
}

test('銘柄の形式・表示元・週・世代・余計な入力を検証する',async()=>{
  const run=checkerService(deps)
  for(const input of [null,[],{...daily,extra:1},{...daily,context:'free'},{...weekly,snapshotDate:'2026-02-30'},
    {...daily,snapshotDate:asOf},{...daily,generation:'main'},{...daily,ticker:'../ABC'}]){
    assert.equal(validRequest(input),false)
    assert.equal((await run(input)).status,400)
  }
  assert.equal((await run({...daily,generation:'b'.repeat(40)})).status,409)
})

test('選択週と本人の登録を照合し、許可されない入力では詳細を読まない',async()=>{
  let reads=0
  const run=checkerService({...deps,reference:async()=>{reads++;return deps.reference()}})
  for(const req of [{...weekly,ticker:'ABC'},{...weekly,snapshotDate:'2026-12-24'},
    {...daily,ticker:'XYZ'},{...daily,context:'personal'}])
    assert.equal((await run(req)).status,404)
  assert.equal(reads,0)
  for(const req of [weekly,checkerRequest('XYZ',id,'personal')]){
    const {body}=await run(req)
    assert.equal(body.summary,'Other')
    assert.equal(body.range,null)
    assert.equal(body.snapshotDate,req.snapshotDate)
  }
})

test('選択した銘柄だけを返し、同じ世代の公開ファイル読み込みを共有する',async()=>{
  let reads=0
  const run=checkerService({...deps,csv:async key=>{reads++;assert.equal(key,id);return deps.csv()}})
  const [{body}]=await Promise.all([run(daily),run(daily)])
  assert.equal(reads,1)
  assert.deepEqual(body.range,[5,20])
  assert.equal(body.summary,'Example')
  assert.equal(body.earnings,'2027-01-15')
  assert.equal(body.forwardPE,21.4)
  assert.equal(body.cap,9000000000)
  assert.deepEqual(body.drivers,[{theme:'Demand',impact:'Growth'}])
  assert.ok(!JSON.stringify(body).includes('Other'))
  assert.equal((await run({...daily,ticker:'SMH'})).body.etf,true)
})

test('未取得の0・負の倍率・期限切れ・価格不一致を表示しない',async()=>{
  assert.throws(()=>readFundamentals('Ticker,Price,ForwardPE,MarketCap\nABC,10,1,2\nABC,10,2,3'))
  for(const row of ['ABC,10,-1,0','ABC,11,24,10000']){
    const run=checkerService({...deps,csv:async()=> 'Ticker,Price,ForwardPE,MarketCap\n'+row,
      reference:async()=>({earnings:{ABC:asOf},companies:{}})})
    const {body}=await run(daily)
    for(const key of ['cap','forwardPE','summary','earnings'])assert.equal(body[key],null)
  }
})

test('成長材料、財務の配信障害は他の項目を壊さず、一時失敗後に再取得できる',async()=>{
  let now=0
  const run=checkerService({...deps,clock:()=>now,csv:async()=>'',drivers:async()=>now?deps.drivers():'error'})
  const {body}=await run(daily)
  assert.deepEqual(body.issues,['drivers','daily'])
  assert.equal(body.summary,'Example')
  now=31000
  assert.equal((await run(daily)).body.drivers.length,1)
})

test('本人の同一OriginのPUTだけで取得。Previewや機能停止時は処理しない',async()=>{
  const host='momentum-master-self.vercel.app'
  const random=()=>randomBytes(32).toString('base64url')
  const env={VERCEL_ENV:'production',MM_DEVICE_CODE:random(),MM_SESSION_SECRET:random()}
  let calls=0
  const handler=checkerEndpoint(env,async input=>{calls++;return checkerService(deps)(input)})
  const headers={host,origin:'https://'+host,'content-type':'application/json'}
  async function send(fn=handler,req={}) {
    const res={headers:{},setHeader(k,v){this.headers[k]=v},end(s){this.body=JSON.parse(s)}}
    await fn({method:'PUT',url:'/api/checker',headers,body:daily,...req},res)
    assert.match(res.headers['Cache-Control'],/private, no-store/)
    return res
  }
  assert.equal((await send()).statusCode,401)
  const auth=await send(endpoint(env,async()=>({})),{url:'/api/market',method:'POST',body:{code:env.MM_DEVICE_CODE}})
  headers.cookie=auth.headers['Set-Cookie'].split(';')[0]
  for(const [req,status] of [[{method:'GET'},405],[{headers:{...headers,origin:'https://invalid.example'}},403],
    [{url:'/api/checker?ticker=ABC'},403],[{body:' '.repeat(520)},400],[{body:{...daily,context:'personal'}},404]])
    assert.equal((await send(handler,req)).statusCode,status)
  for(const override of [{VERCEL_ENV:'preview'},{MM_CHECKER:'disabled'}])
    assert.equal((await send(checkerEndpoint({...env,...override},()=>{calls++}))).statusCode,404)
  assert.equal(calls,0)
  assert.equal((await send()).statusCode,200)
  assert.equal(calls,1)
})

test('追加取得も選択週・本人の登録・個人銘柄設定を毎回照合する',async()=>{
  const calls=[]
  const lookup=async(t,scope)=>{calls.push([t,scope]);return {summary:'Additional'}}
  const run=checkerService({...deps,lookup})
  const personal=checkerRequest('XYZ',id,'personal')
  assert.equal((await run(weekly)).body.canProfile,true)
  assert.equal((await run(personal)).body.canProfile,false)
  assert.equal((await run(personal,true)).status,404)
  assert.equal((await run({...weekly,ticker:'ABC'},true)).status,404)
  assert.equal((await run({...daily,ticker:'SMH'})).body.canProfile,undefined)
  assert.deepEqual(calls,[])
  assert.equal((await run(weekly,true)).body.profile.summary,'Additional')
  const other=checkerService({...deps,lookup,privateQuotes:true})
  assert.equal((await other(personal,true)).status,200)
  assert.equal((await other({...personal,ticker:'ABC'},true)).status,404)
  assert.deepEqual(calls,[['XYZ','public:'+id],['XYZ','private:'+id]])
  const absent=checkerService({...deps,lookup:async()=>null})
  assert.equal((await absent(weekly,true)).status,503)
  assert.equal((await absent(daily)).body.forwardPE,21.4)
})

test('週次の一覧を一時共有しても、選択日・所属を都度確認し、取得失敗時は外部送信しない',async()=>{
  let reads=0,sent=0,now=0
  const run=checkerService({...deps,clock:()=>now,lookup:async()=>{sent++;return {summary:'Example'}},
    archive:async()=>{reads++;if(reads>1)throw Error('offline');return archive()}})
  assert.equal((await run(weekly)).status,200)
  assert.equal((await run(weekly,true)).status,200)
  assert.equal((await run({...weekly,snapshotDate:'2026-12-24'},true)).status,404)
  assert.equal(reads,1)
  now=61000
  assert.equal((await run(weekly,true)).status,503)
  assert.equal(reads,2)
  assert.equal(sent,1)
})

test('値動きは表示元・基準世代・選択週・本人設定を確認してから取得する',async()=>{
  const calls=[]
  const prices=async args=>{calls.push(args);return {price:10}}
  const personal=checkerRequest('XYZ',id,'personal')
  const run=checkerService({...deps,prices})
  for(const req of [personal,{...weekly,snapshotDate:'2026-12-24'},{...daily,ticker:'XYZ'}])
    assert.equal((await run(req,'prices')).status,404)
  assert.equal((await run({...daily,generation:'b'.repeat(40)},'prices')).status,409)
  assert.equal((await checkerService(deps)(daily,'prices')).status,404)
  await run(daily)
  assert.equal(calls.length,0)
  assert.equal((await run(weekly,'prices')).body.analysis.price,10)
  assert.equal((await run(daily,'prices')).body.analysis.price,10)
  await checkerService({...deps,prices,privateQuotes:true})(personal,'prices')
  assert.deepEqual(calls.map(r=>[r.ticker,r.date,r.scope,r.expected]),[
    ['XYZ',asOf,'public:'+id,null],['ABC',asOf,'public:'+id,10],['XYZ',asOf,'private:'+id,null]])
})
