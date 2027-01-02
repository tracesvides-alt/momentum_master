import {test} from 'node:test'
import assert from 'node:assert/strict'
import {createHash,randomBytes} from 'node:crypto'
import {download,makeReader} from '../server/source.mjs'
import {groups,periods} from '../src/market.mjs'
import {privateCollection} from '../server/collection.mjs'
import {favoritesEndpoint} from '../api/favorites.js'
import {endpoint} from '../api/market.js'

// All sources and credentials are synthetic. No test reaches an external service.
const now=Date.parse('2027-01-01T03:00:00Z')
const ids=['a','b','c'].map(s=>s.repeat(40))
const dates=['2026-12-31','2026-12-30','2026-12-29']
const fields=Object.keys(periods)
const hash=text=>createHash('sha256').update(text).digest('hex')
const key=()=>randomBytes(32).toString('base64url')

function fixture(){
  const revisions=['2027-01-01','2026-12-31','2026-12-30'].map((date,i)=>({
    sha:ids[i],commit:{committer:{date:date+'T01:00:05Z'}}
  }))
  const csv=i=>['Ticker,Price,RVOL,RSI,'+fields.join(','),
    ...Array.from({length:640},(_,n)=>['T'+n,101-i,2,'',...fields.map(()=>1)].join(','))].join('\n')
  let fault=()=>null
  const calls=[]
  async function fetcher(url,options){
    calls.push(url)
    assert.equal(options.redirect,'error')
    assert.ok(options.signal instanceof AbortSignal)
    if(url.startsWith('https://api.github.com/')){
      const bad=fault(-1,'history')
      return bad??Response.json(revisions)
    }
    const match=url.match(/\/([0-9a-f]{40})\/data\/([^/]+)$/)
    assert.ok(match,'Unexpected source URL')
    const i=ids.indexOf(match[1]),name=match[2]
    assert.ok(i>=0)
    const bad=fault(i,name)
    if(bad)return bad
    if(name==='last_updated.txt')return new Response(revisions[i].commit.committer.date.slice(0,10)+' 10:00:00')
    if(name==='indices_cache.json')return Response.json(Object.fromEntries(
      ['^GSPC','^NDX','^DJI','^RUT','BTC-USD','GC=F'].map(k=>
        [k,{name:k,price:101-i,error:false,returns:Object.fromEntries(fields.map(p=>[p,1]))}])))
    if(name==='momentum_cache.csv')return new Response(csv(i))
    if(name==='daily_signals_cache.json')return Response.json(Object.fromEntries(Object.keys(groups).map(k=>[k,[]])))
    if(name==='metadata_cache.json')return Response.json({T1:{name:'Example',industry:'Example'}})
    if(name==='market_regime.json')return Response.json({schema_version:1,trading_date:dates[i],
      csv_sha256:hash(csv(i)),status:'ready',vix:18,spy:110,sma50:100,sma200:90})
    if(name==='stage2_indicators.json'||name==='mobile_extension.json')return new Response(null,{status:404})
    throw Error('Unexpected source')
  }
  return {fetcher,calls,setFault:fn=>{fault=fn}}
}

function failure(kind){
  if(kind==='timeout')throw new DOMException('Synthetic timeout','TimeoutError')
  if(kind==='stream')return new Response(new ReadableStream({
    start(controller){controller.enqueue(new TextEncoder().encode('partial'));controller.error(Error('connection lost'))}
  }))
  if(kind==='oversize')return new Response('x',{headers:{'content-length':'1800001'}})
  return new Response(null,{status:kind==='rate'?429:503})
}

test('日次CSVの取得障害は完全な前世代に切り替え、世代を混在させない',async t=>{
  const network=t.mock.method(globalThis,'fetch',()=>{throw Error('Unexpected network')})
  for(const kind of ['rate','unavailable','timeout','stream','oversize']){
    const f=fixture()
    f.setFault((i,name)=>i===0 && name==='momentum_cache.csv'?failure(kind):null)
    const result=await download({fetcher:f.fetcher,now})
    assert.equal(result.failed,true,kind)
    assert.equal(result.current.generation_id,ids[1],kind)
    assert.equal(result.current.trading_date,dates[1],kind)
    assert.equal(result.current.stocks.T1.price,100,kind)
    assert.equal(result.current.regime.date,dates[1],kind)
    assert.equal(result.before.trading_date,dates[2],kind)
  }
  assert.equal(network.mock.callCount(),0)
})

test('全世代の取得に失敗した場合は不完全な一覧を返さない',async()=>{
  const f=fixture()
  f.setFault((i,name)=>name==='momentum_cache.csv'?failure('rate'):null)
  await assert.rejects(download({fetcher:f.fetcher,now}),/No complete generation/)
  f.setFault((i,name)=>name==='history'?failure('unavailable'):null)
  await assert.rejects(download({fetcher:f.fetcher,now}))
})

test('SPY・VIX入力の障害は相場判定を未判定にし、日次一覧を維持して再取得する',async()=>{
  const f=fixture()
  for(const kind of ['rate','timeout']){
    f.setFault((i,name)=>i===0 && name==='market_regime.json'?failure(kind):null)
    const degraded=await download({fetcher:f.fetcher,now})
    assert.equal(degraded.current.generation_id,ids[0])
    assert.equal(degraded.current.regime,null)
    assert.equal(degraded.current.regimeStatus,'invalid')
    assert.equal(degraded.retryIndicators,true)
    assert.equal(Object.keys(degraded.current.stocks).length,640)
    f.setFault(()=>null)
    const recovered=await download({fetcher:f.fetcher,now,known:degraded})
    assert.equal(recovered.current.regimeStatus,'ready')
    assert.equal(recovered.current.regime.key,'greed')
  }
  for(const reason of ['spy_unavailable','vix_unavailable']){
    const raw=await f.fetcher('https://raw.githubusercontent.com/repo/'+ids[0]+'/data/momentum_cache.csv',
      {redirect:'error',signal:AbortSignal.timeout(1000)})
    const csv=await raw.text()
    f.setFault((i,name)=>i===0 && name==='market_regime.json'?Response.json({
      schema_version:1,trading_date:dates[0],csv_sha256:hash(csv),status:'unavailable',reason
    }):null)
    const result=await download({fetcher:f.fetcher,now})
    assert.equal(result.current.regimeStatus,'unavailable')
    assert.equal(result.current.regime.reason,reason)
    assert.equal(result.failed,false)
    f.setFault(()=>null)
  }
})

test('取得停止時は直近の正常版を保持し、1分後に再試行して復旧する',async()=>{
  const f=fixture()
  let ms=now
  const reader=makeReader({clock:()=>ms,load:options=>download({...options,fetcher:f.fetcher})})
  const first=await reader()
  assert.equal(first.failed,false)
  f.setFault((i,name)=>name==='history'?failure('rate'):null)
  ms+=300001
  const [cached,also]=await Promise.all([reader(),reader()])
  assert.equal(cached.failed,true)
  assert.equal(cached.current.generation_id,first.current.generation_id)
  assert.deepEqual(also.current.rankings,first.current.rankings)
  const count=f.calls.length
  ms+=59999
  assert.equal((await reader()).failed,true)
  assert.equal(f.calls.length,count)
  f.setFault(()=>null)
  ms+=1
  const recovered=await reader()
  assert.equal(recovered.failed,false)
  assert.equal(recovered.current.generation_id,first.current.generation_id)
  const empty=makeReader({clock:()=>now,load:async()=>{throw Error('offline')}})
  await assert.rejects(empty(),/Source unavailable/)
})

test('取得元が古い世代に戻っても、表示中の正常版を上書きしない',async()=>{
  let ms=now,older=false
  const reader=makeReader({clock:()=>ms,load:async()=>({
    current:{generation_id:ids[older?1:0],generated_at:older?'2026-12-31T10:00:00+09:00':'2027-01-01T10:00:00+09:00',
      trading_date:older?dates[1]:dates[0]},before:{},failed:false
  })})
  await reader()
  older=true;ms+=300001
  const result=await reader()
  assert.equal(result.current.generation_id,ids[0])
  assert.equal(result.failed,true)
})

test('非公開保存の読み書き障害と応答消失で登録済みデータを失わない',async()=>{
  let contents=null,revision=0,writes=0,readFault=false,writeFault=false,loseResponse=false
  const request=privateCollection({key:key(),
    read:async(_path,options)=>{
      assert.equal(options.useCache,false)
      assert.equal(options.headers['accept-encoding'],'identity')
      assert.ok(options.abortSignal instanceof AbortSignal)
      if(readFault)throw Error('Synthetic storage outage')
      return contents===null?null:{statusCode:200,stream:new Response(contents).body,
        blob:{etag:'"'+revision+'"',size:contents.length}}
    },
    write:async(_path,value,options)=>{
      writes++
      if(writeFault)throw Error('Synthetic write outage')
      if(contents!==null)assert.equal(options.ifMatch,'"'+revision+'"')
      else assert.equal(options.allowOverwrite,false)
      contents=value;revision++
      if(loseResponse)throw Error('Response lost after commit')
    }
  })
  const add=(version,ticker)=>({version,op:'add',ticker})
  assert.equal((await request(add(0,'TESTA'))).status,200)
  const saved=contents
  assert.ok(!saved.includes('TESTA'))
  readFault=true
  await assert.rejects(request())
  await assert.rejects(request(add(1,'TESTB')))
  assert.equal(writes,1)
  readFault=false;writeFault=true
  await assert.rejects(request(add(1,'TESTB')),/Write not confirmed/)
  assert.equal(contents,saved)
  assert.deepEqual((await request()).body.items,['TESTA'])
  writeFault=false;loseResponse=true
  const committed=await request(add(1,'TESTB'))
  assert.equal(committed.status,200)
  assert.deepEqual(committed.body.items,['TESTA','TESTB'])
  assert.equal((await request(add(1,'TESTC'))).status,409)
  assert.deepEqual((await request()).body.items,['TESTA','TESTB'])
})

test('認証切れと保存先障害は秘密値を返さず、未認証で保存先を呼ばない',async()=>{
  const host='momentum-master-self.vercel.app'
  const env={VERCEL_ENV:'production',MM_DEVICE_CODE:key(),MM_SESSION_SECRET:key(),
    MM_FAVORITES_KEY:key(),BLOB_READ_WRITE_TOKEN:'synthetic'}
  let ms=now,calls=0
  async function invoke(handler,method,url,body,headers={}){
    const res={headers:{},setHeader(k,v){this.headers[k]=v},end(data){this.body=JSON.parse(data)}}
    await handler({method,url,body,headers:{host,origin:'https://'+host,'content-type':'application/json',...headers}},res)
    assert.match(res.headers['Cache-Control'],/no-store/)
    return res
  }
  const login=await invoke(endpoint(env,async()=>({}),()=>ms),'POST','/api/market',{code:env.MM_DEVICE_CODE})
  const cookie=login.headers['Set-Cookie'].split(';')[0]
  const favorites=favoritesEndpoint(env,async()=>{calls++;throw Error('sensitive backend details')},()=>ms)
  const failed=await invoke(favorites,'GET','/api/favorites',undefined,{cookie})
  assert.equal(failed.statusCode,503)
  assert.deepEqual(failed.body,{})
  ms=login.body.expires
  const expired=await invoke(favorites,'PUT','/api/favorites',{version:0,op:'add',ticker:'TESTA'},{cookie})
  assert.equal(expired.statusCode,401)
  assert.equal(calls,1)
})
