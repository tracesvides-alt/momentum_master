import {test} from 'node:test'
import {randomBytes} from 'node:crypto'
import assert from 'node:assert/strict'
import {endpoint} from '../api/market.js'

const random=()=>randomBytes(32).toString('base64url')
const code=random(),secret=random()
const env={VERCEL_ENV:'production',MM_DEVICE_CODE:code,MM_SESSION_SECRET:secret}
const host='momentum-master-self.vercel.app'

async function request(handler,{method='GET',headers={},body,url='/api/market'}={}) {
  const out={headers:{},setHeader(k,v){this.headers[k]=v},end(s){this.body=JSON.parse(s)}}
  await handler({method,url,headers:{host,origin:'https://'+host,'content-type':'application/json',...headers},body},out)
  assert.match(out.headers['Cache-Control'],/private, no-store/)
  assert.equal(out.headers['CDN-Cache-Control'],'no-store')
  for(const key of [code,secret])assert.ok(!JSON.stringify(out).includes(key))
  return out
}

test('試験環境、設定不備、別のホスト、未認証では取得処理を呼ばない',async()=>{
  let reads=0
  const make=opts=>endpoint({...env,...opts},async()=>++reads)
  const login={method:'POST',body:{code}}
  for(const override of [{VERCEL_ENV:'preview'},{VERCEL_ENV:''},{MM_SESSION_SECRET:''},{MM_DEVICE_CODE:undefined}]){
    assert.equal((await request(make(override),login)).statusCode,404)
    assert.equal((await request(make(override))).statusCode,404)
  }
  const handler=make({})
  assert.equal((await request(handler)).statusCode,401)
  assert.equal((await request(handler,{...login,headers:{host:'alternate.invalid'}})).statusCode,404)
  assert.equal((await request(handler,{...login,headers:{origin:'https://foreign.invalid'}})).statusCode,403)
  assert.equal((await request(handler,{...login,headers:{origin:undefined}})).statusCode,403)
  assert.equal((await request(handler,{...login,headers:{'content-type':'text/plain'}})).statusCode,400)
  assert.equal((await request(handler,{...login,body:{code:random()}})).statusCode,401)
  assert.equal((await request(handler,{url:'/api/market?code=test'})).statusCode,403)
  assert.equal((await request(handler,{method:'PUT'})).statusCode,405)
  assert.equal(reads,0)
})

test('本人のセッションのみ配信し、有効期限・鍵交換・ログアウトを処理する',async()=>{
  let now=Date.parse('2027-01-01T00:00:00Z'),reads=0
  const make=overrides=>endpoint({...env,...overrides},async()=>({reads:++reads}),()=>now)
  const handler=make({})
  const signed=await request(handler,{method:'POST',body:{code}})
  const header=signed.headers['Set-Cookie']
  assert.equal(signed.statusCode,200)
  assert.match(header,/^__Host-mm=/)
  assert.match(header,/HttpOnly; Secure; SameSite=Strict/)
  assert.ok(!header.includes('Domain='))
  const cookie=header.split(';')[0],get={headers:{cookie}}
  assert.equal((await request(handler,get)).body.reads,1)
  assert.equal((await request(handler,{headers:{cookie,'sec-fetch-site':'cross-site'}})).statusCode,403)
  assert.equal((await request(make({MM_DEVICE_CODE:random()}),get)).statusCode,401)
  assert.equal((await request(make({MM_SESSION_SECRET:random()}),get)).statusCode,401)
  const bye=await request(handler,{...get,method:'DELETE'})
  assert.match(bye.headers['Set-Cookie'],/Max-Age=0/)
  now=signed.body.expires
  assert.equal((await request(handler,get)).statusCode,401)
  assert.equal(reads,1)
})

test('データ元のエラーや詳細は外へ返さない',async()=>{
  const handler=endpoint(env,()=>{throw Error('private error')})
  const signed=await request(handler,{method:'POST',body:{code}})
  const result=await request(handler,{headers:{cookie:signed.headers['Set-Cookie'].split(';')[0]}})
  assert.equal(result.statusCode,503)
  assert.deepEqual(result.body,{})
})

test('週次履歴は本人が開いたときだけ読み、異常時も通常の集計は返す',async()=>{
  const id='a'.repeat(40), current={generation_id:id,trading_date:'2026-12-31'}
  let reads=0
  const handler=endpoint(env,async()=>({current}),Date.now,async key=>{
    assert.equal(key,id)
    return ++reads===1?null:'{}'
  })
  const headers={'x-mm-view':'weekly'}
  assert.equal((await request(handler,{headers})).statusCode,401)
  const login=await request(handler,{method:'POST',body:{code}})
  const cookie=login.headers['Set-Cookie'].split(';')[0]
  assert.deepEqual((await request(handler,{headers:{cookie}})).body.current,current)
  assert.equal(reads,0)
  headers.cookie=cookie
  assert.deepEqual((await request(handler,{headers})).body,{generation:id,status:'pending',weeks:[]})
  assert.equal((await request(handler,{headers})).statusCode,503)
  assert.deepEqual((await request(handler,{headers:{cookie}})).body.current,current)
})
