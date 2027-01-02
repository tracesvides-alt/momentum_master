import {test} from 'node:test'
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {BlobPreconditionFailedError} from '@vercel/blob'
import {fresh,validState,applyChange,personalRows,backup,readBackup,suggestions,isTicker,limit} from '../src/favorites.mjs'
import * as demo from '../src/demo.mjs'
import {privateCollection} from '../server/collection.mjs'
import {endpoint} from '../api/market.js'
import {favoritesEndpoint} from '../api/favorites.js'

const add=(version,ticker)=>({version,op:'add',ticker})
const remove=(version,ticker)=>({version,op:'remove',ticker})
const restore=(version,source)=>({version,op:'restore',source})
const storageKey=randomBytes(32).toString('base64url')
const memory=()=>{
  let contents=null,id=0,writes=0
  const request=privateCollection({key:storageKey,
    async read(path,options) {
      assert.equal(path,'personal/mobile/favorites-v1.jwe')
      assert.equal(options.access,'private')
      assert.equal(options.useCache,false)
      assert.equal(options.headers['cache-control'],'no-cache')
      // Simulate a CDN which weakens the validator when compressing a large
      // representation, triggering a precondition failure on the next write.
      const etag=contents?.length>1024 && options.headers['accept-encoding']!=='identity'?'W/"v'+id+'"':'"v'+id+'"'
      return contents===null?null:{statusCode:200,stream:new Response(contents).body,blob:{etag,size:contents.length}}
    },
    async write(path,text,options) {
      assert.equal(path,'personal/mobile/favorites-v1.jwe')
      assert.equal(options.access,'private')
      assert.equal(options.addRandomSuffix,false)
      if(contents===null)assert.equal(options.allowOverwrite,false)
      if(contents!==null && options.ifMatch!=='"v'+id+'"')throw new BlobPreconditionFailedError()
      if(contents!==null)assert.equal(options.allowOverwrite,true)
      contents=text
      id++
      writes++
    }
  })
  return {request,writes:()=>writes,corrupt:()=>{contents='{}'}}
}

test('追加・削除と履歴の復元。重複で新しい世代を作らない',async()=>{
  const {request,writes}=memory()
  assert.deepEqual((await request()).body,fresh())
  assert.equal((await request(add(0,'AAA'))).status,200)
  assert.equal((await request(add(1,'AAA'))).body.version,1)
  assert.equal(writes(),1)
  await request(add(1,'BBB'))
  const next=await request(remove(2,'AAA'))
  assert.deepEqual(next.body.items,['BBB'])
  const saved=await request(restore(3,2))
  assert.deepEqual(saved.body.items,['AAA','BBB'])
  assert.deepEqual(saved.body.history[0].items,['BBB'])
  assert.ok(validState(saved.body))
  assert.equal((await request(restore(4,99))).status,400)
})

test('同時の初回作成および更新では後着の上書きを防ぐ',async()=>{
  const {request,writes}=memory()
  for(let n=0;n<2;n++){
    const states=await Promise.all([request(add(n,'ONE'+n)),request(add(n,'TWO'+n))])
    assert.deepEqual(states.map(x=>x.status).sort(),[200,409])
    assert.deepEqual(states[0].body,states[1].body)
    assert.equal(writes(),n+1)
  }
  assert.equal((await request(remove(1,'ONE0'))).status,409)
  assert.equal(writes(),2)
})

test('未収録、シグナルなし、複数シグナル、社名と記号を区別',()=>{
  const rows=personalRows(['AERX','LUMQ','WAVQ','MISSING'],demo)
  assert.deepEqual(rows[0].signals.map(x=>x.group),['Buy_Breakout'])
  assert.deepEqual(rows[1].signals.map(x=>x.group),['Buy_Breakout','Buy_Reentry'])
  assert.equal(rows[0].signals[0].reason,demo.current.signals.Buy_Breakout[0].Reason)
  assert.ok(rows[2].stock)
  assert.equal(rows[2].signals.length,0)
  assert.equal(rows[3].stock,null)
  assert.equal(rows[3].signals.length,0)
  assert.equal(suggestions('lumq',demo)[0],'LUMQ')
  assert.equal(suggestions('フォトニクス',demo)[0],'LUMQ')
  assert.ok(isTicker('ABC-A') && isTicker('ABC.B'))
})

test('試験リストと通知候補を4分類で全件照合し、外部送信をしない', t=>{
  const network=t.mock.method(globalThis,'fetch',()=>{throw Error('Unexpected network')})
  const items=['AERX','LUMQ','NXVR','VOLTQ','AXNX','HLIX','EMPTY']
  const messages=personalRows(items,demo).flatMap(r=>r.signals.map(s=>[r.ticker,s.group,s.reason]))
  const expected=Object.entries(demo.current.signals).flatMap(([k,signals])=>signals
    .filter(row=>items.includes(row.Ticker)).map(row=>[row.Ticker,k,row.Reason]))
  assert.deepEqual(messages.sort(),expected.sort())
  assert.equal(new Set(messages.map(row=>row[1])).size,4)
  assert.equal(network.mock.callCount(),0)
})

test('数量、余分な項目、不正なコード、過大件数、不正な復元形式を受理しない',()=>{
  for(const ticker of ['',' ',null,1,'abc','AAA/B','ABC\nDEF','1234','__proto__','../A','A'.repeat(25)])
    assert.equal(applyChange(fresh(),add(0,ticker)).status,400)
  assert.equal(applyChange(fresh(),{...add(0,'AAA'),quantity:1}).status,400)
  const items=Array.from({length:limit},(_,i)=>'S'+i)
  const state=applyChange(fresh(),{version:0,op:'import',items}).body
  assert.equal(applyChange(state,add(1,'MORE')).status,422)
  assert.deepEqual(readBackup(JSON.stringify(backup(items))),items)
  for(const x of [backup([...items,'MORE']),backup(['AAA','AAA']),backup(['a']),{items},null,{...backup(['ABC']),price:42}])
    assert.throws(()=>readBackup(JSON.stringify(x)))
})

test('直近10世代を保持し、破損した状態を空で上書きしない',async()=>{
  const {request,corrupt,writes}=memory()
  for(let i=0;i<13;i++)await request(add(i,'A'+i))
  const {body}=await request()
  assert.ok(validState(body))
  assert.equal(body.history.length,10)
  assert.equal(body.history.at(-1).version,3)
  corrupt()
  await assert.rejects(request(add(0,'TEST')))
  assert.equal(writes(),13)
})

test('大きな暗号化リストを100件まで連続登録し、上限と10世代履歴を確認する',async()=>{
  const {request,writes}=memory()
  const items=Array.from({length:limit},(_,i)=>'EXAMPLE'+String(i).padStart(3,'0')+'.TESTX')
  for(let i=0;i<items.length;i++){
    const response=await request(add(i,items[i]))
    assert.equal(response.status,200,'第'+(i+1)+'件')
    const reread=await request()
    assert.deepEqual(reread.body.items,items.slice(0,i+1))
    assert.equal(reread.body.version,i+1)
  }
  assert.equal((await request(add(limit,'EXTRA'))).status,422)
  assert.equal(writes(),limit)
  assert.equal((await request(remove(limit,items.at(-1)))).status,200)
  assert.equal((await request(add(limit+1,'NEW'))).status,200)
  const restored=await request(restore(limit+2,limit))
  assert.deepEqual(restored.body.items,items)
  assert.deepEqual((await request()).body,restored.body)
  assert.equal(restored.body.history.length,10)
})

test('保存先の条件一致失敗を変更のない競合と誤表示しない',async()=>{
  let content,writes=0,fail=false
  const request=privateCollection({key:storageKey,
    read:async()=>content?{statusCode:200,stream:new Response(content).body,blob:{etag:'"v1"',size:content.length}}:null,
    write:async(path,text)=>{
      if(fail)throw new BlobPreconditionFailedError()
      content=text;writes++
    }})
  assert.equal((await request(add(0,'AAA'))).status,200)
  const before=(await request()).body
  fail=true
  await assert.rejects(request(add(1,'BBB')),/Write not confirmed/)
  assert.deepEqual((await request()).body,before)
  assert.equal(writes,1)
  fail=false
  assert.equal((await request(add(1,'BBB'))).status,200)
})

test('応答を受け取れない場合の再試行でリストを壊さない',async()=>{
  let state=null
  const request=privateCollection({key:storageKey,
    read:async()=>state?{statusCode:200,stream:new Response(state).body,blob:{etag:'v1',size:state.length}}:null,
    write:async(path,text)=>{state=text;throw Error('response lost')}
  })
  const out=await request(add(0,'A'))
  assert.ok(!state.includes('items'))
  assert.ok(!state.startsWith('{'))
  assert.equal(out.status,200)
  assert.deepEqual(out.body.items,['A'])
  assert.equal((await request(add(0,'A'))).status,409)
  assert.deepEqual((await request()).body.items,['A'])
})

const host='momentum-master-self.vercel.app'
const code=randomBytes(32).toString('base64url')
const env={VERCEL_ENV:'production',MM_DEVICE_CODE:code,MM_SESSION_SECRET:randomBytes(32).toString('base64url'),
  BLOB_READ_WRITE_TOKEN:'test-only',MM_FAVORITES_KEY:storageKey}

async function invoke(handler,{method='GET',body,headers={},url='/api/favorites'}={}) {
  const res={headers:{},setHeader(k,v){this.headers[k]=v},end(content){this.body=JSON.parse(content)}}
  await handler({headers:{origin:'https://'+host,host,'content-type':'application/json',...headers},method,url,body},res)
  assert.match(res.headers['Cache-Control'],/no-store/)
  assert.ok(!JSON.stringify(res.body).includes(code))
  return res
}

test('未認証、異なるオリジン、試験環境、未接続時は保存先に触れない',async()=>{
  const store=memory()
  let calls=0
  const handler=(config={})=>favoritesEndpoint({...env,...config},cmd=>{calls++;return store.request(cmd)})
  const auth=await invoke(endpoint(env,()=>{}),{method:'POST',url:'/api/market',body:{code}})
  const cookie=auth.headers['Set-Cookie'].split(';')[0]
  const update={method:'PUT',body:add(0,'A'),headers:{cookie}}
  assert.equal((await invoke(handler())).statusCode,401)
  assert.equal((await invoke(handler(),{...update,headers:{}})).statusCode,401)
  assert.equal((await invoke(handler(),{...update,headers:{cookie,origin:undefined}})).statusCode,403)
  assert.equal((await invoke(handler(),{...update,headers:{cookie,origin:'https://other.invalid'}})).statusCode,403)
  assert.equal((await invoke(handler(),{...update,headers:{cookie,'content-type':'text/plain'}})).statusCode,415)
  assert.equal((await invoke(handler(),{...update,headers:{cookie,'content-length':'5000'}})).statusCode,413)
  assert.equal((await invoke(handler(),{...update,url:'/api/favorites?user=2'})).statusCode,403)
  assert.equal((await invoke(handler({VERCEL_ENV:'preview'}),update)).statusCode,404)
  assert.equal((await invoke(handler({MM_FAVORITES_KEY:''}),update)).statusCode,503)
  assert.equal((await invoke(handler({BLOB_READ_WRITE_TOKEN:''}),update)).statusCode,503)
  assert.equal(calls,0)
  assert.equal((await invoke(handler(),update)).statusCode,200)
  assert.equal((await invoke(handler(),update)).statusCode,409)
  const saved=await invoke(handler(),{headers:{cookie}})
  assert.deepEqual(saved.body.items,['A'])
  assert.equal(store.writes(),1)
})

test('本番外には復号鍵を渡さず、鍵の不一致を空リストとして保存しない',async()=>{
  let content,writes=0
  const fake={read:async()=>content?{statusCode:200,stream:new Response(content).body,blob:{etag:'rev',size:content.length}}:null,
    write:async(path,text)=>{content=text;writes++}}
  const primary=privateCollection({...fake,key:storageKey})
  const other=privateCollection({...fake,key:randomBytes(32).toString('base64url')})
  const t='HIDDENTEST'
  await primary(add(0,t))
  assert.ok(!content.includes(t) && !content.includes(storageKey))
  await assert.rejects(other(add(0,'OTHER')))
  assert.deepEqual((await primary()).body.items,[t])
  assert.equal(writes,1)
})
