import {test} from 'node:test'
import assert from 'node:assert/strict'
import {parseDirectory,reconcile,refreshListings,loadListings} from '../server/listings.mjs'
import {listingsEndpoint} from '../api/listings.js'

const jan=Date.parse('2027-01-02T08:00:00Z')
const feb=Date.parse('2027-02-02T08:00:00Z')
const mar=Date.parse('2027-03-02T08:00:00Z')
const header='Nasdaq Traded|Symbol|Security Name|Listing Exchange|Market Category|ETF|Round Lot Size|Test Issue|Financial Status|CQS Symbol|NASDAQ Symbol|NextShares'
const row=(symbol,name='Example Common Stock',exchange='Q',etf='N',test='N')=>
  ['Y',symbol,name,exchange,' ',etf,100,test,'','',symbol,'N'].join('|')
const raw=(rows,d='12312026')=>[header,...rows,'File Creation Time: '+d+'18:02|||||'].join('\r\n')
const bulk=(n=8000)=>Array.from({length:n},(_,i)=>row('T'+i,'Test '+i+' Common Stock',
  i<4000?'Q':'N',i>=6500?'Y':'N'))
function memory(){
  let body,version=0
  return {
    async read(path,opts){
      assert.equal(path,'market/us/listings-v1.json.gz')
      assert.equal(opts.access,'private')
      return body?{statusCode:200,stream:new Response(body).body,blob:{size:body.length,etag:'v'+version}}:null
    },
    async write(path,value,opts){
      assert.equal(path,'market/us/listings-v1.json.gz')
      assert.equal(opts.access,'private')
      assert.equal(opts.allowOverwrite,!!version)
      if(version)assert.equal(opts.ifMatch,'v'+version)
      body=value
      version++
    },
    version:()=>version
  }
}
test('銘柄区分、クラス株、テスト銘柄、重複を区別する',()=>{
  const input=[row('AAA'),row('AAA'),row('BRK.B'),row('TEST','Test','N','N','Y'),
    row('FUND','ETF','P','Y'),row('X.W','Example Warrants'),row('X.U','Units including Ordinary Shares'),
    row('ADR','American Depositary Shares'),row('ABC','Example Inc.'),row('P$A','Preferred Stock')]
  const {rows,sourceDate}=parseDirectory(raw(input),jan)
  assert.equal(sourceDate,'2026-12-31')
  assert.equal(Object.keys(rows).length,8)
  assert.equal(rows['BRK-B'].symbol,'BRK.B')
  assert.equal(rows.TEST,undefined)
  assert.equal(rows.FUND.type,'etf')
  assert.equal(rows.ADR.type,'adr')
  assert.equal(rows.AAA.type,'stock')
  for(const t of ['P$A','X-W','X-U','ABC'])assert.equal(rows[t].quote,false)
  assert.throws(()=>parseDirectory(raw([...input,row('BRK-B')]),jan),/duplicate/)
})
test('破損・古い日付・未来日・異常な列・不明なフラグを拒否',()=>{
  const good=raw([row('AAA')])
  for(const bad of [good.replace('ETF','ET'),good.split('File Creation')[0],
    good.replace('12312026','12202026'),good.replace('12312026','01032027'),
    good.replace('|100|','|'),good.replace('|100|N','|100|?')]){
    assert.throws(()=>parseDirectory(bad,jan))
  }
})
test('初回全件を新規にせず、欠落・復帰・廃止候補と名称変更を分ける',()=>{
  const a=reconcile(null,parseDirectory(raw([row('OLD'),row('KEEP','Keep Common Stock'),
    row('GONE','Gone Common Stock'),row('BACK','Back Common Stock')]),jan),jan)
  assert.deepEqual(a.changes.added,[])
  const b=reconcile(a,parseDirectory(raw([row('NEW'),row('KEEP','New name Common Stock')],'02012027'),feb),feb)
  assert.deepEqual(b.changes.added,['NEW'])
  assert.deepEqual(b.changes.changed,['KEEP'])
  assert.deepEqual(b.changes.symbolCandidates,[{from:'OLD',to:'NEW'}])
  assert.deepEqual(b.changes.possiblyDelisted,[])
  const c=reconcile(b,parseDirectory(raw([row('NEW'),row('KEEP'),row('BACK','Back Common Stock')],'03012027'),mar),mar)
  assert.deepEqual(c.changes.restored,['BACK'])
  assert.equal(c.rows.BACK.firstSeen,'2026-12-31')
  assert.ok(c.changes.possiblyDelisted.includes('GONE'))
  assert.throws(()=>reconcile(b,a,feb))
})
test('同一発行体の複数クラスを自動で紐づけない',()=>{
  const a=reconcile(null,parseDirectory(raw([row('A'),row('B')]),jan),jan)
  const b=reconcile(a,parseDirectory(raw([row('C'),row('B')],'02012027'),feb),feb)
  assert.deepEqual(b.changes.symbolCandidates,[])
})
test('月内再実行では外部取得も書込も行わず、翌月はETag付きで更新',async()=>{
  const store=memory()
  const fetcher=async url=>{
    assert.equal(url,'https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt')
    return new Response(raw(bulk()))
  }
  const first=await refreshListings({...store,now:jan,fetcher,contact:''})
  assert.equal(first.counts.total,8000)
  const again=await refreshListings({...store,now:jan+86400000,fetcher:()=>assert.fail()})
  assert.equal(again.updated,false)
  assert.equal(store.version(),1)
  await refreshListings({...store,now:feb,fetcher:async()=>new Response(raw(bulk(),'02012027')),contact:''})
  assert.equal(store.version(),2)
  assert.equal((await loadListings(store.read)).data.month,'2027-02')
})
test('取得障害・件数急減・構成の急変・競合時は正常な前版を保持',async()=>{
  const store=memory()
  await refreshListings({...store,now:jan,fetcher:async()=>new Response(raw(bulk())),contact:''})
  const changed=bulk().map(s=>s.replace('Y|T','Y|X'))
  for(const fetcher of [async()=>new Response(null,{status:503}),async()=>new Response('invalid'),
    async()=>new Response(raw(bulk(7000),'02012027')),async()=>new Response(raw(changed,'02012027')),
    async()=>new Response('a',{headers:{'content-length':'9900000'}})]){
    await assert.rejects(refreshListings({...store,now:feb,fetcher}))
  }
  await assert.rejects(refreshListings({...store,now:feb,fetcher:async()=>new Response(raw(bulk(),'02012027')),
    write:async()=>{throw Error('conflict')}}),/conflict/)
  assert.equal(store.version(),1)
  assert.equal((await loadListings(store.read)).data.month,'2027-01')
})
test('SECは連絡先設定時のみ照合し、取得失敗は主データから隔離',async()=>{
  const store=memory()
  const contact='test@example.invalid'
  const fetcher=async(url,opts)=>{
    if(url.startsWith('https://www.sec.gov/')){
      assert.ok(opts.headers['user-agent'].includes(contact))
      return Response.json({fields:['cik','name','ticker','exchange'],data:[[123,'Test','T0','Nasdaq']]})
    }
    assert.ok(!opts.headers['user-agent'].includes(contact))
    return new Response(raw(bulk()))
  }
  await refreshListings({...store,contact,now:jan,fetcher})
  assert.equal((await loadListings(store.read)).data.rows.T0.cik,123)
  const result=await refreshListings({...store,contact,now:feb,fetcher:async url=>
    url.includes('sec.gov')?new Response(null,{status:403}):new Response(raw(bulk(),'02012027'))})
  assert.equal(result.supplement,'unavailable')
  assert.equal((await loadListings(store.read)).data.rows.T0.cik,123)
})
test('本番Cron専用。未認証・別ホスト・クエリ・Previewで書込も内部データ送信もしない',async()=>{
  const env={VERCEL_ENV:'production',CRON_SECRET:'x'.repeat(40),BLOB_READ_WRITE_TOKEN:'test'}
  let calls=0
  async function check(patch={},settings=env){
    const res={setHeader(){},end(body){assert.equal(body,undefined)}}
    const headers={host:'momentum-master-self.vercel.app',authorization:'Bearer '+env.CRON_SECRET}
    await listingsEndpoint(settings,async()=>{calls++;return {updated:false}})(
      {method:'GET',url:'/api/listings',headers,...patch},res)
    return res.statusCode
  }
  for(const patch of [{headers:{}},{headers:{host:'wrong',authorization:'Bearer '+env.CRON_SECRET}},
    {method:'PUT'},{url:'/api/listings?force=1'}])assert.equal(await check(patch),404)
  assert.equal(await check({},{...env,VERCEL_ENV:'preview'}),404)
  assert.equal(calls,0)
  assert.equal(await check(),204)
  assert.equal(calls,1)
})
