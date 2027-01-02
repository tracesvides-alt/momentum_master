import {test} from 'node:test'
import assert from 'node:assert/strict'
import {download,makeReader} from '../server/source.mjs'
import {latestClose,previous} from '../server/sessions.mjs'
import {readStocks} from '../server/market.mjs'
import {groups,periods,ranking} from '../src/market.mjs'

const fields=Object.keys(periods)
const now=Date.parse('2027-01-01T03:00:00Z')
const day='2026-12-31'
const ranks=(price,n=640)=>['Ticker,Price,RVOL,RSI,'+fields.join(','),
  ...Array.from({length:n},(_,i)=>['T'+i,price,1,'',...fields.map(()=>1)].join(','))].join('\n')

function source({bad=false,skip=false,skipOlder=false}={}) {
  const items=['2027-01-01','2026-12-31','2026-12-30'].map((d,i)=>({
    sha:String(i).repeat(40),commit:{committer:{date:d+'T01:00:05Z'}}
  }))
  const calls=[]
  async function fetcher(url,options) {
    calls.push(url)
    assert.equal(options.redirect,'error')
    if(url.startsWith('https://api.github.com/'))return Response.json(items)
    const parts=url.split('/')
    const i=Number(parts[5][0])
    const name=parts.at(-1)
    const price=[101,100,99][i]
    if(name==='last_updated.txt')return new Response(items[i].commit.committer.date.slice(0,10)+' 10:00:00')
    if(name==='indices_cache.json')return Response.json(Object.fromEntries(['^GSPC','^NDX','^RUT','^DJI','GC=F','BTC-USD'].map(k=>
      [k,{name:k,price,error:false,returns:Object.fromEntries(fields.map(p=>[p,1]))}])))
    if(name==='daily_signals_cache.json')return Response.json(!i && bad?{}:Object.fromEntries(Object.keys(groups).map(k=>[k,[]])))
    if(name==='metadata_cache.json')return Response.json({T1:{name:'Example',industry:'Example',summary:'excluded'}})
    if(name==='momentum_cache.csv')return (skip && i===1)||(skipOlder && i===2)?new Response(null,{status:404}):new Response(ranks(price))
    if(name==='mobile_extension.json' || name==='stage2_indicators.json')return new Response(null,{status:404})
    if(name==='market_regime.json')return new Response(null,{status:404})
    throw Error('unexpected URL')
  }
  return {fetcher,calls}
}

test('米国の年末年始、祝日、夏時間、短縮取引、カレンダー期限',()=>{
  assert.equal(latestClose(now),day)
  assert.equal(latestClose('2027-01-04T20:59Z'),day)
  assert.equal(latestClose('2027-01-04T21:00Z'),'2027-01-04')
  assert.equal(previous('2026-12-28'),'2026-12-24')
  assert.equal(previous('2027-03-29'),'2027-03-25')
  assert.equal(latestClose('2027-07-06T20:00Z'),'2027-07-06')
  assert.equal(latestClose('2026-12-24T18:00Z'),'2026-12-24')
  assert.throws(()=>latestClose('2030-03-01T14:00Z'))
})

test('同じ世代の銘柄・指標を結合し、同率の順位変動を作らない',async()=>{
  const {fetcher,calls}=source()
  const {current,before,company,failed}=await download({fetcher,now})
  assert.equal(failed,false)
  assert.equal(current.trading_date,day)
  assert.equal(before.trading_date,'2026-12-30')
  assert.equal(current.indices['GC=F'].as_of,null)
  assert.equal(current.indices['^GSPC'].points.length,3)
  assert.equal(company.T1.summary,undefined)
  assert.equal(current.stocks.T1.rsi,null)
  assert.equal(current.stage2,null)
  assert.equal(current.stage2Status,'pending')
  assert.equal(current.regimeStatus,'pending')
  assert.deepEqual(current.persistence.dates,['2026-12-29','2026-12-30','2026-12-31'])
  assert.equal(current.persistence.periods['1d'].length,0)
  assert.equal(ranking(current,before,'5d','top')[0].delta,null)
  assert.ok(calls.every(url=>url.startsWith('https://api.github.com/') ||
    /\/[a-f0-9]{40}\/data\/(last_updated\.txt|indices_cache\.json|momentum_cache\.csv|daily_signals_cache\.json|metadata_cache\.json|stage2_indicators\.json|market_regime\.json|mobile_extension\.json)$/.test(url)))
})

test('件数不足・重複・欠損・非数値の拒否と上位のみの短期間フィルター',()=>{
  assert.throws(()=>readStocks(ranks(99,635)))
  assert.throws(()=>readStocks(ranks(99).replace('T1,','T0,')))
  assert.throws(()=>readStocks(ranks(99).replace('5d','other')))
  assert.throws(()=>readStocks(ranks('NaN')))
  const {rankings}=readStocks(ranks(90).replace('T0,90,1,,1,1','T0,90,1,,5,4'))
  assert.ok(!rankings['5d'].top.includes('T0'))
  assert.ok(rankings['5d'].bottom.includes('T0'))
  assert.ok(rankings.YTD.top.includes('T0'))
})

test('当日が壊れていれば一括で前世代を使い、前日だけが壊れていれば比較を中止する',async()=>{
  const fallback=await download({...source({bad:true}),now})
  assert.ok(fallback.failed)
  assert.equal(fallback.current.trading_date,'2026-12-30')
  assert.equal(fallback.current.stocks.T1.price,100)
  const missing=await download({...source({skip:true}),now})
  assert.equal(missing.before,null)
  assert.ok(!missing.failed)
  const missingOlder=await download({...source({skipOlder:true}),now})
  assert.ok(missingOlder.before)
  assert.equal(missingOlder.current.persistence,null)
  await assert.rejects(download({now,fetcher:async()=>Response.json([{sha:'other'}])}))
})

test('連打を集約し、障害時は直近の正常版に遅延・失敗を表示する',async()=>{
  let ms=now,calls=0
  const reader=makeReader({clock:()=>ms,load:async()=>{
    if(++calls>1)throw Error('offline')
    return {current:{trading_date:day,generated_at:'2027-01-01T10:00:00+09:00'},before:{},failed:false}
  }})
  assert.ok((await Promise.all([reader(),reader(),reader()])).every(v=>!v.late && !v.failed))
  assert.equal(calls,1)
  ms=Date.parse('2027-01-04T21:30:00Z')
  const saved=await reader()
  assert.ok(saved.late && saved.failed)
  assert.equal(saved.current.trading_date,day)
  const empty=makeReader({load:async()=>{throw Error('offline')}})
  await assert.rejects(empty())
})

import {createHash} from 'node:crypto'
import {stageList} from '../src/stage2.mjs'

test('各営業日のCSVと指標を検証し、前日のハッシュ不一致なら新規扱いしない',async()=>{
  const {fetcher:base}=source()
  let mismatch=false
  const fetcher=async(url,options)=>{
    const i=Number(url.split('/')[5]?.[0])
    if(!url.endsWith('momentum_cache.csv') && !url.endsWith('stage2_indicators.json'))return base(url,options)
    const price=101-i
    const csv=ranks(price).split('\n').map((line,n)=>n?line.replace(/,1$/,','+n):line).join('\n')
    if(url.endsWith('.csv'))return new Response(csv)
    const trading_date=['2026-12-31','2026-12-30','2026-12-29'][i]
    const rows=Object.fromEntries(Array.from({length:640},(_,k)=>['T'+k,{
      status:'ready',as_of:trading_date,bars:252,price,sma50:i===1 && k===639?101:99,
      sma150:97,sma200:95,sma200_20d_ago:90,sma200_slope_pct:(95/90-1)*100,
      low52:70,high52:115,return_1y:k+1,rs_rating:(k+1)/640*99}]))
    return Response.json({schema_version:1,trading_date,rows,universe_count:640,rs_count:640,
      csv_sha256:createHash('sha256').update(i===1 && mismatch?'stale':csv).digest('hex')})
  }
  const first=await download({fetcher,now})
  const found=stageList(first.current).rows
  assert.deepEqual(found.filter(r=>r.state==='new').map(r=>r.ticker),['T639'])
  assert.ok(found.some(r=>r.state==='continuing'))
  mismatch=true
  const later=await download({fetcher,now})
  assert.equal(later.current.stage2Status,'ready')
  assert.ok(stageList(later.current).rows.every(r=>r.state==='unknown'))
  assert.deepEqual(later.current.rankings,first.current.rankings)
  assert.deepEqual(later.current.signals,first.current.signals)
})

test('相場判定を同じ世代に接続し、取得失敗や別世代では中立に置き換えない',async()=>{
  const {fetcher:base}=source()
  const csv=ranks(101)
  let mode='ready'
  const fetcher=async(url,options)=>{
    if(url.endsWith('momentum_cache.csv'))return new Response(csv)
    if(!url.endsWith('market_regime.json'))return base(url,options)
    const data={schema_version:1,trading_date:day,status:'ready',vix:18,spy:110,sma50:100,sma200:90,
      csv_sha256:createHash('sha256').update(csv).digest('hex')}
    if(mode==='unavailable')return Response.json({...data,status:'unavailable',reason:'vix_unavailable'})
    if(mode==='invalid')return Response.json({...data,csv_sha256:'0'.repeat(64)})
    return Response.json(data)
  }
  assert.equal((await download({fetcher,now})).current.regime.key,'greed')
  mode='unavailable'
  assert.equal((await download({fetcher,now})).current.regimeStatus,'unavailable')
  mode='invalid'
  const invalid=await download({fetcher,now})
  assert.equal(invalid.current.regime,null)
  assert.equal(invalid.current.regimeStatus,'invalid')
  assert.equal(invalid.failed,false)
})

function expanded(mode){
  const {fetcher}=source()
  const hash=s=>createHash('sha256').update(s).digest('hex')
  return async(url,opts)=>{
    if(url.endsWith('momentum_cache.csv'))return new Response(await (await fetcher(url,opts)).text()+'\n')
    if(!url.endsWith('mobile_extension.json'))return fetcher(url,opts)
    const i=Number(url.split('/')[5][0]),price=101-i
    if(i && mode!=='full')return new Response(null,{status:404})
    const date=['2026-12-31','2026-12-30','2026-12-29'][i]
    const base=ranks(price)+'\n'
    const extra=ranks(price,360).split('\n').slice(1).map(s=>s.replace(/^T/,'U')).join('\n')+'\n'
    const rows={},members={}
    for(let k=0;k<1000;k++){
      const t=k<640?'T'+k:'U'+(k-640)
      rows[t]={status:'ready',as_of:date,bars:252,price,sma50:99,sma150:98,sma200:97,
        high52:105,low52:65,sma200_20d_ago:90,sma200_slope_pct:(97/90-1)*100,
        return_1y:1,rs_rating:500.5/1000*99}
      if(k>=640)members[t]={name:'Liquid '+t,industry:'Test',adv20:10000000}
    }
    const signals=Object.fromEntries(Object.keys(groups).map(k=>[k,[]]))
    signals.Buy_Breakout.push({Ticker:mode==='wrongSignal'?'T1':'U1',Price:price,DailyPct:1,
      Reason:'High',RVOL:2,RSI:60,BullScore:80,SMA50Dist:2,ADX:20,High50:99,MACD:0,MACD_Signal:0,Chandelier_Exit:90})
    if(mode==='incomplete')delete members.U1
    if(mode==='badRS')rows.U1.rs_rating=1
    const stage={schema_version:1,trading_date:date,csv_sha256:hash(base+extra),rows,universe_count:1000,rs_count:1000}
    return Response.json({schema:1,date,base:hash(mode==='stale'?'old':base),members,tail:extra,stage,signals})
  }
}

test('追加分も同じ7期間の順位、売買シグナル、RSに入り、初日は順位差と連続判定を作らない',async()=>{
  const {current,before,company}=await download({fetcher:expanded('first'),now})
  assert.equal(current.added,360)
  assert.equal(current.poolChanged,true)
  assert.equal(current.stage2.rsCount,1000)
  assert.equal(company.U1.name,'Liquid U1')
  assert.equal(current.signals.Buy_Breakout[0].Ticker,'U1')
  assert.equal(before,null)
  assert.equal(current.persistence,null)
  for(const period of fields){
    assert.equal(current.rankings[period].bottom.length,1000)
    assert.ok(ranking(current,before,period,'top').every(r=>!r.entered && r.delta===null))
  }
})

test('3世代で拡大後の比較を再開し、追加ファイル不正時は元の母集団を維持',async()=>{
  for(const mode of ['full','stale','incomplete','badRS','wrongSignal']){
    const {current,before,failed}=await download({fetcher:expanded(mode),now})
    assert.equal(failed,false)
    assert.equal(before.comparable.length,mode==='full'?1000:640)
    assert.ok(current.persistence)
    if(mode==='full')assert.ok(current.stage2.rows.U1.previousChecks)
    else {
      assert.equal(current.added,0)
      assert.equal(current.stocks.U1,undefined)
      assert.equal(current.signals.Buy_Breakout.length,0)
      assert.equal(current.rankings['1d'].bottom.length,640)
    }
  }
})
