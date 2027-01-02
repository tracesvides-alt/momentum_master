import {test} from 'node:test'
import assert from 'node:assert/strict'
import {analyzePrices,entryTiming,weekStage} from '../src/price-analysis.mjs'
import {completedWeek,contiguous,priceReader} from '../server/price-analysis.mjs'
import {priceHistory,quote} from '../server/quote.mjs'
import {previous} from '../server/sessions.mjs'

const date='2026-12-31'
function series(n,step=0,end=date){
  const rows=[]
  let day=end
  for(let i=0;i<n;i++){
    const p=100+(n-1-i)*step
    rows.unshift({day,open:p,high:p+1,low:p-1,close:p,volume:100})
    if(day>'2026-01-02')day=previous(day)
    else{
      do{day=new Date(Date.parse(day)-86400000).toISOString().slice(0,10)}
      while([0,6].includes(new Date(day).getUTCDay()))
    }
  }
  return rows
}
const analyze=(bars,spy,sector)=>analyzePrices({bars,spy,sector,weekEnd:date})
const near=(a,b)=>assert.ok(Math.abs(a-b)<1e-8,a+' vs '+b)

test('米国の年末・金曜休場・進行中の週を分け、未確定の急騰を週足に入れない',()=>{
  assert.equal(completedWeek(date),date)
  assert.equal(completedWeek('2027-01-04'),date)
  assert.equal(completedWeek('2026-12-24'),'2026-12-24')
  assert.equal(completedWeek('2026-12-30'),'2026-12-24')
  assert.equal(completedWeek('2027-01-08'),'2027-01-08')
  const rows=series(300,.1)
  const prior=weekStage(rows,date)
  assert.equal(prior.stage,2)
  assert.deepEqual(weekStage([...rows,{day:'2027-01-04',close:1500,volume:800,high:1500}],date),prior)
  assert.equal(weekStage(series(199),date),null)
  assert.equal(weekStage(series(300),date).stage,1)
  assert.equal(weekStage(series(300,-.1),date).stage,4)
  rows.at(-1).close=100
  assert.equal(weekStage(rows,date).stage,3)
})

test('高値の25%以内・安値から25%以上は等号を含み、200日線を80営業日前と比較',()=>{
  const rows=series(280)
  rows.at(-30).close=120
  rows.at(-31).close=72
  rows.at(-1).close=90
  rows[0].close=115
  const {sepa}=analyze(rows,series(280))
  assert.deepEqual(sepa.checks.slice(5),[true,true,false])
  near(sepa.prior,100+15/200)
  assert.equal(analyze(rows.slice(1)).sepa.checks[2],null)
  rows.at(-1).close=89.99
  assert.deepEqual(analyze(rows).sepa.checks.slice(5),[false,false,null])
})

test('相対強度は当日から指定営業日数だけ戻り、比較先の欠損を繰り越さない',()=>{
  const stock=series(300,.1),spy=series(300),sector=series(300,.02)
  const {rs}=analyze(stock,spy,sector)
  assert.equal(rs.score,100)
  assert.equal(rs.newHigh,true)
  for(const {days,vsSpy,vsSector} of rs.periods){
    const a=129.9/(129.9-days*.1),b=105.98/(105.98-days*.02)
    near(vsSpy,(a-1)*100)
    near(vsSector,(a-b)*100)
  }
  spy.splice(-24,1)
  const partial=analyze(stock,spy,sector)
  assert.ok(partial.rs.periods[0].vsSpy>0)
  assert.equal(partial.rs.periods[1].vsSpy,null)
  assert.equal(partial.rs.score,null)
  assert.equal(partial.sepa.checks[7],null)
  assert.equal(analyze(stock,series(300)).rs.score,null)
  assert.equal(analyze(stock.slice(-252),series(300),sector).rs.periods[3].stock,null)
})

test('上場直後でも利用可能な項目を残し、不足分を0点扱いしない',()=>{
  const fresh=analyze(series(1))
  for(const key of ['day','short','week','timing','vcp'])assert.equal(fresh[key],null)
  assert.deepEqual(fresh.sepa.checks,Array(8).fill(null))
  const partial=analyze(series(54))
  assert.equal(partial.day,null)
  assert.equal(partial.vcp.pivot,null)
  assert.ok(partial.short)
  assert.equal(analyze(series(55)).day.score,19)
})

test('短期は直前20日比。1.2倍の境界では監視条件のみ成立し、高値の判定に当日を混ぜない',()=>{
  const rows=series(60,.3)
  Object.assign(rows.at(-1),{open:120,close:122,high:123,low:118,volume:120})
  const s=analyze(rows).short
  near(s.ratio,1.2)
  near(s.typical,(123+118+122)/3)
  assert.equal(s.breakout,'near')
  assert.equal(s.condition,'strong')
  assert.deepEqual(s.checks,[true,true,true,true,true])
  rows.at(-1).volume=180
  const next=analyze(rows)
  assert.equal(next.short.breakout,'confirmed')
  assert.equal(next.short.score,100)
  assert.equal(next.short.priority,'high')
  near(next.day.ratio,180/104)
  assert.equal(next.day.setup,'breakout')
  Object.assign(rows.at(-1),{open:111,close:110,high:112,low:108})
  assert.equal(analyze(rows).day.failed,true)
})

test('週足と日足の整合補正・押し目・見送り・偶数丸め',()=>{
  const w={stage:2,phase:'early'}
  assert.deepEqual(entryTiming(w,{score:80,setup:'breakout'}),{score:96,weekly:90,bonus:10,status:'breakout'})
  assert.equal(entryTiming(w,{score:60,setup:'pullback'}).status,'pullback')
  assert.equal(entryTiming({stage:4,phase:'late'},{score:75,setup:'breakout'}).status,'avoid')
  assert.equal(entryTiming(null,{score:60,setup:'watch'}),null)
})

test('VCPは古い順に5営業日ずつ比較し、節目と参考値を調整終値で計算する',()=>{
  const rows=series(280)
  for(let i=0;i<4;i++)rows.at(-20+5*i).close=110-2*i
  const {vcp}=analyze(rows)
  vcp.widths.forEach((n,i)=>near(n,10-2*i))
  assert.equal(vcp.contracting,true)
  near(vcp.pivot,110)
  near(vcp.stop,102.3)
})

test('直近の欠損後だけ使用する。比較先が失敗しても単体の分析を返す',async()=>{
  const bars=series(300,.1)
  bars.splice(-12,1)
  assert.equal(contiguous(bars).length,11)
  const read=priceReader({history:async t=>{
    if(t!=='ABC')throw Error('offline')
    return bars
  },profile:async()=>({sector:'Technology'})})
  const request={ticker:'ABC',scope:'private:a',date}
  const report=await read(request)
  assert.equal(report.count,11)
  assert.ok(report.gap && report.spyMissing && report.sectorMissing)
  assert.equal(report.rs.score,null)
  assert.equal(await read({...request,expected:150}),null)
})

test('同時取得をまとめ、公開・個人のキャッシュは分離し、業種不明時は代用しない',async()=>{
  const calls=[]
  const read=priceReader({history:async t=>{calls.push(t);return series(300,.1)},profile:async()=>({sector:'unknown'})})
  const req={ticker:'ABC',scope:'public:a',date}
  const [a]=await Promise.all([read(req),read(req)])
  assert.equal(a.etf,null)
  assert.equal(a.rs.periods[0].vsSector,null)
  assert.equal(a.rs.score,null)
  await read({...req,scope:'private:a'})
  assert.deepEqual(calls.sort(),['ABC','ABC','SPY'])
  assert.equal(JSON.stringify(a).includes('"bars"'),false)
})

test('長期履歴だけ300本超を許可し、分割調整と不正な日付・通貨の拒否を確認',async()=>{
  const bars=series(320)
  const entry={meta:{symbol:'ABC',currency:'USD',exchangeTimezoneName:'America/New_York',instrumentType:'EQUITY'},
    timestamp:bars.map(b=>Date.parse(b.day)/1000+54000),
    indicators:{quote:[Object.fromEntries(['close','open','high','low','volume'].map(k=>[k,bars.map(b=>b[k])]))],
      adjclose:[{adjclose:bars.map((b,i)=>i<100?50:100)}]}}
  const fetcher=async()=>Response.json({chart:{result:[entry]}})
  const data=await priceHistory('ABC',date,fetcher)
  assert.equal(data[0].high,50.5)
  assert.equal(data[0].volume,100)
  await assert.rejects(quote('ABC',date,fetcher))
  await assert.rejects(priceHistory('ABC','2027-01-04',fetcher))
  entry.meta.currency='JPY'
  await assert.rejects(priceHistory('ABC',date,fetcher))
  entry.meta.currency='USD'
  entry.timestamp[5]=entry.timestamp[4]+10
  await assert.rejects(priceHistory('ABC',date,fetcher))
})
