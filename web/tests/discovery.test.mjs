import {test} from 'node:test'
import assert from 'node:assert/strict'
import {parseArchive} from '../server/discovery.mjs'
import {weeklySource} from '../server/source.mjs'
import {matches} from '../src/discovery.mjs'
const date='2026-12-31'
const row={name:'Example Inc',industry:'Hardware',kind:'stock',ticker:'AMD',stage2:null,
  first:date,streak:1,price:42,adv20:15000000,source:'directory',reasons:['volume'],
  rvol:2.5,high52Prior:null,ret1m:0,ret3m:8,ret6m:null,spyDiff:-2,state:'unknown',sma200:null}
const week={date,friday:'2027-01-01',eligible:670,bulkComplete:false,benchmark:'SPY',spy21:2,rows:[row]}
const parse=(weeks,now=date)=>parseArchive(JSON.stringify({schema:1,weeks}),now)
test('休場週の木曜、日次外と未判定、欠損と0を保持する',()=>{
  const w=parse([week]).weeks[0]
  assert.equal(w.bulkComplete,false)
  assert.equal(w.rows[0].stage2,null)
  assert.equal(w.rows[0].ret1m,0)
  assert.equal(w.rows[0].ret6m,null)
  assert.match(w.rows[0].theme,/半導体/)
  assert.equal(w.rows[0].source,'directory')
})
test('初回未出力、該当なし、更新遅延を区別する',()=>{
  assert.equal(parseArchive(null,date).status,'pending')
  assert.equal(parse([{...week,rows:[]}]).status,'ready')
  assert.equal(parse([week],'2027-01-07').status,'ready')
  assert.equal(parse([week],'2027-01-08').status,'stale')
})
test('日付順と上限を検証し直近の週を先頭に返す',()=>{
  const next={...week,friday:'2027-01-08',date:'2027-01-08'}
  assert.equal(parse([week,next],next.date).weeks[0].date,next.date)
  for(const w of [[week,next],[next],[week,week],[{...week,friday:date}],[{...week,date:'2026-12-30'}],
    [{...week,rows:[row,row]}],[{...week,eligible:199}],[{...week,benchmark:'OTHER'}],
    Array(14).fill(week),[{...week,rows:Array.from({length:31},(_,i)=>({...row,ticker:'A'+i}))}]])
    assert.throws(()=>parse(w))
})
test('不正な理由や数値、ティッカーの候補を表示しない',()=>{
  for(const patch of [{reasons:[]},{reasons:['__proto__']},{reasons:['volume','volume']},
    {price:0},{stage2:1},{ticker:'abc/'},{ret3m:'5'},{first:'2027-01-01'},{state:'constructor'},
    {reasons:['recentTrading'],firstTrade:null},{streak:0}])
    assert.throws(()=>parse([{...week,rows:[{...row,...patch}]}]))
})
test('状態・達成・理由・社名・テーマを組み合わせて検索する',()=>{
  const rows=parse([week]).weeks[0].rows
  for(const key of ['AMD','amD','Example','半導体','hardWARE'])
    assert.equal(matches(rows,'all','volume',key).length,1)
  for(const f of ['new','stage','continuing','returning'])assert.equal(matches(rows,f,'','').length,0)
  assert.equal(matches(rows,'all','cross200','').length,0)
  assert.equal(matches([{...row,stage2:true}],'stage','','').length,1)
})
test('週次ファイルは日次と独立したコミットから取得し、未公開と障害を区別する',async()=>{
  const id='1'.repeat(40),weekly='2'.repeat(40),urls=[]
  const fetcher=async u=>{
    urls.push(u)
    return u.startsWith('https://api.github.com/')?Response.json([{sha:weekly}]):new Response('archive')
  }
  assert.equal(await weeklySource(id,fetcher),'archive')
  assert.match(urls[0],/path=data%2Fweekly_discovery.json/)
  assert.ok(urls[1].endsWith('/'+weekly+'/data/weekly_discovery.json'))
  assert.equal(await weeklySource(id,()=>Response.json([])),null)
  await assert.rejects(weeklySource('../main',fetcher))
  await assert.rejects(weeklySource(id,()=>Response.json([{sha:'bad'}])))
  await assert.rejects(weeklySource(id,()=>new Response(null,{status:500})))
  await assert.rejects(weeklySource(id,u=>u.startsWith('https://api.github.com/')?
    Response.json([{sha:weekly}]):new Response('a'.repeat(1500001))))
})

test('新方式は日次対象外だけを受け入れ、旧方式の履歴を識別する',()=>{
  const scoped={...week,selectionScope:'outside_daily',eligible:120}
  assert.equal(parse([{...scoped,rows:[row]}]).weeks[0].scope,'outside_daily')
  assert.equal(parse([week]).weeks[0].scope,'mixed')
  assert.throws(()=>parse([{...scoped,rows:[{...row,source:'daily'}]}]))
  assert.throws(()=>parse([{...scoped,eligible:121}]))
})
