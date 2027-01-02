import test from 'node:test'
import assert from 'node:assert/strict'
import {current} from '../src/demo.mjs'
import {periods} from '../src/market.mjs'
import {sectorTable,themeTable,normalize,matchesGroup,markerLabels} from '../src/industries.mjs'
import {universe} from '../server/universe.mjs'
import {readStocks} from '../server/market.mjs'

const make=(values,tickers=Object.keys(values))=>({
  stocks:Object.fromEntries(Object.entries(values).map(([ticker,change])=>[ticker,{returns:{'1d':change,'5d':-1}}])),
  universe:{themes:tickers.map(ticker=>({ticker,name:'投信 '+ticker})),sectors:[]}
})

test('7期間でETFの上下10本を選び、個別銘柄の短期条件は適用しない',()=>{
  for(const p of Object.keys(periods)) {
    const top=themeTable(current,p,'top')
    const bottom=themeTable(current,p,'bottom')
    assert.equal(top.length,22)
    const values=top.map(t=>t.change)
    assert.deepEqual(values,[...values].sort((a,b)=>b-a))
    assert.deepEqual(bottom.slice(0,10).map(t=>t.change),values.reverse().slice(0,10))
    assert.ok(top.every((r,i)=>r.rank===i+1 && r.change===current.stocks[r.ticker].returns[p]))
  }
  const x=make({A:10,B:20,OTHER:100},['A','B','NONE'])
  assert.deepEqual(themeTable(x,'5d','top').map(t=>t.ticker),['A','B'])
  assert.deepEqual(themeTable(x,'1d','bottom').map(t=>t.ticker),['A','B'])
  assert.deepEqual(themeTable({stocks:x.stocks},'1d','top'),[])
})

test('同率・10位の境界では旧版と同じく先に末尾10本を選ぶ',()=>{
  const s=make(Object.fromEntries(Array.from({length:12},(_,i)=>['T'+i,0])))
  const r=themeTable(s,'1d','bottom')
  assert.equal(r[0].ticker,'T2')
  assert.equal(r[9].ticker,'T11')
  assert.equal(new Set(r.map(v=>v.ticker)).size,12)
})

test('業種の重複は業種ごとに数え、欠損と業種内重複は除く。0%は平均に含める',()=>{
  const data=make({A:4,B:-3,C:0,D:null,E:NaN})
  data.universe.sectors=[
    {name:'半導体',tickers:['C','A','B','A','D','E','NONE']},
    {name:'機器',tickers:['A','C']},{name:'欠損',tickers:['D','NONE']},
    {name:'横ばい',tickers:['C']},{name:'別の分類',tickers:['C','A']}
  ]
  const rows=sectorTable(data,'1d')
  assert.deepEqual(rows.map(r=>r.name),['機器','別の分類','半導体','横ばい'])
  assert.deepEqual(rows.map(r=>r.rank),[1,2,3,4])
  assert.equal(rows[2].missing,3)
  assert.equal(rows[2].winners,1)
  assert.equal(rows[2].change,1/3)
  assert.deepEqual(rows[2].members.map(m=>m.ticker),['A','C','B'])
  assert.equal(rows[3].winners,0)
  assert.deepEqual(sectorTable({stocks:{}},'1d'),[])
})

test('検索は和英の分類名・社名・全角ティッカーに対応し、順位と母集団を保つ',()=>{
  const row={name:'通信',english:'Networks',members:[{ticker:'ABC'},{ticker:'EFG'}],rank:32}
  const company={EFG:{name:'回線工業'}}
  for(const q of ['通信','  ａｂｃ ','network','工業'])assert.equal(matchesGroup(row,normalize(q),company),true)
  assert.equal(matchesGroup(row,normalize('none'),company),false)
  assert.equal(row.rank,32)
  assert.equal(row.members.length,2)
})

test('本番の定義に重複や和名の欠落がなく、サンプルの銘柄とは分離される',()=>{
  assert.equal(universe.themes.length,22)
  assert.equal(universe.sectors.length,90)
  assert.equal(new Set(universe.themes.map(t=>t.ticker)).size,22)
  assert.equal(new Set(universe.sectors.map(t=>t.name)).size,90)
  for(const row of [...universe.themes,...universe.sectors]) {
    assert.ok(row.name && row.english)
    if(row.tickers)assert.equal(row.tickers.length,new Set(row.tickers).size)
    else assert.equal(current.stocks[row.ticker],undefined)
  }
})

test('CSVのテーマETFでは定義済みの指標だけを表示する',()=>{
  const symbol=universe.themes[0].ticker
  const csv=['Ticker,Price,RSI,RVOL,Signal,'+Object.keys(periods).join(','),
    ...Array.from({length:640},(_,i)=>[i?'T'+i:symbol,42,55,1,'🐂🔥other🚀',...Object.keys(periods).map(()=>1)].join(','))].join('\n')
  const {stocks}=readStocks(csv)
  assert.equal(stocks[symbol].flags,'🐂🔥🚀')
  assert.deepEqual(markerLabels(stocks[symbol]),['上昇基調','RSI 70超','52週高値圏'])
  assert.deepEqual(markerLabels(stocks.T1),[])
})

import {sectorStrength} from '../server/market.mjs'

test('5取引日の同一構成銘柄と指数を比較し、欠損・非連続は除外する',()=>{
  const day=(date,previous,price,one,five)=>({trading_date:date,previous_trading_date:previous,
    indices:Object.fromEntries(['^GSPC','^NDX','^DJI','^RUT'].map(k=>[k,{price,returns:{'1d':one,'5d':five}}]))})
  const d=day('2026-12-31','2026-12-30',121,10,4)
  const p=day('2026-12-30','2026-12-29',110,10,3)
  const o=day('2026-12-29','2026-12-28',100,0,2)
  const stocks=price=>({stocks:Object.fromEntries(['AMD','QCOM','ARM'].map(t=>[t,{price,returns:{'1d':10,'5d':5}}]))})
  const today=stocks(121),prior=stocks(110),older=stocks(100)
  older.stocks.ARM.price=50
  const result=sectorStrength(d,p,o,today.stocks,prior,older)
  const row=result.rows.find(r=>r.name==='半導体・AIコンピュート')
  assert.equal(row.count,2)
  assert.ok(Math.abs(row.change-11.5)<1e-8)
  assert.ok(Math.abs(row.previous-12.5)<1e-8)
  assert.ok(Math.abs(row.delta+1)<1e-8)
  assert.equal(sectorStrength(d,p,null,today.stocks,prior,older),null)
  assert.equal(sectorStrength({...d,previous_trading_date:'2026-12-28'},p,o,today.stocks,prior,older),null)
  delete prior.stocks.QCOM
  assert.equal(sectorStrength(d,p,o,today.stocks,prior,older).rows[0].delta,null)
})
