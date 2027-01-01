import {stageChecks} from '../src/stage2.mjs'
import {createHash} from 'node:crypto'

const fields=['sma50','sma150','sma200','sma200_20d_ago','sma200_slope_pct','high52','low52','return_1y','rs_rating']
const validNumber=x=>typeof x==='number' && Number.isFinite(x)
const close=(a,b)=>Math.abs(a-b)<=Math.max(1e-6,Math.abs(b)*1e-7)
const requireValid=ok=>{if(!ok)throw Error('Invalid Stage 2 data')}

// This optional file must belong to the exact CSV generation being displayed.
export function readStage2(raw,csv,day,stocks) {
  try{
    const data=JSON.parse(raw)
    requireValid(data.schema_version===1 && data.trading_date===day.trading_date &&
      data.csv_sha256===createHash('sha256').update(csv,'utf8').digest('hex'))
    const symbols=Object.keys(stocks),rows=data.rows
    requireValid(rows && Object.keys(rows).length===symbols.length && data.universe_count===symbols.length)
    const output={},eligible=[]
    let fresh=0
    for(const t of symbols){
      const r=rows[t]
      requireValid(r && ['ready','history_short','stale','invalid'].includes(r.status) &&
        Number.isInteger(r.bars) && r.bars>=0 && validNumber(r.price) && close(r.price,stocks[t].price) &&
        fields.every(k=>r[k]===null || validNumber(r[k])))
      if(r.status==='ready' || r.status==='history_short'){
        requireValid(r.as_of===day.trading_date)
        fresh++
      }
      if(r.status==='ready'){
        requireValid(r.bars>=245 && r.sma50>0 && r.sma150>0 && r.sma200>0 && r.sma200_20d_ago>0 && validNumber(r.sma200_slope_pct) &&
          close(r.sma200_slope_pct,(r.sma200/r.sma200_20d_ago-1)*100) &&
          r.low52>0 && r.high52>=r.low52 && r.price>=r.low52 && r.price<=r.high52 &&
          validNumber(r.return_1y) && close(r.return_1y,stocks[t].returns['1y']) &&
          validNumber(r.rs_rating) && r.rs_rating>0 && r.rs_rating<=99)
        eligible.push(r)
      }else requireValid(r.return_1y===null && r.rs_rating===null)
      output[t]={status:r.status,asOf:r.as_of,bars:r.bars,...Object.fromEntries(fields.map(k=>[k,r[k]]))}
    }
    requireValid(eligible.length>0 && data.rs_count===eligible.length && fresh>=0.9*symbols.length)
    const sorted=eligible.slice().sort((a,b)=>a.return_1y-b.return_1y)
    for(let i=0;i<sorted.length;){
      let j=i+1
      while(j<sorted.length && sorted[j].return_1y===sorted[i].return_1y)j++
      const rating=((i+1+j)/2)/sorted.length*99
      for(let k=i;k<j;k++)requireValid(close(sorted[k].rs_rating,rating))
      i=j
    }
    return {date:data.trading_date,universeCount:symbols.length,rsCount:eligible.length,rows:output}
  }catch{return null}
}

// Only share the five previous checks. Keep earlier raw indicators server-side.
export function attachPrevious(current,before,prior,stocks) {
  const stage=current.stage2
  if(!stage || !prior || !before || stage.date!==current.trading_date ||
    prior.date!==current.previous_trading_date || prior.date!==before.trading_date ||
    prior.date>=stage.date || before.schema_version!==current.schema_version)return
  stage.previousDate=prior.date
  for(const t of before.comparable){
    const row=stage.rows[t]
    if(!row || row.status!=='ready')continue
    const checks=stageChecks(stocks[t]?.price,prior.rows[t],prior.date)
    if(checks)row.previousChecks=checks
  }
}
