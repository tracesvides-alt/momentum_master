// Both sessions use exactly the same rules, evaluated before display rounding.
export function stageChecks(price,row,date) {
  if(!date || row?.status!=='ready' || row.asOf!==date)return null
  const {sma50:fast,sma150:mid,sma200:slow,sma200_20d_ago:past,high52:high,low52:low,rs_rating:rs}=row
  if(![price,fast,mid,slow,past,high,low].every(v=>Number.isFinite(v)&&v>0) ||
    low>price || high<price || !Number.isFinite(rs) || rs<0 || rs>99)return null
  return [
    price>fast && fast>mid && mid>slow,
    slow>past,
    price*10>=low*13,
    price*4>=high*3,
    rs>=90
  ]
}

export function stageResult(price,row,day) {
  const checks=stageChecks(price,row,day.trading_date)
  if(!checks)return {state:row?.status==='history_short'?'short':'unavailable'}
  const priorDate=day.stage2?.previousDate
  const previous=priorDate && priorDate===day.previous_trading_date && priorDate<day.trading_date &&
    Array.isArray(row.previousChecks) && row.previousChecks.length===checks.length &&
    row.previousChecks.every(v=>typeof v==='boolean') ? row.previousChecks : null
  const state=!checks.every(Boolean)?'outside':!previous?'unknown':previous.every(Boolean)?'continuing':'new'
  return {checks,previous,state}
}

export function stageList(current) {
  const rows=[]
  let unavailable=0
  if(current.stage2?.date!==current.trading_date)return {rows,unavailable}
  for(const [ticker,stock] of Object.entries(current.stocks)){
    const row=current.stage2.rows[ticker]
    const result=stageResult(stock.price,row,current)
    if(!result.checks)unavailable++
    else if(result.state!=='outside')rows.push({ticker,rs:row.rs_rating,state:result.state})
  }
  rows.sort((a,b)=>b.rs-a.rs || a.ticker.localeCompare(b.ticker))
  return {rows,unavailable}
}

// Estimate the rank of one private symbol without mutating the daily universe.
export function referenceInputs(input,market) {
  if(!input || !market || input.asOf!==market.date)return null
  if(input.status!=='ready')return {...input,rs_rating:null}
  const annual=input.return_1y
  if(!Number.isFinite(annual))return null
  const pool=Object.values(market.rows).filter(r=>r.status==='ready' && Number.isFinite(r.return_1y))
  if(!pool.length || pool.length!==market.rsCount)return null
  const rank=pool.reduce((n,r)=>n+(r.return_1y<annual?1:r.return_1y===annual ? 0.5 : 0),1)
  return {...input,rs_rating:rank/(pool.length+1)*99}
}
