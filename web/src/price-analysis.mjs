// Kobetsu 3ad4d25. Chronological adjusted bars ending at the last US close.
// Comparisons use N elapsed sessions. No missing observations are filled.
const mean=xs=>xs.reduce((s,v)=>s+v,0)/xs.length
const avg=(xs,n,end=xs.length)=>mean(xs.slice(end-n,end))
const change=(price,base)=>(price/base-1)*100
const clamp=n=>Math.max(0,Math.min(100,n))
const high=rows=>Math.max(...rows.map(r=>r.high))
const low=rows=>Math.min(...rows.map(r=>r.low))
const last=xs=>xs.at(-1)

function rsi(closes,weekly=false) {
  const series=weekly?closes.slice(-15):closes.slice(-252)
  let up=0,down=0
  for(let i=1;i<series.length;i++){
    const diff=series[i]-series[i-1]
    const gain=Math.max(diff,0),loss=Math.max(-diff,0)
    if(weekly){up+=gain;down+=loss}
    else{
      up=i===1?gain:(up*13+gain)/14
      down=i===1?loss:(down*13+loss)/14
    }
  }
  return up+down?100*up/(up+down):50
}

export function weekStage(bars,weekEnd) {
  const weeks=[]
  let count=0
  for(const bar of bars){
    if(bar.day>weekEnd)break
    const time=Date.parse(bar.day)
    const friday=time+(5-new Date(time).getUTCDay())*86400000
    if(last(weeks)?.friday!==friday)weeks.push({friday,volume:0,high:0})
    const w=last(weeks)
    w.volume+=bar.volume
    w.high=Math.max(w.high,bar.high)
    w.close=bar.close
    w.day=bar.day
    count++
  }
  if(count<200 || weeks.length<40 || last(weeks).day!==weekEnd)return null
  const closes=weeks.map(w=>w.close),price=last(closes)
  const ma=avg(closes,30),prior=avg(closes,30,closes.length-4)
  const slope=change(ma,prior),distance=change(price,ma),strength=rsi(closes,true)
  const above=price>ma,peak=Math.max(...closes.slice(-11,-1))
  let stage,phase
  if(ma>prior*1.005){
    stage=above?2:3
    phase=!above || price<ma*1.1?'early':price>ma*1.25||strength>70?'late':'mid'
  }else if(ma<prior*.995){
    stage=price<ma?4:1
    phase=stage===1?'early':price<ma*.8||strength<30?'late':price>ma*.95?'early':'mid'
  }else if(above){
    stage=price>peak?2:1
    phase=stage===2?'early':'late'
  }else{
    stage=ma>prior*.998 && ma<prior*1.002?1:3
    phase='mid'
  }
  let streak=0
  for(let i=closes.length;i>=30 && (closes[i-1]>avg(closes,30,i))===above;i--)streak++
  const volume=weeks.length>=52?avg(weeks.map(w=>w.volume),52):0
  return {stage,phase,asOf:weekEnd,price,ma,prior,slope,distance,rsi:strength,peak,streak,
    volumeRatio:volume?last(weeks).volume/volume:null,
    highDistance:weeks.length>=52?change(price,high(weeks.slice(-52))):null}
}

// Only use matching dates. A gap inside a comparison invalidates that horizon.
function matchesDays(rows,other,n) {
  if(!other || rows.length<n || other.length<n)return false
  for(let i=1;i<=n;i++)if(rows.at(-i).day!==other.at(-i).day)return false
  return true
}

function relative(bars,spy,sector) {
  const periods=[21,63,126,252].map(days=>{
    const ret=rows=>matchesDays(bars,rows,days+1)?change(last(rows).close,rows.at(-days-1).close):null
    const stock=ret(bars),market=ret(spy),group=ret(sector)
    return {days,stock,market,group,vsSpy:market==null?null:stock-market,vsSector:group==null?null:stock-group}
  })
  let newHigh=null
  if(matchesDays(bars,spy,252)){
    const ratios=bars.slice(-252).map((bar,i)=>bar.close/spy.at(i-252).close)
    newHigh=Math.max(...ratios.slice(-20))>=Math.max(...ratios.slice(0,-20))
  }
  const values=[...periods.map(p=>p.vsSpy),periods[1].vsSector,periods[2].vsSector]
  const weights=[10,20,20,15,15,10]
  const score=values.includes(null)||newHigh===null?null:
    values.reduce((s,v,i)=>s+(v>0?weights[i]:0),newHigh?10:0)
  return {periods,newHigh,score}
}

function sepa(closes,excess) {
  const p=last(closes),n=closes.length
  const ma50=n>=50?avg(closes,50):null,ma150=n>=150?avg(closes,150):null
  const ma200=n>=200?avg(closes,200):null,prior=n>=280?avg(closes,200,n-80):null
  const bottom=n>=252?Math.min(...closes.slice(-252)):null
  const top=n>=252?Math.max(...closes.slice(-252)):null
  const checks=[ma200==null?null:p>ma150 && p>ma200,
    ma200==null?null:ma150>ma200,prior==null?null:ma200>prior,
    ma200==null?null:ma50>ma150 && ma50>ma200,ma50==null?null:p>ma50,
    bottom==null?null:p>=bottom*1.25,top==null?null:p>=top*.75,excess==null?null:excess>0]
  return {ma50,ma150,ma200,prior,bottom,top,excess,checks}
}

function contraction(closes) {
  if(closes.length<20)return null
  const recent=closes.slice(-20)
  const widths=[0,5,10,15].map(i=>{
    const part=recent.slice(i,i+5)
    return change(Math.max(...part),Math.min(...part))
  })
  const pivot=closes.length>=252?Math.max(...closes.slice(-252)):null
  return {widths,contracting:widths.every((w,i)=>!i||w<=widths[i-1]),pivot,stop:pivot?pivot*(1-.07):null}
}

function shortTerm(bars,closes) {
  if(bars.length<25)return null
  const {open,close:p,high:h,low:l,volume}=last(bars)
  const past=bars.slice(-21,-1),base=mean(past.map(b=>b.volume))
  if(!base)return null
  const peak=high(past),floor=low(past),ratio=volume/base
  const ma5=avg(closes,5),ma10=avg(closes,10),ma20=avg(closes,20)
  const ordered=ma5>ma10 && ma10>ma20
  const trend=p>ma20*1.015?'up':p<ma20*.985?'down':'flat'
  const breakout=p>peak && ratio>1.2 && ordered?'confirmed':
    p>peak*.985 && ordered?'near':p<ma20 || ma5<ma10?'weak':'watch'
  const previous=closes.at(-2),typical=(h+l+p)/3
  const gap=change(open,previous),distance=change(p,typical)
  const gapUp=open>=previous*1.005
  const condition=gapUp?(p>typical*1.002 && p>=open?'strong':'gap'):
    p<typical*.998 && p<open?'weak':'flat'
  const points=[{confirmed:30,near:20,weak:0,watch:10}[breakout],
    {strong:20,gap:10,weak:-20,flat:0}[condition],{up:20,down:-20,flat:5}[trend],
    ratio>1.5?15:ratio>1.1?10:0,open>previous*1.01 && p>typical*1.005?15:0]
  const score=clamp(points.reduce((a,b)=>a+b,0))
  const setup=score>=75?'candidate':score>=55 && trend==='up' && breakout==='confirmed'?'pullback':
    score<35?'pass':'watch'
  const priority=score>=75?'high':score>=50||breakout==='near'?'medium':'low'
  // Test the named conditions directly, independent of the composite breakout label.
  const checks=[p>peak,ratio>=1.2,p>typical,ordered,p>=open]
  return {open,high:h,low:l,peak,floor,ratio,ma5,ma10,ma20,trend,breakout,typical,gap,distance,
    condition,score,points,setup,priority,checks,change:change(p,previous)}
}

function dailyEntry(bars,closes,short) {
  if(bars.length<55 || !short)return null
  const {peak,floor,ma20}=short
  const ma50=avg(closes,50),p=last(closes),strength=rsi(closes)
  const ratio=last(bars).volume/mean(bars.slice(-20).map(b=>b.volume))
  const atr=mean(bars.slice(-14).map(({high,low},i)=>{
    const previous=closes.at(i-15)
    return Math.max(high-low,Math.abs(high-previous),Math.abs(low-previous))
  }))
  const above20=p>ma20,above50=p>ma50,cross=ma20>ma50
  const breakout=p>=peak && ratio>=1.2
  const near=Math.abs(change(p,ma20))<3 || Math.abs(change(p,ma50))<5
  const pullback=!breakout && above50 && near && above20 && p>=closes.at(-2) && closes.at(-2)>=closes.at(-3)
  const hot=p>ma50*1.2 || strength>78 || (atr>0 && p-peak>3*atr)
  const failed=!above20 && p<floor
  const points=[above50?8:-15,above20?5:-8,cross?8:-5,breakout?15:p>=peak?5:-3,
    pullback?12:0,hot?-18:0,failed?-20:0,ratio>=1.5?5:ratio<.7?-5:0]
  const score=clamp(points.reduce((a,b)=>a+b,50))
  const setup=failed || (!above50 && !above20 && !cross)?'broken':hot && !breakout?'extended':
    breakout?'breakout':pullback?'pullback':'watch'
  return {score,points,setup,hot,failed,ratio,ma50,atr,rsi:strength}
}

export function entryTiming(week,day) {
  if(!week || !day)return null
  const {stage,phase}=week
  const weekly=stage===2?{early:90,mid:70,late:45}[phase]:
    stage===1?(phase==='late'?55:25):stage===3?(phase==='early'?30:10):5
  const strong=stage===2 || (stage===1 && phase==='late')
  const aligned=strong && ['breakout','pullback'].includes(day.setup)
  const mismatch=stage>=3 || (strong && day.setup==='broken')
  const bonus=aligned?10:mismatch?-15:0
  const raw=clamp((55*weekly+45*day.score)/100+bonus)
  // Match Python's ties-to-even rounding at the displayed integer.
  const score=raw%1===.5 && Math.floor(raw)%2===0?Math.floor(raw):Math.round(raw)
  const status=aligned && day.setup==='breakout' && score>=65?'breakout':
    strong && day.setup==='pullback'?'pullback':mismatch||day.setup==='broken'?'avoid':'watch'
  return {score,weekly,bonus,status}
}

export function analyzePrices({bars,weekEnd,spy=null,sector=null,etf=null}) {
  const closes=bars.map(b=>b.close),price=last(closes)
  const week=weekStage(bars,weekEnd),rs=relative(bars,spy,sector)
  const short=shortTerm(bars,closes),day=dailyEntry(bars,closes,short)
  return {price,count:bars.length,weekEnd,week,etf,rs,sepa:sepa(closes,rs.periods[3].vsSpy),
    vcp:contraction(closes),short,day,timing:entryTiming(week,day)}
}
