// Keep a response tied to the exact view, including the selected discovery week.
export function checkerRequest(ticker,generation,context,snapshotDate=null) {
  return {ticker,generation,context,snapshotDate}
}

export function matchesChecker(data,request,date) {
  return data?.schema===1 && data.asOf===date && Array.isArray(data.drivers) &&
    ['ticker','generation','context','snapshotDate'].every(key=>data[key]===request[key])
}

export function sampleCheck(request,current) {
  const {ticker}=request
  const row=current.stage2?.rows[ticker]
  const optical=ticker==='LUMQ'
  const summary=optical?'データセンター向け光通信モジュールと検査装置を開発する架空の企業です。':
    ticker==='AERX'?'衛星の姿勢制御装置と地上局向けの機器を開発する架空の企業です。':null
  return {...request,schema:1,asOf:current.trading_date,summary,
    profile:summary?{trailingPE:32.1,pbr:5.3,dividendPct:0.52}:null,
    cap:summary?26800000000:null,forwardPE:summary?24.8:null,earnings:null,
    range:row?.status==='ready'?[row.low52,row.high52]:null,
    drivers:optical?[{theme:'光通信の高速化',impact:'新規格への切り替えに伴う更新需要。'},
      {theme:'検査装置の採用拡大',impact:'生産ラインの増設で検査工程が増える可能性。'}]:[]}
}

// Provider data is fetched independently. Daily measures keep their original reference date.
export function withProfile(base,profile) {
  if(profile.etf)return {...base,etf:true,drivers:[],profile}
  return {...base,profile,summary:base.summary||profile.summary,
    cap:base.cap??profile.cap,forwardPE:base.forwardPE??profile.forwardPE,
    earnings:profile.earnings||base.earnings,summaryAdded:!base.summary&&!!profile.summary,
    added:[base.cap==null && profile.cap!=null?'時価総額':null,
      base.forwardPE==null && profile.forwardPE!=null?'予想PER':null,
      profile.earnings?'次回決算候補':null].filter(Boolean)}
}
