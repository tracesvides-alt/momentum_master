import {createHash} from 'node:crypto'
import {classifyRegime} from '../src/regime.mjs'

const reasons=new Set(['spy_unavailable','vix_unavailable'])

// Reject mixed generations and incomplete inputs rather than reporting neutral.
export function readRegime(raw,csv,day) {
  try {
    const data=JSON.parse(raw)
    if(data.schema_version!==1 || data.trading_date!==day.trading_date ||
      data.csv_sha256!==createHash('sha256').update(csv,'utf8').digest('hex'))return null
    if(data.status==='unavailable' && reasons.has(data.reason))
      return {status:'unavailable',date:data.trading_date,reason:data.reason}
    if(data.status!=='ready')return null
    const {vix,spy,sma50,sma200}=data
    const key=classifyRegime({vix,spy,sma50,sma200})
    return key?{status:'ready',date:data.trading_date,key,vix,spy,sma50,sma200}:null
  } catch {return null}
}
