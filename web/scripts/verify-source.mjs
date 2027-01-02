import {writeFile} from 'node:fs/promises'
import {canSync} from '../server/sync.mjs'
import {download} from '../server/source.mjs'
import {securityConfigIssues} from '../server/security-config.mjs'

// This file is imported only by the Node function, after Vite has emitted dist/.
// Preview builds have no production credentials and must not contact the source.
await writeFile('server/initial.mjs','export default null\n')
if (process.env.VERCEL_ENV==='preview') {
  if (['CRON_SECRET','MM_PRIVATE_QUOTES','BLOB_READ_WRITE_TOKEN','BLOB_STORE_ID','MM_FAVORITES_KEY','MM_SESSION_SECRET','MM_DEVICE_CODE'].some(k=>process.env[k]))
    throw Error('Production configuration must not be present in Preview')
  console.log('Verified isolated preview')
}
if (process.env.VERCEL_ENV==='production') {
  if(!canSync(process.env))throw Error('Production favorites configuration missing')
  if (!['MM_SESSION_SECRET','MM_DEVICE_CODE'].every(k=>/^[A-Za-z0-9_-]{43}$/.test(process.env[k]||'')) ||
      process.env.MM_SESSION_SECRET===process.env.MM_DEVICE_CODE) throw Error('Missing access configuration')
  // Audit existing values without changing keys or blocking an otherwise valid deployment.
  const securityIssues=securityConfigIssues(process.env)
  if(securityIssues.length)console.warn('Security configuration audit needs review',securityIssues.join(', '))
  else console.log('Security configuration audit passed format and uniqueness checks')
  let result
  try { result=await download() } catch { throw Error('Market source verification failed') }
  if(result.failed)throw Error('Latest generation invalid')
  const {current,before}=result
  console.log('Market source verified',Object.keys(current.stocks).length,'stocks',Object.keys(current.indices).length,'benchmarks',
    Object.values(current.signals).map(a=>a.length).join('/'),'signals',before?'with previous ranks':'without previous ranks')
  await writeFile('server/initial.mjs','export default '+JSON.stringify(result)+'\n')
}

// Bootstrap the separate, private market directory on the first production build.
// Monthly refreshes and retries run independently of the personal analysis cron.
if(process.env.VERCEL_ENV==='production'){
  const {refreshListings}=await import('../server/listings.mjs')
  try{
    const {updated,counts,sourceDate,supplement}=await refreshListings()
    console.log('US directory verified',updated?'refreshed':'current',counts.total,
      counts.stock,counts.etf,sourceDate||'',supplement||'')
  }catch(error){
    const codes=['header','footer','date','columns','row','duplicate','coverage','turnover','download','size','rollback','storage','state']
    console.warn('US directory pending',codes.includes(error.message)?error.message:'connection or storage')
  }
}
