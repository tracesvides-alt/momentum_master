// Reports only configuration names and fixed reason codes. Values never leave this module.
export const securityNames=['MM_DEVICE_CODE','MM_SESSION_SECRET','MM_FAVORITES_KEY','CRON_SECRET']

export function securityConfigIssues(env) {
  const issues=[]
  const seen=new Map()
  for(const name of securityNames) {
    const value=env[name]
    if(typeof value!=='string' || !value) {
      issues.push(name+':missing')
      continue
    }
    if(name==='CRON_SECRET') {
      if(!/^\S{32,}$/.test(value))issues.push(name+':format')
    } else {
      const bytes=Buffer.from(value,'base64url')
      if(!/^[A-Za-z0-9_-]{43}$/.test(value) || bytes.length!==32 ||
        bytes.toString('base64url')!==value)issues.push(name+':format')
    }
    if(seen.has(value))issues.push(seen.get(value)+'/'+name+':reuse')
    else seen.set(value,name)
  }
  return issues
}
