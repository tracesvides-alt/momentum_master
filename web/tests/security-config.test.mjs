import {test} from 'node:test'
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {mkdtemp,readFile,rm,stat,writeFile} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {spawnSync} from 'node:child_process'
import {fileURLToPath} from 'node:url'
import {securityNames,securityConfigIssues} from '../server/security-config.mjs'

const script=fileURLToPath(new URL('../scripts/generate-security-config.mjs',import.meta.url))
const repo=fileURLToPath(new URL('../../',import.meta.url))
const generated=()=>Object.fromEntries(securityNames.map(name=>[name,randomBytes(32).toString('base64url')]))

test('形式と欠落、再利用を秘密値なしで報告する',()=>{
  const env=generated()
  assert.deepEqual(securityConfigIssues(env),[])
  const invalid={...env,MM_SESSION_SECRET:env.MM_DEVICE_CODE,MM_FAVORITES_KEY:'bad',CRON_SECRET:''}
  const issues=securityConfigIssues(invalid)
  assert.deepEqual(issues,[
    'MM_DEVICE_CODE/MM_SESSION_SECRET:reuse','MM_FAVORITES_KEY:format','CRON_SECRET:missing'
  ])
  for(const value of Object.values(env))assert.ok(!issues.join(',').includes(value))
  assert.ok(securityConfigIssues({...env,CRON_SECRET:'x'.repeat(31)}).includes('CRON_SECRET:format'))
  assert.ok(securityConfigIssues({...env,MM_DEVICE_CODE:'x'.repeat(43)}).includes('MM_DEVICE_CODE:format'))
  assert.ok(securityConfigIssues({...env,CRON_SECRET:env.MM_FAVORITES_KEY})
    .includes('MM_FAVORITES_KEY/CRON_SECRET:reuse'))
})

test('生成は独立した乱数を外部の新規ファイルだけに保存する',async()=>{
  const dir=await mkdtemp(join(tmpdir(),'mm-security-test-'))
  try {
    const output=join(dir,'secrets.env')
    const run=(...args)=>spawnSync(process.execPath,[script,...args],{encoding:'utf8'})
    const result=run('--output',output)
    assert.equal(result.status,0)
    const raw=await readFile(output,'utf8')
    const env=Object.fromEntries(raw.trim().split('\n').map(line=>line.split('=')))
    assert.deepEqual(securityConfigIssues(env),[])
    assert.equal(new Set(Object.values(env)).size,securityNames.length)
    assert.equal((await stat(output)).mode&0o077,0)
    for(const value of Object.values(env))assert.ok(!(result.stdout+result.stderr).includes(value))
    assert.notEqual(run('--output',output).status,0)
    assert.equal(await readFile(output,'utf8'),raw)
    assert.notEqual(run('--output',join(repo,'forbidden-secret.env')).status,0)
    assert.notEqual(run('--output','relative.env').status,0)
    await writeFile(join(dir,'existing'),'unchanged')
    assert.notEqual(run('--output',join(dir,'existing')).status,0)
    assert.equal(await readFile(join(dir,'existing'),'utf8'),'unchanged')
  } finally {await rm(dir,{recursive:true,force:true})}
})
