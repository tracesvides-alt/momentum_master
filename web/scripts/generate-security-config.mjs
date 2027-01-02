import {randomBytes} from 'node:crypto'
import {open,realpath,stat,unlink} from 'node:fs/promises'
import {basename,dirname,isAbsolute,join,relative,sep} from 'node:path'
import {fileURLToPath} from 'node:url'
import {securityNames} from '../server/security-config.mjs'

async function main(args) {
  if(args.length!==2 || args[0]!=='--output' || !isAbsolute(args[1]))throw Error('Invalid arguments')
  const root=await realpath(fileURLToPath(new URL('../../',import.meta.url)))
  const parent=await realpath(dirname(args[1]))
  const directory=await stat(parent)
  if(!directory.isDirectory() || (process.platform!=='win32' &&
    ((directory.mode&0o077)!==0 || directory.uid!==process.getuid())))throw Error('Invalid directory')
  const rel=relative(root,parent)
  if(rel==='' || (rel!=='..' && !rel.startsWith('..'+sep) && !isAbsolute(rel)))throw Error('Invalid destination')
  const path=join(parent,basename(args[1]))
  const file=await open(path,'wx',0o600)
  try {
    try {
      const values=securityNames.map(name=>name+'='+randomBytes(32).toString('base64url'))
      await file.writeFile(values.join('\n')+'\n','utf8')
    } finally {await file.close()}
  } catch(error) {
    await unlink(path)
    throw error
  }
}

try {
  await main(process.argv.slice(2))
  console.log('Created a private configuration file outside the repository')
} catch {
  console.error('Could not create configuration. Use --output with a new absolute path outside the repository.')
  process.exitCode=1
}
