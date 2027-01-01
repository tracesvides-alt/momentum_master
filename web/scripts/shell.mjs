import { createHash } from 'node:crypto'
import { readFile, readdir, writeFile } from 'node:fs/promises'

// Cache a closed list of static files. Never capture dynamic pages, auth callbacks or API responses.
const files = ['/index.html','/app.webmanifest','/icon.svg','/icon-192.png','/icon-512.png','/mask-512.png',
  ...(await readdir('dist/assets')).filter(f => /\.(js|css|woff2)$/.test(f)).sort().map(f => '/assets/' + f)]
const hash = createHash('sha256')
for (const file of files) hash.update(file).update(await readFile('dist' + file))
const version = 'mm-ui-' + hash.digest('hex').slice(0,16)
const worker = `
const name = ${JSON.stringify(version)}
const files = ${JSON.stringify(files)}
self.addEventListener('install', event => event.waitUntil((async () => {
  const cache = await caches.open(name)
  const results = await Promise.all(files.map(async path => {
    const response = await fetch(path, { redirect:'error', cache:'no-cache' })
    const mime = response.headers.get('content-type') || ''
    if (!response.ok || (path !== '/index.html' && mime.includes('text/html'))) throw Error('Unexpected asset')
    if (path === '/index.html' && !(await response.clone().text()).includes('id="root"')) throw Error('Unexpected page')
    return [path, response]
  }))
  await Promise.all(results.map(([path, response]) => cache.put(path, response)))
  await self.skipWaiting()
})()))
self.addEventListener('activate', event => event.waitUntil((async () => {
  for (const key of await caches.keys()) if (key.startsWith('mm-ui-') && key !== name) await caches.delete(key)
  await self.clients.claim()
})()))
self.addEventListener('fetch', event => {
  const req = event.request
  const u = new URL(req.url)
  if (req.method !== 'GET' || u.origin !== self.location.origin || u.search || req.headers.has('authorization')) return
  const path = u.pathname
  if (req.mode === 'navigate' && (path === '/' || path === '/index.html')) {
    event.respondWith(fetch(req).catch(async () => (await caches.open(name)).match('/index.html')))
  } else if (files.includes(path) && path !== '/index.html') {
    event.respondWith((async () => (await (await caches.open(name)).match(path)) || fetch(req))())
  }
})
`
await writeFile('dist/sw.js', worker)
