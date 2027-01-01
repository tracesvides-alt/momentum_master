import {createHash,randomUUID,timingSafeEqual} from 'node:crypto'
import {jwtVerify,SignJWT} from 'jose'
const host='momentum-master-self.vercel.app'
const cookie='__Host-mm'
const life=30*86400
const digest=value=>createHash('sha256').update(value).digest()
const valid=value=>typeof value==='string' && /^[a-zA-Z0-9_-]{43}$/.test(value)
const setCookie=(res,token)=>res.setHeader('Set-Cookie',cookie+'='+token+'; Path=/; Max-Age='+(token?life:0)+'; HttpOnly; Secure; SameSite=Strict')

// Login and logout are confined to /api/market. Other routes share verification only.
export function ownerRoute({env,clock=Date.now,session=false},handler) {
  return async (req,res)=>{
    res.setHeader('Cache-Control','private, no-store, max-age=0')
    res.setHeader('CDN-Cache-Control','no-store')
    res.setHeader('Vercel-CDN-Cache-Control','no-store')
    res.setHeader('Content-Type','application/json; charset=utf-8')
    res.setHeader('X-Content-Type-Options','nosniff')
    res.setHeader('Cross-Origin-Resource-Policy','same-origin')
    res.setHeader('Vary','Cookie, Origin')
    const send=(status,body={})=>{res.statusCode=status;res.end(JSON.stringify(body))}
    const headers=req.headers
    const {MM_DEVICE_CODE:code,MM_SESSION_SECRET:secret}=env
    if(env.VERCEL_ENV!=='production' || headers.host!==host || !valid(code) || !valid(secret) || code===secret)return send(404)
    const methods=session?['GET','POST','DELETE']:['GET','PUT']
    if(!methods.includes(req.method))return send(405)
    if(req.url.includes('?') || (headers['sec-fetch-site'] && headers['sec-fetch-site']!=='same-origin') ||
       ((req.method!=='GET' || headers.origin) && headers.origin!=='https://'+host))return send(403)
    const key=digest(secret+'.'+code)
    const now=Math.floor(clock()/1000)
    if(req.method==='DELETE') {
      setCookie(res,'')
      return send(200,{signedOut:true})
    }
    if(req.method==='POST') {
      if(headers['content-type']?.split(';')[0]!=='application/json' || +headers['content-length']>512)return send(400)
      let input
      try {input=(typeof req.body==='string'?JSON.parse(req.body):req.body)?.code} catch {return send(400)}
      if(!valid(input) || !timingSafeEqual(digest(input),digest(code)))return send(401)
      const token=await new SignJWT({}).setProtectedHeader({alg:'HS256',typ:'JWT'}).setIssuer(host)
        .setSubject('owner').setAudience('market').setJti(randomUUID()).setIssuedAt(now).setExpirationTime(now+life).sign(key)
      setCookie(res,token)
      return send(200,{expires:(now+life)*1000})
    }
    const token=(headers.cookie||'').split(';').map(s=>s.trim()).find(s=>s.startsWith(cookie+'='))?.slice(cookie.length+1)
    if(!token)return send(401)
    let expires
    try {
      const {payload}=await jwtVerify(token,key,{algorithms:['HS256'],issuer:host,subject:'owner',audience:'market',
        requiredClaims:['exp','iat','jti'],maxTokenAge:life,currentDate:new Date(clock())})
      expires=payload.exp*1000
    }catch {return send(401)}
    try {
      const result=await handler(req,expires)
      if(expires<=clock())return send(401)
      return send(result.status,result.body)
    } catch {return send(503)}
  }
}
