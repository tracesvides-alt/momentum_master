// Both the private store credential and its independent content key must be present.
export function canSync(env) {
  return env.VERCEL_ENV==='production' && Boolean(env.BLOB_READ_WRITE_TOKEN) &&
    typeof env.MM_FAVORITES_KEY==='string' && /^[A-Za-z0-9_-]{43}$/.test(env.MM_FAVORITES_KEY)
}
