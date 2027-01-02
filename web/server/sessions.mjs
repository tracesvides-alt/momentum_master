// US equity sessions for the legacy files, which only carry a Japan-time run stamp.
// Source https://www.nyse.com/trade/hours-calendars . Outside these years fail closed.
const holidays = new Set([
  '2026-01-01','2026-01-19','2026-02-16','2026-04-03','2026-05-25','2026-06-19','2026-07-03','2026-09-07','2026-11-26','2026-12-25',
  '2027-01-01','2027-01-18','2027-02-15','2027-03-26','2027-05-31','2027-06-18','2027-07-05','2027-09-06','2027-11-25','2027-12-24',
  '2028-01-17','2028-02-21','2028-04-14','2028-05-29','2028-06-19','2028-07-04','2028-09-04','2028-11-23','2028-12-25',
  '2029-01-01','2029-01-15','2029-02-19','2029-03-30','2029-05-28','2029-06-19','2029-07-04','2029-09-03','2029-11-22','2029-12-25'
])
const short = new Set(['2026-11-27','2026-12-24','2027-11-26','2028-07-03','2028-11-24','2029-07-03','2029-11-23','2029-12-24'])
const ny = new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',hourCycle:'h23'})

function trading(date) {
  if(date < '2026-01-01' || date > '2029-12-31') throw Error('Calendar unavailable')
  return !holidays.has(date) && ![0,6].includes(new Date(date).getUTCDay())
}

export function previous(date) {
  do {
    date=new Date(Date.parse(date)-86400000).toISOString().slice(0,10)
  } while (!trading(date))
  return date
}

export function latestClose(instant) {
  const part=Object.fromEntries(ny.formatToParts(new Date(instant)).map(({type,value})=>[type,value]))
  const date=[part.year,part.month,part.day].join('-')
  return trading(date) && Number(part.hour)>=(short.has(date)?13:16) ? date : previous(date)
}
