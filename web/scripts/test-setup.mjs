import {writeFile} from 'node:fs/promises'
await writeFile('server/initial.mjs','export default null\n')
