"""Run from repository root. Compare deterministic synthetic bars without live feeds or credentials."""
import ast
import json
import subprocess
import numpy as np
import pandas as pd
f=next(f for f in ast.parse(open('market_logic.py',encoding='utf8').read()).body if getattr(f,'name',None)=='get_todays_signals')
exec(compile(ast.Module(body=[f],type_ignores=[]),'market_logic.py','exec'))
g=np.random.default_rng(187)
h={}
for i in range(600):
 n=55+i%198
 c=100*np.exp(g.normal(0,.035,n).cumsum())
 o=c*np.exp(g.normal(0,.03,n))
 h[str(i)]=pd.DataFrame(dict(Close=c,High=np.maximum(c,o)*1.01,Low=np.minimum(c,o)*.99,Open=o,Volume=g.integers(100,2000,n)))
r=get_todays_signals(h)
expected={x['Ticker']:[{'group':k,'reason':x['Reason']}] for k,v in r.items() for x in v}
inputdata=[d.rename(columns=str.lower).to_dict('records') for d in h.values()]
out=json.loads(subprocess.check_output(['node','--input-type=module','-e',"""import {technical} from './web/server/technical.mjs'; import fs from 'node:fs'; console.log(JSON.stringify(JSON.parse(fs.readFileSync(0)).map(v=>technical(v).signals)))"""],input=json.dumps(inputdata).encode()))
counts = {k:len(v) for k,v in r.items()}
mismatch = [i for i,x in enumerate(out) if x!=expected.get(str(i),[])]
print(counts, 'mismatches:', mismatch)
assert len(out)==len(h) and all(counts.values()) and not mismatch
