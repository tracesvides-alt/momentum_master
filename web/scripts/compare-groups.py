"""Offline reconciliation against the existing Python app, with no network or notifications."""
import json
from pathlib import Path
import subprocess
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from momentum_views import PERIODS, market, rank_themes  # noqa: E402

DRIVER = """
import fs from 'node:fs'
import {readStocks} from './server/market.mjs'
import {universe} from './server/universe.mjs'
import {themeTable,sectorTable} from './src/industries.mjs'
import {periods} from './src/market.mjs'
const current={...readStocks(fs.readFileSync(0,'utf8')),universe}
const results={}
for(const p of Object.keys(periods)) {
  results[p]={
    etfs:['top','bottom'].map(side=>themeTable(current,p,side).slice(0,10).map(r=>r.ticker)),
    sectors:sectorTable(current,p)
  }
}
process.stdout.write(JSON.stringify(results))
"""


def compare(path):
    csv = path.read_bytes()
    output = subprocess.run(['node', '--input-type=module', '-e', DRIVER], cwd=ROOT / 'web',
                            input=csv, stdout=subprocess.PIPE, check=True)
    result = json.loads(output.stdout)
    frame = pd.read_csv(path)
    groups = {key.strip().split(' ', 1)[-1]: frame[frame.Ticker.isin(tickers)]
              for key, tickers in market.SECTOR_DEFINITIONS.items()}
    groups = {key: rows for key, rows in groups.items() if not rows.empty}
    for period in PERIODS:
        actual = result[period]
        expected = [rows.Ticker.tolist() for rows in rank_themes(frame, period)]
        if actual['etfs'] != expected:
            raise ValueError(f'{path.name}: ETF ranking differs for {period}')
        order = sorted(groups, key=lambda key: groups[key][period].mean(), reverse=True)
        if order != [item['english'] for item in actual['sectors']]:
            raise ValueError(f'{path.name}: industry order differs for {period}')
        for key, item in zip(order, actual['sectors']):
            group = groups[key]
            members = item['members']
            if (abs(item['change'] - group[period].mean()) > 1e-10 or
                    item['winners'] != (group[period] > 0).sum() or
                    sorted(row['ticker'] for row in members) != sorted(group.Ticker) or
                    any(abs(a['change'] - b) > 1e-10 for a, b in
                        zip(members, group[period].sort_values(ascending=False)))):
                raise ValueError(f'{path.name}: {key} differs for {period}')
    print(f'{path.parent.name}: {len(PERIODS)*2} ETF lists, '
          f'{len(groups)*len(PERIODS)} industry averages, ranks and member lists matched')


if __name__ == '__main__':
    for source in (sys.argv[1:] or [ROOT / 'data/momentum_cache.csv']):
        compare(Path(source))
