// Preserve the order of calculate_market_regime in the Streamlit version.
export function classifyRegime({vix,spy,sma50,sma200}) {
  if (![vix,spy,sma50,sma200].every(v=>Number.isFinite(v) && v>0))return null
  if (vix<15 && spy>sma50)return 'extreme_greed'
  if (vix<20 && spy>sma50)return 'greed'
  if (vix>30 || spy<sma200)return 'extreme_fear'
  if (vix>25 || spy<sma50)return 'fear'
  return 'neutral'
}

export const regimeLabels={
  extreme_greed:'極端な強気',greed:'強気',neutral:'中立',fear:'弱気',extreme_fear:'極端な弱気'
}
