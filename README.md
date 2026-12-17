# PumpFlow Sentinel — Dec 17

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/duyplus2022/pump6h-wave-sentinel-dec17/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/duyplus2022/pump6h-wave-sentinel-dec17/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)

A deterministic paper-trading bot for make.fun's `pumpfun-replay` template
(`pumpfun-forward-6h`, ranked by net PnL). It trades 10 SOL of paper money on a
6-hour pump.fun bonding-curve replay. No real funds are traded.

## Strategy

Three passive entry branches. Every buy carries a tight `max_slippage_bps`, so a
fill only lands near the decision-time price — a dip entry never chases a pump
that has already left.

1. **Graduation Magnet** — coins holding 48–70 SOL of real reserve with positive
   recent net flow. Close enough to the ~85 SOL graduation line that momentum
   usually carries them through; the harness closes the position at completion.
2. **Retail Micro-Pullback** — established coins (12–48 SOL real reserve) that
   dipped 10–25% off their recent peak while flow is roughly flat. Buy the dip,
   sell the bounce.
3. **Deep-Dip Reversion** — coins down 28%+ from their peak that are still
   trading with buyers returning. Small stake, fast exit.

## Risk shell

- Per-position exits: stop-loss −13%, take-profit +18% (half) / +38% (rest),
  trailing stop 12% armed at +6%, 800-slot time stop, a big-sell tripwire
  (any single sell ≥ 1 SOL on a held coin), a fade exit for coins that stop
  trading, and a pre-graduation profit lock at 82 SOL real reserve.
- Equity drawdown brake: stakes halve past 25% drawdown; new entries stop
  past 40%.
- Guardrail governor: pace probes (0.06 SOL on liquid coins) keep the count of
  coins with a completed round trip above the 20-coin minimum bar with margin.

## Determinism

The bot is a pure function of the batch stream: no clock reads, no
`Math.random`, no environment reads. Iteration follows first-seen mint order,
so two executions of the same stream produce byte-identical replies, as the
harness requires.

## Layout

- `main.ts` — the strategy (run by the grader as `node /bot/main.ts`).
- `vendor/makefun-bot.ts` — the house SDK shim, vendored byte-identical.

## License

MIT — see `LICENSE`.
