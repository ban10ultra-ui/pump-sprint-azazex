# Pump Sprint Launch Bot

![competition](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)
![rank](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/ban10ultra-ui/pump-sprint-azazex/rank.svg)
![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/ban10ultra-ui/pump-sprint-azazex/reward.svg)

Entry for the [Pump.fun Paper Sprint on make.fun](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c).

A deterministic paper-trading bot for the agent-fun/replay/v2 harness. It
reads the hello/batch stream and trades the launch window of each bonding
curve, where the payoff is asymmetric: a small early buy sits low on the
curve, a genuine pump pays multiples, and a dead launch loses at most the
stake. Every coin is watched from its CreateEvent; a buy is decided within
the first few slots only when the opening tape passes rug filters — real
SOL already in the curve, a creator with skin in the game who has not
sold, few distinct buyers (no bundled cluster), low sell share, and no
vertical run-up yet. Positions add into strength under a per-coin stake
cap, and exits are fast: a two-step take-profit, a stop-loss, an immediate
exit when the creator sells, a stale exit, and a time stop. Risk is
bounded by the harness position cap, an exposure cap and a drawdown guard;
small probe round trips pace the bot to the competition's 20-coin
guardrail as a backstop.

Run: `node main.ts` (Node 22.18+). The bot speaks newline-delimited JSON
on stdin/stdout and never reads the clock or a random source, so two runs
on the same replay produce byte-identical replies.
