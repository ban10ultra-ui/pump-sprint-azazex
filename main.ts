// Pump.fun Paper Sprint bot (agent-fun/replay/v2) — launch-window strategy.
//
// The harness sends one hello (capital, caps, fees), then a stream of batch
// messages; each batch carries the slot's events, marks and fills, and this
// bot answers with one reply of orders per batch. Orders decided on slot s
// fill at slot s + latency_slots, so every signal below is computed only
// from data the batch stream has already delivered.
//
// Idea: on a bonding curve the payoff is asymmetric only near the launch,
// where a small buy sits low on the curve and a genuine pump pays multiples
// while a dead launch loses at most the stake. Chasing momentum later means
// buying other people's exit. So this bot watches every coin from its
// CreateEvent and decides inside a short launch window (slots 1..6 after
// create) from the opening tape:
//
//   - the curve already holds real SOL (somebody real bought; also lifts the
//     1%-of-reserve order cap enough for a meaningful buy),
//   - the creator's own opening buy is not oversized (an over-committed dev
//     is usually a cluster about to dump),
//   - only a handful of distinct non-creator wallets have bought (a launch
//     bundled by many wallets in its first slots is a dump in waiting),
//   - the creator has not sold, and other wallets' sells are still a small
//     share of buys,
//   - price has not already run vertical against the create price.
//
// Sizing: a small first buy, then up to two adds on later batches while the
// price steps up and the creator still holds — the order cap grows with the
// reserve, so adds are where size actually lands. Total stake per coin is
// capped; exposure across coins is capped; a drawdown guard halts new
// entries well before the competition's 50% drawdown bar.
//
// Exits are fast, because launches resolve in seconds: take profit in two
// steps (bank most of the position at +25%, trail the rest), a stop-loss,
// an immediate exit if the creator sells, a stale exit when trading stops,
// and a hard time stop. Close value is the bonding-curve sell quote net of
// curve fees and the transaction fee.
//
// Guardrail: the run needs a round trip (buy >= 0.01 SOL, then a sell) on
// at least 20 coins. Launch trades normally clear that many times over;
// small probe round trips pace the count as a backstop if launches dry up.
//
// Determinism: no clock, no Math.random, no environment reads. All state
// derives from hello/batch contents and Map insertion order, so two runs
// emit byte-identical replies.

import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

const SOL = 1e9;

// ---- parameters -----------------------------------------------------------
const MIN_AGE = 0; // slots after create before a first buy may be decided
const MAX_AGE = 4; // last slot at which a first buy may be decided
const MIN_RQ = 1.1; // real SOL reserve needed (also makes the 1% cap >= 0.011)
const MAX_RQ = 40; // above this the launch pop is already gone
const MIN_DEV_BUY = 0.1; // creator must have skin in the game
const MAX_DEV_BUY = 2.5; // creator's opening buy, SOL
const MAX_BUYERS = 3; // distinct non-creator buyers in the opening tape
const MAX_SELL_RATIO = 0.3; // others' sell SOL / buy SOL in the opening tape
const MAX_RUNUP = 1.5; // price over create price, minus 1
const STAKE = 0.2; // max SOL per coin
const FIRST_BUY = 0.06;
const ADD_BUY = 0.06;
const MAX_ADDS = 2;
const ADD_MAX_AGE = 60; // adds only while the coin is this young
const ADD_STEP = 1.05; // add only if price >= last buy price * this
const MIN_BUY = 0.011; // smallest buy sent (above the 0.01 round-trip bar)
const BUY_SLIP = 3000; // bps; launches move fast inside the latency
const TP1 = 0.15; // bank TP1_PART of the position at +25% over cost
const TP1_PART = 0.7;
const STOP_LOSS = 0.08;
const TRAIL = 0.1; // trail on the remainder after TP1 (and on peak after +40%)
const TRAIL_ARM = 0.25;
const MAX_HOLD = 200; // slots
const STALE = 40; // exit when no trade for this many slots
const MAX_EXPOSURE = 3; // SOL at cost across positions
const DD_HALT = 0.2; // stop new entries beyond this drawdown from peak
const PROBE_SOL = 0.012;
const PROBE_TARGET = 24; // round trips to secure (guardrail needs 20)
const PROBE_PACE_SLOTS = 2500;
const PROBE_MIN_RQ = 2;

interface CoinRec {
  created: number;
  creator: Pubkey;
  createPrice: number;
  devBuy: number; // creator buy SOL in the create slot
  buyers: Set<string>; // distinct non-creator buyers seen
  buySol: number; // non-creator buy SOL
  sellSol: number; // non-creator sell SOL
  devSold: boolean;
  lastTradeSlot: number;
  decided: boolean; // launch window already used (bought or passed)
}

interface PosRec {
  openedSlot: number;
  invested: number;
  adds: number;
  lastBuyPrice: number;
  peakValue: number;
  tookTp1: boolean;
  exiting: boolean;
  sawFill: boolean;
}

const coins = new Map<Pubkey, CoinRec>();
const positions = new Map<Pubkey, PosRec>();
const probes = new Map<Pubkey, 'buying' | 'selling'>();
const roundTripped = new Set<Pubkey>();
const boughtBig = new Set<Pubkey>();
let firstSlot: number | null = null;
let peakEquity = 0;
let halted = false;

function launchOk(c: CoinRec, now: number, rqSol: number, price: number): boolean {
  const age = now - c.created;
  if (age < MIN_AGE || age > MAX_AGE) return false;
  if (rqSol < MIN_RQ || rqSol > MAX_RQ) return false;
  if (c.devBuy < MIN_DEV_BUY || c.devBuy > MAX_DEV_BUY) return false;
  if (c.devSold) return false;
  if (c.buyers.size < 1 || c.buyers.size > MAX_BUYERS) return false;
  if (c.buySol <= 0 || c.sellSol > MAX_SELL_RATIO * c.buySol) return false;
  if (c.createPrice > 0 && price > c.createPrice * (1 + MAX_RUNUP)) return false;
  return true;
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const now = batch.slot;
    if (firstSlot === null) firstSlot = now;
    const feeBps = state.hello.fees.protocol_bps_fallback + state.hello.fees.creator_bps_fallback;
    const curveFee = feeBps / 10_000;
    const txSol = Number(state.txFeeLamports()) / SOL;
    const orderCap = state.hello.caps.max_orders_per_batch;

    for (const f of batch.fills) {
      if (f.status !== 'filled' || f.client_id.startsWith('_')) continue;
      if (f.side === 'buy' && Number(f.quote_lamports) >= 10_000_000) boughtBig.add(f.mint);
      if (f.side === 'sell' && boughtBig.has(f.mint)) roundTripped.add(f.mint);
    }

    const fresh = new Set<Pubkey>(); // coins with a trade this batch
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        const vt = Number(e.virtual_token_reserves);
        coins.set(e.mint, {
          created: e.slot,
          creator: e.creator,
          createPrice: vt > 0 ? Number(e.virtual_quote_reserves) / vt : 0,
          devBuy: 0,
          buyers: new Set<string>(),
          buySol: 0,
          sellSol: 0,
          devSold: false,
          lastTradeSlot: e.slot,
          decided: false,
        });
      } else if (e.event === 'TradeEvent') {
        fresh.add(e.mint);
        const c = coins.get(e.mint);
        if (c === undefined) continue;
        c.lastTradeSlot = e.slot;
        const sol = Number(e.sol_amount) / SOL;
        if (e.user === c.creator) {
          if (e.is_buy) {
            if (e.slot === c.created) c.devBuy += sol;
          } else {
            c.devSold = true;
          }
        } else if (e.is_buy) {
          c.buyers.add(e.user);
          c.buySol += sol;
        } else {
          c.sellSol += sol;
        }
      }
    }

    const pendingMints = new Set<Pubkey>();
    const pendingSell = new Set<Pubkey>();
    for (const p of state.pending.values()) {
      pendingMints.add(p.order.mint);
      if (p.order.side === 'sell') pendingSell.add(p.order.mint);
    }
    const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));

    const closeValue = (mint: Pubkey): number => {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined || curve === undefined) return 0;
      const mk = marks.get(mint);
      const vq = mk ? Number(mk.virtual_quote_reserves) : Number(curve.virtual_quote_reserves);
      const vt = mk ? Number(mk.virtual_token_reserves) : Number(curve.virtual_token_reserves);
      const tokens = Number(pos.token_amount);
      if (vt + tokens <= 0) return 0;
      return ((tokens * vq) / (vt + tokens) / SOL) * (1 - curveFee) - txSol;
    };
    const priceOf = (mint: Pubkey): number => {
      const curve = state.curves.get(mint);
      if (curve === undefined) return 0;
      const vt = Number(curve.virtual_token_reserves);
      return vt > 0 ? Number(curve.virtual_quote_reserves) / vt : 0;
    };

    let equity = Number(state.cash) / SOL;
    for (const mint of state.positions.keys()) equity += Math.max(0, closeValue(mint));
    if (equity > peakEquity) peakEquity = equity;
    if (peakEquity > 0 && equity < peakEquity * (1 - DD_HALT)) halted = true;

    const orders: OrderInput[] = [];

    // ---- exits -------------------------------------------------------------
    for (const [mint, rec] of positions) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingMints.has(mint)) positions.delete(mint);
        continue;
      }
      rec.sawFill = true;
      if (curve === undefined || curve.complete) continue;
      const c = coins.get(mint);
      const value = closeValue(mint);
      const cost = Number(pos.cost_lamports) / SOL;
      if (value > rec.peakValue) rec.peakValue = value;
      // First take-profit: bank most of the position, trail the rest.
      if (!rec.tookTp1 && !rec.exiting && cost > 0 && value >= cost * (1 + TP1) && !pendingSell.has(mint)) {
        const part = (BigInt(pos.token_amount) * BigInt(Math.round(TP1_PART * 100))) / 100n;
        if (part > 0n && orders.length < orderCap) {
          orders.push({ side: 'sell', mint, token_amount: part.toString(), max_slippage_bps: 10_000 });
          rec.tookTp1 = true;
          continue;
        }
      }
      let exit = rec.exiting;
      if (!exit && c !== undefined && c.devSold) exit = true;
      if (!exit && cost > 0 && value < cost * (1 - STOP_LOSS)) exit = true;
      if (!exit && rec.tookTp1 && value < cost) exit = true; // remainder never round-trips into a loss
      if (!exit && rec.peakValue >= cost * (1 + TRAIL_ARM) && value < rec.peakValue * (1 - TRAIL)) exit = true;
      if (!exit && c !== undefined && now - c.lastTradeSlot > STALE) exit = true;
      if (!exit && now - rec.openedSlot > MAX_HOLD && value < cost * 1.2) exit = true;
      if (!exit) continue;
      rec.exiting = true;
      if (pendingSell.has(mint)) continue;
      if (orders.length >= orderCap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
    }

    // ---- probe sells --------------------------------------------------------
    for (const [mint, phase] of probes) {
      const pos = state.positions.get(mint);
      const curve = state.curves.get(mint);
      if (pos === undefined) {
        if (!pendingMints.has(mint)) probes.delete(mint);
        continue;
      }
      if (curve === undefined || curve.complete || pendingMints.has(mint)) continue;
      if (orders.length >= orderCap) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
      if (phase === 'buying') probes.set(mint, 'selling');
    }

    // ---- entries and adds ---------------------------------------------------
    let free = Number(state.freeCashLamports()) / SOL;
    let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
    let exposure = 0;
    for (const [mint, rec] of positions) {
      const held = state.positions.get(mint);
      exposure += Math.max(rec.invested, held ? Number(held.cost_lamports) / SOL : 0);
    }

    if (!halted) {
      for (const mint of fresh) {
        if (orders.length >= orderCap) break;
        if (pendingMints.has(mint) || probes.has(mint)) continue;
        const curve = state.curves.get(mint);
        const c = coins.get(mint);
        if (curve === undefined || curve.complete || c === undefined) continue;
        const rqSol = Number(curve.real_quote_reserves) / SOL;
        const price = priceOf(mint);
        const rec = positions.get(mint);
        let want: number;
        if (rec === undefined) {
          if (c.decided) continue;
          if (now - c.created > MAX_AGE) {
            c.decided = true;
            continue;
          }
          if (!launchOk(c, now, rqSol, price)) continue;
          if (slotsLeft <= 0) continue;
          want = FIRST_BUY;
        } else {
          if (rec.exiting || !rec.sawFill || rec.tookTp1) continue;
          if (rec.adds >= MAX_ADDS || rec.invested >= STAKE - MIN_BUY) continue;
          if (now - c.created > ADD_MAX_AGE) continue;
          if (c.devSold) continue;
          if (price < rec.lastBuyPrice * ADD_STEP) continue;
          want = Math.min(ADD_BUY, STAKE - rec.invested);
        }
        const capSol = Number(state.maxBuyLamports(mint)) / SOL;
        let amount = Math.min(capSol, want, MAX_EXPOSURE - exposure);
        if (amount > free - txSol) amount = free - txSol;
        if (amount < MIN_BUY) continue;
        const lamports = BigInt(Math.floor(amount * SOL));
        if (lamports < 11_000_000n) continue;
        orders.push({ side: 'buy', mint, quote_lamports: lamports, max_slippage_bps: BUY_SLIP });
        free -= amount + txSol;
        exposure += amount;
        if (rec === undefined) {
          c.decided = true;
          positions.set(mint, {
            openedSlot: now,
            invested: amount,
            adds: 0,
            lastBuyPrice: price,
            peakValue: 0,
            tookTp1: false,
            exiting: false,
            sawFill: false,
          });
          slotsLeft--;
        } else {
          rec.invested += amount;
          rec.adds++;
          rec.lastBuyPrice = price;
        }
      }
    }

    // ---- guardrail probes (backstop) -----------------------------------------
    const elapsed = now - (firstSlot ?? now);
    const paceTarget = Math.min(PROBE_TARGET, Math.floor(elapsed / PROBE_PACE_SLOTS) + 1);
    if (roundTripped.size < paceTarget && probes.size === 0 && slotsLeft > 0 && orders.length < orderCap) {
      const liquid: { mint: Pubkey; rq: number }[] = [];
      for (const mint of fresh) {
        if (positions.has(mint) || probes.has(mint) || pendingMints.has(mint)) continue;
        if (state.positions.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        const rq = Number(curve.real_quote_reserves) / SOL;
        if (rq < PROBE_MIN_RQ) continue;
        liquid.push({ mint, rq });
      }
      liquid.sort((a, b) => {
        const ar = roundTripped.has(a.mint) ? 1 : 0;
        const br = roundTripped.has(b.mint) ? 1 : 0;
        return ar - br || b.rq - a.rq || (a.mint < b.mint ? -1 : 1);
      });
      const pick = liquid[0];
      if (pick !== undefined && free >= PROBE_SOL + 2 * txSol) {
        const capSol = Number(state.maxBuyLamports(pick.mint)) / SOL;
        if (capSol >= PROBE_SOL) {
          orders.push({
            side: 'buy',
            mint: pick.mint,
            quote_lamports: BigInt(Math.floor(PROBE_SOL * SOL)),
            max_slippage_bps: BUY_SLIP,
          });
          probes.set(pick.mint, 'buying');
        }
      }
    }

    // Prune stale coin records to bound memory (positions/probes keep theirs).
    if (coins.size > 4000) {
      for (const [mint, c] of coins) {
        if (coins.size <= 3000) break;
        if (!positions.has(mint) && !probes.has(mint) && now - c.created > 1000) coins.delete(mint);
      }
    }

    return orders;
  },
});
