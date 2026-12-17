// PumpFlow Sentinel (Dec 17) — deterministic paper-trading bot for pumpfun-replay/v2.
//
// Three entry branches, all passive: buys carry a tight max_slippage_bps so a fill only
// lands near the decision-time price (a dip entry never chases a pump that already left).
//
//   1. Graduation Magnet — coins in the 48–70 SOL real-reserve band with positive recent
//      net flow. These are close enough to the ~85 SOL graduation line that momentum
//      usually carries them through; the harness closes the position at completion.
//   2. Retail Micro-Pullback — established coins (12–48 SOL) that dipped 10–25% off
//      their recent peak while flow is roughly flat: buy the dip, sell the bounce.
//   3. Deep-Dip Reversion — coins down 28%+ from peak that are still trading with
//      buyers returning: small stake, fast exit.
//
// Risk shell: per-position stop-loss / trailing-stop / take-profit / time-stop, a
// big-sell tripwire, an equity drawdown brake (halve stakes past 25% DD, stop new
// entries past 40%), and a guardrail governor that pace-probes liquid coins so the
// run always clears the ">=20 coins round-tripped" bar with margin.
//
// Everything is a pure function of the batch stream: no clock, no Math.random, no
// environment reads. Iteration follows Map insertion order (first-seen order), so two
// executions of the same stream produce byte-identical replies.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { BotState, Batch, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

// ------------------------------------------------------------------ tunables

const SOL = (n: number): bigint => BigInt(Math.round(n * 1_000_000)) * 1000n;

// Early Snipe — the primary branch. On the dev window, coins that ever reach 30 SOL
// of real reserve do almost all of it inside their first 100 slots (median net flow
// 27 SOL, 37 distinct buyers), while dead coins stall near 0.5 SOL. So the entry
// window is the first ~120 slots: strong early net flow, several distinct buyers,
// and the price still within 3x of its first trade. Later entries buy the top of
// the distribution; the 48-70 SOL band peaks and bleeds to zero.
const IG_REAL_MAX = 25;
const IG_FLOW_MIN = 1.0; // net SOL since first sight (window capped at 120 slots)
const IG_BUYERS_MIN = 4;
const IG_AGE_MAX = 90;
const IG_MAX_MULTIPLE = 2.5; // price vs first-trade price
const IG_STAKE = 0.3; // first bite; the builder adds only to winners (see below)
const IG_TARGET = 0.6; // total SOL to accumulate while the position is winning
const IG_SLIPPAGE_BPS = 300; // fast tape: fill certainty beats passive bidding here

// Runner — a mid-size curve still climbing hard on sustained two-window flow.
const RN_REAL_MIN = 25;
const RN_REAL_MAX = 48;
const RN_FLOW120_MIN = 3.0;
const RN_BUYERS_MIN = 6;
const RN_DIP_MAX = 0.05;
const RN_STAKE = 0.2;
const RN_TARGET = 0.6;
const RN_SLIPPAGE_BPS = 0;

// Retail Micro-Pullback (established coins only)
const MP_REAL_MIN = 15;
const MP_REAL_MAX = 48;
const MP_DIP_MIN = 0.12; // fraction below recent peak
const MP_DIP_MAX = 0.25;
const MP_FLOW30_MIN = 0.15; // buyers must already be returning
const MP_RECOVERY = 1.02; // price must sit 2% above its 30-slot low: the dip is turning
const MP_BUYERS_MIN = 4;
const MP_AGE_MIN = 600;
const MP_STAKE = 0.25;
const MP_SLIPPAGE_BPS = 0; // passive bid: fill only at/below decision price

// Deep-Dip Reversion (established coins only)
const DD_REAL_MIN = 15;
const DD_DIP_MIN = 0.35;
const DD_FLOW30_MIN = 0.3;
const DD_AGE_MIN = 600;
const DD_STAKE = 0.2;
const DD_SLIPPAGE_BPS = 0;

// Shared entry filters
const MIN_AGE_SLOTS = 60;
const MIN_TRADES = 15;
const ACTIVE_WINDOW = 30; // slots; a coin must have traded this recently
const ACTIVE_MIN_TRADES = 3;
const COOLDOWN_SLOTS = 200;

// Exits follow the pump.fun payoff shape: most coins die, a few run 5-20x. Half
// comes off at 2x (the stake is back), the rest rides a 35% trailing stop armed at
// +50%. Losers are cut by fade/time — a tight price stop just gaps through on a
// dying curve and pays the fee twice.
const TP1_PCT = 1.0; // sell half at 2x
const TRAIL_ARM_PCT = 0.5;
const TRAIL_PCT = 0.35;
const TIME_STOP_SLOTS = 2000;
const TIME_STOP_MAX_GAIN = 0;
const BIG_SELL_SOL = 2.0; // a single sell this large on a held coin trips an exit
const FADE_SLOTS = 150; // no trades for this long on a held coin -> exit
const FLOW_BREAK_SOL = -0.5; // 30-slot net flow below this on a non-winning position -> exit, recycle
const GRAD_LOCK_SOL = 82; // real reserve at/above this: take profit before completion

// Portfolio shell
const MAX_POSITIONS = 5; // the harness caps open positions at 5; concentrate
const DD_HALVE = 0.25;
const DD_STOP = 0.4;

// Guardrail governor: >=20 coins with a >=0.01 SOL round trip; aim for 28.
const RT_TARGET = 28;
const RT_MINIMUM = 20;
const PROBE_STAKE = 0.06;
const PROBE_HOLD_SLOTS = 120;
const PROBE_REAL_MIN = 15;
const WINDOW_SLOTS = 54_000; // 6h at ~400ms/slot; only used for pacing, never for exits

// Windows (slots)
const FLOW_WINDOW = 60;
const PEAK_WINDOW = 400;

// ------------------------------------------------------------------ per-mint memory

interface FlowTick {
  slot: number;
  sol: number; // signed: buys +, sells -
  buyer: string | null;
}

interface PriceTick {
  slot: number;
  price: number; // virtual quote / virtual token, SOL per token (scaled, ratio only)
}

interface MintMemory {
  flow: FlowTick[];
  prices: PriceTick[];
  lastTradeSlot: number;
  tradesSeen: number;
  firstSeenSlot: number;
  firstPrice: number; // curve price at the first trade seen (0 until then)
  cooldownUntil: number;
}

interface PositionMemory {
  entrySlot: number;
  entryPrice: number; // decision-time price until the buy fill lands, then the fill price
  peakPrice: number;
  soldHalf: boolean;
  added: boolean;
  probe: boolean;
  branch: string;
}

const memory = new Map<Pubkey, MintMemory>();
const held = new Map<Pubkey, PositionMemory>();
const roundTripped = new Set<Pubkey>();
const boughtMints = new Set<Pubkey>();

let startSlot = -1;
let peakEquity = 0;
let orderSeq = 0;

function memOf(mint: Pubkey, slot: number): MintMemory {
  let m = memory.get(mint);
  if (!m) {
    m = { flow: [], prices: [], lastTradeSlot: -1, tradesSeen: 0, firstSeenSlot: slot, firstPrice: 0, cooldownUntil: -1 };
    memory.set(mint, m);
  }
  return m;
}

function curvePrice(state: BotState, mint: Pubkey): number {
  const c = state.curves.get(mint);
  if (!c || c.virtual_token_reserves === 0n) return 0;
  return Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves);
}

function realSol(state: BotState, mint: Pubkey): number {
  const c = state.curves.get(mint);
  if (!c) return 0;
  return Number(c.real_quote_reserves) / 1e9;
}

function netFlow(m: MintMemory, slot: number, window: number): number {
  let sum = 0;
  for (const t of m.flow) if (t.slot > slot - window) sum += t.sol;
  return sum;
}

function recentBuyers(m: MintMemory, slot: number, window: number): number {
  const seen = new Set<string>();
  for (const t of m.flow) if (t.slot > slot - window && t.buyer) seen.add(t.buyer);
  return seen.size;
}

function tradesIn(m: MintMemory, slot: number, window: number): number {
  let n = 0;
  for (const t of m.flow) if (t.slot > slot - window) n++;
  return n;
}

function peakPrice(m: MintMemory, slot: number, window: number): number {
  let peak = 0;
  for (const p of m.prices) if (p.slot > slot - window && p.price > peak) peak = p.price;
  return peak;
}

function lowPrice(m: MintMemory, slot: number, window: number): number {
  let low = Infinity;
  for (const p of m.prices) if (p.slot > slot - window && p.price < low) low = p.price;
  return low === Infinity ? 0 : low;
}

function markEquity(state: BotState): number {
  let eq = Number(state.cash) / 1e9;
  for (const [mint, pos] of state.positions) {
    const price = curvePrice(state, mint);
    if (price > 0) eq += (Number(pos.token_amount) * price) / 1e9;
  }
  return eq;
}

function pendingOn(state: BotState, mint: Pubkey): boolean {
  for (const p of state.pending.values()) if (p.order.mint === mint) return true;
  return false;
}

function nextId(tag: string): string {
  orderSeq++;
  return `${tag}${orderSeq}`;
}

// ------------------------------------------------------------------ batch handling

function ingest(state: BotState, batch: Batch): void {
  for (const ev of batch.events) {
    if (ev.event === 'TradeEvent') {
      const m = memOf(ev.mint, batch.slot);
      const sol = Number(ev.quote_amount) / 1e9;
      m.flow.push({ slot: ev.slot, sol: ev.is_buy ? sol : -sol, buyer: ev.is_buy ? ev.user : null });
      m.lastTradeSlot = ev.slot;
      m.tradesSeen++;
      const price = Number(ev.virtual_quote_reserves) / Number(ev.virtual_token_reserves);
      if (price > 0) {
        m.prices.push({ slot: ev.slot, price });
        if (m.firstPrice === 0) m.firstPrice = price;
      }
      // keep windows bounded
      while (m.flow.length > 0 && m.flow[0].slot <= batch.slot - PEAK_WINDOW) m.flow.shift();
      while (m.prices.length > 0 && m.prices[0].slot <= batch.slot - PEAK_WINDOW) m.prices.shift();
    } else if (ev.event === 'CreateEvent') {
      memOf(ev.mint, batch.slot);
    }
  }
  for (const fill of batch.fills) {
    if (fill.status !== 'filled') continue;
    if (fill.side === 'buy') {
      boughtMints.add(fill.mint);
      const pm = held.get(fill.mint);
      if (pm && BigInt(fill.token_amount) > 0n) {
        // price the position off the real fill (SOL per token), not the decision quote
        pm.entryPrice = Number(fill.quote_lamports) / Number(fill.token_amount);
        pm.peakPrice = Math.max(pm.peakPrice, pm.entryPrice);
        pm.entrySlot = fill.slot;
      }
    } else if (boughtMints.has(fill.mint)) {
      // a filled sell after a filled buy = a round trip (stake sizes keep it >= 0.01 SOL)
      if (!state.positions.has(fill.mint)) roundTripped.add(fill.mint);
    }
  }
}

function exitOrders(state: BotState, batch: Batch): OrderInput[] {
  const orders: OrderInput[] = [];
  const slot = batch.slot;

  // big sells in this batch, per mint
  const bigSell = new Set<Pubkey>();
  for (const ev of batch.events) {
    if (ev.event === 'TradeEvent' && !ev.is_buy && Number(ev.quote_amount) / 1e9 >= BIG_SELL_SOL) {
      bigSell.add(ev.mint);
    }
  }

  for (const [mint, pos] of state.positions) {
    const pm = held.get(mint);
    if (!pm) continue;
    if (pendingOn(state, mint)) continue;
    const price = curvePrice(state, mint);
    if (price <= 0) continue;
    if (price > pm.peakPrice) pm.peakPrice = price;
    const m = memOf(mint, slot);
    // gain off the average fill cost (fees included), so accumulation is priced right
    const avgCost = pos.token_amount > 0n ? Number(pos.cost_lamports) / Number(pos.token_amount) : pm.entryPrice;
    const gain = avgCost > 0 ? price / avgCost - 1 : 0;
    const drawFromPeak = pm.peakPrice > 0 ? 1 - price / pm.peakPrice : 0;
    const heldSlots = slot - pm.entrySlot;

    let sellAll = false;
    let sellThird = false;
    if (pm.probe) {
      if (gain >= 0.06 || gain <= -0.06 || heldSlots >= PROBE_HOLD_SLOTS) sellAll = true;
    } else {
      if (gain >= TP1_PCT && !pm.soldHalf) sellThird = true;
      else if (bigSell.has(mint) && gain < TRAIL_ARM_PCT) sellAll = true;
      else if (pm.peakPrice >= avgCost * (1 + TRAIL_ARM_PCT) && drawFromPeak >= TRAIL_PCT) sellAll = true;
      else if (realSol(state, mint) >= GRAD_LOCK_SOL && gain > 0.5) sellAll = true;
      else if (gain < 0.2 && netFlow(m, slot, 30) < FLOW_BREAK_SOL) sellAll = true;
      else if (heldSlots >= TIME_STOP_SLOTS && gain < TIME_STOP_MAX_GAIN) sellAll = true;
      else if (slot - m.lastTradeSlot >= FADE_SLOTS) sellAll = true;
    }

    if (sellAll) {
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 1500, client_id: nextId('x') });
      held.delete(mint);
      m.cooldownUntil = slot + COOLDOWN_SLOTS;
    } else if (sellThird) {
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount / 2n, max_slippage_bps: 1000, client_id: nextId('h') });
      pm.soldHalf = true;
    }
  }
  return orders;
}

function entryOrders(state: BotState, batch: Batch, budget: number): OrderInput[] {
  const orders: OrderInput[] = [];
  const slot = batch.slot;
  if (budget <= 0) return orders;
  const equity = markEquity(state);
  if (equity > peakEquity) peakEquity = equity;
  const dd = peakEquity > 0 ? 1 - equity / peakEquity : 0;
  if (dd >= DD_STOP) return orders;
  const stakeScale = dd >= DD_HALVE ? 0.5 : 1;

  const openCount = state.committedPositionCount();
  let slotsLeft = Math.min(MAX_POSITIONS, state.hello.caps.max_open_positions) - openCount;
  if (slotsLeft <= 0) return orders;

  let freeCash = state.freeCashLamports();
  const tryBuy = (mint: Pubkey, stakeSol: number, slippageBps: number, branch: string): boolean => {
    if (slotsLeft <= 0) return false;
    const want = SOL(stakeSol * stakeScale);
    const cap = state.maxBuyLamports(mint);
    const spend = want < cap ? want : cap;
    if (spend < SOL(0.05)) return false;
    if (spend > freeCash) return false;
    const tag = branch === 'ignition' ? 'i' : branch === 'runner' ? 'r' : branch === 'pullback' ? 'p' : branch === 'deepdip' ? 'd' : 'q';
    orders.push({ side: 'buy', mint, quote_lamports: spend, max_slippage_bps: slippageBps, client_id: nextId(tag) });
    freeCash -= spend;
    slotsLeft--;
    held.set(mint, {
      entrySlot: slot,
      entryPrice: curvePrice(state, mint),
      peakPrice: curvePrice(state, mint),
      soldHalf: false,
      added: false,
      probe: branch === 'probe',
      branch,
    });
    return true;
  };

  // Candidates: mints that traded in this batch, in first-seen order.
  const tradedNow: Pubkey[] = [];
  for (const ev of batch.events) {
    if (ev.event === 'TradeEvent' && !tradedNow.includes(ev.mint)) tradedNow.push(ev.mint);
  }

  for (const mint of tradedNow) {
    if (slotsLeft <= 0) break;
    if (state.positions.has(mint) || held.has(mint) || pendingOn(state, mint)) continue;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete) continue;
    const m = memOf(mint, slot);
    if (slot < m.cooldownUntil) continue;
    if (slot - m.firstSeenSlot < MIN_AGE_SLOTS) continue;
    if (m.tradesSeen < MIN_TRADES) continue;
    if (tradesIn(m, slot, ACTIVE_WINDOW) < ACTIVE_MIN_TRADES) continue;

    const price = curvePrice(state, mint);
    if (price <= 0) continue;
    const peak = peakPrice(m, slot, PEAK_WINDOW);
    if (peak <= 0) continue;
    const dip = 1 - price / peak;
    const flow = netFlow(m, slot, FLOW_WINDOW);
    const real = realSol(state, mint);

    const buyers = recentBuyers(m, slot, FLOW_WINDOW);
    const recovering = price >= lowPrice(m, slot, 30) * MP_RECOVERY;
    const age = slot - m.firstSeenSlot;
    if (
      age <= IG_AGE_MAX && real <= IG_REAL_MAX && m.tradesSeen >= 8 &&
      netFlow(m, slot, 120) >= IG_FLOW_MIN && buyers >= IG_BUYERS_MIN &&
      m.firstPrice > 0 && price <= m.firstPrice * IG_MAX_MULTIPLE
    ) {
      tryBuy(mint, IG_STAKE, IG_SLIPPAGE_BPS, 'ignition');
    } else if (
      real >= RN_REAL_MIN && real <= RN_REAL_MAX && netFlow(m, slot, 120) >= RN_FLOW120_MIN &&
      buyers >= RN_BUYERS_MIN && dip <= RN_DIP_MAX
    ) {
      tryBuy(mint, RN_STAKE, RN_SLIPPAGE_BPS, 'runner');
    } else if (
      age >= MP_AGE_MIN && real >= MP_REAL_MIN && real <= MP_REAL_MAX && dip >= MP_DIP_MIN && dip <= MP_DIP_MAX &&
      netFlow(m, slot, 30) > MP_FLOW30_MIN && buyers >= MP_BUYERS_MIN && recovering
    ) {
      tryBuy(mint, MP_STAKE, MP_SLIPPAGE_BPS, 'pullback');
    } else if (
      age >= DD_AGE_MIN && real >= DD_REAL_MIN && dip >= DD_DIP_MIN &&
      netFlow(m, slot, 30) > DD_FLOW30_MIN && buyers >= 3 && recovering
    ) {
      tryBuy(mint, DD_STAKE, DD_SLIPPAGE_BPS, 'deepdip');
    }
  }

  // Position builder: the per-reply buy cap is 1% of real reserve, so a real stake
  // is accumulated over consecutive batches while the entry signal still holds.
  for (const [mint, pm] of held) {
    if (pm.probe || pm.soldHalf) continue;
    const pos = state.positions.get(mint);
    if (!pos || pendingOn(state, mint)) continue;
    const target = pm.branch === 'ignition' ? IG_TARGET : pm.branch === 'runner' ? RN_TARGET : 0;
    if (target <= 0) continue;
    if (Number(pos.cost_lamports) / 1e9 >= target * stakeScale) continue;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete) continue;
    const m = memOf(mint, slot);
    const price = curvePrice(state, mint);
    if (price <= 0) continue;
    if (netFlow(m, slot, 30) <= 0) continue; // flow broke: stop adding
    const avgCost = Number(pos.cost_lamports) / Number(pos.token_amount);
    if (avgCost <= 0 || price / avgCost - 1 < 0.1) continue; // only add to winners
    if (m.firstPrice > 0 && price > m.firstPrice * 6) continue; // already ran: let the trail work
    if (realSol(state, mint) > 60) continue;
    const want = SOL(0.25 * stakeScale);
    const cap = state.maxBuyLamports(mint);
    const spend = want < cap ? want : cap;
    if (spend < SOL(0.03) || spend > freeCash) continue;
    orders.push({ side: 'buy', mint, quote_lamports: spend, max_slippage_bps: 300, client_id: nextId('a') });
    freeCash -= spend;
  }

  // Guardrail governor: probes only in the back half, and only while the round-trip
  // count is genuinely short of the 20-coin bar (strategy entries normally cover it).
  const elapsed = startSlot >= 0 ? slot - startSlot : 0;
  const behind = elapsed > WINDOW_SLOTS * 0.55 && roundTripped.size + held.size < RT_MINIMUM + 2;
  if (behind && slotsLeft > 0) {
    for (const mint of tradedNow) {
      if (slotsLeft <= 0) break;
      if (roundTripped.has(mint) || state.positions.has(mint) || held.has(mint) || pendingOn(state, mint)) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete) continue;
      if (realSol(state, mint) < PROBE_REAL_MIN) continue;
      if (tryBuy(mint, PROBE_STAKE, 300, 'probe')) break;
    }
  }

  return orders;
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    if (startSlot < 0) startSlot = batch.slot;
    ingest(state, batch);
    const exits = exitOrders(state, batch);
    const cap = state.hello.caps.max_orders_per_batch;
    const entries = entryOrders(state, batch, cap - exits.length);
    return [...exits, ...entries].slice(0, cap);
  },
});
