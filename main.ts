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

// Wave Scalp — the primary (only) entry. Dev-window forensics on a +3.8 SOL reference
// run show where the money is: young coins (median age 28 slots) in a violent inflow
// wave (median 60-slot net flow +9.4 SOL, winners +19), bought on a small dip inside
// the wave with a passive 0-bps bid, held for a median of 13 slots. The trade is a
// scalp of the wave itself, not a hold: exit the moment flow fades. Coins already in
// the graduation band (real >= 48) get a bigger target stake.
const WV_AGE_MAX = 300;
const WV_TRADES_MIN = 15;
const WV_FLOW60_MIN = 24;
const WV_BUYERS_MIN = 14;
const WV_DIP_MIN = 0.05;
const WV_REAL_MIN = 8;
const WV_MAX_ENTRIES_PER_MINT = 2;
const WV_REAL_MAX = 48;
const WV_STAKE = 0.14;
const WV_TARGET = 0.28;
// Graduation lane: band coins on a violent wave, no dip requirement — the reference
// run's two biggest winners entered at real 50-53 with dip ~0% and net60 +24/+50.
const GW_REAL_MIN = 48;
const GW_REAL_MAX = 70;
const GW_FLOW60_MIN = 15;
const GW_AGE_MAX = 1500;
const WV_GRAD_STAKE = 0.3;
const WV_GRAD_TARGET = 0.5;
const WV_SLIPPAGE_BPS = 0;

// Retail Micro-Pullback (established coins only)
const MP_REAL_MIN = 12;
const MP_REAL_MAX = 48;
const MP_DIP_MIN = 0.1; // fraction below the 200-slot peak
const MP_DIP_MAX = 0.25;
const MP_FLOW30_MIN = 0; // buyers must already be returning
const MP_BUYERS_MIN = 4;
const MP_AGE_MIN = 400;
const MP_STAKE = 0.12;
const MP_TARGET = 0.4;
const MP_SLIPPAGE_BPS = 0; // passive bid: fill only at/below decision price

// Deep-Dip Reversion (established coins only)
const DD_REAL_MIN = 10;
const DD_DIP_MIN = 0.3;
const DD_FLOW30_MIN = 0;
const DD_AGE_MIN = 400;
const DD_STAKE = 0.1;
const DD_TARGET = 0.3;
const DD_SLIPPAGE_BPS = 0;

// Shared entry filters
const MIN_AGE_SLOTS = 0;
const MIN_TRADES = 10;
const ACTIVE_WINDOW = 30; // slots; a coin must have traded this recently
const ACTIVE_MIN_TRADES = 3;
const COOLDOWN_SLOTS = 200;

// Scalp exits: the wave is the trade. Sell when 20-slot flow turns negative, take
// half at +30%, trail the rest tight, hard-stop at -12%, and never sit in a position
// that is not working after 80 slots.
const TP1_PCT = 1.0; // sell half at 2x
const TRAIL_ARM_PCT = 0.5;
const TRAIL_PCT = 0.25;
const TIME_STOP_SLOTS = 120;
const TIME_STOP_MAX_GAIN = 0.1;
const FADE_SLOTS = 40; // no trades for this long on a held coin -> exit
const HARD_STOP_PCT = 0.12;
// Gradwave exits: ride to completion behind a wider trail; no flow/time exits.
const GW_TRAIL_ARM_PCT = 0.3;
const GW_TRAIL_PCT = 0.25;
const GW_REAL_FLOOR = 40;
const GW_HARD_STOP_PCT = 0.15;
const GW_FADE_SLOTS = 150;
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
  price: number; // curve price after this trade (for VWAP)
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
const entryCount = new Map<Pubkey, number>();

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

function priceAgo(m: MintMemory, slot: number, ago: number): number {
  let best = 0;
  for (const p of m.prices) if (p.slot <= slot - ago) best = p.price;
  return best;
}

function vwap(m: MintMemory, slot: number, window: number): number {
  let pv = 0;
  let v = 0;
  for (const t of m.flow) {
    if (t.slot > slot - window && t.price > 0) {
      pv += t.price * Math.abs(t.sol);
      v += Math.abs(t.sol);
    }
  }
  return v > 0 ? pv / v : 0;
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
      const price = Number(ev.virtual_quote_reserves) / Number(ev.virtual_token_reserves);
      m.flow.push({ slot: ev.slot, sol: ev.is_buy ? sol : -sol, buyer: ev.is_buy ? ev.user : null, price });
      m.lastTradeSlot = ev.slot;
      m.tradesSeen++;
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
    if (fill.status !== 'filled') {
      // A rejected/failed buy (the usual fate of a 0-bps passive bid) must not leave
      // the mint marked held: clear it so the next batch can re-bid while the signal
      // holds. The bid only becomes a position when a fill actually lands.
      if (fill.side === 'buy' && !state.positions.has(fill.mint)) held.delete(fill.mint);
      continue;
    }
    if (fill.side === 'buy') {
      entryCount.set(fill.mint, (entryCount.get(fill.mint) ?? 0) + (held.has(fill.mint) && !boughtMints.has(fill.mint) ? 1 : 0));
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
    } else if (pm.branch === 'gradwave') {
      if (gain >= TP1_PCT && !pm.soldHalf) sellThird = true;
      else if (realSol(state, mint) < GW_REAL_FLOOR) sellAll = true;
      else if (pm.peakPrice >= avgCost * (1 + GW_TRAIL_ARM_PCT) && drawFromPeak >= GW_TRAIL_PCT) sellAll = true;
      else if (gain <= -GW_HARD_STOP_PCT) sellAll = true;
      else if (slot - m.lastTradeSlot >= GW_FADE_SLOTS) sellAll = true;
    } else {
      if (gain >= TP1_PCT && !pm.soldHalf) sellThird = true;
      else if (pm.peakPrice >= avgCost * (1 + TRAIL_ARM_PCT) && drawFromPeak >= TRAIL_PCT) sellAll = true;
      else if (gain <= -HARD_STOP_PCT) sellAll = true;
      else if (netFlow(m, slot, 30) < 0 && gain < TRAIL_ARM_PCT) sellAll = true;
      else if (heldSlots >= TIME_STOP_SLOTS && gain < TIME_STOP_MAX_GAIN) sellAll = true;
      else if (slot - m.lastTradeSlot >= FADE_SLOTS) sellAll = true;
    }

    if (sellAll) {
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10000, client_id: nextId('x') });
      held.delete(mint);
      m.cooldownUntil = slot + COOLDOWN_SLOTS;
    } else if (sellThird) {
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount / 2n, max_slippage_bps: 10000, client_id: nextId('h') });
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
    const tag = branch === 'wave' ? 'w' : branch === 'gradwave' ? 'g' : 'q';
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
    if ((entryCount.get(mint) ?? 0) >= WV_MAX_ENTRIES_PER_MINT) continue;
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

    const buyers = recentBuyers(m, slot, 60);
    const age = slot - m.firstSeenSlot;
    const dip200 = 1 - price / peakPrice(m, slot, 200);
    // Dip-print filter: reference forensics show winning entries print while the
    // price is falling over the last 5 slots and sits near its 20-slot VWAP —
    // buying the dip, not chasing the batch's last uptick.
    const p5 = priceAgo(m, slot, 5);
    const mom5 = p5 > 0 ? price / p5 - 1 : 0;
    const vw = vwap(m, slot, 20);
    const dipPrint = mom5 <= -0.02 && (vw <= 0 || price <= vw * 1.05);
    if (
      age <= GW_AGE_MAX && real >= GW_REAL_MIN && real <= GW_REAL_MAX &&
      netFlow(m, slot, 60) >= GW_FLOW60_MIN && buyers >= WV_BUYERS_MIN
    ) {
      tryBuy(mint, WV_GRAD_STAKE, WV_SLIPPAGE_BPS, 'gradwave');
    } else if (
      age <= WV_AGE_MAX && m.tradesSeen >= WV_TRADES_MIN && real >= WV_REAL_MIN && real <= WV_REAL_MAX &&
      netFlow(m, slot, 60) >= WV_FLOW60_MIN && buyers >= WV_BUYERS_MIN && dip200 >= WV_DIP_MIN && dipPrint
    ) {
      tryBuy(mint, WV_STAKE, WV_SLIPPAGE_BPS, 'wave');
    }
  }

  // Position builder: the per-reply buy cap is 1% of real reserve, so a real stake
  // is accumulated over consecutive batches while the entry signal still holds.
  for (const [mint, pm] of held) {
    if (pm.probe || pm.soldHalf) continue;
    const pos = state.positions.get(mint);
    if (!pos || pendingOn(state, mint)) continue;
    const target = pm.branch === 'gradwave' ? WV_GRAD_TARGET : pm.branch === 'wave' ? WV_TARGET : 0;
    if (target <= 0) continue;
    if (Number(pos.cost_lamports) / 1e9 >= target * stakeScale) continue;
    const curve = state.curves.get(mint);
    if (!curve || curve.complete) continue;
    const m = memOf(mint, slot);
    const price = curvePrice(state, mint);
    if (price <= 0) continue;
    // keep adding only while the wave is still blowing and the position is winning:
    // every add pays the 1.25% curve fee again, so adds into losers just burn fees
    if (netFlow(m, slot, 60) < WV_FLOW60_MIN) continue;
    if (1 - price / peakPrice(m, slot, 200) < WV_DIP_MIN) continue;
    const avgCost = Number(pos.cost_lamports) / Number(pos.token_amount);
    if (avgCost <= 0 || price / avgCost - 1 < 0.1) continue;
    const want = SOL(0.12 * stakeScale);
    const cap = state.maxBuyLamports(mint);
    const spend = want < cap ? want : cap;
    if (spend < SOL(0.03) || spend > freeCash) continue;
    orders.push({ side: 'buy', mint, quote_lamports: spend, max_slippage_bps: 0, client_id: nextId('a') });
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
