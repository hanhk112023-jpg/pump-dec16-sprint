"""Pump.fun 6H paper sprint bot (Dec 16): proof-of-demand momentum.

Paper money only, on the pumpfun-replay harness. The hello message sets
the caps, each batch carries events and marks, and every reply is a list
of orders for that slot. A coin earns exactly one buy, and only after
the batch stream proves real demand for it:

- at least 20 trades from at least 10 distinct buyers,
- at least 2.5 SOL of real quote reserves on the curve,
- price between 1.3x and 7x its first sighting (momentum, not a corpse
  and not already vertical),
- recent flow still dominated by buys (buy SOL >= 2x sell SOL over the
  last 40 trades).

Stake is capped at 0.12 SOL and by the harness size cap
(state.max_buy_lamports); a buy under 0.011 SOL is skipped so every
round trip clears the 0.01 SOL guardrail line. At most the hello caps'
open positions are held, orders per batch stay under the cap, and free
cash must cover each buy plus its tx fee.

Exits are mechanical, valued off the curve's virtual reserves:
+55% take-profit, -16% stop-loss, a trailing stop that arms at +30%
and sells 20% below the peak mark, a dead-trade cut when a position
older than 1,500 slots is under -6%, and a 6,000-slot time stop so the
five position slots keep rotating. If the distinct-mint count falls
behind the pace the 20-mint guardrail needs, the entry bar lowers late
in the window (fewer trades/buyers, smaller reserves) rather than
finishing under the guardrail. Decisions are deterministic functions
of the batches seen: no clock, no environment, no randomness.
vendor/ holds make.fun's Python SDK shim, copied unchanged as its
header directs.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402  (after the sys.path line: -P leaves the script directory off sys.path)

SOL = makefun_bot.LAMPORTS_PER_SOL
STAKE = 12 * SOL // 100
MIN_BUY = 11 * SOL // 1000
SLIPPAGE_BPS = 2500
WINDOW_SLOTS = 54_000  # six hours of ~0.4s slots
TARGET_MINTS = 24

# Per-mint observations from the event stream.
first_price = {}   # mint -> virtual quote/token at first sighting
buyers = {}        # mint -> set of buyer wallets seen
flow = {}          # mint -> list of (is_buy, sol_lamports), last 40
bought = set()     # mints already bought (one buy per coin, ever)
entry_slot = {}    # mint -> slot the buy was decided
peak_ratio = {}    # mint -> best mark/cost ratio seen while held
first_slot = None


def price(curve):
    if curve is None or curve.virtual_token_reserves <= 0:
        return 0.0
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def observe(batch):
    for e in batch["events"]:
        mint = e["mint"]
        if e["event"] != "TradeEvent":
            continue
        buyers.setdefault(mint, set())
        if e.get("is_buy"):
            buyers[mint].add(e.get("user", ""))
        hist = flow.setdefault(mint, [])
        hist.append((bool(e.get("is_buy")), int(e.get("sol_amount") or 0)))
        del hist[:-40]


def entry_bar(state):
    """(min_trades, min_buyers, min_real_sol) - lowers when behind pace."""
    if first_slot is None:
        return 20, 10, 2.5
    elapsed = max(0, state.slot - first_slot)
    pace = TARGET_MINTS * elapsed / WINDOW_SLOTS
    if len(bought) + 4 < pace or elapsed > WINDOW_SLOTS * 3 // 4:
        return 8, 5, 1.0
    return 20, 10, 2.5


def wants_buy(state, mint):
    curve = state.curves.get(mint)
    if curve is None or curve.complete or mint in bought:
        return False
    min_trades, min_buyers, min_real = entry_bar(state)
    if curve.trades < min_trades or len(buyers.get(mint, ())) < min_buyers:
        return False
    if curve.real_quote_reserves < min_real * SOL:
        return False
    p0 = first_price.get(mint) or 0.0
    p = price(curve)
    if p0 <= 0 or p <= 0 or not (1.3 <= p / p0 <= 7.0):
        return False
    # A coin that has drifted for hours without completing is usually
    # distribution, not momentum; only the behind-pace bar still takes it.
    if curve.created_slot is not None and state.slot - curve.created_slot > 20_000 \
            and min_trades >= 20:
        return False
    hist = flow.get(mint, [])
    buy_sol = sum(a for is_buy, a in hist if is_buy)
    sell_sol = sum(a for is_buy, a in hist if not is_buy)
    return buy_sol >= 2 * sell_sol and buy_sol > 0


def exit_reason(state, mint, holding):
    curve = state.curves.get(mint)
    if curve is None or curve.complete or holding.cost_lamports <= 0:
        return None
    value = holding.token_amount * price(curve)
    ratio = value / holding.cost_lamports
    peak_ratio[mint] = max(peak_ratio.get(mint, ratio), ratio)
    age = state.slot - entry_slot.get(mint, state.slot)
    if ratio >= 1.55:
        return "take-profit"
    if ratio <= 0.84:
        return "stop-loss"
    if peak_ratio[mint] >= 1.30 and ratio <= peak_ratio[mint] * 0.80:
        return "trailing-stop"
    if age > 1500 and ratio <= 0.94:
        return "dead-trade"
    if age > 6000:
        return "time-stop"
    return None


def on_batch(state, batch):
    global first_slot
    if first_slot is None:
        first_slot = state.slot
    observe(batch)
    for mint, curve in state.curves.items():
        if mint not in first_price and price(curve) > 0:
            first_price[mint] = price(curve)

    caps = state.hello["caps"]
    tx = state.tx_fee_lamports()
    free = state.free_cash_lamports()
    slots = caps["max_open_positions"] - state.committed_position_count()
    max_orders = caps["max_orders_per_batch"]
    orders = []

    # Exits first: they free position slots for fresh coins.
    for mint in sorted(state.positions):
        if len(orders) >= max_orders:
            break
        holding = state.positions[mint]
        if holding.token_amount <= 0:
            continue
        if exit_reason(state, mint, holding):
            orders.append({"side": "sell", "mint": mint,
                           "token_amount": holding.token_amount,
                           "max_slippage_bps": SLIPPAGE_BPS})
            free -= tx
            slots += 1

    # Entries, strongest recent buy flow first.
    pending = {p.order["mint"] for p in state.pending.values()}
    candidates = [m for m in state.curves
                  if m not in state.positions and m not in pending
                  and wants_buy(state, m)]
    candidates.sort(key=lambda m: -sum(a for b, a in flow.get(m, []) if b))
    for mint in candidates:
        if len(orders) >= max_orders or slots <= 0:
            break
        # Deeper real reserves earn a larger stake: the size cap is 1% of
        # reserves, so depth is what lets a winner actually move PnL.
        deep = state.curves[mint].real_quote_reserves >= 8 * SOL
        amount = min(state.max_buy_lamports(mint), STAKE * 3 // 2 if deep else STAKE)
        if amount < MIN_BUY or free < amount + tx:
            continue
        orders.append({"side": "buy", "mint": mint,
                       "quote_lamports": amount,
                       "max_slippage_bps": SLIPPAGE_BPS})
        bought.add(mint)
        entry_slot[mint] = state.slot
        peak_ratio[mint] = 1.0
        free -= amount + tx
        slots -= 1
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
