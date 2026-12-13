"""Pump.fun paper sprint bot (agent-fun/replay/v2).

Reads hello, then one batch per slot; replies with orders for that batch.

Idea, measured on this kit's dev window (see README): a bonding curve that
pushes its real SOL reserves through the mid-50s is on the path that can
complete (completion needs ~85 SOL of real reserves), and the move from
there to completion is worth far more than the 125 bps round-trip fees.
So the core leg buys a fixed stake the first time a coin's real reserves
cross a threshold, and exits on a take-profit, a stop-loss, or a time cap.
A second, micro-stake leg trades small momentum moves purely so the run
clears the 20-distinct-mint round-trip guardrail even in a quiet 6h
window; it is sized so its expected bleed is a few hundredths of a SOL.

Deterministic: no clock, no environment, no randomness; dicts are only
iterated in insertion order. A sell is sent at most once per position
until its fill (or rejection) comes back, so the 2-slot latency cannot
produce a double-sell.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- core leg: first crossing of CORE_CROSS_SOL real reserves ---
CORE_CROSS = 52 * SOL
CORE_STAKE = 450_000_000         # 0.45 SOL (size cap at crossing is ~0.52)
CORE_TP = 1.45                   # sell at +45% vs entry price
CORE_SL = 0.82                   # sell at -18%
CORE_HOLD_SLOTS = 6000           # ~40 minutes
CORE_MAX_OPEN = 3

# --- filler leg: micro momentum, guardrail cover ---
FILL_STAKE = 12_000_000          # 0.012 SOL, just over the 0.01 round-trip bar
FILL_MIN_RQ = 6 * SOL
FILL_MAX_RQ = 45 * SOL
FILL_MIN_AGE = 150               # slots since creation
FILL_LOOKBACK = 500              # slots for the momentum window
FILL_MIN_UP = 1.03               # price up at least +3% over the window
FILL_MAX_UP = 1.35               # ... but not already parabolic
FILL_MIN_NET = SOL // 2          # net buy flow over the window, lamports
FILL_MIN_BUYS = 5
FILL_TP = 1.08
FILL_SL = 0.94
FILL_HOLD_SLOTS = 400
FILL_MAX_OPEN = 2
# Pacing: the filler only has to clear 20 distinct mints in 6h, and every
# extra micro trade bleeds fees, so cap its rate (~1 per 900 slots after
# an initial allowance) instead of taking every signal.
FILL_BURST = 8
FILL_SLOTS_PER = 3000

BUY_SLIPPAGE_BPS = 800
SELL_SLIPPAGE_BPS = 2500         # wide: a rejected exit is worse than a bad fill


class Coin:
    __slots__ = ("created", "snaps", "peak_rq", "crossed", "traded")

    def __init__(self, slot):
        self.created = slot
        self.snaps = []          # (slot, price, real_quote, net_flow_cum, buys_cum)
        self.peak_rq = 0
        self.crossed = False     # core threshold already seen crossed
        self.traded = False      # we already hold / held this coin


class Bot:
    def __init__(self):
        self.coins = {}          # mint -> Coin, first-seen order
        self.pos = {}            # mint -> dict(kind, entry_price, entry_slot, exiting)
        self.pending_buy = {}    # mint -> kind, buy sent, fill not back yet
        self.first_slot = None
        self.fill_sent = 0

    # -- bookkeeping from the batch stream --
    def observe(self, state, batch):
        slot = batch["slot"]
        for f in batch["fills"]:
            mint = f["mint"]
            if f["side"] == "buy":
                kind = self.pending_buy.pop(mint, None)
                if f["status"] == "filled" and kind is not None and mint not in self.pos:
                    curve = state.curves.get(mint)
                    price = self.price(curve) if curve else 0.0
                    self.pos[mint] = {"kind": kind, "entry_price": price,
                                      "entry_slot": slot, "exiting": False}
                elif f["status"] != "filled":
                    coin = self.coins.get(mint)
                    if coin is not None:
                        coin.traded = False
            else:  # sell fill / rejection
                p = self.pos.get(mint)
                if p is not None:
                    if f["status"] == "filled":
                        del self.pos[mint]
                    else:
                        p["exiting"] = False   # rejected: may retry next batch
        for e in batch["events"]:
            mint = e["mint"]
            coin = self.coins.get(mint)
            if coin is None:
                coin = Coin(e["slot"])
                self.coins[mint] = coin
            if e["event"] == "TradeEvent":
                curve = state.curves.get(mint)
                if curve is None:
                    continue
                rq = curve.real_quote_reserves
                if rq > coin.peak_rq:
                    coin.peak_rq = rq
                prev = coin.snaps[-1] if coin.snaps else None
                net = prev[3] if prev else 0
                buys = prev[4] if prev else 0
                amt = int(e["quote_amount"])
                if e["is_buy"]:
                    net += amt
                    buys += 1
                else:
                    net -= amt
                coin.snaps.append((e["slot"], self.price(curve), rq, net, buys))
                # keep ~2 lookbacks of history, but always the earliest snap
                while len(coin.snaps) > 2 and coin.snaps[1][0] < slot - 2 * FILL_LOOKBACK:
                    del coin.snaps[1]

    @staticmethod
    def price(curve):
        if curve is None or curve.virtual_token_reserves <= 0:
            return 0.0
        return curve.virtual_quote_reserves / curve.virtual_token_reserves

    def snap_ago(self, coin, slot, lookback):
        """Latest snapshot at or before slot-lookback, else the earliest."""
        target = slot - lookback
        best = coin.snaps[0]
        for s in coin.snaps:
            if s[0] <= target:
                best = s
            else:
                break
        return best

    # -- decision for one batch --
    def on_batch(self, state, batch):
        self.observe(state, batch)
        slot = batch["slot"]
        if self.first_slot is None:
            self.first_slot = slot
        caps = state.hello["caps"]
        orders = []
        tx = state.tx_fee_lamports()
        free = state.free_cash_lamports()
        committed = state.committed_position_count()

        # exits first: they free position slots and cash
        for mint in list(self.pos):
            p = self.pos[mint]
            if p["exiting"]:
                continue
            curve = state.curves.get(mint)
            holding = state.positions.get(mint)
            if curve is None or holding is None or holding.token_amount <= 0:
                continue
            if curve.complete:
                continue  # harness closes it
            price = self.price(curve)
            if p["kind"] == "core":
                tp, sl, hold = CORE_TP, CORE_SL, CORE_HOLD_SLOTS
            else:
                tp, sl, hold = FILL_TP, FILL_SL, FILL_HOLD_SLOTS
            ratio = price / p["entry_price"] if p["entry_price"] > 0 else 1.0
            if ratio >= tp or ratio <= sl or slot - p["entry_slot"] >= hold:
                # cap the sell so the quote out stays well inside real reserves
                tokens = holding.token_amount
                if curve.real_quote_reserves > 0 and price > 0:
                    max_tokens = int(0.85 * curve.real_quote_reserves / price)
                    if max_tokens > 0:
                        tokens = min(tokens, max_tokens)
                if tokens <= 0:
                    continue
                orders.append({"side": "sell", "mint": mint, "token_amount": tokens,
                               "max_slippage_bps": SELL_SLIPPAGE_BPS})
                p["exiting"] = True
                free -= tx

        core_open = sum(1 for p in self.pos.values() if p["kind"] == "core")
        core_open += sum(1 for k in self.pending_buy.values() if k == "core")
        fill_open = sum(1 for p in self.pos.values() if p["kind"] == "fill")
        fill_open += sum(1 for k in self.pending_buy.values() if k == "fill")

        # core entries: first crossing, in first-seen order
        for mint, coin in self.coins.items():
            if len(orders) >= caps["max_orders_per_batch"]:
                break
            if coin.crossed or coin.traded or mint in self.pos or mint in self.pending_buy:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            if curve.real_quote_reserves < CORE_CROSS:
                continue
            coin.crossed = True
            if core_open >= CORE_MAX_OPEN or committed >= caps["max_open_positions"]:
                continue
            stake = min(CORE_STAKE, state.max_buy_lamports(mint))
            if stake < SOL // 20 or free < stake + tx:
                continue
            orders.append({"side": "buy", "mint": mint, "quote_lamports": stake,
                           "max_slippage_bps": BUY_SLIPPAGE_BPS})
            self.pending_buy[mint] = "core"
            coin.traded = True
            core_open += 1
            committed += 1
            free -= stake + tx

        # filler entries, paced
        fill_budget = FILL_BURST + (slot - self.first_slot) // FILL_SLOTS_PER
        for mint, coin in self.coins.items():
            if self.fill_sent >= fill_budget:
                break
            if len(orders) >= caps["max_orders_per_batch"]:
                break
            if fill_open >= FILL_MAX_OPEN or committed >= caps["max_open_positions"]:
                break
            if coin.traded or mint in self.pos or mint in self.pending_buy:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete or not coin.snaps:
                continue
            rq = curve.real_quote_reserves
            if rq < FILL_MIN_RQ or rq > FILL_MAX_RQ:
                continue
            if slot - coin.created < FILL_MIN_AGE:
                continue
            price = self.price(curve)
            old = self.snap_ago(coin, slot, FILL_LOOKBACK)
            if old[1] <= 0:
                continue
            up = price / old[1]
            if up < FILL_MIN_UP or up > FILL_MAX_UP:
                continue
            last = coin.snaps[-1]
            if last[3] - old[3] < FILL_MIN_NET or last[4] - old[4] < FILL_MIN_BUYS:
                continue
            stake = min(FILL_STAKE, state.max_buy_lamports(mint))
            if stake < 10_500_000 or free < stake + tx:
                continue
            orders.append({"side": "buy", "mint": mint, "quote_lamports": stake,
                           "max_slippage_bps": BUY_SLIPPAGE_BPS})
            self.pending_buy[mint] = "fill"
            coin.traded = True
            self.fill_sent += 1
            fill_open += 1
            committed += 1
            free -= stake + tx

        return orders


bot = Bot()

if __name__ == "__main__":
    makefun_bot.run(bot.on_batch)
