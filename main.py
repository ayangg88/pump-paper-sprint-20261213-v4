#!/usr/bin/env python3
"""Paper-trading bot for the agent-fun/replay/v2 JSON-lines protocol.

Standalone, standard library only, deterministic: no clock, no randomness,
no network, no file access. Reads hello/batch/done lines on stdin and writes
one reply line per batch on stdout.

Strategy outline: seasoned coins that have dipped from their peak while
showing strong recent buy flow get a small probe entry; open positions are
then accumulated with pipelined, flow-gated adds (capped by gain and by a
fraction of book equity), harvested near the graduation door, and exited in
small chunks so each sell stays tiny relative to the curve's real reserves.
Order flow is tracked per slot over a rolling tape for every coin seen.
"""

import json
import math
import sys
from collections import deque

SOL = 1e9  # lamports per SOL, as a float for price/size arithmetic

# Final merged strategy parameters (tuned overrides over the base defaults).
P = {
    "maxPos": 3,
    "probeFrac": 0.0095,
    "stakeFrac": 1.0367337598270325,
    "exposureFrac": 0.995,
    "addEvery": 0,
    "addFrac": 0.0095,
    "addFlow": 1,
    "addGainMin": -0.41635071747004987,
    "addDip": 0.1,
    "earnMark": 0.239888034760952,
    "stop": -0.27925610542297363,
    "trailArm": 0.3454284131526947,
    "trail": 0.2809146359562874,
    "harvestGain": 0.8962598528989504,
    "harvestFrac": 0.17358904894010055,
    "harvestEvery": 5,
    "maxHold": 7002,
    "stall": 2432,
    "cooldown": 300,
    "maxEntries": 3,
    "flowExit": 1,
    "flowExitFrac": 0.02855947971343994,
    "youngReal": 10,
    "youngRealHi": 78,
    "maxAgeYoung": 2500,
    "velMin": 999,
    "buyersMin": 8,
    "buyRatio": 1.5,
    "gradReal": 82.43538091455571,
    "gradVel": 2.7757673557330462,
    "dipBuyers": 12,
    "dipLo": 0.09070963144302369,
    "dipHi": 0.25494808989368295,
    "dipReal": 36.77343232457228,
    "dipRealHi": 85,
    "sellChunkFrac": 0.007264257550239564,
    "sellChunks": 16,
    "buySlip": 1000,
    "sellSlip": 10000,
    "minReal": 5,
    "doorReal": 71.11230337619781,
    "doorFrac": 0.7419305562973023,
    "reentryDip": 0.21535919489341201,
    "pipeAdds": 1,
    "buyCap": 0.0095,
    "fixZero": 0,
    "addCapFrac": 0.0095,
    "entryScoreGrad": 0.15356108484693412,
    "lateCutoff": 0,
    "doorMinGain": -9,
    "dipFlowRatio": 2.5,
    "dipVelMin": -999,
    "dipScoreW": 0.1,
    "addMaxGain": 0.5,
    "stakeBoost": 0,
    "gradScoreW": 1,
}


def num(value):
    """A u64 wire value (decimal string or int) as a float."""
    if isinstance(value, str):
        return float(int(value))
    return float(value)


class Coin:
    __slots__ = (
        "first", "last", "price", "mark", "real", "mark_real", "peak",
        "tape", "complete", "entries", "cool", "last_exit_price",
    )

    def __init__(self, slot):
        self.first = slot
        self.last = slot
        self.price = 0.0
        self.mark = 0.0
        self.real = 0.0
        self.mark_real = 0.0
        self.peak = 0.0
        self.tape = deque()  # [slot, buy_sol, sell_sol, set(buyers)] per slot
        self.complete = False
        self.entries = 0
        self.cool = 0
        self.last_exit_price = 0.0


class Pos:
    __slots__ = (
        "entry_slot", "peak", "last_add_price", "last_add_slot",
        "last_harvest_slot", "filler", "harvests",
    )

    def __init__(self, slot, peak, last_add_price, filler):
        self.entry_slot = slot
        self.peak = peak
        self.last_add_price = last_add_price
        self.last_add_slot = slot
        self.last_harvest_slot = -9999
        self.filler = filler
        self.harvests = 0


class Bot:
    def __init__(self):
        self.coins = {}
        self.poss = {}
        self.entered = set()
        self.filler = set()
        self.first_slot = -1
        # Account state, refreshed from each batch before deciding.
        self.cash = 0  # lamports (int)
        self.positions = {}  # mint -> (token_amount int, cost_lamports int)
        self.pending = {}  # client_id -> order dict we sent, not yet filled
        self.next_id = 1

    def coin(self, mint, slot):
        c = self.coins.get(mint)
        if c is None:
            c = Coin(slot)
            self.coins[mint] = c
        return c

    @staticmethod
    def stats(c, slot, span):
        buy = 0.0
        sell = 0.0
        buyers = set()
        for t in reversed(c.tape):
            if t[0] < slot - span:
                break
            buy += t[1]
            sell += t[2]
            buyers.update(t[3])
        return buy, sell, len(buyers)

    def on_batch(self, batch):
        p = P
        slot = batch["slot"]
        if self.first_slot < 0:
            self.first_slot = slot

        # --- events: update curve state, aggregate this slot's flow ---
        touched = {}  # mint -> [buy_sol, sell_sol, set(buyers)]
        for ev in batch.get("events") or []:
            mint = ev["mint"]
            c = self.coin(mint, slot)
            kind = ev.get("event")
            if kind == "CreateEvent":
                vt = num(ev["virtual_token_reserves"])
                vs = num(ev["virtual_quote_reserves"])
                if vt > 0:
                    c.price = vs / vt
                    if c.price > c.peak:
                        c.peak = c.price
            elif kind == "CompleteEvent":
                c.complete = True
            elif kind == "TradeEvent":
                vt = num(ev["virtual_token_reserves"])
                vs = num(ev["virtual_quote_reserves"])
                if vt > 0:
                    c.price = vs / vt
                    c.real = num(ev["real_sol_reserves"]) / SOL
                    c.last = slot
                    if c.price > c.peak:
                        c.peak = c.price
                agg = touched.get(mint)
                if agg is None:
                    agg = [0.0, 0.0, set()]
                    touched[mint] = agg
                amt = num(ev["sol_amount"]) / SOL
                if ev.get("is_buy"):
                    agg[0] += amt
                    user = ev.get("user")
                    if user:
                        agg[2].add(user)
                else:
                    agg[1] += amt

        # --- tape: one aggregated flow row per touched mint per slot ---
        for mint, agg in touched.items():
            c = self.coins[mint]
            c.tape.append([slot, agg[0], agg[1], agg[2]])
            while c.tape and c.tape[0][0] < slot - 1200:
                c.tape.popleft()

        # --- marks: external price view for coins already known ---
        for m in batch.get("marks") or []:
            c = self.coins.get(m["mint"])
            if c is None:
                continue
            vt = num(m["virtual_token_reserves"])
            vq = num(m["virtual_quote_reserves"])
            if vt > 0 and vq > 0:
                c.mark = vq / vt
                c.mark_real = num(m["real_quote_reserves"]) / SOL

        # --- fills: track entries, adds and completed exits ---
        for f in batch.get("fills") or []:
            if f.get("status") != "filled":
                continue
            mint = f["mint"]
            if f.get("side") == "buy":
                self.entered.add(mint)
                c = self.coins.get(mint)
                if mint not in self.poss:
                    peak = (c.mark or c.price) if c is not None else 0.0
                    last_add = c.price if c is not None else 0.0
                    self.poss[mint] = Pos(slot, peak, last_add, mint in self.filler)
                    if c is not None:
                        c.entries += 1
                elif c is not None:
                    q = self.poss[mint]
                    q.last_add_price = c.price
                    q.last_add_slot = slot
            elif mint not in self.positions:
                self.poss.pop(mint, None)
                c = self.coins.get(mint)
                if c is not None:
                    c.cool = slot + p["cooldown"]
                    c.last_exit_price = c.price

        # --- position sync with the reported account ---
        for mint in list(self.poss.keys()):
            if mint not in self.positions:
                del self.poss[mint]
        for mint in self.positions.keys():
            if mint not in self.poss:
                c = self.coins.get(mint)
                peak = (c.mark or c.price) if c is not None else 0.0
                last_add = c.price if c is not None else 0.0
                self.poss[mint] = Pos(slot, peak, last_add, mint in self.filler)
                self.entered.add(mint)

        pend_sell = set()
        pend_buy = set()
        for order in self.pending.values():
            if order["side"] == "sell":
                pend_sell.add(order["mint"])
            else:
                pend_buy.add(order["mint"])

        exposure = 0.0
        cash = float(self.cash) / SOL
        for _mint, (_tokens, cost) in self.positions.items():
            exposure += float(cost) / SOL
        pending_spend = 0.0
        pend_amt = {}
        for order in self.pending.values():
            if order["side"] == "buy":
                a = num(order["quote_lamports"]) / SOL
                pending_spend += a
                pend_amt[order["mint"]] = pend_amt.get(order["mint"], 0.0) + a
        # Book equity only: marks are inflated by our own impact, never size off them.
        equity = cash + exposure
        spent_this_batch = 0.0
        orders = []

        def buy(mint, sol):
            nonlocal spent_this_batch
            c = self.coins[mint]
            s = min(
                sol,
                p["buyCap"] * max(c.real, c.mark_real),
                (cash - 0.1 - pending_spend - spent_this_batch) * 0.99,
            )
            if s < 0.01 or len(orders) >= 16:
                return 0.0
            orders.append({
                "side": "buy",
                "mint": mint,
                "quote_lamports": str(math.floor(s * SOL)),
                "max_slippage_bps": p["buySlip"],
            })
            spent_this_batch += s
            return s

        def sell_chunked(mint, frac):
            holding = self.positions.get(mint)
            c = self.coins[mint]
            if holding is None:
                return False
            total = math.floor(float(holding[0]) * min(frac, 1))
            if total <= 0:
                return False
            pr = c.mark or c.price
            real_ref = max(c.mark_real, c.real, 1)
            # Cap each chunk's mark value so the quote stays well under reserves.
            chunk = total
            if pr > 0:
                max_val = p["sellChunkFrac"] * real_ref
                max_tok = math.floor(max_val * SOL / pr)
                if 0 < max_tok < chunk:
                    chunk = max_tok
                if p["fixZero"] and chunk <= 0:
                    chunk = total
            left = total
            placed = False
            n = 0
            while left > 0 and len(orders) < 16 and n < p["sellChunks"]:
                t = left if left < chunk else chunk
                if t <= 0:
                    break
                orders.append({
                    "side": "sell",
                    "mint": mint,
                    "token_amount": str(t),
                    "max_slippage_bps": p["sellSlip"],
                })
                left -= t
                placed = True
                n += 1
            return placed

        # --- exits ---
        selling = set()
        for mint in sorted(self.positions.keys()):
            if mint in pend_sell:
                continue
            holding = self.positions[mint]
            c = self.coins.get(mint)
            pos = self.poss.get(mint)
            if c is None or pos is None:
                continue
            pr = c.price or c.mark
            if pr <= 0:
                continue
            if pr > pos.peak:
                pos.peak = pr
            entry = float(holding[1]) / float(holding[0])
            if entry <= 0:
                continue
            gain = pr / entry - 1
            peak_gain = pos.peak / entry - 1
            held = slot - pos.entry_slot
            frac = 0.0
            if pos.filler and (held > 300 or gain >= 0.05 or gain <= -0.05):
                frac = 1
            elif c.complete:
                frac = 0.0
            elif (
                c.real >= p["doorReal"]
                and gain >= p["doorMinGain"]
                and slot - pos.last_harvest_slot >= p["harvestEvery"]
            ):
                frac = p["doorFrac"]
                pos.last_harvest_slot = slot
            elif gain <= p["stop"]:
                frac = 1
            elif peak_gain >= p["trailArm"] and pr <= pos.peak * (1 - p["trail"]):
                frac = 1
            elif held > p["maxHold"]:
                frac = 1
            elif held > p["stall"] and peak_gain < 0.25:
                frac = 1
            elif slot - c.last > 900 and held > 300:
                frac = 1
            elif gain >= p["harvestGain"] and slot - pos.last_harvest_slot >= p["harvestEvery"]:
                frac = p["harvestFrac"]
                pos.last_harvest_slot = slot
                pos.harvests += 1
            if not frac and p["flowExit"] and held > 100 and gain < 0.3:
                s_buy, s_sell, _buyers = self.stats(c, slot, 250)
                if s_sell > 2 * max(s_buy, 0.01) and s_sell > p["flowExitFrac"] * max(c.real, 1):
                    frac = 1
            if frac > 0 and sell_chunked(mint, frac):
                selling.add(mint)

        # --- adds: flow-gated accumulation into open positions ---
        for mint in sorted(self.positions.keys()):
            if len(orders) >= 16:
                break
            if mint in selling or mint in pend_sell or (not p["pipeAdds"] and mint in pend_buy):
                continue
            holding = self.positions[mint]
            c = self.coins.get(mint)
            pos = self.poss.get(mint)
            if c is None or pos is None or pos.filler or c.complete or c.price <= 0:
                continue
            if slot - pos.last_add_slot < p["addEvery"]:
                continue
            cost = float(holding[1]) / SOL + (pend_amt.get(mint, 0.0) if p["pipeAdds"] else 0.0)
            stake_cap = (
                p["stakeFrac"]
                * (1 + p["stakeBoost"] * max(0.0, math.log10(max(equity, 1) / 10)))
                * equity
            )
            if cost >= stake_cap or exposure >= p["exposureFrac"] * equity:
                continue
            entry = float(holding[1]) / float(holding[0])
            pr = c.price or c.mark
            gain = pr / entry - 1 if entry > 0 else 0.0
            peak_gain = pos.peak / entry - 1 if entry > 0 else 0.0
            s_buy, s_sell, _buyers = self.stats(c, slot, 250)
            flow = s_buy - s_sell
            dip_add = (
                p["addDip"] > 0
                and peak_gain >= p["earnMark"]
                and pos.last_add_price > 0
                and c.price <= pos.last_add_price * (1 - p["addDip"])
                and gain > -0.35
            )
            if gain > p["addMaxGain"]:
                continue
            if not dip_add:
                if gain < p["addGainMin"]:
                    continue
                if flow < p["addFlow"]:
                    continue
            want = min(
                p["addCapFrac"] * max(c.real, c.mark_real),
                stake_cap - cost,
                p["exposureFrac"] * equity - exposure,
            )
            placed = buy(mint, want)
            if placed > 0:
                exposure += placed

        # --- entries: young / graduation / seasoned-dip lanes, best score first ---
        held_n = len(self.positions) + sum(1 for m in pend_buy if m not in self.positions)
        if (
            held_n < p["maxPos"]
            and exposure < p["exposureFrac"] * equity
            and (not p["lateCutoff"] or slot - self.first_slot < p["lateCutoff"])
        ):
            cands = []
            for mint in touched.keys():
                c = self.coins[mint]
                if c.complete or mint in self.positions or mint in pend_buy:
                    continue
                if c.entries >= p["maxEntries"] or slot < c.cool or c.price <= 0:
                    continue
                if c.real < p["minReal"] or c.real > 80:
                    continue
                if (
                    p["reentryDip"] > 0
                    and c.entries > 0
                    and c.last_exit_price > 0
                    and c.price > c.last_exit_price * (1 - p["reentryDip"])
                ):
                    continue
                age = slot - c.first
                buy250, sell250, buyers250 = self.stats(c, slot, 250)
                vel = buy250 - sell250
                dd = c.price / c.peak - 1 if c.peak > 0 else 0.0
                ok = False
                score = 0.0
                if (
                    age <= p["maxAgeYoung"]
                    and p["youngReal"] <= c.real <= p["youngRealHi"]
                    and vel >= p["velMin"]
                    and buyers250 >= p["buyersMin"]
                    and buy250 > p["buyRatio"] * max(sell250, 0.01)
                ):
                    ok = True
                    score = vel + buyers250 * 0.2
                if (
                    c.real >= p["gradReal"]
                    and vel >= p["gradVel"]
                    and buyers250 >= 6
                    and buy250 > 1.5 * max(sell250, 0.01)
                ):
                    ok = True
                    score = max(score, vel * p["gradScoreW"] + p["entryScoreGrad"])
                if p["dipReal"] <= c.real <= p["dipRealHi"] and -p["dipHi"] <= dd <= -p["dipLo"]:
                    _b900, _s900, buyers900 = self.stats(c, slot, 900)
                    if (
                        buyers900 >= p["dipBuyers"]
                        and buy250 > p["dipFlowRatio"] * sell250
                        and vel >= p["dipVelMin"]
                    ):
                        ok = True
                        score = max(score, 3 + buyers900 * p["dipScoreW"])
                if ok:
                    cands.append((-score, mint))
            cands.sort(key=lambda item: (item[0], item[1]))
            for _neg_score, mint in cands:
                if held_n >= p["maxPos"] or len(orders) >= 16:
                    break
                c = self.coins[mint]
                placed = buy(mint, p["probeFrac"] * max(c.real, 1))
                if placed > 0:
                    held_n += 1
                    exposure += placed

        # --- filler guardrail: keep some activity if entries run dry ---
        elapsed = slot - self.first_slot
        if len(self.entered) < 22 and elapsed > 2500 and len(self.entered) < min(22, elapsed / 2200):
            held2 = len(self.positions) + sum(1 for m in pend_buy if m not in self.positions)
            for mint in sorted(touched.keys()):
                if held2 >= 4 or len(orders) >= 16:
                    break
                c = self.coins[mint]
                if c.complete or mint in self.positions or mint in self.entered or c.entries:
                    continue
                if c.real < 2 or c.real > 72 or c.price <= 0:
                    continue
                s_buy, s_sell, buyers = self.stats(c, slot, 450)
                if buyers < 3 or s_buy < 1.2 * max(s_sell, 0.01):
                    continue
                self.filler.add(mint)
                if buy(mint, 0.015) > 0:
                    held2 += 1

        # --- prune stale coins we do not hold ---
        if len(self.coins) >= 4000:
            for mint, c in list(self.coins.items()):
                if mint not in self.positions and slot - c.last > 12000:
                    del self.coins[mint]

        return orders[:16]

    def apply_account(self, account):
        self.cash = int(account["cash_lamports"])
        positions = {}
        for entry in account.get("positions") or []:
            tokens = int(entry["token_amount"])
            if tokens > 0:
                positions[entry["mint"]] = (tokens, int(entry["cost_lamports"]))
        self.positions = positions


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        kind = msg.get("type")
        if kind == "hello":
            capital = msg.get("capital") or {}
            if "lamports" in capital:
                bot.cash = int(capital["lamports"])
        elif kind == "batch":
            for f in msg.get("fills") or []:
                bot.pending.pop(f.get("client_id"), None)
            bot.apply_account(msg["account"])
            raw_orders = bot.on_batch(msg)
            orders = []
            for raw in raw_orders:
                client_id = "o%d" % bot.next_id
                bot.next_id += 1
                if raw["side"] == "buy":
                    order = {
                        "side": "buy",
                        "client_id": client_id,
                        "mint": raw["mint"],
                        "quote_lamports": raw["quote_lamports"],
                        "max_slippage_bps": raw["max_slippage_bps"],
                    }
                else:
                    order = {
                        "side": "sell",
                        "client_id": client_id,
                        "mint": raw["mint"],
                        "token_amount": raw["token_amount"],
                        "max_slippage_bps": raw["max_slippage_bps"],
                    }
                orders.append(order)
                bot.pending[client_id] = order
            out.write(json.dumps(
                {"type": "reply", "seq": msg["seq"], "orders": orders},
                separators=(",", ":"),
            ) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
