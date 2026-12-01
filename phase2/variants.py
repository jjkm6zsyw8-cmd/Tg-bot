"""Фаза 2: варианты выхода V1–V7 на тех же входах, что и у бота (план «Фаза 2: план исследования»).

Те же часы (блоки), исполнение (через exec_slots блоков по цене пути, выручка по формуле кривой, комиссия 1.25% и
сетевые издержки) и события, что у проверенного симулятора V0 (phase2/sim.py). События метода — продажа трейдера,
кластера дева, мелкая докупка — остаются у всех вариантов: варианты меняют только ценовые правила выхода.

  V1  стоп −15% / −25%, тейк +25% (всё)
  V2  стоп = k × размах цены за 60 с до входа (k = 2 / 3, в пределах 8–35%), тейк +25%
  V3  по 25% на +20 / +30 / +50%, остаток — трейлинг 20% (после первой ступени)
  V4  трейлинг 15% / 25% после +15%
  V5  за 20 с продаж (SOL) больше покупок в 1.5 раза и цена на 10% ниже пика; или 60 с без покупок
  V6  SOL в кривой / пуле −15% за 30 с; или одна продажа больше 5% пула; или продаёт дев
  V7  V3 + V4 + V5 + V6 и аварийный стоп −35%
Уровни «+N%» — по итогу позиции после издержек, если продать сейчас (как тейк у бота). Предел удержания — 30 мин.
Неудачные продажи: с вероятностью fail_p попытка не проходит (−0.000305 SOL), повтор через 2 с по новой цене.
"""
from __future__ import annotations

import bisect
import math
import random
from collections import deque
from dataclasses import dataclass, replace
from typing import Any

from scanner.analytics.curve import reserves_for_mc
from scanner.analytics.paper import JUMP_X, TINY_REBUY_SOL, Position, sell_fill

from .sim import EVENT_REASONS, FEE_BPS, FEES_SOL, SLOT_S, Path, Trade, tokens_of

FAILED_FEE_SOL = 0.0003 + 0.000005
RETRY_S = 2.0
MAX_TRIES = 6


@dataclass(frozen=True)
class Rules:
    name: str
    stop: float | None = None
    vol_k: float | None = None
    tp: float | None = None
    ladder: tuple[tuple[float, float], ...] = ()
    ladder_trail: float | None = None
    trail_after: float | None = None
    trail: float | None = None
    momentum: bool = False
    liquidity: bool = False
    emergency_stop: float | None = None
    max_hold_s: float = 1800.0


V3 = dict(ladder=((0.20, 0.25), (0.30, 0.25), (0.50, 0.25)), ladder_trail=0.20)


def catalog(v4_trail: float = 0.15) -> list[Rules]:
    """Все прогоны: варианты и ablation V7 (V7 без каждого компонента). v4_trail — настройка V4, выбранная на
    настройке; она же входит в V7."""
    v4 = dict(trail_after=0.15, trail=v4_trail)
    full = dict(**V3, **v4, momentum=True, liquidity=True, emergency_stop=0.35)
    out = [Rules("V1 стоп 15%", stop=0.15, tp=0.25), Rules("V1 стоп 25%", stop=0.25, tp=0.25),
           Rules("V2 k=2", vol_k=2.0, tp=0.25), Rules("V2 k=3", vol_k=3.0, tp=0.25),
           Rules("V3 лесенка", **V3),
           Rules("V4 трейлинг 15%", trail_after=0.15, trail=0.15), Rules("V4 трейлинг 25%", trail_after=0.15, trail=0.25),
           Rules("V5 импульс", momentum=True), Rules("V6 ликвидность", liquidity=True),
           Rules("V7", **full)]
    drop = {"V3": dict(ladder=(), ladder_trail=None), "V4": dict(trail_after=None, trail=None),
            "V5": dict(momentum=False), "V6": dict(liquidity=False), "аварийный стоп": dict(emergency_stop=None)}
    out += [replace(out[-1], name=f"V7 без {k}", **v) for k, v in drop.items()]
    return out


def range60(path: Path, entry_s: float, entry_mc: float) -> float:
    """Размах цены за 60 с до входа: (макс − мин) / цена входа."""
    lo = entry_s - 60 / SLOT_S
    xs = [m for s, m in zip(path.s, path.mc) if lo <= s <= entry_s and m > 0]
    return (max(xs) - min(xs)) / entry_mc if len(xs) >= 2 else 0.0


def simulate_rules(tr: Trade, path: Path, rules: Rules, *, exec_slots: int = 4, events: str = "both",
                   dev_w: int | None = None, quote0: float | None = None, fail_p: float = 0.0,
                   rng: random.Random | None = None, tiny: float = TINY_REBUY_SOL) -> dict[str, Any] | None:
    sc = tr.scheme                                   # схема бота: только флаги событий (ignore_trader_sell …)
    tok = tokens_of(tr.stake_sol, tr.entry_mc)
    pos = Position(id=tr.id, portfolio="X", mint="", opened_ts=tr.opened, entry_mc=tr.entry_mc, cost_sol=tr.cost_sol,
                   tokens=tok, tokens_initial=tok, target_mc=None, max_mc=tr.entry_mc)
    e = tr.entry_s
    rng = rng or random.Random(tr.id)
    stop = rules.stop
    if rules.vol_k is not None:
        stop = min(0.35, max(0.08, rules.vol_k * range60(path, e, tr.entry_mc)))
    hold_end = e + rules.max_hold_s / SLOT_S
    rec = None
    if events in ("record", "both") and tr.actual_reason in EVENT_REASONS and tr.closed is not None:
        rec = e + (tr.closed - tr.opened) / SLOT_S - exec_slots
    i = bisect.bisect_right(path.s, e)
    last = tr.entry_mc
    peak = tr.entry_mc
    jump: float | None = None
    rungs = 0
    last_buy = e
    flow: deque[tuple[float, int, float]] = deque()          # (блок, покупка, SOL) за 20 с
    liq: deque[tuple[float, float]] = deque()                # (блок, SOL в кривой / пуле) за 30 с
    quote = quote0
    fees_failed = 0.0
    tries_failed = 0
    parts: list[tuple[str, float]] = []

    def pool_sol(mc: float) -> float | None:
        if tr.venue == "pump":
            return max(0.0, reserves_for_mc(mc)[0] - 30.0)
        return quote

    def sell(share: float, now: float, why: str) -> bool:
        """Продажа доли остатка; True — позиция закрыта. Отказы — повтор через 2 с по новой цене."""
        nonlocal fees_failed, tries_failed
        sx = now + exec_slots
        for _ in range(MAX_TRIES):
            if fail_p <= 0 or rng.random() >= fail_p:
                break
            fees_failed += FAILED_FEE_SOL
            tries_failed += 1
            sx += RETRY_S / SLOT_S
        px = path.mc_at(sx, last)
        sell_tok = pos.tokens if share >= 1 else pos.tokens_initial * share
        sell_tok = min(sell_tok, pos.tokens)
        pos.proceeds_sol += sell_fill(px, sell_tok, FEE_BPS, FEES_SOL).sol
        pos.tokens -= sell_tok
        parts.append((why, sx))
        return pos.tokens <= 1e-9

    while True:
        ns = path.s[i] if i < len(path.s) else math.inf
        nb = last_buy + 60 / SLOT_S if rules.momentum else math.inf
        rs = rec if rec is not None else math.inf
        now = min(ns, hold_end, nb, rs)
        if now == math.inf or now > path.end_s:
            return None
        reason = None
        row = None
        if rs <= now:
            reason, rec = tr.actual_reason, None
        elif hold_end <= now and hold_end <= ns:
            reason = "max_hold"
        elif nb <= now and nb < ns:
            reason = "no_buys_60s"
        else:
            row = (path.w[i], path.b[i], path.sol[i], path.mc[i])
            i += 1
        if row is not None:
            w, b, sol, pmc = row
            is_trade = not (b == 1 and sol == 0.0 and w == -1)          # тик резервов — только цена
            if events in ("path", "both") and is_trade:
                if not b and w in path.cluster and not sc.get("ignore_emergency"):
                    reason = "emergency"
                elif (tr.trader_w is not None and w == tr.trader_w and not b and not sc.get("ignore_trader_sell")):
                    reason = "trader_sell"
                elif tr.trader_w is not None and w == tr.trader_w and b and 0 < sol <= tiny:
                    reason = "tiny_rebuy"
            if pmc > 0:
                if last > 0 and (pmc > JUMP_X * last or pmc < last / JUMP_X) and reason is None:
                    if jump is None or not 0.5 < pmc / jump < 2.0:
                        jump = pmc
                        continue
                jump = None
                before = pool_sol(last)
                last = pmc
                peak = max(peak, pmc)
                if tr.venue != "pump" and is_trade and quote is not None:
                    quote = max(0.0, quote + (sol if b else -sol))
                if not is_trade and path.q is not None and not math.isnan(path.q[i - 1]):
                    quote = path.q[i - 1]                                  # тик резервов: SOL в пуле точно
                if is_trade:
                    if b:
                        last_buy = path.s[i - 1]
                    flow.append((path.s[i - 1], b, sol))
                    if rules.liquidity and reason is None:
                        if dev_w is not None and w == dev_w and not b:
                            reason = "dev_sell"
                        elif not b and before and sol / before > 0.05:
                            reason = "big_sell"
                ps = pool_sol(pmc)
                if ps is not None:
                    liq.append((path.s[i - 1], ps))
            while flow and flow[0][0] < now - 20 / SLOT_S:
                flow.popleft()
            while liq and liq[0][0] < now - 30 / SLOT_S:
                liq.popleft()
        if reason is None:
            net = pos.net_if_sold(last, FEE_BPS, FEES_SOL)
            pos.max_net = max(pos.max_net, net)
            if rules.emergency_stop is not None and last <= tr.entry_mc * (1 - rules.emergency_stop):
                reason = "emergency_stop"
            elif stop is not None and last <= tr.entry_mc * (1 - stop):
                reason = "stop"
            elif rules.liquidity and liq and max(v for _, v in liq) > 0 and (
                    1 - liq[-1][1] / max(v for _, v in liq)) >= 0.15:
                reason = "liquidity_drop"
            elif rules.momentum and last <= peak * 0.9 and (
                    sum(v for _, bb, v in flow if not bb) > 1.5 * sum(v for _, bb, v in flow if bb)):
                reason = "momentum"
            elif rules.tp is not None and net >= rules.tp:
                reason = "take_profit"
            elif rungs < len(rules.ladder) and net >= rules.ladder[rungs][0]:
                rungs += 1
                if sell(rules.ladder[rungs - 1][1], now, f"ladder{rungs}"):
                    break
                continue
            elif rules.ladder_trail is not None and rungs > 0 and last <= peak * (1 - rules.ladder_trail):
                reason = "ladder_trail"
            elif rules.trail is not None and pos.max_net >= (rules.trail_after or 0) and last <= peak * (1 - rules.trail):
                reason = "trailing"
        if reason is None:
            continue
        sell(1.0, now, reason)
        break
    sx = parts[-1][1]
    pnl = (pos.proceeds_sol - fees_failed) / tr.cost_sol - 1
    return {"pnl": pnl, "reason": parts[-1][0], "hold_s": (sx - e) * SLOT_S, "parts": len(parts),
            "failed": tries_failed, "stop": stop}
