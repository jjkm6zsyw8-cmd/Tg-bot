"""Фаза 2: симулятор выходов на пути цены монеты (сделки из выгрузки), без заглядывания вперёд.

Часы — блоки (слоты) от блока создания монеты: время сделок в базе — целые секунды блока, а блок в данных 17–22.11
длится 0.215 с (4.65 слота в секунду, замер по 761 позиции и по созданию монет), поэтому порядок и задержки
считаются в слотах.

Решения о выходе принимает тот же код, что и в боте (scanner.analytics.paper.decide_exit, схемы из scanner.real),
на каждой сделке монеты после нашего входа и на «часах» (тайм-стоп, предел удержания). Продажа исполняется через
exec_slots блоков после решения по последней цене пути на тот момент; выручка — по формуле кривой (sell_fill), как
оценивает бот, с комиссией площадки 1.25% и сетевыми издержками на транзакцию.

События, которые бот берёт не из цены:
  trader_sell — продажа трейдера сигнала; emergency — продажа кластера дева (в пути видны дев и купившие в блоке
  создания; связи по финансированию — нет); tiny_rebuy — мелкая докупка трейдера (≤ 0.06 SOL); manual / sell_all.
Режим events="path" — события только из пути; events="record" — время событий берётся из записи бота; events="both" —
событие из записи бота плюс события из пути (нужно вариантам, которые держат дольше V0).
"""
from __future__ import annotations

import bisect
import math
from dataclasses import dataclass, field
from typing import Any

from scanner.analytics.paper import JUMP_X, MAX_HOLD_S, TINY_REBUY_SOL, Position, decide_exit, sell_fill

FEE_BPS = 125
FEES_SOL = 0.0003 + 0.00001 + 0.000005           # приоритет + чаевые + подпись на транзакцию
SLOT_S = 0.2151                                  # секунд на блок (замер по данным 17–22.11)
EVENT_REASONS = ("emergency", "trader_sell", "tiny_rebuy", "manual", "sell_all")


@dataclass
class Path:
    """Сделки монеты по порядку блоков: блок от создания, кошелёк, сторона, SOL, MC."""
    s: list[float]
    w: list[int]
    b: list[int]
    sol: list[float]
    mc: list[float]
    end_s: float                                # до какого блока путь полный (окно выгрузки)
    cluster: set[int] = field(default_factory=set)
    q: list[float] | None = None                # настоящих SOL в кривой / пуле (тики резервов), иначе NaN

    def mc_at(self, slot: float, default: float) -> float:
        """Цена после последней сделки в блоках ≤ slot."""
        i = bisect.bisect_right(self.s, slot) - 1
        return self.mc[i] if i >= 0 else default


@dataclass
class Trade:
    """Позиция бота: вход берётся как был (цена, время, блок), выход — от симулятора."""
    id: int
    kind: str
    venue: str
    opened: float
    entry_mc: float
    entry_s: float                             # блок входа от блока создания
    cost_sol: float
    stake_sol: float
    trader_w: int | None
    scheme: dict[str, Any]
    closed: float | None = None                # фактический выход (для режима events="record" и сверки)
    actual_reason: str | None = None


def tokens_of(stake_sol: float, entry_mc: float) -> float:
    """Сколько токенов купили: цена входа бота — без комиссии площадки (executor.paid_mc)."""
    return stake_sol * 10_000 / (10_000 + FEE_BPS) / (entry_mc / 1e9)


def simulate(tr: Trade, path: Path, *, exec_slots: int = 5, events: str = "path", tiny: float = TINY_REBUY_SOL,
             max_hold_cap: float | None = None, fail_p: float = 0.0, rng: Any = None) -> dict[str, Any] | None:
    """Итог одной позиции по схеме tr.scheme. None — путь не покрывает удержание."""
    sc = tr.scheme
    tok = tokens_of(tr.stake_sol, tr.entry_mc)
    pos = Position(id=tr.id, portfolio="X", mint="", opened_ts=tr.opened, entry_mc=tr.entry_mc, cost_sol=tr.cost_sol,
                   tokens=tok, tokens_initial=tok, target_mc=None, max_mc=tr.entry_mc)
    e = tr.entry_s

    def t_of(slot: float) -> float:
        return tr.opened + (slot - e) * SLOT_S

    hold_max = float(sc.get("max_hold_s") or MAX_HOLD_S)
    if max_hold_cap:
        hold_max = min(hold_max, max_hold_cap)
    clocks = sorted({e + hold_max / SLOT_S, *([e + sc["time_stop_s"] / SLOT_S] if sc.get("time_stop_s") else [])})
    i = bisect.bisect_right(path.s, e)          # сделки следующих блоков после нашего
    last = tr.entry_mc
    jump: float | None = None
    rec = None
    if events in ("record", "both") and tr.actual_reason in EVENT_REASONS and tr.closed is not None:
        rec = e + (tr.closed - tr.opened) / SLOT_S - exec_slots
    ci = 0
    parts = 0
    while True:
        ns = path.s[i] if i < len(path.s) else math.inf
        cs = clocks[ci] if ci < len(clocks) else math.inf
        rs = rec if rec is not None else math.inf
        now = min(ns, cs, rs)
        if now == math.inf or now > path.end_s:
            return None                         # путь кончился раньше выхода
        reason = None
        mc = last
        if rs <= now:
            reason, rec = tr.actual_reason, None
        elif cs <= now:
            ci += 1
        else:
            w, b, sol, pmc = path.w[i], path.b[i], path.sol[i], path.mc[i]
            i += 1
            if events in ("path", "both"):
                if not b and w in path.cluster and not sc.get("ignore_emergency"):
                    reason = "emergency"
                elif (tr.trader_w is not None and w == tr.trader_w and not b and not sc.get("ignore_trader_sell")
                      and not (pos.tp_done and sc.get("follow_runner") is False)):
                    reason = "trader_sell"
                elif tr.trader_w is not None and w == tr.trader_w and b and 0 < sol <= tiny:
                    reason = "tiny_rebuy"
            if pmc > 0:
                if last > 0 and (pmc > JUMP_X * last or pmc < last / JUMP_X) and reason is None:
                    if jump is None or not 0.5 < pmc / jump < 2.0:
                        jump = pmc               # скачок в 5+ раз ждёт подтверждения следующей сделкой
                        continue
                jump = None
                last = mc = pmc
        d = decide_exit(pos, mc, t_of(now), sc, FEE_BPS, FEES_SOL, emergency=reason)
        if d is None:
            continue
        why, share = d[0], float(d[1])
        sx = now + exec_slots
        if fail_p > 0:                         # неудачная продажа: −подпись и приоритет, повтор через 2 с
            for _ in range(6):
                if rng.random() >= fail_p:
                    break
                pos.proceeds_sol -= 0.0003 + 0.000005
                sx += 2.0 / SLOT_S
        if sx > path.end_s:
            return None
        px = path.mc_at(sx, last)
        sell_tok = pos.tokens * share if share < 1 else pos.tokens
        got = sell_fill(px, sell_tok, FEE_BPS, FEES_SOL).sol
        parts += 1
        pos.proceeds_sol += got
        pos.tokens -= sell_tok
        if share < 1 and pos.tokens > 0:
            pos.tp_done = True
            continue
        return {"pnl": pos.proceeds_sol / tr.cost_sol - 1, "reason": why, "exit_s": sx, "exit_mc": px,
                "hold_s": (sx - e) * SLOT_S, "max_mc": pos.max_mc, "parts": parts}
