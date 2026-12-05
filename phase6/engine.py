"""Фаза 6: движок поиска входов и выходов по путям цены (выгрузка `marketpaths`). Правила — phase6/PROTOCOL.md.

Только исследование: читает файлы выгрузки, ничего не торгует, к базе и боту не обращается.

Главное (протокол, разделы 2–6):
  * одна сделка на монету на стратегию (первый сигнал), стратегия = (вход, выход, задержка);
  * итог — одна формула (`net_curve`, совпадает с marketcoins.realistic_return) + ограничение остатком SOL в кривой;
  * цена — состояние после последней сделки с блоком ≤ блока исполнения; исполнение = решение + задержка;
  * цель / стоп / трейлинг — срабатывание по цене после сделки, продажа через задержку по состоянию на тот блок;
  * PumpSwap — отдельная группа «миграция» (приближённая формула пула), с кривой не смешивается;
  * события — только по сделкам до момента решения.
"""
from __future__ import annotations

import glob
import math
import os
from dataclasses import dataclass, field
from typing import Any, Callable

import numpy as np

SLOT_S = 0.2151                                  # секунд на блок (замер 17–22.11)
K = 30.0 * 1_073_000_000.0                       # постоянное произведение учебной кривой pump.fun
SUPPLY = 1_000_000_000.0
INIT = 30.0 / 1_073_000_000.0 * SUPPLY           # 27.96 SOL — цена старта кривой
STAKE, FEE, TX = 0.14, 125 / 10_000, 0.000315   # ставка, комиссия на сторону, SOL за транзакцию
NET_IN = STAKE - TX - (STAKE - TX) * FEE         # SOL, которые наша покупка вносит в кривую
POOL_SOL_MIN = 85.0                              # PumpSwap: SOL в пуле при миграции (нижняя граница)
MAIN_DELAY_S = 0.86
SCREEN_DELAY_S = 1.5
DELAYS_S = (0.25, 0.5, 0.86, 1.0, 1.5, 2.0, 3.0)
SNIPER_S = 1.5                                   # решение раньше — только с инфраструктурой снайпера
SPIKE = 10.0
PATH_S = 1830                                    # путь цены выгружен до 30.5 мин
EVENT_MAX_S = 300                                # событийные входы — в первые 5 мин


def dslots(sec: float) -> int:
    """Задержка в блоках (ближайшее целое, не меньше 1): 0.86 с = 4 блока."""
    return max(1, int(round(sec / SLOT_S)))


def age_slot(sec: float) -> int:
    """Возраст монеты → блок от создания (вверх, как marketcoins.slot_at)."""
    return int(math.ceil(sec / SLOT_S))


# ------------------------------------------------------------------------------------------------ формула итога
def _reserves(mc: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    v_sol = np.sqrt(np.maximum(mc, 1e-9) * K / SUPPLY)
    return v_sol, K / v_sol


def tokens_for(entry_mc: np.ndarray) -> np.ndarray:
    """Токены нашей покупки на STAKE SOL (buy_fill: TX и комиссия вычитаются, остаток идёт в кривую)."""
    vs, vt = _reserves(entry_mc)
    return vt - K / (vs + NET_IN)


def net_curve(entry_mc: np.ndarray, exit_mc: np.ndarray, cap: np.ndarray | None = None) -> np.ndarray:
    """Итог круга на кривой — та же формула, что marketcoins.realistic_return (buy_fill / sell_fill, 125 б.п.,
    TX 0.000315, ставка 0.14). cap — сколько SOL всего есть в кривой на момент продажи: продажа не забирает больше."""
    entry_mc, exit_mc = np.asarray(entry_mc, float), np.asarray(exit_mc, float)
    tok = tokens_for(entry_mc)
    vs, vt = _reserves(exit_mc)
    gross = vs - K / (vt + tok)
    if cap is not None:
        gross = np.minimum(gross, np.where(np.isnan(cap), np.inf, np.maximum(cap, 0.0)))
    out = np.maximum(0.0, gross * (1 - FEE) - TX)
    return out / STAKE - 1


def net_pool(entry_mc: np.ndarray, exit_mc: np.ndarray) -> np.ndarray:
    """Миграция: вход на кривой, выход уже на PumpSwap (как marketcoins.pumpswap_return, пул ≥ 85 SOL)."""
    tok = tokens_for(np.asarray(entry_mc, float))
    value = tok * np.asarray(exit_mc, float) / SUPPLY
    out = POOL_SOL_MIN * value / (POOL_SOL_MIN + value)
    return (out * (1 - FEE) - TX) / STAKE - 1


# ------------------------------------------------------------------------------------------------ монета
@dataclass
class Coin:
    cid: int                       # номер монеты в общем наборе
    mint: str
    day: str
    created_ts: float
    hour: int
    dev: int                       # общий номер кошелька дева (−1 — неизвестен)
    complete: bool                 # история полная (полнота потока и монеты ≥ 0.98) — остаток SOL известен
    social: int
    ds: np.ndarray                 # блок сделки от создания
    mc: np.ndarray                 # цена после сделки
    buy: np.ndarray
    sol: np.ndarray
    w: np.ndarray                  # общий номер кошелька
    amm: np.ndarray                # сделка уже на PumpSwap
    reserve: np.ndarray = field(default=None)   # SOL в кривой после сделки (покупки − продажи с создания)
    spikes: int = 0
    limit: int = 0                 # последний блок, до которого выгружен путь
    pre: int = 0                   # сделок раньше блока создания — время создания неверно, монета не берётся

    def __post_init__(self) -> None:
        flow = np.where(self.amm, 0.0, np.where(self.buy, self.sol, -self.sol))
        self.reserve = np.cumsum(flow)
        self.limit = age_slot(PATH_S)

    def state(self, slot: int) -> tuple[float, bool, float]:
        """Состояние после последней сделки с блоком ≤ slot: цена, PumpSwap ли, SOL в кривой. Сделок ещё нет —
        кривая в начальном состоянии (цена старта, 0 SOL)."""
        i = int(np.searchsorted(self.ds, slot, side="right")) - 1
        if i < 0:
            return INIT, False, 0.0
        return float(self.mc[i]), bool(self.amm[i]), float(self.reserve[i])


def despike(mc: np.ndarray) -> np.ndarray:
    """Маска строк без одиночных всплесков: цена в SPIKE+ раз от обеих соседних, а соседи согласны в 3 раза
    (как marketcoins.despike)."""
    keep = np.ones(len(mc), bool)
    if len(mc) < 3:
        return keep
    p, x, n = mc[:-2], mc[1:-1], mc[2:]
    lo, hi = np.minimum(p, n), np.maximum(p, n)
    bad = (hi <= 3 * lo) & ((x > SPIKE * hi) | (x * SPIKE < lo))
    keep[1:-1] = ~bad
    return keep


def load(folders: list[str], wallet_ids: dict[str, int] | None = None) -> tuple[list[Coin], dict[str, int]]:
    """Монеты из папок выгрузки marketpaths (по папке на сутки): coins_*, wallets_*, paths_*."""
    import pandas as pd
    wallet_ids = {} if wallet_ids is None else wallet_ids
    coins: list[Coin] = []
    for folder in sorted(folders):
        cf = glob.glob(os.path.join(folder, "coins_*.csv.gz"))
        if not cf:
            continue
        day = os.path.basename(cf[0])[6:14]
        cdf = pd.read_csv(cf[0], sep=";", dtype={"dev": str, "mint": str}, keep_default_na=False, na_values=[""])
        wdf = pd.read_csv(glob.glob(os.path.join(folder, "wallets_*.csv.gz"))[0], sep=";", dtype={"address": str})
        local = np.empty(int(wdf.w.max()) + 1 if len(wdf) else 0, dtype=np.int64)
        for w, a in zip(wdf.w.to_numpy(), wdf.address.to_numpy()):
            local[w] = wallet_ids.setdefault(a, len(wallet_ids))
        parts = sorted(glob.glob(os.path.join(folder, "paths_*_[0-9][0-9][0-9].csv.gz")))
        pdf = pd.concat([pd.read_csv(p, sep=";") for p in parts], ignore_index=True) if parts else pd.DataFrame()
        groups = {c: g for c, g in pdf.groupby("c", sort=False)} if len(pdf) else {}
        for r in cdf.itertuples(index=False):
            g = groups.get(r.c)
            q, sq = r.q_capture_30m, r.q_stream_capture_30m
            complete = bool(sq == sq and sq >= 0.98 and (q != q or q >= 0.98))
            dev = wallet_ids.get(r.dev, -1) if isinstance(r.dev, str) else -1
            if g is None or len(g) == 0:
                arr = {k: np.empty(0, t) for k, t in (("ds", np.int64), ("mc", float), ("b", bool), ("sol", float),
                                                      ("w", np.int64), ("p", bool))}
                spikes = 0
            else:
                g = g.sort_values(["ds", "ix"], kind="stable")
                mc = g.mc.to_numpy(float)
                keep = despike(mc)
                spikes = int((~keep).sum())
                g = g[keep]
                arr = {"ds": g.ds.to_numpy(np.int64), "mc": g.mc.to_numpy(float), "b": g.b.to_numpy(bool),
                       "sol": g.sol.to_numpy(float), "w": local[g.w.to_numpy(np.int64)], "p": g.p.to_numpy(bool)}
            ts = float(r.created_ts)
            coins.append(Coin(len(coins), r.mint, day, ts, int((ts // 3600) % 24), dev, complete,
                              int(r.twitter) + int(r.telegram) + int(r.website), arr["ds"], arr["mc"], arr["b"],
                              arr["sol"], arr["w"], arr["p"], spikes=spikes, pre=int((arr["ds"] < 0).sum())))
    return coins, wallet_ids


# ------------------------------------------------------------------------------------------------ сделка
@dataclass(frozen=True)
class Exit:
    """Выход: hold — через H с после входа; age — в возрасте монеты X с; tpsl — цель / стоп от цены входа, не дольше
    max_s; trail — трейлинг: после роста на act от входа — продажа при падении на dist от максимума; be — после
    роста на act стоп переносится на цену входа (иначе стоп sl), не дольше max_s."""
    kind: str
    a: float = 0.0
    b: float = 0.0
    max_s: float = 900.0

    def label(self) -> str:
        if self.kind == "hold":
            return f"держать {self.a:g} с"
        if self.kind == "age":
            return f"выход в возрасте {self.a:g} с"
        if self.kind == "tpsl":
            return f"цель +{self.a:.0%} / стоп −{self.b:.0%} (≤ {self.max_s:g} с)"
        if self.kind == "trail":
            return f"трейлинг: после +{self.a:.0%} отступ {self.b:.0%} (≤ {self.max_s:g} с)"
        if self.kind == "be":
            return f"безубыток после +{self.a:.0%}, стоп −{self.b:.0%} (≤ {self.max_s:g} с)"
        return self.kind


def _exit_decision(c: Coin, e_exec: int, emc: float, ex: Exit) -> int | None:
    """Блок решения о выходе (заявка уходит в этом блоке, исполнится через задержку)."""
    if ex.kind == "hold":
        return e_exec + age_slot(ex.a)
    if ex.kind == "age":
        x = age_slot(ex.a)
        return x if x > e_exec else None
    end = e_exec + age_slot(ex.max_s)
    i0 = int(np.searchsorted(c.ds, e_exec, side="right"))
    i1 = int(np.searchsorted(c.ds, end, side="right"))
    seg = c.mc[i0:i1]
    if ex.kind == "tpsl":
        hit = (seg >= emc * (1 + ex.a)) | (seg <= emc * (1 - ex.b))
    elif ex.kind == "trail":
        peak = np.maximum.accumulate(seg) if len(seg) else seg
        armed = peak >= emc * (1 + ex.a)
        hit = armed & (seg <= peak * (1 - ex.b))
    elif ex.kind == "be":
        peak = np.maximum.accumulate(seg) if len(seg) else seg
        floor = np.where(peak >= emc * (1 + ex.a), emc, emc * (1 - ex.b))
        hit = seg <= floor
    else:
        raise ValueError(ex.kind)
    j = int(np.argmax(hit)) if len(hit) and hit.any() else -1
    return int(c.ds[i0 + j]) if j >= 0 else end


@dataclass
class Trades:
    """Сделки одной стратегии: по одной на монету (кто вошёл)."""
    cid: np.ndarray
    net: np.ndarray                # итог (кривая — с ограничением остатком; миграция — формула пула)
    migrated: np.ndarray           # выход уже на PumpSwap — отдельная группа
    capped: np.ndarray             # ограничение остатком SOL сработало
    cap_unknown: np.ndarray        # история неполная — остаток неизвестен, ограничение не применено
    entry_t: np.ndarray            # время входа (сек. UTC) — для просадки и часов
    hold_s: np.ndarray


def simulate(coins: list[Coin], entry: Callable[[Coin], int | None], ex: Exit, delay_s: float = MAIN_DELAY_S
             ) -> Trades:
    """Одна стратегия на наборе монет. entry(coin) → блок решения о входе или None (сигнала нет)."""
    d = dslots(delay_s)
    rows = []
    for c in coins:
        if c.pre:
            continue                                     # сделки раньше блока создания — время создания неверно
        dec = entry(c)
        if dec is None:
            continue
        e_exec = dec + d
        if e_exec > c.limit:
            continue
        emc, eamm, _ = c.state(e_exec)
        if eamm or emc <= 0:
            continue                                     # монета уже на PumpSwap — на кривой не купить
        xdec = _exit_decision(c, e_exec, emc, ex)
        if xdec is None:
            continue
        x_exec = xdec + d
        if x_exec > c.limit:
            continue
        xmc, xamm, xres = c.state(x_exec)
        rows.append((c.cid, emc, xmc, xamm, xres if c.complete else np.nan, c.created_ts + e_exec * SLOT_S,
                     (x_exec - e_exec) * SLOT_S))
    if not rows:
        z = np.empty(0)
        return Trades(z.astype(int), z, z.astype(bool), z.astype(bool), z.astype(bool), z, z)
    a = np.array(rows, dtype=object)
    cid = a[:, 0].astype(int)
    emc, xmc = a[:, 1].astype(float), a[:, 2].astype(float)
    mig = a[:, 3].astype(bool)
    res = a[:, 4].astype(float)
    cap = res + NET_IN                                   # SOL в кривой на момент продажи (+ наша покупка)
    uncapped = net_curve(emc, xmc)
    curve = net_curve(emc, xmc, cap)
    net = np.where(mig, net_pool(emc, xmc), curve)
    capped = ~mig & ~np.isnan(res) & (curve < uncapped - 1e-12)
    return Trades(cid, net, mig, capped, ~mig & np.isnan(res), a[:, 5].astype(float), a[:, 6].astype(float))


# ------------------------------------------------------------------------------------------------ входы
def at_age(sec: float) -> Callable[[Coin], int | None]:
    s = age_slot(sec)
    return lambda c: s


def event_slots(c: Coin, smart: set[int] | None = None) -> dict[str, int]:
    """Первое срабатывание каждого события (блок решения). Только по сделкам до этого блока; не раньше 1.5 с
    (раньше бот о монете не знает) и не позже 5 мин."""
    lo, hi = age_slot(SNIPER_S), age_slot(EVENT_MAX_S)
    w10, w20 = age_slot(10), age_slot(20)
    out: dict[str, int] = {}
    n = len(c.ds)
    if n == 0:
        return out
    ds, mc, buy, sol, w, amm = c.ds, c.mc, c.buy, c.sol, c.w, c.amm
    levels = {f"цена +{int(x * 100)}% от старта": INIT * (1 + x) for x in (0.1, 0.2, 0.3, 0.5, 1.0)}
    buyers: set[int] = set()
    dev_sold = False
    peak, trough_since_peak = 0.0, math.inf
    big_watch: list[tuple[int, float]] = []          # (блок крупной покупки, цена после неё)
    bundle = {int(w[i]) for i in range(n) if ds[i] == 0 and buy[i] and w[i] != c.dev}
    sniper = {int(w[i]) for i in range(n) if 0 < ds[i] <= 5 and buy[i] and w[i] != c.dev} - bundle
    j10 = 0                                          # начало окна 10 с
    j20 = 0

    def put(name: str, slot: int) -> None:
        if name not in out and lo <= slot <= hi:
            out[name] = slot

    for i in range(n):
        s = int(ds[i])
        if s > hi:
            break
        if amm[i]:
            break                                    # дальше PumpSwap — событийные входы только на кривой
        p = float(mc[i])
        if buy[i]:
            buyers.add(int(w[i]))
        elif c.dev >= 0 and w[i] == c.dev and not dev_sold:
            dev_sold = True
            put("первая продажа дева", s)
        # крупная покупка, после которой цена 10 с держится не ниже 90%
        for (bs, bp) in list(big_watch):
            if p < 0.9 * bp:
                big_watch.remove((bs, bp))
            elif s >= bs + w10:
                put("крупная покупка ≥ 1 SOL и 10 с без падения", bs + w10)
                big_watch.remove((bs, bp))
        if buy[i] and sol[i] >= 1.0:
            big_watch.append((s, p))
        if s < lo:
            peak = max(peak, p)
            continue
        for name, lvl in levels.items():
            if p >= lvl:
                put(name, s)
        if peak > 0 and trough_since_peak <= 0.8 * peak and p > peak:
            put("новый максимум после отката ≥ 20%", s)
        if p > peak:
            peak, trough_since_peak = p, math.inf
        else:
            trough_since_peak = min(trough_since_peak, p)
        while ds[j10] < s - w10:
            j10 += 1
        while ds[j20] < s - w20:
            j20 += 1
        win = slice(j10, i + 1)
        nb = int(buy[win].sum())
        flow = float(np.where(buy[win], sol[win], -sol[win]).sum())
        if nb >= 5:
            put("≥ 5 покупок за 10 с", s)
        if nb >= 10:
            put("≥ 10 покупок за 10 с", s)
        if flow >= 1:
            put("приток ≥ 1 SOL за 10 с", s)
        if flow >= 3:
            put("приток ≥ 3 SOL за 10 с", s)
        if len(buyers) >= 10:
            put("≥ 10 покупателей", s)
        if len(buyers) >= 25:
            put("≥ 25 покупателей", s)
        w2 = slice(j20, i + 1)
        bv = float(sol[w2][buy[w2]].sum())
        sv = float(sol[w2][~buy[w2]].sum())
        if bv >= 1 and bv >= 3 * sv:
            put("покупки ≥ 3× продаж за 20 с (≥ 1 SOL)", s)
        if smart and buy[i] and int(w[i]) in smart:
            put("купил «умный» кошелёк", s)
    # крупная покупка, после которой сделок больше не было: цена та же — событие в блоке +10 с
    for (bs, _bp) in big_watch:
        if bs + w10 <= min(hi, c.limit):
            put("крупная покупка ≥ 1 SOL и 10 с без падения", bs + w10)
    # по расписанию (известно к этому блоку)
    s60 = age_slot(60)
    upto60 = ds <= s60
    if c.limit >= s60 and not (c.dev >= 0 and ((w == c.dev) & ~buy & upto60).any()):
        if len(set(w[upto60 & buy].tolist())) >= 10:
            put("дев не продавал и ≥ 10 покупателей к 60 с", s60)
    s10 = age_slot(10)
    if not bundle and len(sniper) <= 2 and len(set(w[(ds <= s10) & buy].tolist())) >= 3:
        put("без бандлов, снайперов ≤ 2, ≥ 3 покупателя к 10 с", s10)
    return out


EVENT_NAMES = [f"цена +{x}% от старта" for x in (10, 20, 30, 50, 100)] + [
    "новый максимум после отката ≥ 20%", "≥ 5 покупок за 10 с", "≥ 10 покупок за 10 с", "приток ≥ 1 SOL за 10 с",
    "приток ≥ 3 SOL за 10 с", "≥ 10 покупателей", "≥ 25 покупателей", "покупки ≥ 3× продаж за 20 с (≥ 1 SOL)",
    "крупная покупка ≥ 1 SOL и 10 с без падения", "первая продажа дева", "дев не продавал и ≥ 10 покупателей к 60 с",
    "купил «умный» кошелёк", "без бандлов, снайперов ≤ 2, ≥ 3 покупателя к 10 с"]


def smart_wallets(coins: list[Coin], before_day: str, min_coins: int = 5) -> set[int]:
    """«Умные» кошельки по дням СТРОГО раньше before_day: купили в первые 60 с не меньше min_coins монет, и
    медиана изменения цены через 5 мин после их покупки > 0. Будущее не используется."""
    stats: dict[int, list[float]] = {}
    s60, s5m = age_slot(60), age_slot(300)
    for c in coins:
        if c.day >= before_day:
            continue
        seen: set[int] = set()
        for i in np.nonzero(c.buy & (c.ds <= s60) & ~c.amm)[0]:
            wid = int(c.w[i])
            if wid in seen or c.mc[i] <= 0:
                continue
            seen.add(wid)
            fmc, famm, _ = c.state(int(c.ds[i]) + s5m)
            if not famm:
                stats.setdefault(wid, []).append(fmc / float(c.mc[i]) - 1)
    return {wid for wid, v in stats.items() if len(v) >= min_coins and float(np.median(v)) > 0}


# ------------------------------------------------------------------------------------------------ статистика
def summary(t: Trades, coins: list[Coin], mask: np.ndarray | None = None) -> dict[str, Any]:
    """Показатели по кривой (миграция — отдельно): сделок, среднее, медиана, в плюсе, PF, сумма SOL, просадка,
    без 1/5/10 лучших, доля лучшей монеты, часы и дни."""
    m = np.ones(len(t.net), bool) if mask is None else mask
    cur = m & ~t.migrated
    x = t.net[cur]
    out: dict[str, Any] = {"n": int(cur.sum()), "n_migrated": int((m & t.migrated).sum()),
                           "migrated_mean": float(t.net[m & t.migrated].mean()) if (m & t.migrated).any() else np.nan,
                           "capped": int((t.capped & cur).sum()), "cap_unknown": int((t.cap_unknown & cur).sum())}
    if len(x) == 0:
        return out
    g, l = x[x > 0].sum(), -x[x < 0].sum()
    srt = np.sort(x)[::-1]
    order = np.argsort(t.entry_t[cur])
    pnl = np.cumsum(x[order] * STAKE)
    dd = float(np.max(np.maximum.accumulate(np.concatenate([[0.0], pnl]))[1:] - pnl)) if len(pnl) else 0.0
    total = float(x.sum())
    hours = np.array([coins[i].hour for i in t.cid[cur]])
    days = np.array([coins[i].day for i in t.cid[cur]])
    by_h = {h: float(x[hours == h].sum()) for h in np.unique(hours)}
    by_d = {d: (int((days == d).sum()), float(x[days == d].mean())) for d in np.unique(days)}
    out.update(mean=float(x.mean()), median=float(np.median(x)), win=float((x > 0).mean()),
               pf=float(g / l) if l > 0 else np.inf, total_sol=total * STAKE, max_dd_sol=dd,
               wo1=float(srt[1:].mean()) if len(srt) > 1 else np.nan,
               wo5=float(srt[5:].mean()) if len(srt) > 5 else np.nan,
               wo10=float(srt[10:].mean()) if len(srt) > 10 else np.nan,
               best_share=float(srt[0] / g) if g > 0 else np.nan,
               max_hour_share=float(max(by_h.values()) / total) if total > 0 else np.nan,
               by_day="; ".join(f"{d} n={n} {v:+.1%}" for d, (n, v) in sorted(by_d.items())),
               mean_hold_s=float(t.hold_s[cur].mean()))
    return out


def boot_lower(x: np.ndarray, alpha: float, reps: int = 10_000, seed: int = 0) -> float:
    """Нижняя граница одностороннего bootstrap-интервала среднего, выборка — по монетам (одна сделка = монета)."""
    x = x[~np.isnan(x)]
    if len(x) < 2:
        return np.nan
    rng = np.random.default_rng(seed)
    means = np.empty(reps)
    for k in range(0, reps, 1000):
        idx = rng.integers(0, len(x), size=(min(1000, reps - k), len(x)))
        means[k:k + len(idx)] = x[idx].mean(axis=1)
    return float(np.quantile(means, alpha))


def screen(s: dict[str, Any], s_slow: dict[str, Any]) -> bool:
    """Отбор на данных поиска (протокол, раздел 8)."""
    return bool(s.get("n", 0) >= 500 and s.get("mean", -1) > 0 and s.get("pf", 0) >= 1.2
                and s.get("wo5", -1) > 0 and s_slow.get("mean", -1) > 0)
