"""Фаза 2: сравнение вариантов выхода V0–V7 и ablation на одних и тех же входах (выгрузка exitdata 01.12).

Запуск: python -m phase2.compare <папка выгрузки> [--tune-until 2026-11-28] [--out папка]
Настройка — позиции до --tune-until, проверка — после. Вне выборки (после 02.12) — отдельным прогоном позже.
"""
from __future__ import annotations

import json
import os
import random
import sys
from dataclasses import replace
from typing import Any

import numpy as np
import pandas as pd

from .fidelity import scheme_v0
from .fidelity01 import COVER, load
from .sim import FEES_SOL, SLOT_S, Trade, simulate
from .variants import catalog, simulate_rules

STAKE_USD = 0.14 * 73.57


def trades(pos: pd.DataFrame, paths: dict, clock: dict, mints: pd.DataFrame) -> list[dict[str, Any]]:
    """Позиции, у которых есть путь цены за удержание (как в проверке точности)."""
    dev = dict(zip(mints.m, mints.dev))
    out = []
    for r in pos.itertuples():
        if pd.isna(r.closed) or not r.entry_mc > 0 or pd.isna(r.pnl_pct) or r.venue == "jupiter" or pd.isna(r.m):
            continue
        ex = json.loads(r.extra) if isinstance(r.extra, str) and r.extra else {}
        sc = scheme_v0(r.kind, ex)
        p = paths.get(int(r.m))
        if sc is None or p is None:
            continue
        if not pd.isna(r.entry_slot):
            e = float(r.entry_slot)
        elif int(r.m) in clock:
            e = float(np.interp(r.opened, *clock[int(r.m)]))
        else:
            continue
        x = e + (r.closed - r.opened) / SLOT_S
        n_hold = int(np.searchsorted(p.s, x, side="right") - np.searchsorted(p.s, e, side="right"))
        heard = any(a <= r.opened and b >= r.closed for a, b in COVER.get(int(r.m), []))
        if n_hold == 0 and not heard:
            continue
        end_s = e + (max(r.opened + 3600, min(r.closed + 300, r.opened + 3 * 3600)) - r.opened) / SLOT_S
        pp = replace(p, end_s=end_s)
        j = int(np.searchsorted(pp.s, e, side="right"))
        q0 = next((pp.q[k] for k in range(j - 1, -1, -1) if pp.q and not np.isnan(pp.q[k])), None)
        stake = float(ex.get("stake_sol") or 0) or float(r.cost_sol) - FEES_SOL
        t = Trade(id=int(r.id), kind=r.kind, venue=r.venue, opened=float(r.opened), entry_mc=float(r.entry_mc),
                  entry_s=e, cost_sol=float(r.cost_sol), stake_sol=stake,
                  trader_w=None if pd.isna(r.trader_w) else int(r.trader_w), scheme=sc, closed=float(r.closed),
                  actual_reason=r.exit_reason)
        out.append({"t": t, "path": pp, "dev": None if pd.isna(dev.get(r.m)) else int(dev[r.m]), "q0": q0,
                    "day": pd.Timestamp(r.opened, unit="s").strftime("%Y-%m-%d"), "actual": float(r.pnl_pct)})
    return out


def run_all(items: list[dict[str, Any]], rules: list, exec_slots: int = 4, fail_p: float = 0.0,
            hold: float | None = None) -> pd.DataFrame:
    rows = []
    for it in items:
        t = it["t"]
        base = {"id": t.id, "day": it["day"], "kind": t.kind, "venue": t.venue, "actual": it["actual"]}
        v0 = simulate(t, it["path"], exec_slots=exec_slots, events="both", max_hold_cap=hold, fail_p=fail_p,
                      rng=random.Random(t.id))
        if v0 is None:
            continue
        row = {**base, "V0": v0["pnl"], "V0 причина": v0["reason"]}
        for r in rules:
            rr = replace(r, max_hold_s=hold) if hold else r
            res = simulate_rules(t, it["path"], rr, exec_slots=exec_slots, events="both", dev_w=it["dev"],
                                 quote0=it["q0"], fail_p=fail_p, rng=random.Random(t.id))
            row[r.name] = np.nan if res is None else res["pnl"]
            row[r.name + " причина"] = None if res is None else res["reason"]
        rows.append(row)
    return pd.DataFrame(rows)


def stats(x: pd.Series, base: pd.Series | None = None, seed: int = 1) -> dict[str, Any]:
    x = x.dropna()
    w, lo = x[x > 0], x[x <= 0]
    out = {"сделок": len(x), "средний %": x.mean() * 100, "медиана %": x.median() * 100,
           "в плюс %": (x > 0).mean() * 100, "PF": w.sum() / -lo.sum() if lo.sum() < 0 else np.inf,
           "ср. прибыль %": w.mean() * 100 if len(w) else 0.0, "ср. убыток %": lo.mean() * 100 if len(lo) else 0.0,
           "без 5 лучших %": x.sort_values().iloc[:-5].mean() * 100 if len(x) > 5 else np.nan,
           "P10": x.quantile(.1) * 100, "P25": x.quantile(.25) * 100, "P75": x.quantile(.75) * 100,
           "P90": x.quantile(.9) * 100, "раги ≤−90%": int((x <= -0.9).sum()),
           "итог $ (ставка $10)": x.sum() * STAKE_USD}
    if base is not None:
        d = (x - base.reindex(x.index)).dropna().values
        rng = np.random.default_rng(seed)
        bs = rng.choice(d, size=(2000, len(d)), replace=True).mean(axis=1) if len(d) else np.array([np.nan])
        out.update({"к V0, п.п.": d.mean() * 100, "90% ДИ от": np.quantile(bs, .05) * 100,
                    "90% ДИ до": np.quantile(bs, .95) * 100})
    return out


def table(d: pd.DataFrame, names: list[str]) -> pd.DataFrame:
    rows = {"V0 (симулятор)": stats(d["V0"]), "V0 (факт бота)": stats(d["actual"])}
    for n in names:
        rows[n] = stats(d[n], d["V0"])
    return pd.DataFrame(rows).T


def main(argv: list[str]) -> None:
    folder = argv[0]
    out = argv[argv.index("--out") + 1] if "--out" in argv else "."
    cut = argv[argv.index("--tune-until") + 1] if "--tune-until" in argv else "2026-11-28"
    pos, paths, clock = load(folder)
    mints = pd.read_csv(next(os.path.join(folder, f) for f in os.listdir(folder) if f.endswith("mints.csv.gz")),
                        sep=";")
    items = trades(pos, paths, clock, mints)
    pd.set_option("display.width", 260)
    pd.set_option("display.max_columns", 40)
    first = catalog()
    d = run_all(items, first)
    tune, valid = d[d.day < cut], d[d.day >= cut]
    # V4: настройка выбирается на настройке — по среднему, медиане и итогу без 5 лучших (сумма мест)
    v4 = ["V4 трейлинг 15%", "V4 трейлинг 25%"]
    sc = {n: stats(tune[n]) for n in v4}
    rank = {n: sum(sorted(sc, key=lambda m: -sc[m][k]).index(n) for k in ("средний %", "медиана %", "без 5 лучших %"))
            for n in v4}
    best_v4 = min(rank, key=rank.get)
    rules = catalog(0.15 if best_v4.endswith("15%") else 0.25)
    d = run_all(items, rules)
    d.to_pickle(os.path.join(out, "compare_main.pkl"))
    names = [r.name for r in rules]
    tune, valid = d[d.day < cut], d[d.day >= cut]
    print(f"входов с путём цены: {len(items)}, с итогом V0 в симуляторе: {len(d)} · настройка {len(tune)}, "
          f"проверка {len(valid)} · V4 для V7: {best_v4}")
    for title, part in (("НАСТРОЙКА", tune), ("ПРОВЕРКА", valid)):
        print(f"\n===== {title} =====")
        print(table(part, names).round(2).to_string())
    print("\n===== по методам: средний % (настройка + проверка) =====")
    print((d.groupby("kind")[["actual", "V0", *names]].mean() * 100).round(1).assign(
        сделок=d.groupby("kind").size()).to_string())
    # идеальный и реалистичный итог, отказы, удержание 10 мин — V0 и все варианты, средний %
    sens = {}
    for label, kw in (("идеал (без задержки)", dict(exec_slots=0)), ("реалистично, отказы 0%", {}),
                      ("отказы 10%", dict(fail_p=0.10)), ("отказы 25%", dict(fail_p=0.25)),
                      ("удержание до 10 мин", dict(hold=600.0))):
        x = d if not kw else run_all(items, rules, **kw)
        sens[label] = {"настройка": (x[x.day < cut][["V0", *names]].mean() * 100).round(2),
                       "проверка": (x[x.day >= cut][["V0", *names]].mean() * 100).round(2)}
    for part in ("настройка", "проверка"):
        print(f"\n===== чувствительность, средний % — {part} =====")
        print(pd.DataFrame({k: v[part] for k, v in sens.items()}).to_string())


if __name__ == "__main__":
    main(sys.argv[1:])
