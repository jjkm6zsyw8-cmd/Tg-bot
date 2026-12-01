"""Фаза 2, шаг 1: точность симулятора — текущая логика (V0) на позициях 17–22.11 против фактических итогов бота.

Запуск: python -m phase2.fidelity <папка выгрузки 22.11> [--out файл.pkl]
Настройка (не больше 3 попыток) — только на 17–20.11; проверка — на 21–22.11. Допуск: медиана |ошибки| на сделку
≤ 2 п.п., средняя ошибка ≤ 1 п.п. (по модулю).
"""
from __future__ import annotations

import json
import sys
from typing import Any

import numpy as np
import pandas as pd

from scanner.analytics.paper import SCHEMES as PAPER_SCHEMES
from scanner.analytics.wallet_rules import exit_scheme
from scanner.real import settings as S

from .sim import FEE_BPS, FEES_SOL, SLOT_S, Path, Trade, simulate, tokens_of

WINDOW_S = 3600                    # выгрузка 22.11: сделки первых 60 мин монеты
TUNE_DAYS = ("2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20")
VALID_DAYS = ("2026-11-21", "2026-11-22")


def files(folder: str) -> dict[str, str]:
    import os
    out = {}
    for f in os.listdir(folder):
        for key in ("real.csv.gz", "coins.csv.gz", "wallets.csv.gz", "trades_001.csv.gz", "trials.csv.gz"):
            if f.endswith(key) and "paper" not in f:
                out[key.split(".")[0]] = os.path.join(folder, f)
    return out


def scheme_v0(kind: str, extra: dict[str, Any]) -> dict[str, Any] | None:
    """Схема позиции как в executor.scheme_of: «за ним» — лучший выход кошелька, иначе правило метода."""
    if extra.get("best_exit"):
        es = exit_scheme(extra["best_exit"])
        if es:
            return es[1]
    rule = extra.get("rule")
    if not rule:
        return None
    if rule == "L":
        return S.LOTTERY
    if rule == "D":
        return None if kind == "mydev" else PAPER_SCHEMES["G"]     # D «мой дев» — цель дева, в выгрузке её нет
    if rule in S.EXTRA_RULES:
        return S.EXTRA_RULES[rule]
    return PAPER_SCHEMES.get(rule)


def load(folder: str) -> tuple[pd.DataFrame, dict[int, Path]]:
    f = files(folder)
    real = pd.read_csv(f["real"], sep=";")
    real = real[real.closed.notna() & (real.entry_mc > 0) & real.pnl_pct.notna()].copy()
    real["day"] = pd.to_datetime(real.opened, unit="s").dt.strftime("%Y-%m-%d")
    real = real[real.day.isin(TUNE_DAYS + VALID_DAYS)]
    coins = pd.read_csv(f["coins"], sep=";", usecols=["i", "mint", "created", "created_slot", "dev"])
    real = real.merge(coins, on="mint", how="left")
    wal = pd.read_csv(f["wallets"], sep=";", usecols=["w", "address"])
    wmap = dict(zip(wal.address, wal.w))
    real["trader_w"] = real.trader.map(wmap)
    need = set(real.i.dropna().astype(int))
    parts = []
    for ch in pd.read_csv(f["trades_001"], sep=";", usecols=["c", "t", "s", "w", "b", "sol", "mc"],
                          chunksize=2_000_000):
        parts.append(ch[ch.c.isin(need)])
    tr = pd.concat(parts)
    dev = dict(zip(coins.i, coins.dev))
    paths: dict[int, Path] = {}
    tr["s"] = tr.s.where(tr.s.notna(), tr.t / SLOT_S)  # блок не записан (60% сделок) — по секунде блока
    for c, d in tr.groupby("c", sort=False):
        d = d.sort_values(["s"], kind="stable")       # в файле — по времени и id сделки; часы — блоки
        cl = set(d[(d.b == 1) & (d.s == 0)].w.astype(int))
        if not pd.isna(dev.get(c)):
            cl.add(int(dev[c]))
        paths[int(c)] = Path(s=list(d.s.values.astype(float)), w=list(d.w.values.astype(int)),
                             b=list(d.b.values.astype(int)), sol=list(d.sol.values.astype(float)),
                             mc=list(d.mc.values.astype(float)), end_s=(WINDOW_S - 1) / SLOT_S, cluster=cl)
    return real, paths


def trades(real: pd.DataFrame) -> list[tuple[Trade, pd.Series]]:
    out = []
    for r in real.itertuples():
        ex = json.loads(r.extra) if isinstance(r.extra, str) and r.extra else {}
        sc = scheme_v0(r.kind, ex)
        if sc is None or pd.isna(r.i):
            continue
        if not pd.isna(r.entry_slot) and not pd.isna(r.created_slot):
            entry_s = float(r.entry_slot) - float(r.created_slot)
        else:                                          # блок входа не записан — по времени (секунды — целые)
            entry_s = (float(r.opened) + 0.5 - float(r.created)) / SLOT_S
        stake = float(ex.get("stake_sol") or 0) or float(r.cost_sol) - FEES_SOL
        out.append((Trade(id=int(r.id), kind=r.kind, venue=r.venue, opened=float(r.opened), entry_mc=float(r.entry_mc),
                          entry_s=entry_s, cost_sol=float(r.cost_sol), stake_sol=stake,
                          trader_w=None if pd.isna(r.trader_w) else int(r.trader_w), scheme=sc,
                          closed=float(r.closed), actual_reason=r.exit_reason), r))
    return out


def run(real: pd.DataFrame, paths: dict[int, Path], exec_slots: int, events: str) -> pd.DataFrame:
    rows = []
    for t, r in trades(real):
        p = paths.get(int(r.i))
        base = {"id": t.id, "day": r.day, "kind": t.kind, "venue": t.venue, "mode": r.mode, "actual": r.pnl_pct,
                "act_reason": r.exit_reason, "act_hold": r.closed - r.opened, "rule": t.scheme.get("name", "")}
        x_s = t.entry_s + (r.closed - r.opened) / SLOT_S      # блок фактического выхода (по целым секундам)
        if p is None or x_s > p.end_s or t.entry_s < 0:
            rows.append({**base, "covered": False})
            continue
        res = simulate(t, p, exec_slots=exec_slots, events=events)
        if res is None:
            rows.append({**base, "covered": True, "sim": np.nan, "why": "путь кончился"})
            continue
        # проверка цены: продажа всего в блоке фактического выхода (без решений)
        px_pnl = sell_value(t, p.mc_at(x_s, t.entry_mc)) / t.cost_sol - 1
        rows.append({**base, "covered": True, "sim": res["pnl"], "sim_reason": res["reason"],
                     "sim_hold": res["hold_s"], "px_pnl": px_pnl})
    return pd.DataFrame(rows)


def sell_value(t: Trade, mc: float) -> float:
    from scanner.analytics.paper import sell_fill
    return sell_fill(mc, tokens_of(t.stake_sol, t.entry_mc), FEE_BPS, FEES_SOL).sol


def score(d: pd.DataFrame, col: str = "sim") -> dict[str, Any]:
    d = d[d[col].notna()]
    e = (d[col] - d.actual) * 100
    return {"n": len(d), "med_abs": round(float(e.abs().median()), 2), "mean": round(float(e.mean()), 2),
            "mean_abs": round(float(e.abs().mean()), 2), "within2": round(float((e.abs() <= 2).mean() * 100), 1),
            "act_avg": round(float(d.actual.mean() * 100), 2), "sim_avg": round(float(d[col].mean() * 100), 2),
            "reason_match": round(float((d.get("sim_reason", d.act_reason) == d.act_reason).mean() * 100), 1)
            if col == "sim" else None}


def main(argv: list[str]) -> None:
    folder = argv[0]
    real, paths = load(folder)
    print(f"позиций 17–22.11 (закрыты, с ценой входа): {len(real)}, монет с путём: {len(paths)}")
    grid = []
    for events in ("path", "record"):
        for k in (0, 2, 4, 6, 8, 10):
            d = run(real, paths, k, events)
            tune, valid = d[d.day.isin(TUNE_DAYS)], d[d.day.isin(VALID_DAYS)]
            grid.append({"events": events, "slots": k, **{f"t_{k}": v for k, v in score(tune).items()},
                         **{f"v_{k}": v for k, v in score(valid).items()}})
            if events == "record" and k == 4:
                d.to_pickle(argv[argv.index("--out") + 1] if "--out" in argv else "fidelity.pkl")
    g = pd.DataFrame(grid)
    pd.set_option("display.width", 250)
    print(g.to_string())


if __name__ == "__main__":
    main(sys.argv[1:])
