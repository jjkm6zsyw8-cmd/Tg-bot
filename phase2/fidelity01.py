"""Фаза 2, Б2: точность симулятора (V0) на новой выгрузке exitdata (01.12): время с миллисекундами, блок у каждой
сделки, тики резервов кривой / пула, сделки pumpdata.

Запуск: python -m phase2.fidelity01 <папка выгрузки> [--tune-until 2026-11-28] [--out файл.pkl]
Настройка — позиции до --tune-until (не включая), проверка — после. Площадка jupiter (крупные монеты) — вне симулятора:
её цена — котировки Jupiter, их в пути нет.
"""
from __future__ import annotations

import dataclasses
import glob
import json
import os
import sys
from typing import Any

import numpy as np
import pandas as pd

from .fidelity import scheme_v0, score, sell_value
from .sim import FEES_SOL, SLOT_S, Path, Trade, simulate

COVER: dict[int, list[tuple[float, float]]] = {}     # когда слушали резервы монеты (тишина = цена не менялась)
BEFORE_S, AFTER_ENTRY_S, AFTER_EXIT_S, MAX_SPAN_S = 120, 3600, 300, 3 * 3600     # как в scanner/real/exitdata.py


def _one(folder: str, stem: str) -> str:
    hits = sorted(glob.glob(os.path.join(folder, f"*{stem}")))
    if not hits:
        raise FileNotFoundError(stem)
    return hits[-1]


def load(folder: str) -> tuple[pd.DataFrame, dict[int, Path], dict[int, tuple[np.ndarray, np.ndarray]]]:
    pos = pd.read_csv(_one(folder, "positions.csv.gz"), sep=";")
    cover = pd.read_csv(_one(folder, "cover.csv.gz"), sep=";")
    COVER.clear()
    for c in cover.itertuples():
        COVER.setdefault(int(c.m), []).append((float(c.started), float(c.ended)))
    mints = pd.read_csv(_one(folder, "mints.csv.gz"), sep=";")
    wal = pd.read_csv(_one(folder, "wallets.csv.gz"), sep=";")
    pos = pos.merge(mints[["m", "mint", "created", "created_slot", "dev"]], on="mint", how="left")
    pos["trader_w"] = pos.trader.map(dict(zip(wal.address, wal.w)))
    parts = [pd.read_csv(f, sep=";") for f in sorted(glob.glob(os.path.join(folder, "*paths_*.csv.gz")))]
    pa = pd.concat(parts)
    paths: dict[int, Path] = {}
    clock: dict[int, tuple[np.ndarray, np.ndarray]] = {}
    dev = dict(zip(mints.m, mints.dev))
    cslot = dict(zip(mints.m, mints.created_slot))
    for m, d in pa.groupby("m", sort=False):
        d = d.sort_values(["ts"], kind="stable")
        both = d[d.slot.notna()]
        if len(both) >= 2:                              # блок по времени — для редких тиков без блока
            clock[int(m)] = (both.ts.values.astype(float), both.slot.values.astype(float))
            d = d.assign(slot=d.slot.where(d.slot.notna(), np.interp(d.ts, *clock[int(m)])))
        d = d[d.slot.notna()].sort_values(["slot", "ts"], kind="stable")
        rs = d.src == "rs"                               # тик резервов — только цена, не сделка
        cl = set()
        if not pd.isna(cslot.get(m)):
            cl = set(d[(d.b == 1) & (d.slot == cslot[m]) & ~rs].w.dropna().astype(int))
        if not pd.isna(dev.get(m)):
            cl.add(int(dev[m]))
        paths[int(m)] = Path(s=list(d.slot.values.astype(float)), w=list(d.w.fillna(-1).astype(int).values),
                             b=list(np.where(rs, 1, d.b.fillna(1)).astype(int)),
                             sol=list(np.where(rs, 0.0, d.sol.fillna(0.0)).astype(float)),
                             mc=list(d.mc.values.astype(float)), end_s=float("inf"), cluster=cl,
                             q=list(d.q.values.astype(float)))
    return pos, paths, clock


def run(pos: pd.DataFrame, paths: dict[int, Path], clock: dict[int, tuple[np.ndarray, np.ndarray]],
        exec_slots: int, events: str, since: float) -> pd.DataFrame:
    rows = []
    for r in pos.itertuples():
        if (r.opened < since or pd.isna(r.closed) or not r.entry_mc > 0 or pd.isna(r.pnl_pct) or r.venue == "jupiter"
                or pd.isna(r.m)):
            continue
        ex = json.loads(r.extra) if isinstance(r.extra, str) and r.extra else {}
        sc = scheme_v0(r.kind, ex)
        base = {"id": r.id, "day": pd.Timestamp(r.opened, unit="s").strftime("%Y-%m-%d"), "kind": r.kind,
                "venue": r.venue, "mode": r.mode, "actual": r.pnl_pct, "act_reason": r.exit_reason,
                "act_hold": r.closed - r.opened}
        p = paths.get(int(r.m))
        if sc is None or p is None:
            rows.append({**base, "covered": False, "why": "нет схемы" if sc is None else "нет пути"})
            continue
        if not pd.isna(r.entry_slot):
            e = float(r.entry_slot)
        elif int(r.m) in clock:
            e = float(np.interp(r.opened, *clock[int(r.m)]))
        else:
            rows.append({**base, "covered": False, "why": "нет блока входа"})
            continue
        end_t = min(max(r.opened + AFTER_ENTRY_S, min(r.closed + AFTER_EXIT_S, r.opened + MAX_SPAN_S)),
                    r.opened + MAX_SPAN_S)
        pp = dataclasses.replace(p, end_s=e + (end_t - r.opened) / SLOT_S)
        stake = float(ex.get("stake_sol") or 0) or float(r.cost_sol) - FEES_SOL
        t = Trade(id=int(r.id), kind=r.kind, venue=r.venue, opened=float(r.opened), entry_mc=float(r.entry_mc),
                  entry_s=e, cost_sol=float(r.cost_sol), stake_sol=stake,
                  trader_w=None if pd.isna(r.trader_w) else int(r.trader_w), scheme=sc, closed=float(r.closed),
                  actual_reason=r.exit_reason)
        n_hold = int(np.searchsorted(pp.s, e + (r.closed - r.opened) / SLOT_S, side="right")
                     - np.searchsorted(pp.s, e, side="right"))
        heard = any(a <= r.opened and b >= r.closed for a, b in COVER.get(int(r.m), []))
        if n_hold == 0 and not heard:                    # за удержание в пути ни сделки, резервы не слушали
            rows.append({**base, "covered": False, "why": "нет пути за удержание"})
            continue
        res = simulate(t, pp, exec_slots=exec_slots, events=events)
        x_s = e + (r.closed - r.opened) / SLOT_S
        px_pnl = sell_value(t, pp.mc_at(x_s, t.entry_mc)) / t.cost_sol - 1
        if res is None:
            rows.append({**base, "covered": True, "sim": np.nan, "why": "путь кончился", "n_hold": n_hold})
            continue
        rows.append({**base, "covered": True, "sim": res["pnl"], "sim_reason": res["reason"], "sim_hold": res["hold_s"],
                     "px_pnl": px_pnl, "n_hold": n_hold})
    return pd.DataFrame(rows)


def main(argv: list[str]) -> None:
    folder = argv[0]
    tune_until = pd.Timestamp(argv[argv.index("--tune-until") + 1] if "--tune-until" in argv else "2026-11-28",
                              tz="UTC").timestamp()
    pos, paths, clock = load(folder)
    since = pos.opened.min()
    print(f"позиций {len(pos)}, монет с путём {len(paths)}")
    grid = []
    for events in ("path", "record"):
        for k in (0, 2, 3, 4, 5, 6, 8):
            d = run(pos, paths, clock, k, events, since)
            dd = d[d.covered] if "covered" in d else d
            tune = dd[pd.to_datetime(dd.day).map(lambda x: x.timestamp()) < tune_until]
            valid = dd[pd.to_datetime(dd.day).map(lambda x: x.timestamp()) >= tune_until]
            grid.append({"events": events, "slots": k, **{f"t_{a}": b for a, b in score(tune).items()},
                         **{f"v_{a}": b for a, b in score(valid).items()}})
            if events == "path" and k == 4:
                d.to_pickle(argv[argv.index("--out") + 1] if "--out" in argv else "fidelity01.pkl")
    pd.set_option("display.width", 250)
    print(pd.DataFrame(grid).to_string())


if __name__ == "__main__":
    main(sys.argv[1:])
