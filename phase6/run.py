"""Фаза 6: прогон экспериментов A–C по протоколу (phase6/PROTOCOL.md).

  python phase6/run.py OUT_DIR DAY_DIR [DAY_DIR ...] [--final]

DAY_DIR — папка выгрузки marketpaths за сутки (coins_*, wallets_*, paths_*). Финальный тест (08.12) считается только
с --final и только для комбинаций, прошедших проверку. Результаты — OUT_DIR/results.csv (все комбинации) и report.txt.
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timezone

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from phase6 import engine as E  # noqa: E402

T = lambda *a: datetime(*a, tzinfo=timezone.utc).timestamp()  # noqa: E731
SPLITS = (("debug", 0.0, T(2026, 12, 5, 10)),                  # данные с дырами — только отладка
          ("discovery", T(2026, 12, 5, 10), T(2026, 12, 7)),
          ("validation", T(2026, 12, 7), T(2026, 12, 8)),
          ("test", T(2026, 12, 8), T(2026, 12, 9)),
          ("later", T(2026, 12, 9), 1e12))
ENTRIES = (2, 5, 10, 30, 60)
HOLDS = (10, 30, 60, 180, 600)
TPS = (0.10, 0.20, 0.30, 0.50, 1.00)
SLS = (0.05, 0.10, 0.20, 0.30, 0.50)
C_EXITS = (E.Exit("hold", 60), E.Exit("hold", 300), E.Exit("tpsl", 0.3, 0.2), E.Exit("tpsl", 0.5, 0.3),
           E.Exit("tpsl", 1.0, 0.5))
MAX_FORWARD = 10
COLS = ["exp", "entry", "exit", "split", "n", "mean", "median", "win", "pf", "total_sol", "max_dd_sol", "wo1", "wo5",
        "wo10", "best_share", "max_hour_share", "mean_hold_s", "n_migrated", "migrated_mean", "capped", "cap_unknown",
        "slow_mean", "boot_lower", "by_day"]


def split_of(ts: float) -> str:
    return next(name for name, a, b in SPLITS if a <= ts < b)


def strategies(events: dict[int, dict[str, int]]) -> list[tuple[str, str, object, E.Exit]]:
    out = []
    for a in ENTRIES:
        for h in HOLDS:
            out.append(("A", f"возраст {a} с", E.at_age(a), E.Exit("hold", h)))
    for a in ENTRIES:
        for tp in TPS:
            for sl in SLS:
                out.append(("B", f"возраст {a} с", E.at_age(a), E.Exit("tpsl", tp, sl)))
    for name in E.EVENT_NAMES:
        for ex in C_EXITS:
            out.append(("C", name, (lambda c, n=name: events.get(c.cid, {}).get(n)), ex))
    return out


def main() -> None:
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    final = "--final" in sys.argv
    out_dir, days = args[0], args[1:]
    os.makedirs(out_dir, exist_ok=True)
    t0 = time.time()
    coins, _ = E.load(days)
    split = np.array([split_of(c.created_ts) for c in coins])
    lines = [f"Фаза 6, прогон {datetime.now(timezone.utc):%d.%m %H:%M} UTC. Монет {len(coins)} "
             f"(загрузка {time.time() - t0:.0f} с)."]
    for name, _, _ in SPLITS:
        m = split == name
        if m.any():
            sel = [c for c, k in zip(coins, m) if k]
            lines.append(f"  {name}: монет {int(m.sum())}, исключено (сделки раньше создания) {sum(c.pre > 0 for c in sel)}, "
                         f"история полная у {sum(c.complete for c in sel)}, "
                         f"сделок {sum(len(c.ds) for c in sel)}, убрано всплесков {sum(c.spikes for c in sel)}, "
                         f"монет с PumpSwap в пути {sum(bool(c.amm.any()) for c in sel)}")
    # «умные» кошельки — по дням строго раньше дня монеты
    smart_by_day = {d: E.smart_wallets(coins, d) for d in sorted({c.day for c in coins})}
    events = {c.cid: E.event_slots(c, smart_by_day[c.day]) for c in coins}
    strats = strategies(events)
    lines.append(f"Комбинаций в узкой сетке: {len(strats)} (A {sum(s[0] == 'A' for s in strats)}, "
                 f"B {sum(s[0] == 'B' for s in strats)}, C {sum(s[0] == 'C' for s in strats)}).")
    rows, disc = [], []
    for exp, label, entry, ex in strats:
        t = E.simulate(coins, entry, ex)
        ts = E.simulate(coins, entry, ex, E.SCREEN_DELAY_S)
        sp_t, sp_s = split[t.cid], split[ts.cid]
        for name in ("debug", "discovery"):
            s = E.summary(t, coins, sp_t == name)
            s_slow = E.summary(ts, coins, sp_s == name)
            rows.append({"exp": exp, "entry": label, "exit": ex.label(), "split": name, **s,
                         "slow_mean": s_slow.get("mean", np.nan)})
            if name == "discovery" and E.screen(s, s_slow):
                disc.append((s.get("wo5", -1), exp, label, entry, ex))
    disc.sort(key=lambda r: -r[0])
    forward = disc[:MAX_FORWARD]
    lines.append(f"Прошли отбор на данных поиска: {len(disc)}; на проверку: {len(forward)}.")
    k = max(1, len(forward))
    candidates = []
    for _, exp, label, entry, ex in forward:
        t = E.simulate(coins, entry, ex)
        sp = split[t.cid]
        s = E.summary(t, coins, sp == "validation")
        delays = {d: E.summary(E.simulate(coins, entry, ex, d), coins, None) for d in E.DELAYS_S}
        slow = E.summary(E.simulate(coins, entry, ex, E.SCREEN_DELAY_S), coins, None)
        x = t.net[(sp == "validation") & ~t.migrated]
        lb = E.boot_lower(x, 0.05 / k) if len(x) else np.nan
        rows.append({"exp": exp, "entry": label, "exit": ex.label(), "split": "validation", **s,
                     "slow_mean": slow.get("mean", np.nan), "boot_lower": lb})
        ok = (s.get("n", 0) >= 500 and s.get("mean", -1) > 0 and lb > 0 and s.get("pf", 0) >= 1.2
              and s.get("wo5", -1) > 0 and (s.get("best_share", 1) or 1) <= 0.25 and slow.get("mean", -1) > 0
              and (s.get("max_hour_share", 1) or 1) <= 0.5)
        lines.append(f"  {exp} | {label} | {ex.label()}: проверка n={s.get('n', 0)} среднее "
                     f"{s.get('mean', np.nan):+.1%} нижняя граница {lb:+.1%} PF {s.get('pf', np.nan):.2f} без 5 лучших "
                     f"{s.get('wo5', np.nan):+.1%} → {'КАНДИДАТ' if ok else 'не прошла'}; задержки: "
                     + ", ".join(f"{d:g} с {v.get('mean', np.nan):+.1%}" for d, v in delays.items()))
        if ok:
            candidates.append((exp, label, entry, ex))
    if final:
        for exp, label, entry, ex in candidates:
            t = E.simulate(coins, entry, ex)
            s = E.summary(t, coins, split[t.cid] == "test")
            rows.append({"exp": exp, "entry": label, "exit": ex.label(), "split": "test", **s})
            lines.append(f"  ФИНАЛЬНЫЙ ТЕСТ {exp} | {label} | {ex.label()}: n={s.get('n', 0)} среднее "
                         f"{s.get('mean', np.nan):+.1%} PF {s.get('pf', np.nan):.2f} без 5 лучших {s.get('wo5', np.nan):+.1%}")
    if not candidates:
        lines.append("Кандидатов нет.")
    # выжившие: сколько монет дали событие и что с теми, кто не дал (покупка в том же возрасте, держать 300 с)
    lines.append("\nСобытия (данные поиска; если их нет — отладка): монет с событием / без, итог «держать 300 с»; для "
                 "монет без события — покупка в медианном возрасте события:")
    base_split = "discovery" if (split == "discovery").any() else "debug"
    pool = [c for c, s in zip(coins, split) if s == base_split]
    for name in E.EVENT_NAMES:
        with_ev = [c for c in pool if name in events[c.cid]]
        if not with_ev:
            lines.append(f"  {name}: 0 монет")
            continue
        med = int(np.median([events[c.cid][name] for c in with_ev]))
        t_ev = E.simulate(with_ev, lambda c, n=name: events[c.cid][n], E.Exit("hold", 300))
        no_ev = [c for c in pool if name not in events[c.cid]]
        t_no = E.simulate(no_ev, lambda c, m=med: m, E.Exit("hold", 300))
        s1, s2 = E.summary(t_ev, coins), E.summary(t_no, coins)
        lines.append(f"  {name}: с событием {len(with_ev)} ({len(with_ev) / len(pool):.0%}), итог "
                     f"{s1.get('mean', np.nan):+.1%} (n={s1.get('n', 0)}); без события {len(no_ev)}, их итог "
                     f"{s2.get('mean', np.nan):+.1%} (n={s2.get('n', 0)}), медианный возраст события "
                     f"{med * E.SLOT_S:.0f} с")
    import pandas as pd
    pd.DataFrame(rows).reindex(columns=COLS).to_csv(os.path.join(out_dir, "results.csv"), index=False, sep=";")
    lines.append(f"\nВремя прогона {time.time() - t0:.0f} с. Все комбинации — results.csv.")
    open(os.path.join(out_dir, "report.txt"), "w", encoding="utf-8").write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
