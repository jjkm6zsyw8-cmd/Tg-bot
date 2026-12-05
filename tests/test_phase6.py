"""Фаза 6: движок поиска входов и выходов — формула, задержки, цель / стоп, миграция, остаток SOL, события без
заглядывания вперёд, «умные» кошельки только из прошлых дней, сквозной прогон по файлам формата marketpaths."""
from __future__ import annotations

import csv
import gzip
import os
import sys

import pytest

np = pytest.importorskip("numpy")
pytest.importorskip("pandas")

from phase6 import engine as E  # noqa: E402
from scanner.analytics.marketcoins import pumpswap_return, realistic_return  # noqa: E402


def coin(rows, cid=0, day="20261206", complete=True, dev=-1, ts=1_796_400_000.0):
    """rows: (блок, цена, покупка, SOL, кошелёк, PumpSwap)."""
    a = np.array(rows, dtype=float).reshape(-1, 6)
    return E.Coin(cid, f"M{cid}", day, ts, 0, dev, complete, 0, a[:, 0].astype(int), a[:, 1], a[:, 2].astype(bool),
                  a[:, 3], a[:, 4].astype(int), a[:, 5].astype(bool))


def test_net_is_the_bot_formula_and_cap_limits_sale():
    for e, x in ((30.0, 30.0), (40.0, 80.0), (100.0, 35.0), (5.0, 400.0)):
        assert E.net_curve(np.array([e]), np.array([x]))[0] == pytest.approx(realistic_return(e, x, 0.14), abs=1e-12)
        assert E.net_pool(np.array([e]), np.array([x]))[0] == pytest.approx(pumpswap_return(e, x, 0.14), abs=1e-12)
    full = E.net_curve(np.array([30.0]), np.array([300.0]))[0]
    capped = E.net_curve(np.array([30.0]), np.array([300.0]), np.array([0.05]))[0]
    assert capped < full and capped == pytest.approx((0.05 * (1 - E.FEE) - E.TX) / E.STAKE - 1)


def test_entry_uses_state_after_delay_not_decision_price():
    s10 = E.age_slot(10)
    c = coin([(s10, 40, 1, 0.5, 1, 0), (s10 + 2, 60, 1, 0.5, 2, 0), (s10 + 100, 60, 1, 0.1, 3, 0)])
    t = E.simulate([c], E.at_age(10), E.Exit("hold", 10))             # исполнение через 4 блока — цена уже 60
    want = E.net_curve(np.array([60.0]), np.array([60.0]), np.array([1.1 + E.NET_IN]))[0]
    assert len(t.net) == 1 and t.net[0] == pytest.approx(want)
    t1 = E.simulate([c], E.at_age(10), E.Exit("hold", 10), delay_s=0.25)   # 1 блок — ещё 40
    assert t1.net[0] == pytest.approx(E.net_curve(np.array([40.0]), np.array([60.0]),
                                                  np.array([1.1 + E.NET_IN]))[0])


def test_take_profit_sells_after_delay_at_next_state_not_trigger_price():
    s = E.age_slot(5)
    e_exec = s + E.dslots(E.MAIN_DELAY_S)
    c = coin([(0, 30, 1, 1.0, 1, 0), (e_exec + 10, 45, 1, 2.0, 2, 0),     # +50% — цель +30% сработала
              (e_exec + 12, 33, 0, 1.5, 2, 0), (e_exec + 400, 33, 1, 0.1, 3, 0)])
    t = E.simulate([c], E.at_age(5), E.Exit("tpsl", 0.3, 0.2))
    # продажа исполнится в блоке срабатывания + 4 — там уже 33 (продали), а не 45
    reserve = 1.0 + 2.0 - 1.5
    assert t.net[0] == pytest.approx(E.net_curve(np.array([30.0]), np.array([33.0]),
                                                 np.array([reserve + E.NET_IN]))[0])
    assert t.hold_s[0] == pytest.approx((10 + 4) * E.SLOT_S)


def test_one_trade_per_coin_migration_separate_and_cap_flags():
    s = E.age_slot(5)
    mig = coin([(0, 30, 1, 1.0, 1, 0), (s + 50, 2000, 1, 3.0, 2, 1)], cid=0)            # ушла на PumpSwap
    drained = coin([(0, 30, 1, 0.01, 1, 0), (s + 50, 300, 1, 0.01, 2, 0)], cid=1)       # цена высокая, SOL нет
    unknown = coin([(0, 30, 1, 0.01, 1, 0), (s + 50, 300, 1, 0.01, 2, 0)], cid=2, complete=False)
    t = E.simulate([mig, drained, unknown], E.at_age(5), E.Exit("hold", 60))
    assert list(t.cid) == [0, 1, 2]
    assert t.migrated.tolist() == [True, False, False]
    assert t.net[0] == pytest.approx(E.net_pool(np.array([30.0]), np.array([2000.0]))[0])
    assert t.capped.tolist() == [False, True, False] and t.cap_unknown.tolist() == [False, False, True]
    assert t.net[2] > t.net[1]                                       # без ограничения — завышено
    s_ = E.summary(t, [mig, drained, unknown])
    assert s_["n"] == 2 and s_["n_migrated"] == 1                     # миграция в итог по кривой не входит


def test_events_do_not_look_ahead_and_start_after_1_5_s():
    lo = E.age_slot(E.SNIPER_S)
    base = [(0, 30, 1, 0.5, 1, 0), (lo + 1, 34, 1, 0.5, 2, 0), (lo + 5, 37, 1, 0.5, 3, 0)]
    ev = E.event_slots(coin(base))
    assert ev["цена +10% от старта"] == lo + 1 and ev["цена +30% от старта"] == lo + 5
    more = base + [(lo + 30, 90, 1, 5.0, 4, 0), (lo + 31, 20, 0, 5.0, 4, 0)]
    ev2 = E.event_slots(coin(more))
    for k, v in ev.items():
        assert ev2[k] == v                                            # будущие сделки не сдвигают прошлые события
    early = E.event_slots(coin([(0, 30, 1, 0.5, 1, 0), (1, 60, 1, 3.0, 2, 0)]))
    assert "цена +100% от старта" not in early                         # до 1.5 с — и после сделок нет
    quiet = E.event_slots(coin([(0, 30, 1, 0.5, 1, 0), (lo + 1, 40, 1, 1.2, 2, 0)]))
    assert quiet["крупная покупка ≥ 1 SOL и 10 с без падения"] == lo + 1 + E.age_slot(10)


def test_despike_and_summary():
    keep = E.despike(np.array([30.0, 31.0, 0.001, 31.5, 32.0, 500.0, 33.0]))
    assert keep.tolist() == [True, True, False, True, True, False, True]
    c = [coin([(0, 30, 1, 1, 1, 0)], cid=i) for i in range(12)]
    t = E.Trades(np.arange(12), np.array([1.0, 0.5] + [-0.1] * 10), np.zeros(12, bool), np.zeros(12, bool),
                 np.zeros(12, bool), np.arange(12, dtype=float), np.ones(12))
    s = E.summary(t, c)
    assert s["n"] == 12 and s["pf"] == pytest.approx(1.5 / 1.0) and s["wo1"] == pytest.approx((0.5 - 1.0) / 11)
    assert s["max_dd_sol"] == pytest.approx(1.0 * E.STAKE)
    assert E.boot_lower(np.array([0.1] * 50), 0.05) == pytest.approx(0.1)


def test_smart_wallets_only_from_previous_days():
    s = E.age_slot(10)
    old = [coin([(s, 30, 1, 0.5, 7, 0), (s + E.age_slot(300) - 1, 60, 1, 0.5, 8, 0)], cid=i, day="20261205")
           for i in range(5)]
    today = [coin([(s, 30, 1, 0.5, 9, 0), (s + E.age_slot(300) - 1, 60, 1, 0.5, 8, 0)], cid=10 + i, day="20261206")
             for i in range(5)]
    assert E.smart_wallets(old + today, "20261206") == {7}               # 9 — только сегодня, не в счёт
    assert E.smart_wallets(old + today, "20261205") == set()


def _write(path, header, rows):
    with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(header)
        w.writerows(rows)


def test_run_end_to_end_on_export_files(tmp_path, monkeypatch):
    from phase6 import run as R
    from scanner.analytics.marketpaths import COIN_COLS, PATH_COLS
    day = tmp_path / "2026-12-06"
    day.mkdir()
    coins, paths = [], []
    rng = np.random.default_rng(1)
    for c in range(30):
        coins.append([c, f"MINT{c}", 1000 + c, f"{R.T(2026, 12, 6, 1) + c * 600:.3f}", "DEV", "tokens", 0, 0, 0, "",
                      "1", "measured", "1", 50, 3, 3, 10, 0, 0, 0, 0, 0, 5, 0, 0])
        price = 30.0
        for k in range(40):
            price *= float(np.exp(rng.normal(0, 0.1)))
            paths.append([c, 5 + k * 20, k, k * 4, k % 7, int(k % 3 != 0), 0.3, 1000000, f"{price:.6g}", 0, 0, 0])
    _write(day / "coins_20261206.csv.gz", COIN_COLS, coins)
    _write(day / "paths_20261206_001.csv.gz", PATH_COLS, paths)
    _write(day / "wallets_20261206.csv.gz", ["w", "address"], [[i, f"W{i}"] for i in range(7)] + [[7, "DEV"]])
    out = tmp_path / "out"
    monkeypatch.setattr(sys, "argv", ["run.py", str(out), str(day)])
    R.main()
    rep = (out / "report.txt").read_text(encoding="utf-8")
    assert "Монет 30" in rep and "Комбинаций в узкой сетке: 240" in rep
    import pandas as pd
    res = pd.read_csv(out / "results.csv", sep=";")
    assert set(res.split) <= {"debug", "discovery", "validation"} and len(res[res.split == "discovery"]) == 240
    assert (res[res.split == "discovery"].n.fillna(0) <= 30).all()                  # одна сделка на монету
    assert os.path.exists(out / "report.txt")
