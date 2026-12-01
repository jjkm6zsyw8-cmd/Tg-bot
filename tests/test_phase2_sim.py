"""Фаза 2: симулятор выходов — решения тем же кодом, что у бота (decide_exit), без заглядывания вперёд."""
from __future__ import annotations

import pytest

from phase2.sim import SLOT_S, Path, Trade, simulate
from scanner.analytics.paper import SCHEMES
from scanner.real import settings as S


def path(rows, end_s=10_000, cluster=()):
    """rows: (блок, кошелёк, 1 покупка / 0 продажа, MC)."""
    return Path(s=[float(r[0]) for r in rows], w=[r[1] for r in rows], b=[r[2] for r in rows],
                sol=[1.0] * len(rows), mc=[float(r[3]) for r in rows], end_s=end_s, cluster=set(cluster))


def trade(scheme, entry_s=10.0, trader_w=None):
    return Trade(id=1, kind="copy", venue="pump", opened=1000.0, entry_mc=40.0, entry_s=entry_s, cost_sol=0.14 + 0.0003,
                 stake_sol=0.14, trader_w=trader_w, scheme=scheme)


def test_take_profit_sells_after_delay_at_path_price():
    p = path([(5, 9, 1, 100), (12, 2, 1, 45), (14, 2, 1, 52), (16, 2, 0, 51)])   # блок 5 — до входа, не в счёт
    r = simulate(trade(SCHEMES["A"]), p, exec_slots=2)
    assert r["reason"] == "take_profit" and r["exit_mc"] == 51 and r["exit_s"] == 16
    assert r["pnl"] == pytest.approx(51 / 40 * (1 - 0.0125) ** 2 - 1, abs=0.02)


def test_stop_and_no_look_ahead():
    p = path([(12, 2, 0, 38), (13, 2, 0, 36), (14, 2, 1, 80)])
    r = simulate(trade(SCHEMES["G"]), p, exec_slots=0)                    # стоп −8%: 36 ≤ 36.8
    assert r["reason"] == "stop" and r["exit_mc"] == 36                    # рост в блоке 14 не виден


def test_trader_sell_and_cluster_sell_events():
    p = path([(12, 7, 0, 41), (20, 2, 1, 60)])
    assert simulate(trade(SCHEMES["A"], trader_w=7), p, exec_slots=1)["reason"] == "trader_sell"
    p = path([(12, 3, 0, 30), (20, 2, 1, 60)], cluster={3})
    assert simulate(trade(SCHEMES["G"]), p, exec_slots=1)["reason"] == "emergency"
    assert simulate(trade(S.EXTRA_RULES["J"], trader_w=7), path([(12, 7, 0, 41), (20, 2, 1, 55)]),
                    exec_slots=0)["reason"] == "take_profit"                # J не смотрит на продажу трейдера


def test_time_stop_on_clock_without_trades():
    p = path([(12, 2, 1, 41)])
    r = simulate(trade(SCHEMES["G"]), p, exec_slots=0)                     # нет +10% за 5 мин
    assert r["reason"] == "time_stop" and r["hold_s"] == pytest.approx(300, abs=SLOT_S)


def test_path_too_short_returns_none():
    assert simulate(trade(SCHEMES["A"]), path([(12, 2, 1, 41)], end_s=100), exec_slots=0) is None


def test_variants_ladder_trailing_and_liquidity():
    from phase2.variants import Rules, simulate_rules
    from phase2.variants import V3 as LADDER
    # лесенка: +20% и +30% по 25%, потом откат 20% от пика — остаток
    p = path([(12, 2, 1, 52), (14, 2, 1, 56), (16, 2, 0, 44)])
    r = simulate_rules(trade(SCHEMES["A"]), p, Rules("V3", **LADDER), exec_slots=0, events="path")
    assert r["reason"] == "ladder_trail" and r["parts"] == 3
    # V6: продаёт дев
    p = path([(12, 9, 0, 39), (20, 2, 1, 60)])
    r = simulate_rules(trade(SCHEMES["A"]), p, Rules("V6", liquidity=True), exec_slots=0, events="path", dev_w=9)
    assert r["reason"] == "dev_sell"
    # V5: 60 с без покупок
    p = path([(12, 2, 0, 39), (12 + 70 / SLOT_S, 2, 1, 41)])
    r = simulate_rules(trade(SCHEMES["A"]), p, Rules("V5", momentum=True), exec_slots=0, events="path")
    assert r["reason"] == "no_buys_60s" and r["hold_s"] == pytest.approx(60, abs=1)
    # отказы: продажа уходит на 2 с позже и платит за неудачную попытку
    p = path([(12, 2, 1, 52), (12 + 2 / SLOT_S + 1, 2, 1, 60)])
    r = simulate_rules(trade(SCHEMES["A"]), p, Rules("V1", stop=0.15, tp=0.25), exec_slots=0, events="path",
                       fail_p=0.999)
    assert r["failed"] >= 1
