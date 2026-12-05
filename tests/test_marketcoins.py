"""Фаза 5: рынок — одна строка на монету; признаки без заглядывания вперёд, все монеты, качество данных, итоги
после издержек с правилами годности цены, только чтение."""
from __future__ import annotations

import csv
import gzip
import os
from datetime import datetime, timedelta, timezone

import pytest

from scanner.analytics import marketcoins as M
from scanner.db.pool import Database

DSN = os.environ.get("TEST_DATABASE_URL", "postgresql://scanner:scanner@localhost:5432/scanner_test")
S0 = 1_000_000
T0 = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
SOL = 73.6
GOOD = M.StreamCapture({int(T0.timestamp() // 60) + i: (100, 100) for i in range(-5, 40)})


def tr(ds, wallet, buy, sol, tok, src="t", pool="pump", key=None):
    slot = S0 + ds
    return M.Tr(slot, T0.timestamp() + ds * M.SLOT_S, wallet, buy, sol, tok,
                M.trade_mc(sol, tok, buy, pool, None), pool, src, key if key is not None else f"pd:{slot}:{ds}:0")


def at(seconds):
    return int(seconds / M.SLOT_S)


TOK = {"created_slot": S0, "deployer": "DEV", "created_at": T0, "twitter": "x"}


def base():
    return [tr(0, "DEV", True, 1.0, 34e6), tr(0, "B1", True, 2.0, 60e6), tr(0, "B2", True, 0.5, 14e6),
            tr(3, "SN", True, 0.3, 8e6), tr(100, "X1", True, 0.05, 1.2e6), tr(130, "DEV", False, 0.4, 10e6),
            tr(150, "B1", False, 1.0, 30e6), tr(at(200), "X2", True, 0.5, 10e6)]


def mirror(rows):
    """Копии сделок от 0.2 SOL в потоке всего рынка (тот же ключ) — полнота монеты измерена и равна 1."""
    return [M.Tr(r.slot, r.ts, r.wallet, r.buy, r.sol, r.tok, r.mc, r.pool, "m", r.key) for r in rows if r.sol >= 0.2]


def coin(extra=()):
    rows = base()
    return rows + mirror(rows) + list(extra)


def test_launch_features_and_counts():
    r = M.coin_row("M", coin(), TOK, GOOD)
    assert r["cohort"] == "confirmed" and r["analysis_eligible"] and r["data_class"] == "full"
    assert r["dev"] == "DEV" and r["dev_source"] == "tokens" and r["c_social"] == 1
    assert r["c_bundle_n"] == 2 and r["c_bundle_sol"] == pytest.approx(2.5) and r["c_sniper_n"] == 1
    # 30 с = 140 блоков: продажа дева в блоке +130 видна, продажа бандла в +150 — ещё нет
    assert r["f30_dev_sell_sol"] == pytest.approx(0.4) and r["f30_dev_sell_n"] == 1
    assert r["f30_bundle_sold_frac"] == 0 and r["f30_bundle_sold_n"] == 0
    assert r["f60_bundle_sold_n"] == 1 and r["f60_bundle_sold_frac"] == pytest.approx(30e6 / 74e6)


def test_no_lookahead_features_and_entry_price():
    rows = coin()
    base = M.coin_row("M", rows, TOK, GOOD)
    s_entry = M.slot_at(S0, 60) + M.DELAY_SLOTS
    late = [tr(s_entry - S0 + 1, "WHALE", True, 30.0, 100e6),          # сразу после блока входа
            tr(at(400), "W2", True, 50.0, 100e6), tr(at(1200), "W3", False, 3.0, 9e6)]
    more = M.coin_row("M", rows + late, TOK, GOOD)
    for k in base:                                         # поздние сделки — после горизонта 60 с (+ задержка входа)
        if k.startswith(("f30_", "f60_", "c_")) or k in ("dev", "cohort", "creation_slot"):
            assert base[k] == more[k], k                      # признаки не видят сделок после горизонта
    assert more["f120_n_trades"] == base["f120_n_trades"] + 1   # а горизонт 120 с сделку в блоке +285 уже видит
    assert more["o_entry60_mc"] == base["o_entry60_mc"]          # цена входа — без сделок после входа
    assert more["o_max_mc_60m"] > base["o_max_mc_60m"]          # а исходы — видят
    feats = [k for k in base if k.startswith(("f", "c_"))]
    outs = [k for k in base if k.startswith(("o_", "net_", "why_", "impact_"))]
    assert feats and outs and not set(feats) & set(outs)


def test_net_formula_exit_time_and_dead_coin_kept():
    r = M.coin_row("M", coin(), TOK, GOOD)
    assert r["o_exit15m_slot"] <= M.slot_at(S0, 900)            # выход — 15 мин после создания
    want = M.realistic_return(r["o_entry60_mc"], r["o_exit15m_mc"], 0.14)      # ставка в SOL, курс $ не нужен
    assert r["net_60"] == pytest.approx(want) and r["why_60"] is None
    assert r["stake_sol_main"] == 0.14 and r["stake_sol_big"] == 14.0 and "sol_usd" not in r
    assert r["net_60_raw"] == r["net_60"]                       # у допущенной монеты «сырой» итог тот же
    # монета умерла на 200-й секунде: цене выхода ~700 с, но в окне полного захвата она годна (иначе выкинули бы
    # умершие монеты и завысили итог)
    assert r["o_exit15m_age_s"] > 600 and r["net_60"] is not None


def test_stale_price_after_capture_window_gives_null():
    r = M.coin_row("M", coin([tr(at(1200), "X3", True, 0.3, 5e6)]), TOK, GOOD)
    assert r["net_60_x60"] is None and r["why_60_x60"] == "stale_after_capture"   # после 30 мин сделке > 60 с
    r = M.coin_row("M", coin([tr(at(3590), "X3", True, 0.3, 5e6)]), TOK, GOOD)
    assert r["why_60_x60"] is None and r["net_60_x60"] is not None


def test_pumpswap_exit_is_null_main_and_approx_separately():
    r = M.coin_row("M", coin([tr(at(800), "P1", True, 2.0, 1e6, pool="pump-amm")]), TOK, GOOD)
    assert r["o_exit15m_pool"] == "pump-amm" and r["net_60"] is None and r["why_60"] == "pool_mismatch"
    assert r["net_60_ps_approx"] is not None and r["o_migrated_60m"]


def test_realistic_return_none_safe_and_costs():
    assert M.realistic_return(None, 40.0) is None and M.realistic_return(40.0, None) is None
    assert M.realistic_return(0.0, 40.0) is None and M.realistic_return(40.0, 40.0, stake_sol=0.0001) is None
    assert M.realistic_return(40.0, 40.0, 0.14) == pytest.approx(-0.031, abs=0.006)   # ~3% за круг


def test_size_big_exceeds_curve_and_impact():
    r = M.coin_row("M", coin(), TOK, GOOD)
    assert r["impact_60_big"] is not None and r["impact_60_big"] > 0.2            # 14 SOL двигают цену на десятки %
    # кривая почти закрыта: крупная покупка, и следующая сделка — уже по новой цене (иначе это одиночный всплеск)
    hi = M.coin_row("M", coin([tr(at(50), "BIG", True, 70.0, 150e6), tr(at(52), "NEXT", True, 1.0, 1.4e6)]), TOK, GOOD)
    assert hi["q_spikes"] == 0
    assert hi["net_60_big"] is None and hi["why_60_big"] == "exceeds_curve"


def test_capture_quality_and_collisions():
    rows = coin()
    gaps = rows + [tr(at(100), "M1", True, 0.5, 9e6, src="m", key="pd:x:1:0"),
                   tr(at(110), "M2", True, 0.6, 9e6, src="m", key="pd:x:2:0")]     # в основном потоке их нет
    r = M.coin_row("M", gaps, TOK, GOOD)
    assert r["q_capture_30m"] == pytest.approx(7 / 9) and r["q_capture_basis"] == "measured"
    assert not r["analysis_eligible"] and r["data_class"] == "confirmed_gaps" and r["q_exclude_reason"] == "capture_low"
    assert r["net_60"] is None and r["why_60"] == "not_eligible"
    assert r["net_60_raw"] is not None                           # для проверки смещения итог посчитан всё равно
    # сделка слежки Helius (настоящая подпись) и её копия в потоке рынка — дубль приближённый; два одинаковых
    # ключа в потоке рынка при одной строке основного потока — риск склейки
    h = tr(at(100), "W", True, 0.5, 9e6, key="SIG1")
    m1, m2 = (tr(at(100), "W", True, 0.5, 9e6, src="m", key=f"pd:{S0 + at(100)}:{i}:0") for i in (7, 8))
    r = M.coin_row("M", coin([h, m1, m2]), TOK, GOOD)
    assert r["q_dupes_approx"] == 1 and r["q_collision_risk"] == 1


def test_cohorts():
    r = M.coin_row("M", mirror(base()), None, GOOD)
    assert r["cohort"] == "first_seen" and r["data_class"] == "partial" and r["dev_source"] == "first_buy"
    assert not r["analysis_eligible"] and r["why_60"] == "not_eligible"
    assert M.coin_row("M", [tr(0, "Z", True, 1.0, 1e6)], None, GOOD)["cohort"] == "unknown"
    assert r["q_exclude_reason"] == "not_confirmed"
    dead = M.coin_row("M", [], TOK, GOOD)                          # создана и ни одной сделки — строка есть
    assert dead["cohort"] == "confirmed" and dead["q_capture_30m"] is None and dead["why_60"] == "no_price"
    assert dead["analysis_eligible"]                               # поток в её окне цел — мёртвая монета остаётся


def test_unknown_capture_is_not_100_percent():
    """Нет сделок от 0.2 SOL — полнота монеты не измерена: пусто, а не 100%. Допуск — только по потоку в окне."""
    small = [tr(0, "DEV", True, 0.1, 3e6), tr(50, "A", True, 0.05, 1.5e6), tr(at(200), "B", False, 0.02, 0.5e6)]
    r = M.coin_row("M", small, TOK, GOOD)
    assert r["q_capture_30m"] is None and r["q_capture_basis"] == "unmeasured" and r["q_stream_capture_30m"] == 1.0
    assert r["analysis_eligible"] and r["q_exclude_reason"] is None
    r = M.coin_row("M", small, TOK, None)                          # поток не измерен — не допущена
    assert r["q_capture_30m"] is None and not r["analysis_eligible"] and r["q_exclude_reason"] == "stream_unmeasured"
    bad = M.StreamCapture({k: (100, 90) for k in GOOD.minutes})
    r = M.coin_row("M", small, TOK, bad)                           # поток терял 10% — не допущена
    assert r["q_stream_capture_30m"] == pytest.approx(0.9) and r["q_exclude_reason"] == "stream_low"
    assert r["data_class"] == "confirmed_gaps" and r["why_60"] == "not_eligible"


def test_stream_window_excludes_own_trades():
    """Полнота потока в окне монеты не зависит от самой монеты: её сделки вычитаются."""
    k0 = int(T0.timestamp() // 60)
    only_own = M.StreamCapture({k0: (7, 7)})                       # в окне только 7 сделок самой монеты
    r = M.coin_row("M", coin(), TOK, only_own)
    assert r["q_stream_capture_30m"] is None and r["q_stream_rows_30m"] == 0
    assert r["q_exclude_reason"] == "stream_unmeasured"
    s = M.StreamCapture({k0: (50, 45), k0 + 30: (10, 10), k0 + 31: (1000, 0)})   # минута +31 — уже вне окна
    assert s.window(T0.timestamp(), 5, 5) == (pytest.approx(50 / 55), 55)
    hours = s.hours(datetime(2026, 11, 20, tzinfo=timezone.utc))
    assert hours[12][1:] == (1060, 55, 3, 2)                        # 12:00: сделок, найдено, минут, из них < 98%


async def test_version_marker_old_filter_and_v3():
    """03.12: версия данных по факту — есть ли сделки кривой дешевле 20 SOL и с какого часа."""
    from datetime import date as _d
    try:
        db = await Database(DSN).connect(min_size=1, max_size=2)
    except Exception:  # noqa: BLE001
        pytest.skip("PostgreSQL недоступен")
    try:
        await db.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        await db.migrate()
        day0 = datetime(2026, 12, 4, tzinfo=timezone.utc)
        async with db.p.acquire() as con:
            v = await M.load_version(con, day0, day0 + timedelta(days=1))
            assert v["n"] == 0 and v["kind"].startswith("старый фильтр")
            # продажа со средней ценой 21 SOL (старый фильтр её пропускал), цена после неё 19 — это НЕ новый фильтр
            await con.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol, slot,
                                   ts, pool, source) VALUES ('pd:1:1:9', 'M', 'W', false, 0.021, 1e6, 19, 1, $1, 'pump',
                                   'pumpdata')""", day0 + timedelta(minutes=1))
            v = await M.load_version(con, day0, day0 + timedelta(days=1))
            assert v["n"] == 0 and v["kind"].startswith("старый фильтр")
            await con.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol, slot,
                                   ts, pool, source) VALUES ('pd:1:1:1', 'M', 'W', false, 0.01, 1e6, 10, 1, $1, 'pump',
                                   'pumpdata')""", day0 + timedelta(minutes=3))
            v = await M.load_version(con, day0, day0 + timedelta(days=1))
            assert v["n"] == 1 and v["kind"].startswith("новый фильтр с начала суток")
        text = M.Quality().text(_d(2026, 12, 4), None, M.StreamCapture({}), day0, v)
        assert "ВЕРСИЯ ДАННЫХ: новый фильтр с начала суток — v3" in text and "первая 00:03 UTC" in text
    finally:
        await db.close()


def test_quality_report_bias_and_impossible_comparison():
    q = M.Quality()
    q.add(M.coin_row("A", coin(), TOK, GOOD))                                     # допущена
    q.add(M.coin_row("B", [], TOK, None))                                         # не допущена, итога нет
    q.add(M.coin_row("C", mirror(base()), None, GOOD))                            # first_seen
    text = q.text(datetime(2026, 11, 20).date(), 73.6, GOOD, datetime(2026, 11, 20, tzinfo=timezone.utc))
    assert "Монет всего: 3" in text and "Допущено к анализу (analysis_eligible): 1" in text
    assert "stream_unmeasured 1" in text and "not_confirmed 1" in text
    assert "измерена у 1: среднее 1.000" in text and "не измерима (нет сделок ≥ 0.2 SOL за 30 мин): 1" in text
    assert "100% НЕ подставляется" in text
    assert "по net_30 НЕВОЗМОЖНО: у недопущенных (создание подтверждено) нет валидных net_30_raw (монет 1)" in text
    assert "net_30: валидных 1 (пусто 0%)" in text and "SOL на сделку" in text
    assert "НЕ исторический" in text and "0.14 SOL ≈ $10.30" in text
    assert "НЕВОЗМОЖНО" in q.headline() and "допущено 1 из 3" in q.headline()
    # недопущенная монета с валидной оценкой — сравнение есть
    q.add(M.coin_row("D", coin([tr(at(100), "M1", True, 0.5, 9e6, src="m", key="pd:x:1:0")]), TOK, GOOD))
    assert "допущенные − недопущенные" in q.verdict() and "валидных 1 и 1" in q.verdict()


def test_clean_trade_units_junk_true_reserves():
    """02.12 (сверка с блокчейном): 2nqx… — покупка 0.03 SOL с токенами в сырых единицах давала цену 0.00005 и +21 000%."""
    tok, mc, fix = M.clean_trade(0.03, 6.25e11, True, "pump", None, False)
    assert fix == "units" and tok == pytest.approx(6.25e5) and 40 < mc < 60          # ×10⁶ — обычная цена ~48
    assert M.clean_trade(0.03, 3e17, True, "pump", None, False) is None              # и ×10⁶ невозможна — мусор
    assert M.clean_trade(10.0, 1e6, True, "pump", None, False) is None               # 10 000 SOL на кривой — мусор
    # цена из настоящих резервов (слежка Helius / PumpPortal), если похожа на среднюю цену сделки
    assert M.clean_trade(0.0057, 4.5e5, False, "pump", 12.54, True)[1] == 12.54
    assert M.clean_trade(0.0057, 4.5e5, False, "pump", 12.54, False)[1] != 12.54     # строка pumpdata — восстановление
    assert M.clean_trade(0.0057, 4.5e5, False, "pump", 9999.0, True)[1] != 9999.0     # не похожа — не верим
    tok, mc, fix = M.clean_trade(100.0, 1.07e9, False, "pump", None, False)           # формула кривой ломается
    assert fix == "avg" and mc == pytest.approx(100.0 / 1.07e9 * 1e9)
    assert M.clean_trade(1.0, 1e7, True, "pump-amm", None, False) == (1e7, 100.0, "")  # PumpSwap — как было


def test_same_trade_twice_in_main_stream_counted_once():
    """02.12 (сверка: покупка дева посчитана дважды): строка pumpdata и строка с подписью — одна сделка."""
    rows = coin()
    dup = tr(0, "DEV", True, 1.0, 34e6 * 1.0004, key="REALSIG")      # та же сделка от слежки Helius (токены ±0.1%)
    r = M.coin_row("M", rows + [dup], TOK, GOOD)
    base = M.coin_row("M", rows, TOK, GOOD)
    assert r["q_dupes_t"] == 1 and r["c_dev_buy_sol"] == pytest.approx(base["c_dev_buy_sol"]) == pytest.approx(1.0)
    assert r["f30_n_trades"] == base["f30_n_trades"] and r["q_capture_30m"] == 1.0   # копия в потоке рынка — найдена
    other = tr(0, "DEV", True, 1.0, 40e6, key="REALSIG2")              # другие токены — другая сделка
    assert M.coin_row("M", rows + [other], TOK, GOOD)["q_dupes_t"] == 0


def test_price_spike_removed_without_lookahead():
    rows = coin()
    s_entry = M.slot_at(S0, 60) + M.DELAY_SLOTS
    bad = M.Tr(s_entry, T0.timestamp(), "JUNK", True, 0.03, 6.25e5, 0.00005, "pump", "t", "SIGJ")  # цена ~0
    after = tr(s_entry - S0 + 3, "X9", True, 0.3, 6e6)
    clean = M.coin_row("M", rows + [after], TOK, GOOD)
    r = M.coin_row("M", rows + [bad, after], TOK, GOOD)
    assert r["q_spikes"] == 1 and r["o_entry60_mc"] == clean["o_entry60_mc"] and r["net_60"] == clean["net_60"]
    # признаки на 60 с: всплеска ещё нет (он после горизонта) — как без него
    assert r["f60_mc_last"] == clean["f60_mc_last"]
    # всплеск — последняя сделка до горизонта: признаки его не чистят (следующей сделки ещё не видно), исходы — чистят
    s60 = M.slot_at(S0, 60)
    bad60 = M.Tr(s60, T0.timestamp(), "JUNK", True, 0.03, 6.25e5, 0.00005, "pump", "t", "SIGK")
    r = M.coin_row("M", rows + [bad60, after], TOK, GOOD)
    assert r["f60_mc_last"] == 0.00005 and r["q_spikes"] == 1 and r["o_entry60_mc"] == clean["o_entry60_mc"]


async def test_marketcoins_day_read_only(tmp_path, monkeypatch):
    import asyncpg
    try:
        db = await Database(DSN).connect(min_size=1, max_size=3)
    except Exception:  # noqa: BLE001
        pytest.skip("PostgreSQL недоступен")
    try:
        await db.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        await db.migrate()
        await db.kv_set("sol_usd", {"price": SOL})
        await db.execute("""INSERT INTO tokens(mint, signature, deployer, current_owner, created_at, created_slot)
                            VALUES ('FULL', 's', 'DEV', 'DEV', $1, $2), ('EMPTY', 's2', 'D2', 'D2', $1, $2),
                                   ('PEER', 's3', 'D3', 'D3', $1, $2)""", T0, S0)
        # соседняя монета: 25 сделок от 0.2 SOL в обоих потоках — по ним меряется полнота потока в окне FULL и EMPTY
        for i in range(25):
            slot, ts = S0 + 1000 + i, T0 + timedelta(seconds=60 + i)
            await db.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol,
                                    slot, ts, pool, source) VALUES ($1, 'PEER', $2, true, 0.3, 1e7, 30, $3, $4, 'pump',
                                    'pumpdata')""", f"pd:{slot}:{i}:0", f"P{i}", slot, ts)
            await db.execute("""INSERT INTO market_trades(slot, idx, sub, ts, mint, trader, is_buy, sol_amount,
                                    token_amount, mc_sol, pool) VALUES ($1, $2, 0, $3, 'PEER', $4, true, 0.3, 1e7, 30,
                                    'pump')""", slot, i, ts, f"P{i}")
        # 02.12: строка с токенами в сырых единицах и строка-мусор (обе — у FULL, после 30 мин)
        for sig, tok in (("RAWU", 6.25e11), ("JUNK", 3e17)):
            await db.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol,
                                    slot, ts, pool, source) VALUES ($1, 'FULL', 'W', true, 0.03, $2, 0, $3, $4, 'pump',
                                    'helius')""", sig, tok, S0 + 9000, T0 + timedelta(minutes=33))
        for r in base():
            await db.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol,
                                    slot, ts, pool, source) VALUES ($1, 'FULL', $2, $3, $4, $5, $6, $7, $8, 'pump',
                                    'pumpdata')""", r.key, r.wallet, r.buy, r.sol, r.tok, r.mc, r.slot,
                             datetime.fromtimestamp(r.ts, timezone.utc))
        # копия сделки основного потока в потоке рынка (тот же ключ) + монеты без события создания
        await db.execute("""INSERT INTO market_trades(slot, idx, sub, ts, mint, trader, is_buy, sol_amount,
                                token_amount, mc_sol, pool) VALUES ($1, 0, 0, $2, 'FULL', 'DEV', true, 1.0, 34e6, 29,
                                'pump')""", S0, T0)
        for i, (mint, ts) in enumerate((("NOEV", T0 + timedelta(hours=1)), ("OLD", T0 - timedelta(days=2)),
                                        ("OLD", T0 + timedelta(hours=2)))):
            await db.execute("""INSERT INTO market_trades(slot, idx, sub, ts, mint, trader, is_buy, sol_amount,
                                    token_amount, mc_sol, pool) VALUES ($1, 0, 0, $2, $3, 'W', true, 0.5, 17e6, 29,
                                    'pump')""", S0 + 10 + i, ts, mint)
        # 03.12: сделка кривой дешевле 20 SOL от pumpdata (у старой монеты — в число монет суток не попадает)
        await db.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol,
                                slot, ts, pool, source) VALUES ('pd:1:1:1', 'OLD', 'W', false, 0.01, 1e6, 10, $1, $2,
                                'pump', 'pumpdata')""", S0 + 99, T0 + timedelta(hours=3))
        before = await db.fetchval("SELECT count(*) FROM trades") + await db.fetchval("SELECT count(*) FROM tokens")
        seen = []
        orig = asyncpg.connection.Connection.transaction

        def spy(self, **kw):
            seen.append(kw)
            return orig(self, **kw)
        monkeypatch.setattr(asyncpg.connection.Connection, "transaction", spy)
        summary = await M.run(db, None, day="2026-11-20", send=False, progress=lambda m: None, out_dir=str(tmp_path))
        assert seen == [{"readonly": True, "isolation": "repeatable_read"}]
        # OLD — не эти сутки; PEER — в её окне чужих сделок мало (1 < 20): поток не проверить → не допущена;
        # EMPTY — сделок нет, поток в окне цел (26 сделок, найдены все) → мёртвая монета допущена
        assert "монет 4 · full 2, с пробелами 1, first_seen 1, без начала 0" in summary, summary
        assert "[смешанные сутки (новый фильтр включён в течение суток)]" in summary   # сделка дешевле 20 SOL в 15:00
        assert "дубли точно 26" in summary and "допущено 2 из 4" in summary
        assert "сделок ≥0.2 SOL найдено 26 из 26" in summary
        qt = (tmp_path / "2026-11-20" / "quality_20261120.txt").read_text(encoding="utf-8")
        assert "stream_unmeasured 1" in qt and "12:00  сделок     26  найдено 100.00%" in qt
        assert "НЕ исторический" in qt and "мусор (цена невозможна): строк 1, монет 1" in qt
        assert "ВЕРСИЯ ДАННЫХ: смешанные сутки" in qt and "основной поток 1 (первая 15:00 UTC, часов с ними 1 из 24)" in qt
        assert "токены в сырых единицах — исправлено: строк 1, монет 1" in qt and "мусора 1, единицы 1" in summary
        f = next((tmp_path / "2026-11-20").glob("market_coins_*.csv.gz"))
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            got = {r["mint"]: r for r in csv.DictReader(fh, delimiter=";")}
        assert set(got) == {"FULL", "EMPTY", "NOEV", "PEER"} and got["FULL"]["c_bundle_n"] == "2"
        assert got["FULL"]["q_stream_capture_30m"] == "1" and got["FULL"]["q_stream_rows_30m"] == "25"
        assert got["EMPTY"]["q_capture_30m"] == "" and got["EMPTY"]["analysis_eligible"] == "1"
        assert got["PEER"]["q_exclude_reason"] == "stream_unmeasured"
        assert got["FULL"]["q_junk"] == "1" and got["FULL"]["q_units_fixed"] == "1"
        assert got["FULL"]["analysis_eligible"] == "1" and got["FULL"]["net_60"] != ""
        assert float(got["FULL"]["creation_ts"]) == pytest.approx(T0.timestamp(), abs=0.01)
        assert len(next(iter(got.values()))) == len(M.columns())
        after = await db.fetchval("SELECT count(*) FROM trades") + await db.fetchval("SELECT count(*) FROM tokens")
        assert before == after
    finally:
        await db.close()


def test_marketcoins_registered_and_no_trading_imports():
    """Модуль не импортирует ничего из торговой части и отправляет в базу только SELECT."""
    import ast
    from scanner import __main__ as main
    assert "marketcoins" in main.TOOLS and "marketcoins" in main.READ_ONLY_TOOLS
    tree = ast.parse(open(M.__file__, encoding="utf-8").read())
    mods = [n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
    mods += [a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names]
    assert not [m for m in mods if "real" in m or "executor" in m or "keys" in m or "vault" in m], mods
    sql = [c.args[0].value for c in ast.walk(tree) if isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute)
           and c.func.attr in ("fetch", "fetchval", "fetchrow", "execute") and c.args
           and isinstance(c.args[0], ast.Constant) and isinstance(c.args[0].value, str)]
    assert sql and all(q.strip().upper().startswith("SELECT") for q in sql), sql
