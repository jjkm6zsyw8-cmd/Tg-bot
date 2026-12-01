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


def tr(ds, wallet, buy, sol, tok, src="t", pool="pump", key=None):
    slot = S0 + ds
    return M.Tr(slot, T0.timestamp() + ds * M.SLOT_S, wallet, buy, sol, tok,
                M.trade_mc(sol, tok, buy, pool, None), pool, src, key if key is not None else f"pd:{slot}:{ds}:0")


def at(seconds):
    return int(seconds / M.SLOT_S)


TOK = {"created_slot": S0, "deployer": "DEV", "created_at": T0, "twitter": "x"}


def coin(extra=()):
    rows = [tr(0, "DEV", True, 1.0, 34e6), tr(0, "B1", True, 2.0, 60e6), tr(0, "B2", True, 0.5, 14e6),
            tr(3, "SN", True, 0.3, 8e6), tr(100, "X1", True, 0.05, 1.2e6), tr(130, "DEV", False, 0.4, 10e6),
            tr(150, "B1", False, 1.0, 30e6), tr(at(200), "X2", True, 0.5, 10e6), *extra]
    return rows


def test_launch_features_and_counts():
    r = M.coin_row("M", coin(), TOK, SOL)
    assert r["cohort"] == "confirmed" and r["analysis_eligible"] and r["data_class"] == "full"
    assert r["dev"] == "DEV" and r["dev_source"] == "tokens" and r["c_social"] == 1
    assert r["c_bundle_n"] == 2 and r["c_bundle_sol"] == pytest.approx(2.5) and r["c_sniper_n"] == 1
    # 30 с = 140 блоков: продажа дева в блоке +130 видна, продажа бандла в +150 — ещё нет
    assert r["f30_dev_sell_sol"] == pytest.approx(0.4) and r["f30_dev_sell_n"] == 1
    assert r["f30_bundle_sold_frac"] == 0 and r["f30_bundle_sold_n"] == 0
    assert r["f60_bundle_sold_n"] == 1 and r["f60_bundle_sold_frac"] == pytest.approx(30e6 / 74e6)


def test_no_lookahead_features_and_entry_price():
    rows = coin()
    base = M.coin_row("M", rows, TOK, SOL)
    s_entry = M.slot_at(S0, 60) + M.DELAY_SLOTS
    late = [tr(s_entry - S0 + 1, "WHALE", True, 30.0, 100e6),          # сразу после блока входа
            tr(at(400), "W2", True, 50.0, 100e6), tr(at(1200), "W3", False, 3.0, 9e6)]
    more = M.coin_row("M", rows + late, TOK, SOL)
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
    r = M.coin_row("M", coin(), TOK, SOL)
    assert r["o_exit15m_slot"] <= M.slot_at(S0, 900)            # выход — 15 мин после создания
    want = M.realistic_return(r["o_entry60_mc"], r["o_exit15m_mc"], 10 / SOL)
    assert r["net_60"] == pytest.approx(want) and r["why_60"] is None
    # монета умерла на 200-й секунде: цене выхода ~700 с, но в окне полного захвата она годна (иначе выкинули бы
    # умершие монеты и завысили итог)
    assert r["o_exit15m_age_s"] > 600 and r["net_60"] is not None


def test_stale_price_after_capture_window_gives_null():
    r = M.coin_row("M", coin([tr(at(1200), "X3", True, 0.3, 5e6)]), TOK, SOL)
    assert r["net_60_x60"] is None and r["why_60_x60"] == "stale_after_capture"   # после 30 мин сделке > 60 с
    r = M.coin_row("M", coin([tr(at(3590), "X3", True, 0.3, 5e6)]), TOK, SOL)
    assert r["why_60_x60"] is None and r["net_60_x60"] is not None


def test_pumpswap_exit_is_null_main_and_approx_separately():
    r = M.coin_row("M", coin([tr(at(800), "P1", True, 2.0, 1e6, pool="pump-amm")]), TOK, SOL)
    assert r["o_exit15m_pool"] == "pump-amm" and r["net_60"] is None and r["why_60"] == "pool_mismatch"
    assert r["net_60_ps_approx"] is not None and r["o_migrated_60m"]


def test_realistic_return_none_safe_and_costs():
    assert M.realistic_return(None, 40.0) is None and M.realistic_return(40.0, None) is None
    assert M.realistic_return(0.0, 40.0) is None and M.realistic_return(40.0, 40.0, stake_sol=0.0001) is None
    assert M.realistic_return(40.0, 40.0, 10 / SOL) == pytest.approx(-0.031, abs=0.006)   # ~3% за круг


def test_size_1000_exceeds_curve_and_impact():
    r = M.coin_row("M", coin(), TOK, SOL)
    assert r["impact_60_1000"] is not None and r["impact_60_1000"] > 0.2          # $1000 двигает цену на десятки %
    hi = M.coin_row("M", coin([tr(at(50), "BIG", True, 70.0, 150e6)]), TOK, SOL)  # кривая почти закрыта
    assert hi["net_60_1000"] is None and hi["why_60_1000"] == "exceeds_curve"


def test_capture_quality_and_collisions():
    rows = coin()
    gaps = rows + [tr(at(100), "M1", True, 0.5, 9e6, src="m", key="pd:x:1:0"),
                   tr(at(110), "M2", True, 0.6, 9e6, src="m", key="pd:x:2:0")]     # в основном потоке их нет
    r = M.coin_row("M", gaps, TOK, SOL)
    assert r["q_capture_30m"] == 0 and not r["analysis_eligible"] and r["data_class"] == "confirmed_gaps"
    assert r["net_60"] is None and r["why_60"] == "not_eligible"
    # сделка слежки Helius (настоящая подпись) и её копия в потоке рынка — дубль приближённый; два одинаковых
    # ключа в потоке рынка при одной строке основного потока — риск склейки
    h = tr(at(100), "W", True, 0.5, 9e6, key="SIG1")
    m1, m2 = (tr(at(100), "W", True, 0.5, 9e6, src="m", key=f"pd:{S0 + at(100)}:{i}:0") for i in (7, 8))
    r = M.coin_row("M", coin([h, m1, m2]), TOK, SOL)
    assert r["q_dupes_approx"] == 1 and r["q_collision_risk"] == 1


def test_cohorts():
    rows = coin()
    seen = [M.Tr(r.slot, r.ts, r.wallet, r.buy, r.sol, r.tok, r.mc, r.pool, "m", r.key) for r in rows if r.sol >= 0.2]
    r = M.coin_row("M", seen, None, SOL)
    assert r["cohort"] == "first_seen" and r["data_class"] == "partial" and r["dev_source"] == "first_buy"
    assert not r["analysis_eligible"] and r["why_60"] == "not_eligible"
    assert M.coin_row("M", [tr(0, "Z", True, 1.0, 1e6)], None, SOL)["cohort"] == "unknown"
    dead = M.coin_row("M", [], TOK, SOL)                          # создана и ни одной сделки — строка есть
    assert dead["cohort"] == "confirmed" and dead["data_class"] == "confirmed_gaps"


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
                            VALUES ('FULL', 's', 'DEV', 'DEV', $1, $2), ('EMPTY', 's2', 'D2', 'D2', $1, $2)""",
                         T0, S0)
        for r in coin():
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
        before = await db.fetchval("SELECT count(*) FROM trades") + await db.fetchval("SELECT count(*) FROM tokens")
        seen = []
        orig = asyncpg.connection.Connection.transaction

        def spy(self, **kw):
            seen.append(kw)
            return orig(self, **kw)
        monkeypatch.setattr(asyncpg.connection.Connection, "transaction", spy)
        summary = await M.run(db, None, day="2026-11-20", send=False, progress=lambda m: None, out_dir=str(tmp_path))
        assert seen == [{"readonly": True, "isolation": "repeatable_read"}]
        assert "монет 3 · full 1, с пробелами 1, first_seen 1, без начала 0" in summary   # OLD — не эти сутки
        assert "дубли точно 1" in summary
        f = next((tmp_path / "2026-11-20").glob("market_coins_*.csv.gz"))
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            got = {r["mint"]: r for r in csv.DictReader(fh, delimiter=";")}
        assert set(got) == {"FULL", "EMPTY", "NOEV"} and got["FULL"]["c_bundle_n"] == "2"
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
