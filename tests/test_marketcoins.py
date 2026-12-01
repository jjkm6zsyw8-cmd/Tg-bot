"""Фаза 5: рынок — одна строка на монету; признаки без заглядывания вперёд, все монеты, только чтение."""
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


def tr(ds, wallet, buy, sol, tok, src="t", pool="pump"):
    slot = S0 + ds
    return M.Tr(slot, T0.timestamp() + ds * M.SLOT_S, wallet, buy, sol, tok,
                M.trade_mc(sol, tok, buy, pool, None), pool, src)


def coin(extra=()):
    rows = [tr(0, "DEV", True, 1.0, 34e6), tr(0, "B1", True, 2.0, 60e6), tr(0, "B2", True, 0.5, 14e6),
            tr(3, "SN", True, 0.3, 8e6), tr(100, "X1", True, 0.05, 1.2e6), tr(130, "DEV", False, 0.4, 10e6),
            tr(150, "B1", False, 1.0, 30e6), *extra]
    tok = {"created_slot": S0, "deployer": "DEV", "created_at": T0, "twitter": "x"}
    return rows, tok


def test_launch_features_and_horizons():
    rows, tok = coin()
    r = M.coin_row("M", rows, tok)
    assert r["data_class"] == "full" and r["dev"] == "DEV" and r["dev_source"] == "tokens" and r["c_social"] == 1
    assert r["c_bundle_n"] == 2 and r["c_bundle_sol"] == pytest.approx(2.5) and r["c_sniper_n"] == 1
    assert r["c_dev_buy_sol"] == pytest.approx(1.0)
    # 30 с = 140 блоков: продажа дева в блоке +130 видна, продажа бандла в +150 — ещё нет
    assert r["f30_dev_sell_sol"] == pytest.approx(0.4) and r["f30_bundle_sold_frac"] == 0
    assert r["f60_bundle_sold_frac"] == pytest.approx(30e6 / 74e6)
    assert r["f30_n_buyers"] == 5 and r["f60_n_sellers"] == 2


def test_no_lookahead_future_trades_do_not_change_features():
    rows, tok = coin()
    base = M.coin_row("M", rows, tok)
    late = [tr(int(400 / M.SLOT_S), "WHALE", True, 50.0, 100e6), tr(int(1200 / M.SLOT_S), "W2", False, 3.0, 9e6)]
    more = M.coin_row("M", rows + late, tok)
    for k in base:
        if k.startswith(("f", "c_")) or k in ("dev", "data_class", "creation_slot"):
            assert base[k] == more[k], k                      # признаки не видят сделок после горизонта
    assert more["o_max_mc_60m"] > base["o_max_mc_60m"]       # а исходы — видят


def test_data_classes_and_survivorship():
    rows, tok = coin()
    partial = [M.Tr(r.slot, r.ts, r.wallet, r.buy, r.sol, r.tok, r.mc, r.pool, "m") for r in rows if r.sol >= 0.2]
    assert M.coin_row("M", partial, None)["data_class"] == "partial"
    assert M.coin_row("M", partial, None)["dev_source"] == "first_buy"
    old = [tr(0, "Z", True, 1.0, 1e6)]                         # первая сделка по MC ~30 000 SOL — начало не видно
    assert M.coin_row("M", old, None)["data_class"] == "no_start"
    dead = M.coin_row("M", [], tok)                            # создана и ни одной сделки — в таблице есть
    assert dead["data_class"] == "full" and dead["q_feed_5m"] is False and dead["o_mc_60m"] is None


def test_realistic_return_costs():
    assert M.realistic_return(40.0, 40.0) == pytest.approx(-0.031, abs=0.006)        # ~3% издержек за круг
    assert M.realistic_return(40.0, 40.0, stake_sol=13.6) < M.realistic_return(40.0, 40.0)   # $1000 — хуже


async def test_marketcoins_day_read_only(tmp_path, monkeypatch):
    import asyncpg
    try:
        db = await Database(DSN).connect(min_size=1, max_size=3)
    except Exception:  # noqa: BLE001
        pytest.skip("PostgreSQL недоступен")
    try:
        await db.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        await db.migrate()
        await db.execute("""INSERT INTO tokens(mint, signature, deployer, current_owner, created_at, created_slot)
                            VALUES ('FULL', 's', 'DEV', 'DEV', $1, $2), ('EMPTY', 's2', 'D2', 'D2', $1, $2)""",
                         T0, S0)
        rows, _ = coin()
        for i, r in enumerate(rows):
            await db.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol,
                                    slot, ts, pool, source) VALUES ($1, 'FULL', $2, $3, $4, $5, $6, $7, $8, 'pump',
                                    'pumpdata')""", f"pd:{i}", r.wallet, r.buy, r.sol, r.tok, r.mc, r.slot,
                             datetime.fromtimestamp(r.ts, timezone.utc))
        for i, (mint, ts) in enumerate((("NOEV", T0 + timedelta(hours=1)), ("OLD", T0 - timedelta(days=2)),
                                        ("OLD", T0 + timedelta(hours=2)))):
            await db.execute("""INSERT INTO market_trades(slot, idx, sub, ts, mint, trader, is_buy, sol_amount,
                                    token_amount, mc_sol, pool) VALUES ($1, 0, 0, $2, $3, 'W', true, 0.5, 17e6, 29,
                                    'pump')""", S0 + 10 + i, ts, mint)
        seen = []
        orig = asyncpg.connection.Connection.transaction

        def spy(self, **kw):
            seen.append(kw)
            return orig(self, **kw)
        monkeypatch.setattr(asyncpg.connection.Connection, "transaction", spy)
        summary = await M.run(db, None, day="2026-11-20", send=False, progress=lambda m: None, out_dir=str(tmp_path))
        assert seen == [{"readonly": True, "isolation": "repeatable_read"}]
        assert "монет 3 (полные 2, частичные 1, без начала 0)" in summary      # OLD родилась раньше — не в эти сутки
        f = next((tmp_path / "2026-11-20").glob("market_coins_*.csv.gz"))
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            got = {r["mint"]: r for r in csv.DictReader(fh, delimiter=";")}
        assert set(got) == {"FULL", "EMPTY", "NOEV"} and got["FULL"]["c_bundle_n"] == "2"
        assert float(got["FULL"]["creation_ts"]) == pytest.approx(T0.timestamp(), abs=0.01)
    finally:
        await db.close()


def test_marketcoins_registered():
    from scanner import __main__ as main
    assert "marketcoins" in main.TOOLS and "marketcoins" in main.READ_ONLY_TOOLS
