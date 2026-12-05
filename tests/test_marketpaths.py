"""Фаза 6: выгрузка путей цены — только чтение, только монеты с событием создания, чистка как в marketcoins."""
from __future__ import annotations

import csv
import gzip
import os
from datetime import datetime, timedelta, timezone

import pytest

from scanner.analytics import marketcoins as M
from scanner.analytics import marketpaths as P
from scanner.db.pool import Database
from tests.test_marketcoins import S0, T0, base, tr

DSN = os.environ.get("TEST_DATABASE_URL", "postgresql://scanner:scanner@localhost:5432/scanner_test")


def read(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return list(csv.DictReader(f, delimiter=";"))


async def test_marketpaths_day(tmp_path, monkeypatch):
    import asyncpg
    try:
        db = await Database(DSN).connect(min_size=1, max_size=3)
    except Exception:  # noqa: BLE001
        pytest.skip("PostgreSQL недоступен")
    try:
        await db.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        await db.migrate()
        await db.execute("""INSERT INTO tokens(mint, signature, deployer, current_owner, created_at, created_slot, twitter)
                            VALUES ('FULL', 's', 'DEV', 'DEV', $1, $2, 'x'), ('EMPTY', 's2', 'D2', 'D2', $1, $2, NULL)""",
                         T0, S0)
        await db.execute("""INSERT INTO tokens(mint, signature, deployer, current_owner, created_at, source)
                            VALUES ('STUB', 'stub:STUB', '', '', $1, 'stub')""", T0)   # без блока создания — не наша
        rows = base()
        for r in rows:
            await db.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol,
                                    slot, ts, pool, source) VALUES ($1, 'FULL', $2, $3, $4, $5, $6, $7, $8, 'pump',
                                    'pumpdata')""", r.key, r.wallet, r.buy, r.sol, r.tok, r.mc, r.slot,
                             datetime.fromtimestamp(r.ts, timezone.utc))
        dev = rows[0]
        # та же покупка дева от слежки Helius (настоящая подпись) — в пути один раз, с подписью
        await db.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol, slot,
                                ts, pool, source) VALUES ('REALSIG', 'FULL', 'DEV', true, $1, $2, 30.5, $3, $4, 'pump',
                                'helius')""", dev.sol, dev.tok, dev.slot, T0)
        # копия в потоке рынка (тот же ключ) и сделка только из потока рынка
        await db.execute("""INSERT INTO market_trades(slot, idx, sub, ts, mint, trader, is_buy, sol_amount, token_amount,
                                mc_sol, pool) VALUES ($1, 0, 0, $2, 'FULL', 'DEV', true, 1.0, 34e6, 29, 'pump'),
                                ($3, 7, 0, $4, 'FULL', 'ONLYM', true, 0.5, 9e6, 40, 'pump')""",
                         S0, T0, S0 + M.slot_at(0, 100), T0 + timedelta(seconds=100))
        # через 40 мин — вне пути; мусор (цена невозможна) — не берётся
        await db.execute("""INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol, slot,
                                ts, pool, source) VALUES ('LATE', 'FULL', 'W', true, 0.3, 5e6, 40, $1, $2, 'pump',
                                'helius'), ('JUNK', 'FULL', 'W2', true, 0.03, 3e17, 0, $3, $4, 'pump', 'helius')""",
                         S0 + M.slot_at(0, 2400), T0 + timedelta(seconds=2400), S0 + 50, T0 + timedelta(seconds=11))
        before = await db.fetchval("SELECT count(*) FROM trades") + await db.fetchval("SELECT count(*) FROM tokens")
        seen = []
        orig = asyncpg.connection.Connection.transaction

        def spy(self, **kw):
            seen.append(kw)
            return orig(self, **kw)
        monkeypatch.setattr(asyncpg.connection.Connection, "transaction", spy)
        summary = await P.run(db, None, day="2026-11-20", send=False, progress=lambda m: None, out_dir=str(tmp_path))
        assert seen == [{"readonly": True, "isolation": "repeatable_read"}]
        assert "монет с событием создания 2 из 3" in summary, summary
        folder = tmp_path / "2026-11-20"
        coins = {r["mint"]: r for r in read(folder / "coins_20261120.csv.gz")}
        assert set(coins) == {"FULL", "EMPTY"}                            # STUB — без блока создания
        full = coins["FULL"]
        assert full["s0"] == str(S0) and full["twitter"] == "1" and full["junk"] == "1" and full["rows_after"] == "1"
        assert float(full["created_ts"]) == pytest.approx(T0.timestamp(), abs=0.01)
        assert coins["EMPTY"]["rows"] == "0"
        paths = read(folder / "paths_20261120_001.csv.gz")
        mine = [r for r in paths if r["c"] == full["c"]]
        assert len(mine) == len(rows) + 1 == int(full["rows"])            # 8 сделок + одна только из потока рынка
        assert [int(r["ds"]) for r in mine] == sorted(int(r["ds"]) for r in mine)
        wallets = {r["w"]: r["address"] for r in read(folder / "wallets_20261120.csv.gz")}
        dev_rows = [r for r in mine if wallets[r["w"]] == "DEV" and r["b"] == "1"]
        assert len(dev_rows) == 1 and dev_rows[0]["k"] == "1" and dev_rows[0]["ix"] == "-1"   # дубль убран, с подписью
        assert float(dev_rows[0]["mc"]) == pytest.approx(30.5)                               # цена настоящих резервов
        onlym = [r for r in mine if wallets[r["w"]] == "ONLYM"]
        assert len(onlym) == 1 and onlym[0]["k"] == "2" and onlym[0]["ix"] == "7"
        assert all(r["k"] == "0" and r["ix"] != "-1" for r in mine if wallets[r["w"]] not in ("DEV", "ONLYM")
                   or r["b"] == "0")
        audit = (folder / "audit_20261120.txt").read_text(encoding="utf-8")
        assert "с событием создания (точный блок s0) — 2" in audit and "Сделок раньше блока создания" in audit
        assert (folder / "stream_20261120.csv.gz").exists() and (folder / "README.txt").exists()
        after = await db.fetchval("SELECT count(*) FROM trades") + await db.fetchval("SELECT count(*) FROM tokens")
        assert before == after
    finally:
        await db.close()


def test_marketpaths_registered_and_no_trading_imports():
    import ast
    from scanner import __main__ as main
    assert "marketpaths" in main.TOOLS and "marketpaths" in main.READ_ONLY_TOOLS
    tree = ast.parse(open(P.__file__, encoding="utf-8").read())
    mods = [n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
    mods += [a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names]
    assert not [m for m in mods if "real" in m or "executor" in m or "keys" in m or "vault" in m], mods
    calls = [c.func.attr for c in ast.walk(tree) if isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute)]
    assert "execute" not in calls and "executemany" not in calls                 # своих запросов нет — только SELECT из M


def test_tx_index_and_kind():
    pd_row = tr(5, "W", True, 0.5, 9e6, key=f"pd:{S0 + 5}:12:3")
    sig_row = tr(5, "W", True, 0.5, 9e6, key="SIG")
    m_row = M.Tr(S0, 0.0, "W", True, 0.5, 9e6, 40.0, "pump", "m", f"pd:{S0}:4:0")
    assert (P.tx_index(pd_row), P.kind(pd_row)) == (12, 0)
    assert (P.tx_index(sig_row), P.kind(sig_row)) == (-1, 1)
    assert (P.tx_index(m_row), P.kind(m_row)) == (4, 2)
