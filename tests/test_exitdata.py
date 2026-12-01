"""01.12 (Фаза 2): выгрузка для исследования выходов — только чтение, без ключей, путь цены монет позиций."""
from __future__ import annotations

import csv
import gzip
import json
import os
from datetime import datetime, timedelta, timezone

import pytest

from scanner.db.pool import Database
from scanner.real import exitdata as ED

DSN = os.environ.get("TEST_DATABASE_URL", "postgresql://scanner:scanner@localhost:5432/scanner_test")


def rows(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return list(csv.reader(f, delimiter=";"))


async def _db():
    try:
        return await Database(DSN).connect(min_size=1, max_size=3)
    except Exception:  # noqa: BLE001
        pytest.skip("PostgreSQL недоступен")


async def test_exitdata_export(tmp_path):
    db = await _db()
    try:
        await db.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        await db.migrate()
        t0 = datetime.now(timezone.utc) - timedelta(hours=2)
        await db.execute("""INSERT INTO tokens(mint, signature, deployer, current_owner, created_at, created_slot)
                            VALUES ('M1', 's', 'DEV', 'DEV', $1, 1000)""", t0 - timedelta(minutes=5))
        await db.execute("""INSERT INTO real_wallets(name, pubkey, secret_enc, settings)
                            VALUES ('Мейныч', 'PUB', '\\x5345435245544b4559'::bytea,
                                    '{"real_mode": "shadow", "real_stop": 0.2, "real_api_key": "XXX"}')""")
        pid = await db.fetchval(
            """INSERT INTO real_positions(wallet_id, mode, kind, mint, trader, venue, opened_at, closed_at, trigger_slot,
                   lag_s, entry_mc, entry_slot, cost_sol, tokens, pnl_sol, pnl_pct, exit_reason, extra)
               VALUES (1, 'live', 'smart', 'M1', 'TR', 'pump', $1, $2, 2000, 0.9, 40, 2003, 0.14, 1, -0.01, -0.07,
                       'stop', '{"rule": "A", "blocks_after": 3}') RETURNING id""",
            t0, t0 + timedelta(seconds=90))
        await db.execute("""INSERT INTO real_rule_trials(position_id, mode, kind, rule, mint, opened_at, entry_mc,
                                cost_sol, tokens_raw, pnl_pct, exit_reason) VALUES ($1, 'live', 'smart', 'J', 'M1', $2,
                                40, 0.14, 1, 0.25, 'take_profit')""", pid, t0)
        await db.execute("""INSERT INTO real_orders(position_id, mode, side, mint, status, error, slot, wait_ms, attempt,
                                base) VALUES ($1, 'live', 'sell', 'M1', 'failed', 'slippage', 2100, 900, 1,
                                '{"lag_s": 0.9, "venue": "pump", "kind": "smart", "secret": "S", "min_out": 5}')""",
                         pid)
        await db.execute("""INSERT INTO real_skips(mint, mode, kind, why) VALUES ('M1', 'live', 'smart',
                                'покупка не прошла: slippage')""")
        for k, (who, buy, dt, src) in enumerate((("TR", True, -1, "watch"), ("DEV", False, 30, "pumpportal"),
                                                  ("X", True, 4000, "pumpportal"), ("X", True, -500, "pumpportal"))):
            await db.execute(
                """INSERT INTO trades(signature, mint, trader, is_buy, sol_amount, token_amount, mc_sol, ts, slot, pool,
                                      source) VALUES ($1, 'M1', $2, $3, 1, 1000, 40, $4, $5, 'pump', $6)""",
                f"t{k}", who, buy, t0 + timedelta(seconds=dt), 2000 + k, src)
        # pumpdata: одна сделка уже есть в trades (тот же блок, кошелёк, сторона), вторая — новая
        await db.execute("""INSERT INTO market_trades(slot, idx, sub, ts, mint, trader, is_buy, sol_amount, token_amount,
                                mc_sol, pool) VALUES (2001, 0, 0, $1, 'M1', 'DEV', false, 1, 1000, 40, 'pump'),
                                (2050, 0, 0, $2, 'M1', 'SMALL', true, 0.01, 10, 41, 'pump')""",
                         t0 + timedelta(seconds=30), t0 + timedelta(seconds=40))
        await db.execute("""INSERT INTO reserve_ticks(mint, ts, slot, mc_sol, venue, quote_sol)
                            VALUES ('M1', $1, 2060, 38, 'pump', 12.5)""", t0 + timedelta(seconds=50))
        await db.execute("INSERT INTO reserve_cover(mint, started_at, ended_at) VALUES ('M1', $1, $2)",
                         t0, t0 + timedelta(minutes=35))
        before = await db.fetchval("SELECT count(*) FROM real_positions") + await db.fetchval(
            "SELECT count(*) FROM real_orders")
        summary = await ED.run(db, None, {"real_land_s": 0.8, "real_master_key": "K", "telegram": {"x": 1}}, days=1,
                               send=False, progress=lambda m: None, out_dir=str(tmp_path))
        assert "позиций 1, проб 1, заявок 1 (бой: 1, отказ / не легла 1), пропусков 1" in summary
        assert "сделок 2 + pumpdata 1, тиков резервов 1" in summary        # за 500 с до входа и через 4000 с — вне пути
        folder = next(tmp_path.iterdir())
        p = rows(folder / "positions.csv.gz")
        d = dict(zip(p[0], p[1]))
        assert d["mode"] == "live" and d["exit_reason"] == "stop" and json.loads(d["extra"])["blocks_after"] == 3
        assert float(d["opened"]) == pytest.approx(t0.timestamp(), abs=0.002)  # время с миллисекундами
        o = dict(zip(*rows(folder / "orders.csv.gz")))
        assert o["status"] == "failed" and o["wait_ms"] == "900"
        assert json.loads(o["base"]) == {"kind": "smart", "venue": "pump", "lag_s": 0.9}   # только задержки и площадка
        path = rows(folder / "paths_001.csv.gz")
        assert [r[1] for r in path[1:]] == ["t", "t", "pd", "rs"]
        assert path[4][10] == "12.5" and path[2][12] == "pumpportal"
        mints = dict(zip(*rows(folder / "mints.csv.gz")))
        wl = {r[1]: r[0] for r in rows(folder / "wallets.csv.gz")[1:]}
        assert set(wl) == {"TR", "DEV"} and mints["dev"] == wl["DEV"]         # адреса — только трейдер и дев
        assert len(rows(folder / "cover.csv.gz")) == 2 and len(rows(folder / "trials.csv.gz")) == 2
        st = json.load(open(folder / "settings.json", encoding="utf-8"))
        assert st["common"] == {"real_land_s": 0.8}
        assert st["wallets"][0]["settings"] == {"real_mode": "shadow", "real_stop": 0.2}
        everything = b"".join(gzip.open(folder / f).read() if f.endswith(".gz") else open(folder / f, "rb").read()
                              for f in os.listdir(folder))
        assert b"SECRET" not in everything and b"XXX" not in everything and b'"secret"' not in everything
        after = await db.fetchval("SELECT count(*) FROM real_positions") + await db.fetchval(
            "SELECT count(*) FROM real_orders")
        assert before == after
    finally:
        await db.close()


async def test_exitdata_is_read_only(tmp_path, monkeypatch):
    """Вся выгрузка — в транзакции READ ONLY: запись в ней Postgres отклоняет сам."""
    import asyncpg
    db = await _db()
    try:
        await db.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        await db.migrate()
        seen = []
        orig = asyncpg.connection.Connection.transaction

        def spy(self, **kw):
            seen.append(kw)
            return orig(self, **kw)
        monkeypatch.setattr(asyncpg.connection.Connection, "transaction", spy)
        await ED.run(db, None, {}, days=1, send=False, progress=lambda m: None, out_dir=str(tmp_path))
        assert seen == [{"readonly": True, "isolation": "repeatable_read"}]
        async with db.p.acquire() as con, con.transaction(readonly=True):
            with pytest.raises(asyncpg.exceptions.ReadOnlySQLTransactionError):
                await con.execute("INSERT INTO kv(key, value) VALUES ('x', '1')")
    finally:
        await db.close()


def test_exitdata_registered():
    from scanner import __main__ as M
    assert "exitdata" in M.TOOLS and "exitdata" in M.READ_ONLY_TOOLS
