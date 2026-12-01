"""Фаза 2 (01.12, владелец: «по выгрузке согласен на read-only команду; сначала покажи полный код, какие данные она
читает и куда отправляет архив»): данные для исследования выходов на новых сделках (проверка вне выборки).

ТОЛЬКО ЧТЕНИЕ. Все запросы идут в одной транзакции READ ONLY — любую запись Postgres отклонит сам; обновление схемы
при запуске для этой команды пропускается (scanner/__main__.py, READ_ONLY_TOOLS). Торговлю не трогает: исполнитель,
кошельки и настройки не меняются. Ключи не читаются: из real_wallets берутся только id, имя и настройки (колонка
secret_enc с зашифрованным ключом не запрашивается); в сервисе bot ключей нет вообще (docker-compose.yml).

Что читает (таблица → файл):
  real_positions   → positions.csv.gz — все позиции бота (тень и бой): вход, выход, задержка, блоки, итог, extra (json)
  real_rule_trials → trials.csv.gz    — все пробы правил выхода на тех же входах
  real_orders      → orders.csv.gz    — все заявки (бой и сухие прогоны): статус легла / отказ / не легла, ошибка,
                                        блок, ожидание подтверждения, попытка, комиссия; из параметров заявки — только
                                        задержки и площадка (ORDER_BASE_KEYS)
  real_skips       → skips.csv.gz     — пропуски сигналов с причиной (хранятся 14 дней)
  trades, market_trades (pumpdata), reserve_ticks
                   → paths_NNN.csv.gz — путь цены монеты каждой позиции, открытой за период: все сделки и тики
                                        резервов от 2 мин до входа до 60 мин после входа (дольше — до выхода + 5 мин,
                                        не больше 3 ч)
  reserve_cover    → cover.csv.gz     — когда слушали резервы монеты (тишина внутри окна = цена не менялась)
  tokens           → mints.csv.gz     — монеты: создание, дев (номер кошелька), миграция на PumpSwap
  адреса           → wallets.csv.gz   — номер → адрес только для трейдеров позиций и девов монет (остальные — номерами)
  settings, real_wallets.settings
                   → settings.json    — настройки реального бота real_*: общие и по кошелькам

Куда: папка logs/exitdata/<дата_время>/ на сервере и документами в Telegram — тот же чат и тема «Система», куда
приходит выгрузка research. Файлы по ≤ 40 МБ (лимит Telegram — 50 МБ).

Сервер: docker compose run --rm bot exitdata [--days 10] [--no-send]
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from ..analytics.research import GzCsv, _clean, _n, _send

OUT_DIR = os.environ.get("EXITDATA_DIR", "/app/logs/exitdata")
BEFORE_S = 120                   # путь цены: от 2 мин до входа
AFTER_ENTRY_S = 3600             # … до 60 мин после входа
AFTER_EXIT_S = 300               # позиция дольше часа — до выхода + 5 мин
MAX_SPAN_S = 3 * 3600            # но не дальше 3 ч от входа
BATCH = 200                      # монет на один запрос
PART_BYTES = 40_000_000
ORDER_BASE_KEYS = ("kind", "venue", "lag_s", "detect_ms", "fast", "trigger_slot", "followed")
SECRET_WORDS = ("key", "secret", "seed", "priv", "token_api")

README = """Выгрузка для исследования выходов (Фаза 2) — только чтение базы. UTF-8, разделитель «;», числа с точкой,
время — unix-секунды с долями (UTC).

positions.csv.gz — позиции бота: id, wallet_id, mode (shadow/live), kind (метод), mint, trader, alert_id, venue (pump —
  кривая, pump-amm — PumpSwap, jupiter), opened / closed, trigger_slot (блок покупки трейдера), trigger_mc, lag_s (от
  сигнала до отправки покупки), entry_mc, entry_slot, exit_mc, max_mc, cost_sol, tokens, rent_sol, proceeds_sol, pnl_sol,
  pnl_pct, exit_reason, tp_done, buy_sig / sell_sig (подписи транзакций, бой), extra (json: правило, блоки после
  сигнала, признаки входа).
trials.csv.gz — пробы правил выхода: position_id, rule, entry_mc, exit_mc, max_mc, pnl_pct, exit_reason, hold_s …
orders.csv.gz — заявки: position_id, side (buy/sell/close), status (landed / failed — отклонена сетью / expired — не легла
  в блок / no_tx / simulated — сухой прогон / sent), error, slot, wait_ms (от отправки до подтверждения), attempt,
  fee_sol, slippage, base (json: метод, площадка, задержки).
skips.csv.gz — пропуски сигналов: at, wallet_id, mint, mode, kind, why.
paths_NNN.csv.gz — путь цены: m (номер монеты из mints), src (t — сделка из базы, pd — сделка pumpdata, rs — тик резервов),
  ts, slot, w (номер кошелька), b (1 покупка / 0 продажа), sol, tok, mc (капитализация после сделки, SOL), vsol
  (виртуальный резерв SOL кривой), q (настоящих SOL в кривой / пуле — у тиков резервов), amm (1 — PumpSwap), feed
  (источник сделки: pumpportal / watch / pumpdata …).
cover.csv.gz — m, started, ended: когда слушали резервы монеты.
mints.csv.gz — m, mint, created, created_slot, dev (номер кошелька), migrated.
wallets.csv.gz — w, address: трейдеры позиций и девы монет.
settings.json — настройки real_* (общие и по кошелькам).
"""


def _t(v: Any) -> str:
    """Время с миллисекундами (unix)."""
    return "" if v is None else f"{v.timestamp():.3f}"


def _real_only(d: dict[str, Any] | None) -> dict[str, Any]:
    """Только настройки real_*; ничего похожего на ключи."""
    return {k: v for k, v in (d or {}).items()
            if str(k).startswith("real_") and not any(s in str(k).lower() for s in SECRET_WORDS)}


def _merge(spans: list[tuple[float, float]]) -> list[tuple[float, float]]:
    out: list[tuple[float, float]] = []
    for a, b in sorted(spans):
        if out and a <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], b))
        else:
            out.append((a, b))
    return out


def _span(opened: datetime, closed: datetime | None, now: datetime) -> tuple[float, float]:
    t0 = opened.timestamp()
    end = (closed or now).timestamp()
    stop = max(t0 + AFTER_ENTRY_S, min(end + AFTER_EXIT_S, t0 + MAX_SPAN_S))
    return t0 - BEFORE_S, min(stop, now.timestamp())


async def run(db: Any, env: Any = None, cfg: dict[str, Any] | None = None, days: float = 10.0, send: bool = True,
              progress: Callable[[str], None] = print, out_dir: str = OUT_DIR) -> str:
    now = datetime.now(timezone.utc)
    stamp = f"{now:%Y%m%d_%H%M}"
    folder = os.path.join(out_dir, stamp)
    os.makedirs(folder, exist_ok=True)
    since = now - timedelta(days=days)
    wid: dict[str, int] = {}

    def w(addr: str | None) -> str:
        if not addr:
            return ""
        i = wid.get(addr)
        if i is None:
            i = wid[addr] = len(wid) + 1
        return str(i)

    async with db.p.acquire() as con, con.transaction(readonly=True, isolation="repeatable_read"):
        # ------------------------------------------------------------ позиции, пробы, заявки, пропуски
        progress("позиции, пробы, заявки, пропуски …")
        pos = await con.fetch(
            """SELECT id, wallet_id, mode, kind, mint, trader, alert_id, venue, opened_at, closed_at, trigger_slot,
                      trigger_mc, lag_s, entry_mc, entry_slot, exit_mc, max_mc, cost_sol, tokens, rent_sol,
                      proceeds_sol, pnl_sol, pnl_pct, exit_reason, tp_done, buy_sig, sell_sig, extra
               FROM real_positions ORDER BY id""")
        pw = GzCsv(folder, "positions", ["id", "wallet_id", "mode", "kind", "mint", "trader", "alert_id", "venue",
                                         "opened", "closed", "trigger_slot", "trigger_mc", "lag_s", "entry_mc",
                                         "entry_slot", "exit_mc", "max_mc", "cost_sol", "tokens", "rent_sol",
                                         "proceeds_sol", "pnl_sol", "pnl_pct", "exit_reason", "tp_done", "buy_sig",
                                         "sell_sig", "extra"])
        for r in pos:
            pw.write([r["id"], r["wallet_id"] or "", r["mode"], r["kind"], r["mint"], r["trader"] or "",
                      r["alert_id"] or "", r["venue"] or "", _t(r["opened_at"]), _t(r["closed_at"]),
                      r["trigger_slot"] or "", _n(r["trigger_mc"]), _n(r["lag_s"]), _n(r["entry_mc"]),
                      r["entry_slot"] or "", _n(r["exit_mc"]), _n(r["max_mc"]), _n(r["cost_sol"]), _n(r["tokens"]),
                      _n(r["rent_sol"]), _n(r["proceeds_sol"]), _n(r["pnl_sol"]), _n(r["pnl_pct"]),
                      r["exit_reason"] or "", _n(r["tp_done"]), r["buy_sig"] or "", r["sell_sig"] or "",
                      json.dumps(r["extra"] or {}, ensure_ascii=False, default=str, separators=(",", ":"))])
        pw.close()
        tr = GzCsv(folder, "trials", ["id", "position_id", "wallet_id", "mode", "kind", "rule", "mint", "trader",
                                      "opened", "closed", "entry_mc", "exit_mc", "max_mc", "cost_sol", "proceeds_sol",
                                      "pnl_sol", "pnl_pct", "exit_reason", "tp_done", "hold_s"])
        n_trials = 0
        for r in await con.fetch("SELECT * FROM real_rule_trials ORDER BY id"):
            n_trials += 1
            tr.write([r["id"], r["position_id"] or "", r["wallet_id"] or "", r["mode"], r["kind"], r["rule"],
                      r["mint"], r["trader"] or "", _t(r["opened_at"]), _t(r["closed_at"]), _n(r["entry_mc"]),
                      _n(r["exit_mc"]), _n(r["max_mc"]), _n(r["cost_sol"]), _n(r["proceeds_sol"]), _n(r["pnl_sol"]),
                      _n(r["pnl_pct"]), r["exit_reason"] or "", _n(r["tp_done"]), _n(r["hold_s"])])
        tr.close()
        ow = GzCsv(folder, "orders", ["id", "position_id", "wallet_id", "mode", "side", "mint", "created", "stake_sol",
                                      "tokens_raw", "min_out", "slippage", "signature", "status", "error", "slot",
                                      "wait_ms", "cu", "fee_sol", "attempt", "note", "base"])
        orders = await con.fetch(
            """SELECT id, position_id, wallet_id, mode, side, mint, created_at, stake_sol, tokens_raw, min_out, slippage,
                      signature, status, error, slot, wait_ms, cu, fee_sol, attempt, note, base
               FROM real_orders ORDER BY id""")
        for r in orders:
            base = r["base"] or {}
            ow.write([r["id"], r["position_id"] or "", r["wallet_id"] or "", r["mode"], r["side"], r["mint"] or "",
                      _t(r["created_at"]), _n(r["stake_sol"]), r["tokens_raw"] or "", r["min_out"] or "",
                      _n(r["slippage"]), r["signature"] or "", r["status"], _clean(r["error"], 300), r["slot"] or "",
                      r["wait_ms"] if r["wait_ms"] is not None else "", r["cu"] or "", _n(r["fee_sol"]), r["attempt"],
                      _clean(r["note"], 200),
                      json.dumps({k: base[k] for k in ORDER_BASE_KEYS if k in base}, ensure_ascii=False, default=str,
                                 separators=(",", ":"))])
        ow.close()
        sw = GzCsv(folder, "skips", ["at", "wallet_id", "mint", "alert_id", "mode", "kind", "why"])
        n_skips = 0
        for r in await con.fetch("SELECT at, wallet_id, mint, alert_id, mode, kind, why FROM real_skips ORDER BY id"):
            n_skips += 1
            sw.write([_t(r["at"]), r["wallet_id"] or "", r["mint"], r["alert_id"] or "", r["mode"], r["kind"],
                      _clean(r["why"], 300)])
        sw.close()

        # ------------------------------------------------------------ путь цены монет позиций за период
        spans: dict[str, list[tuple[float, float]]] = {}
        for r in pos:
            if r["opened_at"] >= since:
                spans.setdefault(r["mint"], []).append(_span(r["opened_at"], r["closed_at"], now))
        mints = sorted(spans)
        midx = {m: i for i, m in enumerate(mints, 1)}
        progress(f"путь цены: монет {len(mints)} (позиций за {days:g} дн. "
                 f"{sum(len(v) for v in spans.values())}) …")
        flat = [(m, a, b) for m in mints for a, b in _merge(spans[m])]
        tw = GzCsv(folder, "paths", ["m", "src", "ts", "slot", "w", "b", "sol", "tok", "mc", "vsol", "q", "amm",
                                     "feed"], PART_BYTES)
        cnt = {"t": 0, "pd": 0, "rs": 0}
        for k in range(0, len(flat), BATCH):
            part = flat[k:k + BATCH]
            arg = ([p[0] for p in part], [datetime.fromtimestamp(p[1], timezone.utc) for p in part],
                   [datetime.fromtimestamp(p[2], timezone.utc) for p in part])
            rows = await con.fetch(
                """SELECT t.mint, t.ts, t.slot, t.trader, t.is_buy, t.sol_amount, t.token_amount, t.mc_sol, t.v_sol,
                          t.pool, t.source
                   FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[]) AS p(mint, a, b)
                   JOIN trades t ON t.mint = p.mint AND t.ts >= p.a AND t.ts < p.b ORDER BY t.mint, t.ts, t.id""",
                *arg)
            seen = set()
            for r in rows:
                seen.add((r["mint"], r["slot"], r["trader"], r["is_buy"]))
                tw.write([midx[r["mint"]], "t", _t(r["ts"]), r["slot"] or "", w(r["trader"]), 1 if r["is_buy"] else 0,
                          _n(r["sol_amount"]), _n(r["token_amount"], 7), _n(r["mc_sol"]), _n(r["v_sol"]), "",
                          0 if r["pool"] == "pump" else 1, r["source"] or ""])
                cnt["t"] += 1
            for r in await con.fetch(
                    """SELECT t.mint, t.ts, t.slot, t.trader, t.is_buy, t.sol_amount, t.token_amount, t.mc_sol, t.pool
                       FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[]) AS p(mint, a, b)
                       JOIN market_trades t ON t.mint = p.mint AND t.ts >= p.a AND t.ts < p.b
                       ORDER BY t.mint, t.ts, t.slot, t.idx, t.sub""", *arg):
                if (r["mint"], r["slot"], r["trader"], r["is_buy"]) in seen:      # та же сделка уже есть из базы
                    continue
                tw.write([midx[r["mint"]], "pd", _t(r["ts"]), r["slot"] or "", w(r["trader"]),
                          1 if r["is_buy"] else 0, _n(r["sol_amount"]), _n(r["token_amount"], 7), _n(r["mc_sol"]), "",
                          "", 0 if (r["pool"] or "pump") == "pump" else 1, "pumpdata"])
                cnt["pd"] += 1
            for r in await con.fetch(
                    """SELECT t.mint, t.ts, t.slot, t.mc_sol, t.venue, t.quote_sol
                       FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[]) AS p(mint, a, b)
                       JOIN reserve_ticks t ON t.mint = p.mint AND t.ts >= p.a AND t.ts < p.b
                       ORDER BY t.mint, t.ts""", *arg):
                tw.write([midx[r["mint"]], "rs", _t(r["ts"]), r["slot"] or "", "", "", "", "", _n(r["mc_sol"]), "",
                          _n(r["quote_sol"]), 0 if r["venue"] == "pump" else 1, "reserves"])
                cnt["rs"] += 1
            if (k // BATCH) % 5 == 0:
                progress(f"путь цены: отрезков {min(k + BATCH, len(flat))} из {len(flat)}, строк {tw.rows}")
        tw.close()
        cw = GzCsv(folder, "cover", ["m", "started", "ended"])
        for r in await con.fetch(
                """SELECT mint, started_at, ended_at FROM reserve_cover
                   WHERE mint = ANY($1::text[]) AND ended_at >= $2 ORDER BY mint, started_at""",
                mints, since - timedelta(hours=1)):
            cw.write([midx[r["mint"]], _t(r["started_at"]), _t(r["ended_at"])])
        cw.close()
        mw = GzCsv(folder, "mints", ["m", "mint", "created", "created_slot", "dev", "migrated"])
        toks = {r["mint"]: r for r in await con.fetch(
            "SELECT mint, created_at, created_slot, deployer, migrated_at FROM tokens WHERE mint = ANY($1::text[])",
            mints)}
        keep = {r["trader"] for r in pos if r["trader"]}
        for m in mints:
            t = toks.get(m)
            if t and t["deployer"]:
                keep.add(t["deployer"])
            mw.write([midx[m], m, _t(t["created_at"]) if t else "", (t["created_slot"] or "") if t else "",
                      w(t["deployer"]) if t else "", _t(t["migrated_at"]) if t else ""])
        mw.close()
        ww = GzCsv(folder, "wallets", ["w", "address"])
        for a in sorted(keep, key=lambda x: int(w(x))):
            ww.write([w(a), a])
        ww.close()

        # ------------------------------------------------------------ настройки real_* (без ключей)
        wallets = await con.fetch("SELECT id, name, archived, settings FROM real_wallets ORDER BY id")
    with open(os.path.join(folder, "settings.json"), "w", encoding="utf-8") as f:
        json.dump({"common": _real_only(cfg),
                   "wallets": [{"id": r["id"], "name": r["name"], "archived": r["archived"],
                                "settings": _real_only(r["settings"])} for r in wallets]},
                  f, ensure_ascii=False, indent=1, default=str)
    sol = (await db.kv_get("sol_usd", {}) or {}).get("price")
    with open(os.path.join(folder, "README.txt"), "w", encoding="utf-8") as f:
        f.write(README + f"\nВыгружено {now:%Y-%m-%d %H:%M} UTC · путь цены — позиции с {since:%Y-%m-%d %H:%M} UTC"
                         f" · курс SOL ${sol}\n")
    files = [os.path.join(folder, "README.txt"), os.path.join(folder, "settings.json"), *pw.files, *tr.files,
             *ow.files, *sw.files, *mw.files, *ww.files, *cw.files, *tw.files]
    total = sum(os.path.getsize(p) for p in files)
    live = [r for r in orders if r["mode"] == "live" and r["side"] in ("buy", "sell")]
    bad = sum(1 for r in live if r["status"] in ("failed", "expired"))
    summary = (f"📦 Выгрузка выходов (Фаза 2): позиций {len(pos)}, проб {n_trials}, заявок {len(orders)} "
               f"(бой: {len(live)}, отказ / не легла {bad}), пропусков {n_skips} · путь цены: монет {len(mints)}, "
               f"сделок {cnt['t']} + pumpdata {cnt['pd']}, тиков резервов {cnt['rs']} · файлов {len(files)}, "
               f"{total / 1e6:.1f} МБ · на сервере: logs/exitdata/{stamp}/")
    if send and env is not None:
        await _send(db, env, files, summary, progress)
    return summary
