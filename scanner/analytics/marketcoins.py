"""Фаза 5 (01.12, владелец: «анализ всего рынка вместо 871 сделки бота»): таблица «одна строка на монету» по всем
монетам pump.fun, созданным за UTC-сутки, — признаки первых секунд и минут и то, что было с монетой потом.

ТОЛЬКО ЧТЕНИЕ, как exitdata: одна транзакция READ ONLY, без обновления схемы при запуске, торговлю и настройки не
трогает, ключей не читает. Файлы — logs/marketcoins/<сутки>/ на сервере и документами в Telegram (тема «Система»),
части по ≤ 20 МБ (столько проходит пересылкой в чат).

Откуда данные (таблица → что берём):
  tokens         — создание монеты, если событие пришло: блок и время создания, создатель, ссылки, миграция
  trades         — сделки основного потока бота; для монет, о создании которых бот узнал, это ВСЕ сделки первых
                   30 мин любого размера (pumpdata → основной поток, пока PumpPortal молчит), плюс слежка Helius
  market_trades  — поток pumpdata по всему рынку: сделки от 0.2 SOL (и все сделки «горячих» монет), хранится 7 дней

Две части строки разделены и считаются разными функциями:
  признаки (f*, c_*) — features(rows_upto, …): получает ТОЛЬКО сделки с блоком ≤ блока горизонта; будущих сделок в
                       функцию не передаётся вовсе (тест: добавление поздних сделок признаки не меняет);
  исходы (o_*)        — outcomes(rows, …): цены и максимумы после входа; в признаки не попадают.
Часы — блоки от блока создания (0.2151 с на блок, замер по данным 17–22.11); время сделок в базе — целые секунды.

Сервер: docker compose run --rm --no-deps -T bot marketcoins --day 2026-11-26 [--to 2026-11-27] [--no-send]
"""
from __future__ import annotations

import math
import os
import resource
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Iterable

from ..ingest.pumpdata import curve_reserves
from .research import GzCsv, _send

OUT_DIR = os.environ.get("MARKETCOINS_DIR", "/app/logs/marketcoins")
SLOT_S = 0.2151
HORIZONS_S = (30, 60, 120, 300)          # признаки: что известно к 30 с, 1, 2, 5 мин после создания
EXITS_MIN = (5, 15, 30, 60)               # исходы: цена через 5, 15, 30, 60 мин после создания
DELAY_SLOTS = 4                           # вход через 0.86 с после решения (замер тени: 4 блока)
DELAY_SLOW_SLOTS = 11                     # 2.4 с: поток pumpdata опаздывает ~1.5 с — проверка чувствительности
WINDOW_S = 3600 + 120                     # берём сделки монеты на 62 мин от создания
INITIAL_MC = 27.958993476234856           # MC кривой pump.fun до первой покупки (30 SOL / 1.073 млрд × 1 млрд)
FRESH_MC = 45.0                           # первая сделка на кривой дешевле — значит, видим начало монеты
BIG_BUY_SOL = 1.0                         # «крупная покупка» — от 1 SOL одной сделкой
SNIPER_SLOTS = 5                          # «снайперы» — покупки в блоках создания +1 … +5 (~1 с)
SMALL_SOL = 0.2                           # меньше — поток всего рынка не хранит (только у полных монет)
SUPPLY = 1_000_000_000.0
BATCH = 300
PART_BYTES = 20_000_000


@dataclass(frozen=True)
class Tr:
    slot: int
    ts: float
    wallet: str
    buy: bool
    sol: float
    tok: float
    mc: float
    pool: str
    src: str                               # t — trades (основной поток), m — market_trades


def trade_mc(sol: float, tok: float, buy: bool, pool: str, stored: float | None) -> float:
    """MC после сделки, одинаково для обоих источников: на кривой — по восстановленным резервам (как бот делает для
    pumpdata), на PumpSwap — средняя цена сделки (резервов пула в потоке нет)."""
    if sol <= 0 or tok <= 0:
        return float(stored or 0.0)
    if pool == "pump":
        v_sol, v_tok = curve_reserves(sol, tok, buy)
        return v_sol / v_tok * SUPPLY
    return sol / tok * SUPPLY


def dedupe(rows: Iterable[Tr]) -> list[Tr]:
    """Одна сделка из двух таблиц / двух источников — один раз (блок, кошелёк, сторона, токены)."""
    seen: set[tuple[int, str, bool, int]] = set()
    out = []
    for r in sorted(rows, key=lambda r: (r.slot, r.src != "t", r.ts)):
        k = (r.slot, r.wallet, r.buy, int(round(r.tok)))
        if k in seen:
            continue
        seen.add(k)
        out.append(r)
    return out


def slot_at(s0: int, seconds: float) -> int:
    return s0 + math.ceil(seconds / SLOT_S)


def upto(rows: list[Tr], slot: int) -> list[Tr]:
    """Сделки с блоком ≤ slot (список отсортирован по блоку)."""
    lo, hi = 0, len(rows)
    while lo < hi:
        mid = (lo + hi) // 2
        if rows[mid].slot <= slot:
            lo = mid + 1
        else:
            hi = mid
    return rows[:lo]


def start(rows: list[Tr], tok_row: dict[str, Any] | None) -> dict[str, Any]:
    """Начало монеты: блок и время создания, создатель, видно ли начало, класс полноты данных. Только первые блоки."""
    s0, src = None, ""
    if tok_row and tok_row.get("created_slot"):
        s0, src = int(tok_row["created_slot"]), "tokens"
    elif rows:
        s0, src = rows[0].slot, "first_trade"
    first = rows[0] if rows else None
    observed = bool(src == "tokens" or (first is not None and first.pool == "pump" and 0 < first.mc <= FRESH_MC))
    dev, dev_src = None, ""
    if tok_row and tok_row.get("deployer"):
        dev, dev_src = tok_row["deployer"], "tokens"
    elif first is not None and observed and first.buy and first.slot == s0:
        dev, dev_src = first.wallet, "first_buy"           # покупка в транзакции создания — дев (приближённо)
    early = upto(rows, slot_at(s0, 300)) if s0 is not None else []
    small = sum(1 for r in early if r.sol < SMALL_SOL)
    # класс решается в момент создания (событие создания пришло → бот пишет все сделки монеты 30 мин), а не по тому,
    # были ли потом сделки: иначе в отбор попало бы будущее. Были ли сделки основного потока — только флаг качества
    cls = "full" if src == "tokens" else ("partial" if observed else "no_start")
    return {"s0": s0, "creation_source": src, "observed": observed, "dev": dev, "dev_source": dev_src,
            "data_class": cls, "q_small_trades_5m": small, "q_rows_5m": len(early),
            "q_feed_5m": any(r.src == "t" for r in early)}


def creation(rows: list[Tr], st: dict[str, Any]) -> dict[str, Any]:
    """Признаки запуска: что видно к блоку создания +5 (~1 с) — дев, бандлы, снайперы (приближённо, см. README)."""
    s0, dev = st["s0"], st["dev"]
    out = {"c_dev_buy_sol": 0.0, "c_dev_tok_share": 0.0, "c_bundle_n": 0, "c_bundle_sol": 0.0,
           "c_bundle_tok_share": 0.0, "c_sniper_n": 0, "c_sniper_sol": 0.0, "c_sniper_tok_share": 0.0}
    if s0 is None or not st["observed"]:
        return {k: None for k in out}
    bundle: set[str] = set()
    for r in upto(rows, s0 + SNIPER_SLOTS):
        if not r.buy:
            continue
        if r.wallet == dev:
            if r.slot == s0:
                out["c_dev_buy_sol"] += r.sol
                out["c_dev_tok_share"] += r.tok / SUPPLY
        elif r.slot == s0:
            bundle.add(r.wallet)
            out["c_bundle_sol"] += r.sol
            out["c_bundle_tok_share"] += r.tok / SUPPLY
        elif r.wallet not in bundle:
            out["c_sniper_sol"] += r.sol
            out["c_sniper_tok_share"] += r.tok / SUPPLY
    out["c_bundle_n"] = len(bundle)
    out["c_sniper_n"] = len({r.wallet for r in upto(rows, s0 + SNIPER_SLOTS)
                             if r.buy and r.slot > s0 and r.wallet != dev and r.wallet not in bundle})
    return out


def groups(rows: list[Tr], st: dict[str, Any]) -> tuple[set[str], set[str]]:
    """Кошельки бандлов (покупка в блоке создания, не дев) и снайперов (блоки +1…+5) — из первых блоков."""
    s0, dev = st["s0"], st["dev"]
    if s0 is None or not st["observed"]:
        return set(), set()
    early = [r for r in upto(rows, s0 + SNIPER_SLOTS) if r.buy and r.wallet != dev]
    bundle = {r.wallet for r in early if r.slot == s0}
    return bundle, {r.wallet for r in early if r.slot > s0} - bundle


def features(rows_upto: list[Tr], h_s: int, st: dict[str, Any], bundle: set[str], snipers: set[str]) -> dict[str, Any]:
    """Признаки на горизонте h: на вход — ТОЛЬКО сделки с блоком ≤ блока горизонта (срез делает вызывающий)."""
    p = f"f{h_s}_"
    s_h = slot_at(st["s0"], h_s)
    assert all(r.slot <= s_h for r in rows_upto), "в признаки попала сделка позже горизонта"
    buys = [r for r in rows_upto if r.buy]
    sells = [r for r in rows_upto if not r.buy]
    buy_sol, sell_sol = sum(r.sol for r in buys), sum(r.sol for r in sells)
    mcs = [r.mc for r in rows_upto if r.mc > 0]
    by_w: dict[str, float] = defaultdict(float)
    hold: dict[str, float] = defaultdict(float)
    for r in rows_upto:
        if r.buy:
            by_w[r.wallet] += r.sol
        hold[r.wallet] += r.tok if r.buy else -r.tok
    top = sorted(by_w.values(), reverse=True)
    holders = sorted((v for v in hold.values() if v > 0), reverse=True)

    def sold_frac(ws: set[str] | None, w1: str | None = None) -> float | None:
        sel = (lambda w: w == w1) if w1 else (lambda w: w in (ws or set()))
        b = sum(r.tok for r in buys if sel(r.wallet))
        s = sum(r.tok for r in sells if sel(r.wallet))
        return min(1.0, s / b) if b > 0 else None

    dev = st["dev"]
    l30 = [r for r in rows_upto if r.slot > s_h - math.ceil(30 / SLOT_S)]
    mc_last = mcs[-1] if mcs else None
    mc_max = max(mcs) if mcs else None
    out = {
        "n_trades": len(rows_upto), "n_buys": len(buys), "n_sells": len(sells),
        "n_buyers": len({r.wallet for r in buys}), "n_sellers": len({r.wallet for r in sells}),
        "buy_sol": buy_sol, "sell_sol": sell_sol, "vol_sol": buy_sol + sell_sol, "net_sol": buy_sol - sell_sol,
        "mc_last": mc_last, "mc_max": mc_max,
        "mc_vwap": (sum(r.sol for r in rows_upto) / sum(r.tok for r in rows_upto) * SUPPLY)
        if rows_upto and sum(r.tok for r in rows_upto) > 0 else None,
        "chg_last": (mc_last / INITIAL_MC - 1) if mc_last and st["observed"] else None,
        "dd_from_max": (mc_last / mc_max - 1) if mc_last and mc_max else None,
        "big_buy_n": sum(1 for r in buys if r.sol >= BIG_BUY_SOL),
        "big_buy_share": (sum(r.sol for r in buys if r.sol >= BIG_BUY_SOL) / buy_sol) if buy_sol > 0 else None,
        "top1_buy_share": (top[0] / buy_sol) if top and buy_sol > 0 else None,
        "top5_buy_share": (sum(top[:5]) / buy_sol) if top and buy_sol > 0 else None,
        "top10_hold_share_approx": sum(holders[:10]) / SUPPLY if holders else 0.0,
        "dev_buy_sol": sum(r.sol for r in buys if dev and r.wallet == dev),
        "dev_sell_sol": sum(r.sol for r in sells if dev and r.wallet == dev),
        "dev_sold_frac": sold_frac(None, dev) if dev else None,
        "bundle_sold_frac": sold_frac(bundle) if bundle else None,
        "sniper_sold_frac": sold_frac(snipers) if snipers else None,
        "l30_buys": sum(1 for r in l30 if r.buy), "l30_buyers": len({r.wallet for r in l30 if r.buy}),
        "l30_net_sol": sum(r.sol if r.buy else -r.sol for r in l30),
        "idle_s": (s_h - rows_upto[-1].slot) * SLOT_S if rows_upto else None,
    }
    return {p + k: v for k, v in out.items()}


def outcomes(rows: list[Tr], st: dict[str, Any], tok_row: dict[str, Any] | None) -> dict[str, Any]:
    """Исходы: цены после создания и после каждого возможного входа. В признаки не идут."""
    s0 = st["s0"]
    out: dict[str, Any] = {}
    end = slot_at(s0, 3600)
    win = [r for r in upto(rows, end) if r.mc > 0]

    def last_mc(slot: int) -> tuple[float | None, float | None]:
        seen = upto(win, slot)
        return (seen[-1].mc, (slot - seen[-1].slot) * SLOT_S) if seen else (None, None)

    for m in EXITS_MIN:
        mc, idle = last_mc(slot_at(s0, m * 60))
        out[f"o_mc_{m}m"], out[f"o_idle_{m}m"] = mc, idle
    if win:
        top = max(win, key=lambda r: r.mc)
        out.update(o_max_mc_60m=top.mc, o_t_max_s=(top.slot - s0) * SLOT_S, o_min_mc_60m=min(r.mc for r in win))
    else:
        out.update(o_max_mc_60m=None, o_t_max_s=None, o_min_mc_60m=None)
    for x in (20, 50, 100):
        out[f"o_reach_{x}_from_create"] = (out["o_max_mc_60m"] >= INITIAL_MC * (1 + x / 100)) \
            if out["o_max_mc_60m"] and st["observed"] else None
    amm = next((r for r in win if r.pool != "pump"), None)
    mig_at = tok_row.get("migrated_at") if tok_row else None
    t_mig = (amm.slot - s0) * SLOT_S if amm else None
    if t_mig is None and mig_at is not None and tok_row and tok_row.get("created_at") is not None:
        t_mig = (mig_at - tok_row["created_at"]).total_seconds()
        t_mig = t_mig if t_mig <= 3600 else None
    out["o_migrated_60m"], out["o_t_migrate_s"] = t_mig is not None, t_mig
    for h in HORIZONS_S:
        s_h = slot_at(s0, h)
        for tag, d in (("", DELAY_SLOTS), ("_slow", DELAY_SLOW_SLOTS)):
            out[f"o_entry_mc_{h}{tag}"] = last_mc(s_h + d)[0]
        after = [r.mc for r in win if r.slot > s_h + DELAY_SLOTS]
        out[f"o_max_after_{h}"] = max(after) if after else None
        out[f"o_min_after_{h}"] = min(after) if after else None
    out["o_rows_after_30m"] = sum(1 for r in win if r.slot > slot_at(s0, 1800))
    return out


def realistic_return(entry_mc: float, exit_mc: float, stake_sol: float = 0.136, fee_bps: float = 125,
                     tx_sol: float = 0.000315) -> float:
    """Итог сделки после издержек: покупка на stake по кривой от entry_mc (наше влияние на цену, 1.25%, сеть),
    продажа всех токенов по кривой от exit_mc (то же). Та же формула, что у бота и симулятора Фазы 2."""
    from .paper import buy_fill, sell_fill
    tok = buy_fill(entry_mc, stake_sol, fee_bps, tx_sol).tokens
    return sell_fill(exit_mc, tok, fee_bps, tx_sol).sol / stake_sol - 1


def coin_row(mint: str, rows: list[Tr], tok_row: dict[str, Any] | None) -> dict[str, Any]:
    rows = dedupe(rows)
    st = start(rows, tok_row)
    row: dict[str, Any] = {"mint": mint, "creation_ts": None, "creation_slot": st["s0"],
                           "creation_source": st["creation_source"], "data_class": st["data_class"],
                           "dev": st["dev"], "dev_source": st["dev_source"],
                           "q_rows_5m": st["q_rows_5m"], "q_small_trades_5m": st["q_small_trades_5m"],
                           "q_feed_5m": st["q_feed_5m"],
                           "q_rows_total": len(rows)}
    if tok_row and tok_row.get("created_at") is not None and st["creation_source"] == "tokens":
        row["creation_ts"] = tok_row["created_at"].timestamp()
    elif rows:
        row["creation_ts"] = rows[0].ts
    ts = datetime.fromtimestamp(row["creation_ts"], timezone.utc) if row["creation_ts"] else None
    row["c_hour_utc"], row["c_weekday"] = (ts.hour, ts.weekday()) if ts else (None, None)
    row["c_social"] = (sum(1 for k in ("twitter", "telegram", "website") if tok_row.get(k)) if tok_row else None)
    row.update(creation(rows, st))
    if st["s0"] is None:
        return row
    bundle, snipers = groups(rows, st)
    for h in HORIZONS_S:
        row.update(features(upto(rows, slot_at(st["s0"], h)), h, st, bundle, snipers))   # срез ДО вызова
    row.update(outcomes(rows, st, tok_row))
    return row


def columns() -> list[str]:
    """Порядок колонок файла — по полной строке синтетической монеты (у монет без начала часть колонок пустая)."""
    tok = {"created_slot": 100, "deployer": "D", "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc)}
    return list(coin_row("X", [Tr(100, 0.0, "D", True, 1.0, 1e7, 30.0, "pump", "t")], tok).keys())


def fmt(v: Any) -> str:
    """Ячейка CSV: время и блоки — полностью, остальные числа — 6 значащих цифр."""
    if v is None:
        return ""
    if isinstance(v, str):
        return v.replace(";", ",")
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        if v != v:
            return ""
        return f"{v:.3f}" if abs(v) >= 1e5 else f"{v:.6g}"
    return str(v)


# ---------------------------------------------------------------------------------------------- чтение базы
async def load_day(con: Any, day0: datetime, day1: datetime, limit: int | None = None
                   ) -> tuple[dict[str, dict[str, Any] | None], int]:
    """Монеты, рождённые в сутки: событие создания в tokens ИЛИ первая сделка монеты в базе попала в эти сутки
    (раньше сделок нет). Все такие монеты — живые, мёртвые, без продолжения — без исключений по исходу."""
    toks = {r["mint"]: dict(r) for r in await con.fetch(
        """SELECT mint, created_at, created_slot, deployer, twitter, telegram, website, migrated_at FROM tokens
           WHERE created_at >= $1 AND created_at < $2""", day0, day1)}
    first = await con.fetch(
        """SELECT d.mint FROM (SELECT DISTINCT mint FROM market_trades WHERE ts >= $1 AND ts < $2
                               UNION SELECT DISTINCT mint FROM trades WHERE ts >= $1 AND ts < $2) d
           WHERE NOT EXISTS (SELECT 1 FROM market_trades m WHERE m.mint = d.mint AND m.ts < $1)
             AND NOT EXISTS (SELECT 1 FROM trades t WHERE t.mint = d.mint AND t.ts < $1)
             AND NOT EXISTS (SELECT 1 FROM tokens k WHERE k.mint = d.mint AND k.created_at < $1)""", day0, day1)
    coins: dict[str, dict[str, Any] | None] = dict(toks)
    for r in first:
        coins.setdefault(r["mint"], None)
    mints = sorted(coins)
    if limit:
        mints = mints[:limit]
    return {m: coins[m] for m in mints}, len(first)


async def load_rows(con: Any, mints: list[str], since: datetime, until: datetime) -> dict[str, list[Tr]]:
    out: dict[str, list[Tr]] = defaultdict(list)
    for r in await con.fetch(
            """SELECT mint, slot, extract(epoch FROM ts) AS ts, trader, is_buy, sol_amount, token_amount, mc_sol,
                      pool FROM trades WHERE mint = ANY($1::text[]) AND ts >= $2 AND ts < $3 AND slot IS NOT NULL""",
            mints, since, until):
        out[r["mint"]].append(Tr(int(r["slot"]), float(r["ts"]), r["trader"], bool(r["is_buy"]),
                                 float(r["sol_amount"] or 0), float(r["token_amount"] or 0),
                                 trade_mc(float(r["sol_amount"] or 0), float(r["token_amount"] or 0),
                                          bool(r["is_buy"]), r["pool"] or "pump", r["mc_sol"]),
                                 r["pool"] or "pump", "t"))
    for r in await con.fetch(
            """SELECT mint, slot, extract(epoch FROM ts) AS ts, trader, is_buy, sol_amount, token_amount, mc_sol, pool
               FROM market_trades WHERE mint = ANY($1::text[]) AND ts >= $2 AND ts < $3""", mints, since, until):
        out[r["mint"]].append(Tr(int(r["slot"]), float(r["ts"]), r["trader"], bool(r["is_buy"]),
                                 float(r["sol_amount"] or 0), float(r["token_amount"] or 0),
                                 trade_mc(float(r["sol_amount"] or 0), float(r["token_amount"] or 0),
                                          bool(r["is_buy"]), r["pool"] or "pump", r["mc_sol"]),
                                 r["pool"] or "pump", "m"))
    return out


README = """Рынок pump.fun: одна строка на монету, рождённую в эти UTC-сутки (все монеты, включая умершие сразу).
Разделитель «;», числа с точкой. Полное описание колонок, определений и пре-регистрации — в документе
«Рынок: схема и пре-регистрация». Коротко:
  data_class: full — пришло событие создания (бот пишет все сделки монеты 30 мин; q_feed_5m — правда ли писал);
    partial — начало видно, но
    только сделки от 0.2 SOL (поток всего рынка); no_start — начало монеты не видно (признаки не считаются).
  c_* — запуск (к блоку создания +5): дев, бандлы (покупки в блоке создания, не дев), снайперы (+1…+5 блоков) —
    ПРИБЛИЖЁННО: источник финансирования кошельков и переводы токенов в данных не видны.
  fH_* — признаки к H секундам после создания (30, 60, 120, 300): только сделки до этого блока.
  o_* — исходы (не признаки!): цены через 5/15/30/60 мин, максимум/минимум за час, миграция, цена входа через
    0.86 с (o_entry_mc_H) и 2.4 с (_slow) после горизонта H, максимум/минимум после входа.
  MC — капитализация в SOL после сделки (кривая — по восстановленным резервам, PumpSwap — средняя цена сделки).
  После 30 мин у partial и у монет вне окна бота видны только сделки от 0.2 SOL (o_idle_* — сколько секунд цене).
"""


async def run(db: Any, env: Any = None, day: str | None = None, until: str | None = None, send: bool = True,
              limit: int | None = None, progress: Callable[[str], None] = print, out_dir: str = OUT_DIR) -> str:
    d0 = date.fromisoformat(day) if day else (datetime.now(timezone.utc) - timedelta(days=1)).date()
    d1 = date.fromisoformat(until) if until else d0
    summaries = []
    d = d0
    while d <= d1:
        summaries.append(await run_day(db, env, d, send=send, limit=limit, progress=progress, out_dir=out_dir))
        d += timedelta(days=1)
    return "\n".join(summaries)


async def run_day(db: Any, env: Any, d: date, send: bool, limit: int | None, progress: Callable[[str], None],
                  out_dir: str) -> str:
    t_start = time.monotonic()
    day0 = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
    day1 = day0 + timedelta(days=1)
    if datetime.now(timezone.utc) < day1 + timedelta(seconds=WINDOW_S):
        return f"{d}: сутки ещё не закончились или у последних монет не прошёл час — пропуск"
    folder = os.path.join(out_dir, d.isoformat())
    os.makedirs(folder, exist_ok=True)
    cols = columns()
    w = GzCsv(folder, f"market_coins_{d:%Y%m%d}", cols, PART_BYTES)
    n_rows = 0
    by_class: dict[str, int] = defaultdict(int)
    async with db.p.acquire() as con, con.transaction(readonly=True, isolation="repeatable_read"):
        coins, n_first = await load_day(con, day0, day1, limit)
        mints = list(coins)
        progress(f"{d}: монет {len(mints)} (из них без события создания {len(mints) - sum(1 for v in coins.values() if v)})")
        for k in range(0, len(mints), BATCH):
            part = mints[k:k + BATCH]
            rows = await load_rows(con, part, day0 - timedelta(seconds=10), day1 + timedelta(seconds=WINDOW_S))
            for m in part:
                r = coin_row(m, rows.get(m, []), coins[m])
                n_rows += r["q_rows_total"]
                by_class[r["data_class"]] += 1
                w.write([fmt(r.get(c)) for c in cols])
            if (k // BATCH) % 10 == 0:
                progress(f"{d}: монет {min(k + BATCH, len(mints))} из {len(mints)}, сделок {n_rows}")
    w.close()
    with open(os.path.join(folder, "README.txt"), "w", encoding="utf-8") as f:
        f.write(README)
    files = [os.path.join(folder, "README.txt"), *w.files]
    size = sum(os.path.getsize(p) for p in files)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    summary = (f"🧭 Рынок {d:%d.%m}: монет {len(mints)} (полные {by_class['full']}, частичные {by_class['partial']}, "
               f"без начала {by_class['no_start']}) · сделок прочитано {n_rows} · {size / 1e6:.1f} МБ · "
               f"{time.monotonic() - t_start:.0f} с, память до {rss:.0f} МБ · logs/marketcoins/{d}/")
    if send and env is not None:
        await _send(db, env, files, summary, progress)
    return summary
