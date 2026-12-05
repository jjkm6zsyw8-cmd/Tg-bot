"""Фаза 5 (01.12, владелец: «анализ всего рынка вместо 871 сделки бота»): таблица «одна строка на монету» по всем
монетам pump.fun, рождённым за UTC-сутки, — признаки первых секунд и минут, качество данных и что было потом.

ТОЛЬКО ЧТЕНИЕ БАЗЫ: одна транзакция READ ONLY (Postgres сам отклонит любую запись), обновление схемы при запуске
пропускается (__main__.READ_ONLY_TOOLS). Торговлю, настройки, кошельки и ключи не трогает: модуль не импортирует
исполнитель и не читает real_wallets / .env-ключи. Побочные действия (все): папка logs/marketcoins/<сутки>/, в ней
CSV-части, README.txt и quality_<сутки>.txt (отчёт о качестве и смещении); сообщение-итог и файлы в Telegram (тема
«Система») через токен бота; чтение kv `topics` и `sol_usd`. Части файла по ≤ 20 МБ (столько проходит пересылкой в чат).

Таблицы: tokens (событие создания), trades (основной поток: сделки новых монет 30 мин — pumpdata, пока молчит
PumpPortal, — и слежка Helius), market_trades (поток pumpdata по всему рынку: от 0.2 SOL и все сделки «горячих» монет).

ДЕНЬГИ — В SOL: ставка 0.14 SOL (= ставка тени бота real_shadow_stake_sol), проверка размера — 14 SOL. Истории курса
SOL/USD в базе нет (kv `sol_usd` — только текущий курс), поэтому итоги от доллара не зависят; курс на момент выгрузки
выводится только справочно и помечен как приблизительный.

ПОЛНОТА НЕ ГАРАНТИРОВАНА АРХИТЕКТУРОЙ (ingest/receiver.py): сделки pumpdata идут в основной поток только пока
PumpPortal молчит 10 мин (pd_route → pp_silent), не для монет и кошельков слежки Helius, очереди при переполнении
отбрасывают (receiver.queue, pumpdata MAX_QUEUE), при обрыве потока сделки теряются. Поэтому полнота ИЗМЕРЯЕТСЯ двумя
способами: q_capture_30m — по самой монете (доля её сделок от 0.2 SOL первых 30 мин из market_trades, найденных в
trades; нет таких сделок — None, 100% НЕ подставляется) и q_stream_capture_30m — по потоку в окне монеты (то же по
ДРУГИМ монетам в те же 30 мин; от судьбы самой монеты не зависит). analysis_eligible = подтверждённое создание И
полнота потока в окне ≥ 0.98 И (полнота монеты не измерена ИЛИ ≥ 0.98). Требовать измеренную полноту у каждой монеты
нельзя: её нет ровно у монет без сделок от 0.2 SOL за 30 мин — то есть у умерших; выкинуть их = завысить итог.

Признаки (c_*, fH_*) считаются функциями creation() / features() ТОЛЬКО по сделкам с блоком ≤ блока горизонта —
срез делается до вызова, внутри проверяется assert. Исходы (o_*, net_*) — outcomes(); в правила входа не идут.
Часы — блоки от блока создания (0.2151 с на блок, замер 17–22.11); время сделок в базе — целые секунды блока.

Сервер: docker compose run --rm --no-deps -T bot marketcoins --day 2026-11-26 [--to 2026-11-27] [--no-send]
"""
from __future__ import annotations

import math
import os
import resource
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

from ..ingest.pumpdata import CURVE_MC_LOW, MC_AVG_BAND, curve_reserves
from .curve import reserves_for_mc
from .research import GzCsv, _send

OUT_DIR = os.environ.get("MARKETCOINS_DIR", "/app/logs/marketcoins")
SLOT_S = 0.2151                           # секунд на блок (замер по 761 позиции и созданию монет 17–22.11)
HORIZONS_S = (30, 60, 120, 300)           # решение на 30 с, 1, 2, 5 мин после создания
EXITS_MIN = (5, 15, 30, 60)               # цены через 5, 15, 30, 60 мин после создания
EXIT_MAIN_MIN, EXIT_SEC_MIN = 15, 60      # главный выход (пре-регистрация) и вторичный
DELAY_SLOTS = 4                           # вход через 0.86 с после решения (замер тени: 4 блока)
DELAY_SLOW_SLOTS = 11                     # 2.37 с: поток pumpdata опаздывает ~1.5 с — проверка чувствительности
WINDOW_S = 3600 + 120                     # сделки монеты берём на 62 мин от создания
FULL_WINDOW_S = 1800                      # окно, где основной поток пишет все сделки новой монеты
INITIAL_MC = 30.0 / 1_073_000_000.0 * 1e9  # 27.96 SOL: константы кривой pump.fun (30 SOL / 1.073 млрд вирт.)
FRESH_MC = 45.0                           # первая сделка дешевле — видно начало монеты (до неё куплено ≤ ~8 SOL)
BIG_BUY_SOL = 1.0
SNIPER_SLOTS = 5
SMALL_SOL = 0.2
SUPPLY = 1_000_000_000.0
CAPTURE_MIN = 0.98                        # доля сделок от 0.2 SOL первых 30 мин, найденных в основном потоке
CAPTURE_FIX = 0.90                        # средняя полнота ниже — сначала чинить сбор, гипотезы не считать
STREAM_MIN_ROWS = 20                      # полнота потока в окне монеты считается, если в окне ≥ 20 чужих сделок
STALE_S = 60                             # вне окна полного захвата цена годна, если сделке не больше 60 с
CURVE_DONE_SOL = 85.0                     # кривая закрывается при ~85 SOL настоящих — дальше PumpSwap
POOL_SOL_MIN = 85.0                       # PumpSwap: SOL в пуле при миграции (нижняя граница, для оценки)
FEE_BPS = 125                             # комиссия кривой: 0.95% + 0.30% (real/pump.py FEE_BPS)
TX_SOL = 0.0003 + 0.00001 + 0.000005      # на ОДНУ транзакцию: приоритет + чаевые + подпись (executor.fees_sol)
STAKE_MAIN_SOL = 0.14                     # ставка тени бота (real_shadow_stake_sol); ≈ $10 при курсе 26.11–01.12
STAKE_BIG_SOL = 14.0                      # проверка размера: ≈ $1000 при том же курсе
BATCH = 300
PART_BYTES = 20_000_000
# 02.12 (сверка 10 монет с блокчейном): чистка строк. Сделка 2nqx… с ценой 0.00005 SOL — токены в сырых единицах (×10⁶):
# 0.03 SOL при MC 48 → ровно 4.8e-05; из-за таких строк — ложные итоги +21 000%
CURVE_JUNK_HIGH = 5_000.0                 # средняя цена сделки на кривой выше — мусор (на блокчейне видели до ~440)
SPIKE = 10.0                              # цена одной сделки в 10+ раз от обеих соседних, а соседи согласны (в 3 раза)
TOK_NEAR = 1e-3                           # одна сделка из двух источников: токены совпадают с точностью 0.1%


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
    src: str                              # t — trades (основной поток), m — market_trades
    key: str = ""                         # pd:блок:номер:сделка (pumpdata) или подпись транзакции
    fix: str = ""                         # 02.12: units — токены были в сырых единицах; avg — цена = средняя цена сделки


def trade_mc(sol: float, tok: float, buy: bool, pool: str, stored: float | None) -> float:
    """MC после сделки: кривая — по восстановленным резервам (как бот для pumpdata), PumpSwap — средняя цена сделки
    (резервов пула в потоке нет)."""
    if sol <= 0 or tok <= 0:
        return float(stored or 0.0)
    if pool == "pump":
        v_sol, v_tok = curve_reserves(sol, tok, buy)
        return v_sol / v_tok * SUPPLY
    return sol / tok * SUPPLY


def clean_trade(sol: float, tok: float, buy: bool, pool: str, stored: float | None, true_reserves: bool
                ) -> tuple[float, float, str] | None:
    """02.12 (сверка с блокчейном): токены, цена и признак починки — или None, если строка — мусор.
    · Цена кривой ниже 0.01 SOL, а ×10⁶ — обычная: токены в сырых единицах → делим (fix=units). Иначе — мусор.
    · Цена кривой выше 5000 SOL — мусор.
    · true_reserves (слежка Helius, PumpPortal — цена из настоящих резервов кривой): если она похожа на среднюю цену
      сделки (0.2–5×), берём её — кривая pump.fun часто идёт не по учебной формуле, и восстановление по сделке врёт.
    · Иначе восстановление по формуле; не похоже на среднюю цену (0.2–5×) — средняя цена сделки (fix=avg)."""
    if sol <= 0 or tok <= 0:
        return tok, float(stored or 0.0), ""
    fix = ""
    avg = sol / tok * SUPPLY
    if pool != "pump":
        return tok, avg, ""
    if avg < CURVE_MC_LOW:
        if not CURVE_MC_LOW <= avg * 1e6 <= CURVE_JUNK_HIGH:
            return None
        tok, avg, fix = tok / 1e6, avg * 1e6, "units"
    if avg > CURVE_JUNK_HIGH:
        return None
    if true_reserves and stored and stored > 0 and MC_AVG_BAND[0] <= stored / avg <= MC_AVG_BAND[1] and not fix:
        return tok, float(stored), ""
    mc = trade_mc(sol, tok, buy, pool, stored)
    if not MC_AVG_BAND[0] <= mc / avg <= MC_AVG_BAND[1]:
        return tok, avg, fix or "avg"
    return tok, mc, fix


def _approx(r: Tr) -> tuple[int, str, bool, int]:
    return (r.slot, r.wallet, r.buy, int(round(r.tok)))


def _take_near(pool: dict[tuple[int, str, bool], list[float]], r: Tr) -> bool:
    """Найти в pool сделку того же блока, кошелька и стороны с теми же токенами (±0.1%) и вычеркнуть её."""
    lst = pool.get((r.slot, r.wallet, r.buy))
    if not lst:
        return False
    for i, x in enumerate(lst):
        if abs(x - r.tok) <= max(1.0, TOK_NEAR * max(x, r.tok)):
            lst.pop(i)
            return True
    return False


def dedupe(rows: list[Tr]) -> tuple[list[Tr], dict[str, int], list[tuple[int, bool]]]:
    """Одна сделка из двух таблиц — один раз.
    Точно: строка pumpdata в trades имеет подпись pd:блок:номер:сделка — тот же ключ, что у market_trades.
    Приближённо: сделки слежки Helius / PumpPortal (настоящие подписи) — по (блок, кошелёк, сторона, токены);
    каждая строка trades «гасит» не больше одной строки market_trades. Если такой ключ не уникален — риск склейки
    (collision): две разные сделки одного кошелька в одном блоке с теми же токенами.
    Возвращает строки, счётчики и для каждой строки market_trades — (блок, нашлась ли в trades)."""
    t_rows = [r for r in rows if r.src == "t"]
    m_rows = [r for r in rows if r.src == "m"]
    pd_t = [r for r in t_rows if r.key.startswith("pd:")]
    sig_t = [r for r in t_rows if not r.key.startswith("pd:")]
    pd_keys = {r.key for r in pd_t}
    st = {"exact": 0, "approx": 0, "collision": 0, "dupes_t": 0}
    # 02.12 (сверка с блокчейном: покупка дева посчитана дважды, лишняя покупка 0.14 SOL): одна сделка в основном
    # потоке дважды — строка pumpdata (pd:…) и строка с настоящей подписью (слежка Helius, PumpPortal, проверка
    # кошелька). Оставляем вторую: у неё настоящие резервы кривой.
    sig_pool: dict[tuple[int, str, bool], list[float]] = defaultdict(list)
    for r in sig_t:
        sig_pool[(r.slot, r.wallet, r.buy)].append(r.tok)
    keep = list(sig_t)
    for r in pd_t:
        if _take_near(sig_pool, r):
            st["dupes_t"] += 1
        else:
            keep.append(r)
    other: dict[tuple[int, str, bool], list[float]] = defaultdict(list)
    for r in sig_t:
        other[(r.slot, r.wallet, r.buy)].append(r.tok)
    m_count = Counter(_approx(r) for r in m_rows)
    seen_m: list[tuple[int, bool]] = []
    for r in m_rows:
        if r.key in pd_keys:
            st["exact"] += 1
            seen_m.append((r.slot, True))
            continue
        if _take_near(other, r):
            st["approx"] += 1
            if m_count[_approx(r)] > 1:
                st["collision"] += 1
            seen_m.append((r.slot, True))
            continue
        seen_m.append((r.slot, False))
        keep.append(r)
    keep.sort(key=lambda r: (r.slot, r.src != "t", r.key))
    return keep, st, seen_m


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


class StreamCapture:
    """Полнота основного потока по минутам: сделки от 0.2 SOL (поток всего рынка) монет с событием создания в их первые
    30 мин — сколько их и сколько нашлось в основном потоке (тот же блок, кошелёк, сторона). Окно монеты — 30 мин от её
    создания; её собственные сделки из окна вычитаются, чтобы мера не зависела от судьбы самой монеты."""

    def __init__(self, minutes: dict[int, tuple[int, int]]) -> None:
        self.minutes = minutes                           # минута эпохи → (сделок, найдено)

    def window(self, created_ts: float, own_n: int = 0, own_hit: int = 0) -> tuple[float | None, int]:
        k0 = int(created_ts // 60)
        n = hit = 0
        for k in range(k0, k0 + FULL_WINDOW_S // 60 + 1):
            a, b = self.minutes.get(k, (0, 0))
            n, hit = n + a, hit + b
        n, hit = max(0, n - own_n), max(0, hit - own_hit)
        return (min(1.0, hit / n) if n >= STREAM_MIN_ROWS else None), n

    def hours(self, day0: datetime) -> list[tuple[int, int, int, int, int]]:
        """По часам суток: сделок, найдено, минут с данными, из них минут с полнотой < 98%."""
        out = []
        base = int(day0.timestamp() // 60)
        for h in range(24):
            n = hit = mins = bad = 0
            for k in range(base + h * 60, base + h * 60 + 60):
                a, b = self.minutes.get(k, (0, 0))
                n, hit = n + a, hit + b
                if a >= 5:
                    mins += 1
                    bad += b / a < CAPTURE_MIN
            out.append((h, n, hit, mins, bad))
        return out


def despike(rows: list[Tr]) -> tuple[list[Tr], int]:
    """02.12: убрать одиночные всплески цены — сделка в SPIKE раз дороже или дешевле обеих соседних, а соседи между
    собой согласны (в 3 раза). Решение — только по переданным сделкам: признакам передаётся срез до горизонта, и
    будущее в чистку не попадает."""
    idx = [i for i, r in enumerate(rows) if r.mc > 0]
    bad = set()
    for a, b, c in zip(idx, idx[1:], idx[2:]):
        p, x, n = rows[a].mc, rows[b].mc, rows[c].mc
        if max(p, n) <= 3 * min(p, n) and (x > SPIKE * max(p, n) or x * SPIKE < min(p, n)):
            bad.add(b)
    return ([r for i, r in enumerate(rows) if i not in bad], len(bad)) if bad else (rows, 0)


def start(rows: list[Tr], tok_row: dict[str, Any] | None, seen_m: list[tuple[int, bool]],
          stream: StreamCapture | None = None) -> dict[str, Any]:
    """Начало монеты и качество данных. Когорта и признаки начала — по первым блокам; полнота (q_capture_30m,
    q_stream_capture_30m) — по 30 мин и потому только фильтр данных, не признак."""
    s0, src = None, ""
    if tok_row and tok_row.get("created_slot"):
        s0, src = int(tok_row["created_slot"]), "tokens"
    elif rows:
        s0, src = rows[0].slot, "first_trade"
    first = rows[0] if rows else None
    fresh = first is not None and first.pool == "pump" and 0 < first.mc <= FRESH_MC
    cohort = "confirmed" if src == "tokens" else ("first_seen" if fresh else "unknown")
    observed = cohort != "unknown"
    dev, dev_src = None, ""
    if tok_row and tok_row.get("deployer"):
        dev, dev_src = tok_row["deployer"], "tokens"
    elif first is not None and observed and first.buy and first.slot == s0:
        dev, dev_src = first.wallet, "first_buy"            # покупка в транзакции создания (approximate)
    early = upto(rows, slot_at(s0, 300)) if s0 is not None else []
    full_end = slot_at(s0, FULL_WINDOW_S) if s0 is not None else -1
    m30 = [ok for sl, ok in seen_m if sl <= full_end]
    t30 = sum(1 for r in upto(rows, full_end) if r.src == "t") if s0 is not None else 0
    capture = (sum(m30) / len(m30)) if m30 else None     # нет сделок от 0.2 SOL — не измерить; 100% не подставляем
    created = tok_row["created_at"].timestamp() if src == "tokens" and tok_row.get("created_at") else None
    s_cap, s_n = (stream.window(created, len(m30), sum(m30)) if stream is not None and created is not None
                  else (None, 0))
    if cohort != "confirmed":
        why = "not_confirmed"
    elif s_cap is None:
        why = "stream_unmeasured"                        # в окне монеты мало чужих сделок — поток не проверить
    elif s_cap < CAPTURE_MIN:
        why = "stream_low"                               # поток в эти 30 мин терял сделки
    elif capture is not None and capture < CAPTURE_MIN:
        why = "capture_low"                              # у самой монеты пропуски (слежка, очередь)
    else:
        why = None
    eligible = why is None
    cls = "full" if eligible else {"confirmed": "confirmed_gaps", "first_seen": "partial"}.get(cohort, "no_start")
    return {"s0": s0, "creation_source": src, "cohort": cohort, "observed": observed, "dev": dev,
            "dev_source": dev_src, "data_class": cls, "analysis_eligible": eligible, "q_exclude_reason": why,
            "q_capture_30m": capture, "q_capture_basis": "measured" if m30 else "unmeasured",
            "q_m_rows_30m": len(m30), "q_m_hit_30m": sum(m30), "q_stream_capture_30m": s_cap,
            "q_stream_rows_30m": s_n, "q_t_rows_30m": t30,
            "q_feed_5m": any(r.src == "t" for r in early), "q_rows_5m": len(early),
            "q_small_trades_5m": sum(1 for r in early if r.sol < SMALL_SOL)}


def groups(rows: list[Tr], st: dict[str, Any]) -> tuple[set[str], set[str]]:
    """Бандлы (купили в блоке создания, не дев) и снайперы (блоки +1…+5) — только первые блоки (approximate)."""
    s0, dev = st["s0"], st["dev"]
    if s0 is None or not st["observed"]:
        return set(), set()
    early = [r for r in upto(rows, s0 + SNIPER_SLOTS) if r.buy and r.wallet != dev]
    bundle = {r.wallet for r in early if r.slot == s0}
    return bundle, {r.wallet for r in early if r.slot > s0} - bundle


def creation(rows: list[Tr], st: dict[str, Any], bundle: set[str], snipers: set[str]) -> dict[str, Any]:
    """Запуск: известно к блоку создания +5 (~1.1 с)."""
    keys = ("c_dev_buy_sol", "c_dev_tok_share", "c_bundle_n", "c_bundle_sol", "c_bundle_tok_share", "c_sniper_n",
            "c_sniper_sol", "c_sniper_tok_share")
    if st["s0"] is None or not st["observed"]:
        return dict.fromkeys(keys)
    s0, dev = st["s0"], st["dev"]
    early = [r for r in upto(rows, s0 + SNIPER_SLOTS) if r.buy]
    assert all(r.slot <= s0 + SNIPER_SLOTS for r in early)
    dv = [r for r in early if dev and r.wallet == dev and r.slot == s0]
    bd = [r for r in early if r.wallet in bundle and r.slot == s0]
    sn = [r for r in early if r.wallet in snipers]
    return {"c_dev_buy_sol": sum(r.sol for r in dv), "c_dev_tok_share": sum(r.tok for r in dv) / SUPPLY,
            "c_bundle_n": len(bundle), "c_bundle_sol": sum(r.sol for r in bd),
            "c_bundle_tok_share": sum(r.tok for r in bd) / SUPPLY, "c_sniper_n": len(snipers),
            "c_sniper_sol": sum(r.sol for r in sn), "c_sniper_tok_share": sum(r.tok for r in sn) / SUPPLY}


def features(rows_upto: list[Tr], h_s: int, st: dict[str, Any], bundle: set[str], snipers: set[str]) -> dict[str, Any]:
    """Признаки на горизонте h: на вход — ТОЛЬКО сделки с блоком ≤ блока горизонта (срез делает вызывающий)."""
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

    def sold_frac(sel: Callable[[str], bool]) -> float | None:
        b = sum(r.tok for r in buys if sel(r.wallet))
        return min(1.0, sum(r.tok for r in sells if sel(r.wallet)) / b) if b > 0 else None

    dev = st["dev"]
    l30 = [r for r in rows_upto if r.slot > s_h - math.ceil(30 / SLOT_S)]
    tot_tok = sum(r.tok for r in rows_upto)
    mc_last = mcs[-1] if mcs else None
    mc_max = max(mcs) if mcs else None
    out = {
        "n_trades": len(rows_upto), "n_buys": len(buys), "n_sells": len(sells),
        "n_buyers": len({r.wallet for r in buys}), "n_sellers": len({r.wallet for r in sells}),
        "buy_sol": buy_sol, "sell_sol": sell_sol, "vol_sol": buy_sol + sell_sol, "net_sol": buy_sol - sell_sol,
        "mc_last": mc_last, "mc_max": mc_max,
        "mc_vwap": sum(r.sol for r in rows_upto) / tot_tok * SUPPLY if tot_tok > 0 else None,
        "chg_last": (mc_last / INITIAL_MC - 1) if mc_last and st["observed"] else None,
        "dd_from_max": (mc_last / mc_max - 1) if mc_last and mc_max else None,
        "big_buy_n": sum(1 for r in buys if r.sol >= BIG_BUY_SOL),
        "big_buy_share": (sum(r.sol for r in buys if r.sol >= BIG_BUY_SOL) / buy_sol) if buy_sol > 0 else None,
        "top1_buy_share": (top[0] / buy_sol) if top and buy_sol > 0 else None,
        "top5_buy_share": (sum(top[:5]) / buy_sol) if top and buy_sol > 0 else None,
        "top10_hold_share_approx": sum(holders[:10]) / SUPPLY if holders else 0.0,
        "dev_buy_sol": sum(r.sol for r in buys if dev and r.wallet == dev),
        "dev_sell_sol": sum(r.sol for r in sells if dev and r.wallet == dev),
        "dev_sell_n": sum(1 for r in sells if dev and r.wallet == dev),
        "dev_sold_frac": sold_frac(lambda w: w == dev) if dev else None,
        "bundle_sold_n": len({r.wallet for r in sells if r.wallet in bundle}),
        "bundle_sold_frac": sold_frac(lambda w: w in bundle) if bundle else None,
        "sniper_sold_n": len({r.wallet for r in sells if r.wallet in snipers}),
        "sniper_sold_frac": sold_frac(lambda w: w in snipers) if snipers else None,
        "l30_buys": sum(1 for r in l30 if r.buy), "l30_buyers": len({r.wallet for r in l30 if r.buy}),
        "l30_net_sol": sum(r.sol if r.buy else -r.sol for r in l30),
        "idle_s": (s_h - rows_upto[-1].slot) * SLOT_S if rows_upto else None,
    }
    return {f"f{h_s}_{k}": v for k, v in out.items()}


def price_at(rows: list[Tr], slot: int, s0: int) -> dict[str, Any]:
    """Цена в блоке slot — последняя сделка с блоком ≤ slot (после неё сделок нет — цена кривой та же).
    Кроме цены — её блок, время, возраст, сделок за 30 с до точки, площадка."""
    seen = [r for r in upto(rows, slot) if r.mc > 0]
    if not seen:
        return {"mc": None, "slot": None, "ts": None, "age_s": None, "n30": 0, "pool": None}
    r = seen[-1]
    return {"mc": r.mc, "slot": r.slot, "ts": r.ts, "age_s": (slot - r.slot) * SLOT_S,
            "n30": sum(1 for x in seen if x.slot > slot - math.ceil(30 / SLOT_S)), "pool": r.pool}


def price_ok(p: dict[str, Any], slot: int, s0: int, eligible: bool) -> str | None:
    """Пре-регистрация: можно ли по этой цене считать исполнение. None — можно, иначе причина.
    В окне полного захвата (30 мин, монета analysis_eligible) цена годна при любом возрасте: на кривой цена меняется
    только сделками, а их мы видим все, — отбросить «старые» цены значило бы выкинуть умершие монеты и завысить итог.
    Вне окна видны только сделки от 0.2 SOL — цена годна, если сделке не больше STALE_S."""
    if not eligible:
        return "not_eligible"
    if p["mc"] is None:
        return "no_price"
    if p["pool"] != "pump":
        return "pool_mismatch"
    if slot > slot_at(s0, FULL_WINDOW_S) and p["age_s"] is not None and p["age_s"] > STALE_S:
        return "stale_after_capture"
    return None


def realistic_return(entry_mc: float | None, exit_mc: float | None, stake_sol: float = 0.136,
                     fee_bps: float = FEE_BPS, tx_sol: float = TX_SOL) -> float | None:
    """Итог круга на кривой после издержек — формула бота и симулятора Фазы 2 (paper.buy_fill / sell_fill):
    покупка: из stake вычитается tx_sol (одна транзакция), с остатка 1.25%, токены — по резервам кривой при entry_mc
    (наше влияние на цену); продажа всех токенов по резервам при exit_mc, минус 1.25% и tx_sol второй транзакции.
    Нет цены или она не число — None (мёртвая монета не роняет прогон)."""
    from .paper import buy_fill, sell_fill
    try:
        if not entry_mc or not exit_mc or entry_mc <= 0 or exit_mc <= 0 or stake_sol <= tx_sol:
            return None
        tok = buy_fill(float(entry_mc), stake_sol, fee_bps, tx_sol).tokens
        return sell_fill(float(exit_mc), tok, fee_bps, tx_sol).sol / stake_sol - 1
    except (TypeError, ValueError, ZeroDivisionError, OverflowError):
        return None


def pumpswap_return(entry_mc: float, exit_mc: float, stake_sol: float, fee_bps: float = FEE_BPS,
                    tx_sol: float = TX_SOL) -> float | None:
    """Exploratory: вход на кривой, выход уже в пуле PumpSwap. Резервов пула нет — пул считается не меньше 85 SOL
    (столько уходит в пул при миграции), продажа по постоянному произведению с этим пулом, комиссия 1.25% (с запасом).
    Это приближение, не исполнение: в главный итог не идёт."""
    from .paper import buy_fill
    try:
        tok = buy_fill(float(entry_mc), stake_sol, fee_bps, tx_sol).tokens
        value = tok * float(exit_mc) / SUPPLY
        out = POOL_SOL_MIN * value / (POOL_SOL_MIN + value)
        return (out * (1 - fee_bps / 10_000) - tx_sol) / stake_sol - 1
    except (TypeError, ValueError, ZeroDivisionError, OverflowError):
        return None


def entry_impact(entry_mc: float, stake_sol: float) -> tuple[float | None, str | None]:
    """Наше влияние на цену при покупке (средняя цена / цена до нас − 1) и можно ли купить столько на кривой."""
    from .paper import buy_fill
    v_sol, _ = reserves_for_mc(entry_mc)
    net_in = (stake_sol - TX_SOL) * (1 - FEE_BPS / 10_000)
    if net_in > CURVE_DONE_SOL - max(0.0, v_sol - 30.0):
        return None, "exceeds_curve"                       # покупка закрыла бы кривую — так не исполнить
    tok = buy_fill(entry_mc, stake_sol, FEE_BPS, TX_SOL).tokens
    return (net_in / tok * SUPPLY) / entry_mc - 1 if tok > 0 else None, None


def outcomes(rows: list[Tr], st: dict[str, Any], tok_row: dict[str, Any] | None) -> dict[str, Any]:
    """Исходы: цены после создания и после каждого входа, итоги после издержек (ставки в SOL). В признаки не идут."""
    s0, ok = st["s0"], st["analysis_eligible"]
    out: dict[str, Any] = {}
    win = [r for r in upto(rows, slot_at(s0, 3600)) if r.mc > 0]
    exits: dict[int, dict[str, Any]] = {}
    for m in EXITS_MIN:
        p = price_at(rows, slot_at(s0, m * 60), s0)
        exits[m] = p
        for k, v in p.items():
            out[f"o_exit{m}m_{k}"] = v
    if win:
        top = max(win, key=lambda r: r.mc)
        out.update(o_max_mc_60m=top.mc, o_t_max_s=(top.slot - s0) * SLOT_S, o_min_mc_60m=min(r.mc for r in win))
    else:
        out.update(o_max_mc_60m=None, o_t_max_s=None, o_min_mc_60m=None)
    for x in (20, 50, 100):
        out[f"o_reach_{x}_from_create"] = (out["o_max_mc_60m"] >= INITIAL_MC * (1 + x / 100)) \
            if out["o_max_mc_60m"] and st["observed"] else None
    amm = next((r for r in win if r.pool != "pump"), None)
    t_mig = (amm.slot - s0) * SLOT_S if amm else None
    mig_at = tok_row.get("migrated_at") if tok_row else None
    if t_mig is None and mig_at is not None and tok_row and tok_row.get("created_at") is not None:
        d = (mig_at - tok_row["created_at"]).total_seconds()
        t_mig = d if d <= 3600 else None
    out["o_migrated_60m"], out["o_t_migrate_s"] = t_mig is not None, t_mig
    out["stake_sol_main"], out["stake_sol_big"] = STAKE_MAIN_SOL, STAKE_BIG_SOL
    s_main, s_sec = slot_at(s0, EXIT_MAIN_MIN * 60), slot_at(s0, EXIT_SEC_MIN * 60)
    x_main, x_sec = exits[EXIT_MAIN_MIN], exits[EXIT_SEC_MIN]
    for h in HORIZONS_S:
        s_h = slot_at(s0, h)
        entries = {}
        for tag, d in (("", DELAY_SLOTS), ("_slow", DELAY_SLOW_SLOTS)):
            p = price_at(rows, s_h + d, s0)
            entries[tag] = (p, s_h + d)
            for k, v in p.items():
                out[f"o_entry{h}{tag}_{k}"] = v
        after = [r.mc for r in win if r.slot > s_h + DELAY_SLOTS]
        out[f"o_max_after_{h}"] = max(after) if after else None
        out[f"o_min_after_{h}"] = min(after) if after else None

        def net(entry: tuple[dict[str, Any], int], ex: dict[str, Any], ex_slot: int, stake: float,
                eligible: bool = ok) -> tuple[float | None, str | None]:
            why = price_ok(entry[0], entry[1], s0, eligible) or price_ok(ex, ex_slot, s0, eligible)
            if why:
                return None, why
            if ex_slot <= entry[1]:
                return None, "exit_before_entry"
            r = realistic_return(entry[0]["mc"], ex["mc"], stake)
            return (r, None) if r is not None else (None, "no_price")

        out[f"net_{h}"], out[f"why_{h}"] = net(entries[""], x_main, s_main, STAKE_MAIN_SOL)
        out[f"net_{h}_slow"], out[f"why_{h}_slow"] = net(entries["_slow"], x_main, s_main, STAKE_MAIN_SOL)
        out[f"net_{h}_x60"], out[f"why_{h}_x60"] = net(entries[""], x_sec, s_sec, STAKE_MAIN_SOL)
        nb, wb = net(entries[""], x_main, s_main, STAKE_BIG_SOL)
        imp, why_imp = (entry_impact(entries[""][0]["mc"], STAKE_BIG_SOL)
                        if entries[""][0]["mc"] and entries[""][0]["pool"] == "pump" else (None, None))
        out[f"net_{h}_big"], out[f"why_{h}_big"] = (None, why_imp) if why_imp else (nb, wb)
        out[f"impact_{h}_big"] = imp
        # только для проверки смещения: тот же итог без фильтра допуска (правила цены те же); у недопущенных — оценка
        out[f"net_{h}_raw"], out[f"why_{h}_raw"] = net(entries[""], x_main, s_main, STAKE_MAIN_SOL, eligible=True)
        # exploratory: выход уже на PumpSwap — оценка, в главный итог не идёт
        ps = None
        if ok and entries[""][0]["mc"] and entries[""][0]["pool"] == "pump" and x_main["mc"] and x_main["pool"] != "pump":
            ps = pumpswap_return(entries[""][0]["mc"], x_main["mc"], STAKE_MAIN_SOL)
        out[f"net_{h}_ps_approx"] = ps
    out["o_rows_after_30m"] = sum(1 for r in win if r.slot > slot_at(s0, FULL_WINDOW_S))
    return out


def coin_row(mint: str, rows: list[Tr], tok_row: dict[str, Any] | None, stream: StreamCapture | None = None,
             junk: int = 0) -> dict[str, Any]:
    rows, dd, seen_m = dedupe(rows)
    clean, n_spikes = despike(rows)
    st = start(rows, tok_row, seen_m, stream)
    row: dict[str, Any] = {"mint": mint, "creation_ts": None, "creation_slot": st["s0"],
                           "creation_source": st["creation_source"], "cohort": st["cohort"],
                           "data_class": st["data_class"], "analysis_eligible": st["analysis_eligible"],
                           "q_exclude_reason": st["q_exclude_reason"], "dev": st["dev"], "dev_source": st["dev_source"]}
    for k in ("q_capture_30m", "q_capture_basis", "q_m_rows_30m", "q_m_hit_30m", "q_stream_capture_30m",
              "q_stream_rows_30m", "q_t_rows_30m", "q_feed_5m", "q_rows_5m", "q_small_trades_5m"):
        row[k] = st[k]
    row.update(q_rows_total=len(rows), q_dupes_exact=dd["exact"], q_dupes_approx=dd["approx"],
               q_collision_risk=dd["collision"], q_dupes_t=dd["dupes_t"], q_spikes=n_spikes, q_junk=junk,
               q_units_fixed=sum(1 for r in rows if r.fix == "units"),
               q_mc_avg=sum(1 for r in rows if r.fix == "avg"))
    if tok_row and tok_row.get("created_at") is not None and st["creation_source"] == "tokens":
        row["creation_ts"] = tok_row["created_at"].timestamp()
    elif rows:
        row["creation_ts"] = rows[0].ts
    ts = datetime.fromtimestamp(row["creation_ts"], timezone.utc) if row["creation_ts"] else None
    row["c_hour_utc"], row["c_weekday"] = (ts.hour, ts.weekday()) if ts else (None, None)
    row["c_social"] = sum(1 for k in ("twitter", "telegram", "website") if tok_row.get(k)) if tok_row else None
    if st["s0"] is None:
        return row
    bundle, snipers = groups(rows, st)
    row.update(creation(rows, st, bundle, snipers))
    for h in HORIZONS_S:
        # срез ДО вызова; всплески чистятся только внутри среза — будущее в признаки не попадает
        row.update(features(despike(upto(rows, slot_at(st["s0"], h)))[0], h, st, bundle, snipers))
    row.update(outcomes(clean, st, tok_row))
    return row


def columns() -> list[str]:
    """Порядок колонок — по полной строке синтетической монеты (у монет без начала часть колонок пустая)."""
    tok = {"created_slot": 100, "deployer": "D", "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc)}
    return list(coin_row("X", [Tr(100, 0.0, "D", True, 1.0, 1e7, 30.0, "pump", "t", "pd:100:0:0")], tok).keys())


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
                   ) -> dict[str, dict[str, Any] | None]:
    """Монеты, рождённые в сутки: событие создания в tokens ИЛИ первая сделка монеты в базе попала в эти сутки
    (раньше сделок и создания нет). Все такие монеты — живые, мёртвые, без продолжения — без исключений по исходу."""
    coins: dict[str, dict[str, Any] | None] = {r["mint"]: dict(r) for r in await con.fetch(
        """SELECT mint, created_at, created_slot, deployer, twitter, telegram, website, migrated_at FROM tokens
           WHERE created_at >= $1 AND created_at < $2""", day0, day1)}
    for r in await con.fetch(
            """SELECT d.mint FROM (SELECT DISTINCT mint FROM market_trades WHERE ts >= $1 AND ts < $2
                                   UNION SELECT DISTINCT mint FROM trades WHERE ts >= $1 AND ts < $2) d
               WHERE NOT EXISTS (SELECT 1 FROM market_trades m WHERE m.mint = d.mint AND m.ts < $1)
                 AND NOT EXISTS (SELECT 1 FROM trades t WHERE t.mint = d.mint AND t.ts < $1)
                 AND NOT EXISTS (SELECT 1 FROM tokens k WHERE k.mint = d.mint AND k.created_at < $1)""", day0, day1):
        coins.setdefault(r["mint"], None)
    mints = sorted(coins)[:limit] if limit else sorted(coins)
    return {m: coins[m] for m in mints}


async def load_rows(con: Any, mints: list[str], since: datetime, until: datetime, junk: Counter[str] | None = None
                    ) -> dict[str, list[Tr]]:
    """Сделки монет из обеих таблиц; строки-мусор (clean_trade → None) не берутся, их число — в junk по монетам."""
    out: dict[str, list[Tr]] = defaultdict(list)
    junk = junk if junk is not None else Counter()

    def add(r: Any, src: str, key: str) -> None:
        sol, tok, pool = float(r["sol_amount"] or 0), float(r["token_amount"] or 0), r["pool"] or "pump"
        c = clean_trade(sol, tok, bool(r["is_buy"]), pool, r["mc_sol"], src == "t" and not key.startswith("pd:"))
        if c is None:
            junk[r["mint"]] += 1
            return
        tok, mc, fix = c
        out[r["mint"]].append(Tr(int(r["slot"]), float(r["ts"]), r["trader"], bool(r["is_buy"]), sol, tok, mc, pool,
                                 src, key, fix))

    for r in await con.fetch(
            """SELECT mint, slot, extract(epoch FROM ts) AS ts, trader, is_buy, sol_amount, token_amount, mc_sol,
                      pool, signature FROM trades
               WHERE mint = ANY($1::text[]) AND ts >= $2 AND ts < $3 AND slot IS NOT NULL""", mints, since, until):
        add(r, "t", r["signature"] or "")
    for r in await con.fetch(
            """SELECT mint, slot, idx, sub, extract(epoch FROM ts) AS ts, trader, is_buy, sol_amount, token_amount,
                      mc_sol, pool FROM market_trades WHERE mint = ANY($1::text[]) AND ts >= $2 AND ts < $3""",
            mints, since, until):
        add(r, "m", f"pd:{r['slot']}:{r['idx']}:{r['sub']}")
    return out


async def load_stream(con: Any, day0: datetime, day1: datetime) -> StreamCapture:
    """Полнота основного потока по минутам (для окна каждой монеты): сделки от 0.2 SOL монет с событием создания
    (рождены с day0 − 30 мин до day1) в их первые 30 мин и нашлась ли такая сделка в trades — тот же блок, кошелёк,
    сторона (±2 с по времени, чтобы искать по индексу mint, ts). Считает база, наружу — по строке на минуту."""
    rows = await con.fetch(
        """SELECT floor(extract(epoch FROM m.ts) / 60)::bigint AS minute, count(*) AS n,
                  sum(CASE WHEN EXISTS (SELECT 1 FROM trades t WHERE t.mint = m.mint
                                          AND t.ts >= m.ts - interval '2 seconds' AND t.ts <= m.ts + interval '2 seconds'
                                          AND t.slot = m.slot AND t.trader = m.trader AND t.is_buy = m.is_buy)
                           THEN 1 ELSE 0 END) AS hit
           FROM market_trades m JOIN tokens k ON k.mint = m.mint
           WHERE k.created_at >= $1 AND k.created_at < $2 AND m.ts >= $1
             AND m.ts >= k.created_at - interval '2 seconds' AND m.ts < k.created_at + interval '30 minutes'
           GROUP BY 1""", day0 - timedelta(seconds=FULL_WINDOW_S), day1)
    return StreamCapture({int(r["minute"]): (int(r["n"]), int(r["hit"])) for r in rows})


async def load_version(con: Any, day0: datetime, day1: datetime) -> dict[str, Any]:
    """03.12 (владелец: «три версии данных — не смешивать»): сколько за сутки сделок кривой от pumpdata со СРЕДНЕЙ ценой
    сделки дешевле 20 SOL. До флага pumpdata_low_price (коммит 380e7d9) приёмник их выбрасывал — ноль значит старый
    фильтр. 05.12: считать надо по средней цене (как фильтр), не по цене после сделки — у продажи она ниже средней."""
    row = await con.fetchrow(
        """SELECT count(*) AS n, min(ts) AS first, count(DISTINCT date_trunc('hour', ts)) AS hours FROM trades
           WHERE source = 'pumpdata' AND pool = 'pump' AND token_amount > 0
             AND sol_amount / token_amount * 1e9 < 19.9 AND ts >= $1 AND ts < $2""", day0, day1)
    m = await con.fetchval("""SELECT count(*) FROM market_trades WHERE pool = 'pump' AND token_amount > 0
                               AND sol_amount / token_amount * 1e9 < 19.9 AND ts >= $1 AND ts < $2""", day0, day1)
    n, first = int(row["n"] or 0), row["first"]
    if n == 0 and not m:
        kind = "старый фильтр (сделок дешевле 20 SOL нет) — v2, не для гипотез"
    elif first is not None and first <= day0 + timedelta(minutes=30):
        kind = "новый фильтр с начала суток — v3 (если фильтр не выключали)"
    else:
        kind = "смешанные сутки (новый фильтр включён в течение суток) — не для гипотез"
    return {"n": n, "market": int(m or 0), "first": first, "hours": int(row["hours"] or 0), "kind": kind}


def _mean_median(v: list[float]) -> tuple[float, float]:
    s = sorted(v)
    n = len(s)
    return sum(s) / n, (s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2)


class Quality:
    """Отчёт о качестве данных за сутки: допуск и причины, полнота (100% не подставляется), почему пусты итоги,
    pool_mismatch и проверка смещения: допущенные против недопущенных по net_30_raw / net_60_raw."""
    GROUPS = (("ok", "Допущены — все"), ("ok_measured", "  полнота монеты измерена"),
              ("ok_unmeasured", "  без сделок ≥ 0.2 SOL (судим по потоку в окне)"),
              ("ex", "Не допущены (создание подтверждено) — все"), ("ex_capture_low", "  capture_low"),
              ("ex_stream_low", "  stream_low"), ("ex_stream_unmeasured", "  stream_unmeasured"),
              ("ex_first_seen", "first_seen (создание не подтверждено, часы от первой сделки)"),
              ("ex_unknown", "unknown (начала нет, часы от первой видимой сделки)"))

    def __init__(self) -> None:
        self.n = 0
        self.by: Counter[str] = Counter()
        self.cap: list[float] = []
        self.cap_none = 0
        self.m_n = self.m_hit = 0
        self.why30: Counter[str] = Counter()
        self.why30_raw: Counter[str] = Counter()
        self.pool_mismatch = 0
        self.size: Counter[str] = Counter()
        self.vals: dict[str, dict[str, list[Any]]] = defaultdict(lambda: defaultdict(list))
        self.clean_rows: Counter[str] = Counter()     # 02.12: чистка строк — сколько строк и у скольких монет
        self.clean_coins: Counter[str] = Counter()

    @staticmethod
    def group(r: dict[str, Any]) -> list[str]:
        if r["analysis_eligible"]:
            return ["ok", "ok_measured" if r["q_capture_basis"] == "measured" else "ok_unmeasured"]
        why = r["q_exclude_reason"]
        return [f"ex_{r['cohort']}"] if why == "not_confirmed" else ["ex", f"ex_{why}"]

    def add(self, r: dict[str, Any]) -> None:
        self.n += 1
        for k in ("q_dupes_t", "q_spikes", "q_junk", "q_units_fixed", "q_mc_avg"):
            if r.get(k):
                self.clean_rows[k] += r[k]
                self.clean_coins[k] += 1
        self.by["cohort:" + r["cohort"]] += 1
        self.by["class:" + r["data_class"]] += 1
        self.by["why:" + (r["q_exclude_reason"] or "admitted")] += 1
        if r["cohort"] == "confirmed":        # монеты без события создания основной поток и не пишет — не в счёт
            if r["q_capture_30m"] is None:
                self.cap_none += 1
            else:
                self.cap.append(r["q_capture_30m"])
            self.m_n += r["q_m_rows_30m"]
            self.m_hit += r["q_m_hit_30m"]
        no_start = r["creation_slot"] is None
        self.why30["ok" if r.get("net_30") is not None else ("no_start" if no_start else r.get("why_30"))] += 1
        self.why30_raw["ok" if r.get("net_30_raw") is not None else ("no_start" if no_start else r.get("why_30_raw"))
                       ] += 1
        self.pool_mismatch += sum(1 for h in HORIZONS_S if r.get(f"why_{h}") == "pool_mismatch")
        for g in self.group(r):
            self.size[g] += 1
            for k in ("net_30_raw", "net_60_raw", "o_reach_100_from_create"):
                self.vals[g][k].append(r.get(k))

    def _line(self, g: str, label: str) -> str:
        n = self.size[g]
        if not n:
            return f"{label}: монет 0"
        parts = [f"{label}: монет {n}"]
        for k in ("net_30_raw", "net_60_raw"):
            v = [x for x in self.vals[g][k] if x is not None]
            name = k.replace("_raw", "")
            if not v:
                parts.append(f"{name}: валидных 0 из {n} — сравнение невозможно")
                continue
            mean, med = _mean_median(v)
            parts.append(f"{name}: валидных {len(v)} (пусто {1 - len(v) / n:.0%}), среднее {mean:+.1%} "
                         f"({mean * STAKE_MAIN_SOL:+.4f} SOL на сделку), медиана {med:+.1%}")
        reach = [x for x in self.vals[g]["o_reach_100_from_create"] if x is not None]
        if reach:
            parts.append(f"пик ≥ +100% за час: {sum(reach) / len(reach):.1%} (из {len(reach)})")
        return " · ".join(parts)

    def capture_mean(self) -> float | None:
        return sum(self.cap) / len(self.cap) if self.cap else None

    def verdict(self) -> str:
        a = [x for x in self.vals["ok"]["net_30_raw"] if x is not None]
        b = [x for x in self.vals["ex"]["net_30_raw"] if x is not None]
        if not b:
            return ("Сравнение допущенных и недопущенных по net_30 НЕВОЗМОЖНО: у недопущенных (создание подтверждено) "
                    f"нет валидных net_30_raw (монет {self.size['ex']}).")
        if not a:
            return "Сравнение по net_30 НЕВОЗМОЖНО: у допущенных нет валидных значений."
        (ma, da), (mb, db) = _mean_median(a), _mean_median(b)
        return (f"net_30: допущенные − недопущенные = {(ma - mb) * 100:+.1f} п.п. по среднему, {(da - db) * 100:+.1f} "
                f"п.п. по медиане (валидных {len(a)} и {len(b)}). Большая разница — признак смещения от фильтра.")

    def cleaning(self) -> str:
        names = (("q_dupes_t", "дубль сделки в основном потоке"), ("q_spikes", "одиночный всплеск цены"),
                 ("q_junk", "мусор (цена невозможна)"), ("q_units_fixed", "токены в сырых единицах — исправлено"),
                 ("q_mc_avg", "формула кривой неприменима — цена = средняя цена сделки"))
        return "; ".join(f"{label}: строк {self.clean_rows[k]}, монет {self.clean_coins[k]}" for k, label in names)

    def headline(self) -> str:
        adm = self.by["why:admitted"]
        cm = self.capture_mean()
        return (f"чистка — дублей {self.clean_rows['q_dupes_t']}, всплесков {self.clean_rows['q_spikes']}, "
                f"мусора {self.clean_rows['q_junk']}, единицы {self.clean_rows['q_units_fixed']} · "
                f"допущено {adm} из {self.n} · полнота монеты: средняя "
                f"{'—' if cm is None else f'{cm:.3f}'} (измерена {len(self.cap)}, не измерима {self.cap_none}), "
                f"сделок ≥0.2 SOL найдено {self.m_hit} из {self.m_n} · {self.verdict()}")

    def text(self, d: date, sol_usd: float | None, stream: StreamCapture, day0: datetime,
             version: dict[str, Any] | None = None) -> str:
        n, by = self.n, self.by
        adm = by["why:admitted"]
        out = [f"Качество данных marketcoins за {d:%d.%m.%Y} (сутки UTC). Только чтение базы.", ""]
        if version is not None:
            first = version["first"].strftime("%H:%M UTC") if version["first"] else "—"
            out += [f"ВЕРСИЯ ДАННЫХ: {version['kind']}. Сделок кривой дешевле 20 SOL от pumpdata: основной поток "
                    f"{version['n']} (первая {first}, часов с ними {version['hours']} из 24), поток рынка "
                    f"{version['market']}.", ""]
        out += [
               f"Монет всего: {n}",
               f"  когорты: confirmed {by['cohort:confirmed']}, first_seen {by['cohort:first_seen']}, "
               f"unknown {by['cohort:unknown']}",
               f"  классы: full {by['class:full']}, confirmed_gaps {by['class:confirmed_gaps']}, "
               f"partial {by['class:partial']}, no_start {by['class:no_start']}",
               f"Допущено к анализу (analysis_eligible): {adm} ({adm / n:.1%})" if n else "Допущено: 0",
               f"Не допущено: {n - adm} — not_confirmed {by['why:not_confirmed']}, stream_unmeasured "
               f"{by['why:stream_unmeasured']}, stream_low {by['why:stream_low']}, capture_low {by['why:capture_low']}",
               "", "ПОЛНОТА МОНЕТЫ q_capture_30m (доля её сделок ≥ 0.2 SOL первых 30 мин, найденных в основном потоке; "
               "только монеты с событием создания — остальные основной поток не пишет)"]
        if self.cap:
            s = sorted(self.cap)
            mean, med = _mean_median(s)
            bucket = Counter("1.00" if c >= 1 else "0.98–1" if c >= CAPTURE_MIN else "0.90–0.98" if c >= CAPTURE_FIX
                             else "0.50–0.90" if c >= 0.5 else "< 0.50" for c in s)
            out += [f"  измерена у {len(s)}: среднее {mean:.3f}, медиана {med:.3f}, P10 {s[len(s) // 10]:.3f}, "
                    f"минимум {s[0]:.3f}",
                    "  корзины: " + ", ".join(f"{k} — {bucket[k]}" for k in ("1.00", "0.98–1", "0.90–0.98",
                                                                           "0.50–0.90", "< 0.50"))]
            if mean < CAPTURE_FIX:
                out.append(f"  ⚠ средняя полнота ниже {CAPTURE_FIX} — сначала чинить сбор, гипотезы не считать")
        else:
            out.append("  измеренных нет")
        out += [f"  не измерима (нет сделок ≥ 0.2 SOL за 30 мин): {self.cap_none} — 100% НЕ подставляется; такие монеты "
                "допускаются только при полноте потока в их окне ≥ 0.98",
                f"  все их сделки ≥ 0.2 SOL: найдено {self.m_hit} из {self.m_n}"
                + (f" ({self.m_hit / self.m_n:.2%})" if self.m_n else ""),
                "", "ПОЛНОТА ПОТОКА ПО ЧАСАМ (по всем монетам с событием создания, их первые 30 мин; монета судится по "
                "своему 30-мин окну без своих сделок)"]
        for h, sn, hit, mins, bad in stream.hours(day0):
            out.append(f"  {h:02d}:00  сделок {sn:6d}  найдено {hit / sn:7.2%}  минут < 98%: {bad} из {mins}"
                       if sn else f"  {h:02d}:00  данных нет")
        out += ["", "ЧИСТКА СТРОК (02.12, сверка с блокчейном): " + self.cleaning()]
        out += ["", "ПОЧЕМУ ПУСТ ГЛАВНЫЙ ИТОГ net_30 (решение на 30 с, вход +0.86 с, выход через 15 мин, 0.14 SOL):",
                "  " + ", ".join(f"{k} {v}" for k, v in self.why30.most_common()),
                "  без фильтра допуска (net_30_raw): " + ", ".join(f"{k} {v}" for k, v in self.why30_raw.most_common()),
                f"  pool_mismatch (выход уже на PumpSwap) во всех главных итогах net_30/60/120/300: {self.pool_mismatch}",
                "", "ПРОВЕРКА СМЕЩЕНИЯ: допущенные против недопущенных (net_H_raw — тот же итог без фильтра допуска, "
                "правила цены те же; у недопущенных цена может быть неточной из-за пропусков — это оценка)"]
        out += ["  " + self._line(g, label) for g, label in self.GROUPS]
        out += ["  " + self.verdict(), "",
                f"ДЕНЬГИ: все итоги — в долях ставки и в SOL. Ставка {STAKE_MAIN_SOL} SOL (как у тени бота), проверка "
                f"размера {STAKE_BIG_SOL:g} SOL. Истории курса SOL/USD в базе нет: "
                + (f"курс на момент выгрузки {sol_usd:.2f} $/SOL — НЕ исторический, только справочно "
                   f"(0.14 SOL ≈ ${STAKE_MAIN_SOL * sol_usd:.2f}); для выводов о доходности не используется."
                   if sol_usd else "курса нет; итоги от него не зависят.")]
        return "\n".join(out) + "\n"


README = """Рынок pump.fun: одна строка на монету, рождённую в эти UTC-сутки (все монеты, включая умершие сразу).
Разделитель «;», числа с точкой. Полное описание — в документе «Рынок: схема и пре-регистрация». Коротко:

КОГОРТЫ И КАЧЕСТВО (не признаки):
  cohort: confirmed — событие создания в эти сутки; first_seen — первая сделка в эти сутки на кривой дешевле 45 SOL
    (создание не подтверждено, могла родиться раньше); unknown — начало не видно.
  Полнота архитектурой НЕ гарантирована — её измеряют две колонки:
  q_capture_30m — доля сделок монеты от 0.2 SOL первых 30 мин (поток всего рынка), найденных и в основном потоке бота.
    Пусто, если таких сделок не было (q_capture_basis = unmeasured): 100% НЕ подставляется.
  q_stream_capture_30m — то же по ДРУГИМ монетам в 30-минутном окне этой монеты (её сделки вычтены; нужно ≥ 20 сделок).
  analysis_eligible = cohort confirmed И q_stream_capture_30m ≥ 0.98 И (q_capture_30m пусто ИЛИ ≥ 0.98).
    Причина недопуска — q_exclude_reason: not_confirmed, stream_unmeasured, stream_low, capture_low.
    Гипотезы — только на допущенных. Проверка смещения от фильтра — в quality_<сутки>.txt.
  data_class: full (= analysis_eligible), confirmed_gaps, partial (first_seen), no_start.
  q_dupes_exact / q_dupes_approx / q_collision_risk — дубли двух таблиц: точно (pd:блок:номер:сделка) и приближённо
    (блок, кошелёк, сторона, токены — для сделок слежки Helius / PumpPortal). collision — ключ не уникален: две
    разные сделки одного кошелька в одном блоке могли склеиться. Подписей в потоке нет, поэтому точной гарантии нет.

ЧИСТКА СТРОК (02.12, сверка 10 монет с блокчейном): q_junk — строки с невозможной ценой (не взяты); q_units_fixed —
  токены были в сырых единицах (×10⁶), исправлено; q_dupes_t — одна сделка дважды в основном потоке (строка pumpdata
  и строка с подписью), взята одна; q_spikes — одиночный всплеск цены в 10+ раз от обеих соседних сделок (в признаках —
  только по сделкам до горизонта); q_mc_avg — формула кривой неприменима, цена = средняя цена сделки. Для слежки
  Helius и PumpPortal берётся цена из настоящих резервов кривой (кривая pump.fun часто не учебная: цена бывает ниже
  стартовой 27.96 SOL и выше 411).
  ОГРАНИЧЕНИЕ: до флага pumpdata_low_price (02.12) приёмник выбрасывал сделки кривой со средней ценой ниже 20 SOL —
  падения монет видны хуже, итоги оптимистичнее. net_H_big (14 SOL) считается по учебной формуле — ненадёжен.

ПРИЗНАКИ: c_* — к блоку создания +5 (~1.1 с); fH_* — к H = 30, 60, 120, 300 с (только сделки до этого блока).
  Бандлы, снайперы, топ-10 держателей, дев при dev_source=first_buy — APPROXIMATE.

ИСХОДЫ (в правила входа не идут):
  o_exitTm_* — цена через T = 5/15/30/60 мин: mc, блок (slot) и время (ts) последней сделки, возраст (age_s),
    сделок за 30 с до точки (n30), площадка (pool). o_entryH[_slow]_* — то же для входа через 0.86 с (2.37 с).
  net_H — ГЛАВНЫЙ итог для гипотез с решением на H: вход через 0.86 с, выход через 15 мин после создания, ставка
    0.14 SOL (как у тени бота). Доля ставки: −0.05 = −5% = −0.007 SOL. От курса доллара не зависит.
  net_H_slow (вход через 2.37 с), net_H_x60 (выход через 60 мин), net_H_big (ставка 14 SOL, impact_H_big — наше
    влияние на цену) — вторичные (пре-регистрация).
  net_H_raw — тот же главный итог без фильтра допуска (правила цены те же): только для проверки смещения, не для гипотез.
  net_H_ps_approx — exploratory: выход уже на PumpSwap по приближённой формуле (пул ≥ 85 SOL); в главный итог не идёт.
  why_* — почему итог пустой: not_eligible, no_price, pool_mismatch (PumpSwap — формула кривой неприменима),
    stale_after_capture (после 30 мин цене больше 60 с), exceeds_curve (14 SOL не влезает в кривую).
  ДОЛЛАРЫ: истории курса SOL/USD в базе нет; курс на момент выгрузки — только справочно в quality_<сутки>.txt.

ЭВРИСТИКИ: INITIAL_MC = 27.96 SOL — константы кривой pump.fun (30 SOL / 1.073 млрд); FRESH_MC = 45 SOL — до первой
  видимой сделки куплено не больше ~8 SOL: покупка дева + бандлы обычно 0.5–6 SOL; 35 (≈3.6 SOL) отрезало бы
  крупные запуски, 60 (≈14 SOL) пускало бы монеты, увиденные через минуты. Влияет только на когорту first_seen.
ВРЕМЯ: часы — блоки (0.2151 с — среднее, отдельные блоки бывают длиннее); ts сделок — целые секунды блока.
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
    tot: Counter[str] = Counter()
    q = Quality()
    async with db.p.acquire() as con, con.transaction(readonly=True, isolation="repeatable_read"):
        sol_usd = float(((await con.fetchval("SELECT value FROM kv WHERE key = 'sol_usd'")) or {}).get("price")
                        or 0) or None                     # только справочно: текущий курс, не исторический
        stream = await load_stream(con, day0, day1)
        version = await load_version(con, day0, day1)
        progress(f"{d}: полнота потока по минутам — {len(stream.minutes)} мин, {time.monotonic() - t_start:.0f} с")
        coins = await load_day(con, day0, day1, limit)
        mints = list(coins)
        progress(f"{d}: монет {len(mints)}")
        for k in range(0, len(mints), BATCH):
            part = mints[k:k + BATCH]
            junk: Counter[str] = Counter()
            rows = await load_rows(con, part, day0 - timedelta(seconds=10), day1 + timedelta(seconds=WINDOW_S), junk)
            for m in part:
                r = coin_row(m, rows.get(m, []), coins[m], stream, junk[m])
                q.add(r)
                n_rows += r["q_rows_total"]
                tot[r["data_class"]] += 1
                tot["dupes_exact"] += r["q_dupes_exact"]
                tot["dupes_approx"] += r["q_dupes_approx"]
                tot["collision"] += r["q_collision_risk"]
                w.write([fmt(r.get(c)) for c in cols])
            if (k // BATCH) % 10 == 0:
                progress(f"{d}: монет {min(k + BATCH, len(mints))} из {len(mints)}, сделок {n_rows}")
    w.close()
    with open(os.path.join(folder, "README.txt"), "w", encoding="utf-8") as f:
        f.write(README)
    quality = os.path.join(folder, f"quality_{d:%Y%m%d}.txt")
    with open(quality, "w", encoding="utf-8") as f:
        f.write(q.text(d, sol_usd, stream, day0, version))
    files = [os.path.join(folder, "README.txt"), quality, *w.files]
    size = sum(os.path.getsize(p) for p in files)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    summary = (f"🧭 Рынок {d:%d.%m} [{version['kind'].split(' — ')[0]}]: монет {len(mints)} · full {tot['full']}, с пробелами {tot['confirmed_gaps']}, "
               f"first_seen {tot['partial']}, без начала {tot['no_start']} · сделок {n_rows} · дубли точно "
               f"{tot['dupes_exact']}, приближённо {tot['dupes_approx']}, риск склейки {tot['collision']} · "
               f"{q.headline()} · {size / 1e6:.1f} МБ · {time.monotonic() - t_start:.0f} с, память до {rss:.0f} МБ · "
               f"logs/marketcoins/{d}/")
    if send and env is not None:
        await _send(db, env, files, summary, progress)
    return summary
