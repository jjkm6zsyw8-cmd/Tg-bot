"""Фаза 6 (05.12, владелец: «поиск входов и выходов по всему рынку»): пути цены монет — каждая сделка монеты от её
создания до 30.5 мин. Для перебора входов и выходов (по времени, цель / стоп, трейлинг, события) на своей стороне.

ТОЛЬКО ЧТЕНИЕ БАЗЫ: одна транзакция READ ONLY (Postgres сам отклонит запись), обновление схемы при запуске
пропускается (__main__.READ_ONLY_TOOLS). Торговлю, настройки, кошельки и ключи не трогает: исполнитель и real_* не
импортирует. Побочные действия (все): папка logs/marketpaths/<сутки>/ с файлами ниже; сообщение-итог и файлы в
Telegram (тема «Система») через токен бота; чтение kv `topics`. Части сделок — по ≤ 20 МБ.

Монеты: только с событием создания (когорта confirmed — точный блок создания s0). Сделки читаются и чистятся теми же
функциями, что в marketcoins (load_rows → clean_trade, dedupe): мусор не берётся, сырые единицы исправлены, у сделок
с настоящими резервами (слежка Helius, PumpPortal) — их цена, одна сделка из двух источников — один раз. Всплески
цены НЕ убираются — это решает исследование (phase6, протокол).

Файлы:
  coins_<дата>.csv.gz   — монета: номер c, mint, блок и время создания, дев, соцсети, миграция, полнота данных.
  paths_<дата>_NNN.csv.gz — сделка: c, ds (блок − s0), ix (номер транзакции в блоке, −1 если неизвестен),
                          dt (секунды от создания, целые), w (номер кошелька), b (1 покупка), sol, tok, mc (цена после
                          сделки, SOL), p (0 кривая, 1 PumpSwap), k (0 основной поток pumpdata, 1 сделка с подписью —
                          слежка Helius / PumpPortal / проверка кошелька, 2 только поток рынка ≥ 0.2 SOL), f (0, 1 —
                          сырые единицы исправлены, 2 — цена = средняя цена сделки).
  wallets_<дата>.csv.gz — номер кошелька → адрес.
  stream_<дата>.csv.gz  — полнота основного потока по минутам (сделок ≥ 0.2 SOL в потоке рынка, найдено).
  audit_<дата>.txt      — проверка данных: порядок внутри блока, точность времени, источники, пропуски, первые сделки.

Сервер: docker compose run --rm --no-deps -T bot marketpaths --day 2026-12-06 [--to 2026-12-07] [--no-send]
"""
from __future__ import annotations

import os
import resource
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

from . import marketcoins as M
from .research import GzCsv, _send

OUT_DIR = os.environ.get("MARKETPATHS_DIR", "/app/logs/marketpaths")
HOLD_S = 1830                              # путь цены — до 30.5 мин после создания (выход до 1800 с + задержка)
PRE_SLOTS = 50                             # и 50 блоков до создания (сделок там быть не должно — проверка)
READ_UNTIL_S = HOLD_S + 120                # читать сделки до конца суток + столько секунд
PART_BYTES = 20_000_000
BATCH = 300
KIND = {"pd": 0, "sig": 1, "m": 2}
FIX = {"": 0, "units": 1, "avg": 2}

COIN_COLS = ["c", "mint", "s0", "created_ts", "dev", "dev_source", "twitter", "telegram", "website", "migrated_ts",
             "q_capture_30m", "q_capture_basis", "q_stream_capture_30m", "q_stream_rows_30m", "q_m_rows_30m",
             "q_m_hit_30m", "q_t_rows_30m", "junk", "dupes_exact", "dupes_approx", "dupes_t", "collision", "rows",
             "rows_pre", "rows_after"]
PATH_COLS = ["c", "ds", "ix", "dt", "w", "b", "sol", "tok", "mc", "p", "k", "f"]


def kind(r: M.Tr) -> int:
    if r.src == "m":
        return KIND["m"]
    return KIND["pd"] if r.key.startswith("pd:") else KIND["sig"]


def tx_index(r: M.Tr) -> int:
    """Номер транзакции в блоке — есть у строк pumpdata (ключ pd:блок:номер:сделка), у строк с подписью нет."""
    if r.key.startswith("pd:"):
        try:
            return int(r.key.split(":")[2])
        except (IndexError, ValueError):
            return -1
    return -1


def coin_paths(rows: list[M.Tr], tok_row: dict[str, Any], stream: M.StreamCapture | None
               ) -> tuple[dict[str, Any], list[M.Tr]]:
    """Сделки одной монеты с создания до HOLD_S: чистка и дубли — как в marketcoins; качество — start()."""
    keep, dd, seen_m = M.dedupe(rows)
    st = M.start(keep, tok_row, seen_m, stream)
    s0 = st["s0"]
    last = M.slot_at(s0, HOLD_S)
    path = sorted((r for r in keep if s0 - PRE_SLOTS <= r.slot <= last),
                  key=lambda r: (r.slot, tx_index(r) if tx_index(r) >= 0 else 1 << 30, r.key))
    extra = {"rows_pre": sum(1 for r in path if r.slot < s0), "rows_after": sum(1 for r in keep if r.slot > last)}
    return {**st, **dd, **extra}, path


def fmt6(v: float) -> str:
    return f"{v:.6g}"


class Audit:
    """Проверка данных за сутки (раздел 2 ТЗ): порядок внутри блока, точность времени, источники, пропуски."""

    def __init__(self) -> None:
        self.c: Counter[str] = Counter()
        self.first_ds: list[int] = []
        self.rows_per_coin: list[int] = []
        self.same_slot_rows = 0
        self.same_slot_with_ix = 0

    def add(self, st: dict[str, Any], path: list[M.Tr]) -> None:
        self.c["coins"] += 1
        self.rows_per_coin.append(len(path))
        self.c["rows"] += len(path)
        self.c["rows_pre"] += st["rows_pre"]
        self.c["junk"] += st.get("junk", 0)
        if not path:
            self.c["coins_no_rows"] += 1
            return
        self.first_ds.append(path[0].slot - st["s0"])
        by_slot = Counter(r.slot for r in path)
        for r in path:
            self.c[f"kind{kind(r)}"] += 1
            self.c["pool_amm" if r.pool != "pump" else "pool_curve"] += 1
            self.c[f"fix_{r.fix or 'none'}"] += 1
            if r.ts != int(r.ts):
                self.c["ts_fractional"] += 1
            if tx_index(r) >= 0:
                self.c["ix_known"] += 1
            if by_slot[r.slot] > 1:
                self.same_slot_rows += 1
                if tx_index(r) >= 0:
                    self.same_slot_with_ix += 1
            if r.sol < 0.001:
                self.c["dust"] += 1
        if any(r.pool != "pump" for r in path):
            self.c["coins_amm_in_window"] += 1
        if path[0].slot == st["s0"]:
            self.c["coins_trade_in_create_block"] += 1

    def text(self, d: date, version: dict[str, Any], stream: M.StreamCapture, day0: datetime, total_coins: int) -> str:
        c, n = self.c, max(1, self.c["rows"])

        def q(v: list[int], ps: tuple[float, ...] = (0.1, 0.5, 0.9, 0.99)) -> str:
            if not v:
                return "—"
            s = sorted(v)
            return ", ".join(f"P{int(p * 100)} {s[min(len(s) - 1, int(p * len(s)))]}" for p in ps)

        lines = [f"Проверка данных marketpaths за {d:%d.%m.%Y} (сутки UTC). Только чтение базы.", "",
                 f"ВЕРСИЯ ДАННЫХ: {version['kind']}.", "",
                 f"Монет суток всего {total_coins}; с событием создания (точный блок s0) — {c['coins']}; "
                 f"без сделок в окне — {c['coins_no_rows']}.",
                 f"Сделок в путях {c['rows']}: основной поток pumpdata {c['kind0']} ({c['kind0'] / n:.1%}), с подписью "
                 f"(Helius / PumpPortal / проверка кошелька) {c['kind1']} ({c['kind1'] / n:.1%}), только поток рынка "
                 f"≥ 0.2 SOL {c['kind2']} ({c['kind2'] / n:.1%}).",
                 f"Сделок на монету: {q(self.rows_per_coin)}.",
                 "", "1. НАЧАЛО МОНЕТЫ: блок создания из события создания. Первая сделка — через столько блоков после "
                 f"создания (0.2151 с на блок): {q(self.first_ds)}; сделка в самом блоке создания (покупка дева) у "
                 f"{c['coins_trade_in_create_block']} монет из {c['coins'] - c['coins_no_rows']}.",
                 f"   Сделок раньше блока создания (быть не должно): {c['rows_pre']}.",
                 "2–4. ВРЕМЯ И ПОРЯДОК: время сделок — целые секунды блока (дробных: "
                 f"{c['ts_fractional']}); порядок — по блоку и номеру транзакции. Номер транзакции известен у "
                 f"{c['ix_known'] / n:.1%} сделок (у строк pumpdata есть, у строк с подписью нет). Сделок, у которых в "
                 f"том же блоке есть другие сделки этой монеты: {self.same_slot_rows} ({self.same_slot_rows / n:.1%}), "
                 f"из них с известным номером {self.same_slot_with_ix}.",
                 f"5. ПРОПУСКИ: сделок пыли < 0.001 SOL в путях {c['dust']} (приёмник pumpdata пыль не пишет — их почти "
                 f"нет); строк-мусора отброшено {c['junk']}. Полнота основного потока по часам — ниже.",
                 f"6. ЦЕНА: после каждой сделки; исправлены сырые единицы — {c['fix_units']}, формула кривой неприменима "
                 f"(цена = средняя) — {c['fix_avg']}. Резервов кривой в потоке pumpdata нет — цена восстановлена по сделке.",
                 f"7. ПЛОЩАДКА: сделок кривой {c['pool_curve']}, PumpSwap {c['pool_amm']}; монет с PumpSwap в окне "
                 f"{c['coins_amm_in_window']}.",
                 "", "ПОЛНОТА ОСНОВНОГО ПОТОКА ПО ЧАСАМ (сделки ≥ 0.2 SOL монет с событием создания, их первые 30 мин):"]
        for h, sn, hit, mins, bad in stream.hours(day0):
            lines.append(f"  {h:02d}:00  сделок {sn:6d}  найдено {hit / sn:7.2%}  минут < 98%: {bad} из {mins}"
                         if sn else f"  {h:02d}:00  данных нет")
        return "\n".join(lines) + "\n"


README = """Пути цены монет pump.fun (Фаза 6): каждая сделка монеты с её создания до 30.5 мин. Разделитель «;».
Только монеты с событием создания (точный блок s0). Чистка — как в marketcoins (мусор не взят, сырые единицы исправлены,
сделки с настоящими резервами — по их цене, одна сделка из двух источников — один раз). Всплески цены не убраны.

coins_*:  c — номер монеты в файлах этих суток; s0 — блок создания; created_ts — время создания (сек. UTC); dev и
  dev_source; twitter / telegram / website — есть ли ссылка (1/0); migrated_ts — время миграции на PumpSwap, если была;
  полнота: q_capture_30m (доля сделок монеты ≥ 0.2 SOL из потока рынка, найденных в основном потоке; пусто — не
  измерима), q_stream_capture_30m (то же по другим монетам в её 30-мин окне); junk / dupes_* — чистка; rows — сделок
  в пути, rows_pre — раньше блока создания, rows_after — позже 30.5 мин (не выгружены).
paths_*:  c; ds — блок минус s0 (0.2151 с на блок); ix — номер транзакции в блоке (−1 неизвестен); dt — секунды от
  создания (целые: время сделок в базе — секунды блока); w — номер кошелька (wallets_*); b — 1 покупка, 0 продажа;
  sol — SOL сделки (у покупки — вошло в кривую, у продажи — вышло из кривой); tok — токенов; mc — цена после сделки
  (капитализация в SOL при 1 млрд токенов); p — 0 кривая pump.fun, 1 PumpSwap; k — 0 основной поток pumpdata,
  1 сделка с подписью (Helius / PumpPortal / проверка кошелька — цена из настоящих резервов), 2 только поток рынка
  (сделки ≥ 0.2 SOL, в основном потоке не найдены); f — 1 сырые единицы исправлены, 2 цена = средняя цена сделки.
  Сделки отсортированы по блоку и номеру транзакции.
wallets_*: w → адрес.  stream_*: минута (эпоха) → сделок ≥ 0.2 SOL в потоке рынка, найдено в основном потоке.
audit_*:  проверка данных за сутки.
"""


async def run(db: Any, env: Any = None, day: str | None = None, until: str | None = None, send: bool = True,
              limit: int | None = None, progress: Callable[[str], None] = print, out_dir: str = OUT_DIR) -> str:
    d0 = date.fromisoformat(day) if day else (datetime.now(timezone.utc) - timedelta(days=1)).date()
    d1 = date.fromisoformat(until) if until else d0
    out, d = [], d0
    while d <= d1:
        out.append(await run_day(db, env, d, send, limit, progress, out_dir))
        d += timedelta(days=1)
    return "\n".join(out)


async def run_day(db: Any, env: Any, d: date, send: bool, limit: int | None, progress: Callable[[str], None],
                  out_dir: str) -> str:
    t_start = time.monotonic()
    day0 = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
    day1 = day0 + timedelta(days=1)
    if datetime.now(timezone.utc) < day1 + timedelta(seconds=READ_UNTIL_S):
        return f"{d}: сутки ещё не закончились или у последних монет не прошло 32 мин — пропуск"
    folder = os.path.join(out_dir, d.isoformat())
    os.makedirs(folder, exist_ok=True)
    coins_w = GzCsv(folder, f"coins_{d:%Y%m%d}", COIN_COLS)
    paths_w = GzCsv(folder, f"paths_{d:%Y%m%d}", PATH_COLS, PART_BYTES)
    wallets: dict[str, int] = {}
    audit = Audit()
    async with db.p.acquire() as con, con.transaction(readonly=True, isolation="repeatable_read"):
        stream = await M.load_stream(con, day0, day1)
        version = await M.load_version(con, day0, day1)
        coins = await M.load_day(con, day0, day1, None)
        total = len(coins)
        confirmed = [m for m, t in coins.items() if t and t.get("created_slot")]
        if limit:
            confirmed = confirmed[:limit]
        progress(f"{d}: монет {total}, с событием создания {len(confirmed)}")
        for k in range(0, len(confirmed), BATCH):
            part = confirmed[k:k + BATCH]
            junk: Counter[str] = Counter()
            rows = await M.load_rows(con, part, day0 - timedelta(seconds=10), day1 + timedelta(seconds=READ_UNTIL_S),
                                     junk)
            for m in part:
                tok_row = coins[m]
                st, path = coin_paths(rows.get(m, []), tok_row, stream)
                st["junk"] = junk[m]
                audit.add(st, path)
                c = audit.c["coins"] - 1
                created = tok_row["created_at"].timestamp()
                mig = tok_row.get("migrated_at")
                coins_w.write([c, m, st["s0"], f"{created:.3f}", st["dev"] or "", st["dev_source"],
                               int(bool(tok_row.get("twitter"))), int(bool(tok_row.get("telegram"))),
                               int(bool(tok_row.get("website"))), f"{mig.timestamp():.0f}" if mig else "",
                               M.fmt(st["q_capture_30m"]), st["q_capture_basis"], M.fmt(st["q_stream_capture_30m"]),
                               st["q_stream_rows_30m"], st["q_m_rows_30m"], st["q_m_hit_30m"], st["q_t_rows_30m"],
                               junk[m], st["exact"], st["approx"], st["dupes_t"], st["collision"], len(path),
                               st["rows_pre"], st["rows_after"]])
                for r in path:
                    w = wallets.setdefault(r.wallet, len(wallets))
                    paths_w.write([c, r.slot - st["s0"], tx_index(r), int(round(r.ts - created)), w, int(r.buy),
                                   fmt6(r.sol), int(round(r.tok)), fmt6(r.mc), 0 if r.pool == "pump" else 1, kind(r),
                                   FIX.get(r.fix, 0)])
            if (k // BATCH) % 10 == 0:
                progress(f"{d}: монет {min(k + BATCH, len(confirmed))} из {len(confirmed)}, сделок {audit.c['rows']}")
    coins_w.close()
    paths_w.close()
    wal = GzCsv(folder, f"wallets_{d:%Y%m%d}", ["w", "address"])
    for a, i in wallets.items():
        wal.write([i, a])
    wal.close()
    stw = GzCsv(folder, f"stream_{d:%Y%m%d}", ["minute", "n", "hit"])
    for minute, (n, hit) in sorted(stream.minutes.items()):
        stw.write([minute, n, hit])
    stw.close()
    audit_path = os.path.join(folder, f"audit_{d:%Y%m%d}.txt")
    with open(audit_path, "w", encoding="utf-8") as f:
        f.write(audit.text(d, version, stream, day0, total))
    with open(os.path.join(folder, "README.txt"), "w", encoding="utf-8") as f:
        f.write(README)
    files = [os.path.join(folder, "README.txt"), audit_path, *coins_w.files, *wal.files, *stw.files, *paths_w.files]
    size = sum(os.path.getsize(p) for p in files)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    summary = (f"🧭 Пути цены {d:%d.%m} [{version['kind'].split(' — ')[0]}]: монет с событием создания "
               f"{audit.c['coins']} из {total} · сделок {audit.c['rows']} · кошельков {len(wallets)} · частей "
               f"{len(paths_w.files)} · {size / 1e6:.1f} МБ · {time.monotonic() - t_start:.0f} с, память до "
               f"{rss:.0f} МБ · logs/marketpaths/{d}/")
    if send and env is not None:
        await _send(db, env, files, summary, progress)
    return summary
