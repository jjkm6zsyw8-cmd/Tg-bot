"""27.11 (владелец): весь рынок pump.fun и PumpSwap для охотника и моделей — живой поток pumpdata.fun.

Поток: wss://pumpdata.fun/stream?key=…&types=trade&min_sol=… (подписка $199/мес за весь рынок на одно соединение,
30 дней бесплатно с первого подключения ключа). Сделки кривой и PumpSwap ~200/с по всему рынку — берём от min_sol
(pumpdata_min_sol), пишем в свою таблицу market_trades. В сигналы бота они НЕ идут: задержка потока ~1.5 с, а бот
входит через 1.36 с — входы «за ним» остаются на слежке Helius. Читают их только охотник (кандидаты, сделки кошелька)
и модель копии (цены монет) — вместе со сделками из trades, повтор одной сделки отсекается по блоку.

Поля сделки (документация pumpdata.fun, llms.txt): venue (curve | pumpswap), mint, pool, wallet, side, sol,
token_amount, slot, idx, ts / block_time; пул в другой валюте — quote_mint / quote_amount вместо sol (такие пропускаем).
Подписи, резервов и цены в потоке нет: MC = sol / token_amount × 1 млрд (средняя цена сделки). Ключ — PUMPDATA_API_KEY
в .env; отстающего клиента поток отключает, поэтому чтение только кладёт строки в очередь, запись — отдельно.

27.11 (владелец не пополняет PumpPortal: полный поток ~$100–250/день): пока от PumpPortal нет сделок (10 мин тишины,
нет ключа или отказ по балансу), сделки новых монет (первые trade_window_min минут) и отслеживаемых / растущих монет
идут и в основной поток бота (route → feed, как раньше от PumpPortal): метрики новых монет, продажи дева и кластера,
алерты, разведка — для тени задержка 1.5 с не важна. Сделки кошельков и монет, которые ведёт слежка Helius, отсюда не
берутся (там они быстрее и с подписью — иначе дубль). Резервы кривой восстанавливаются по сделке (постоянное
произведение 30 SOL × 1.073 млрд); PumpSwap — пропорция из MC, как у PumpPortal.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
import zlib
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable, NamedTuple

import websockets

from ..models import Trade
from ..solana import INITIAL_V_SOL, INITIAL_V_TOKENS

log = logging.getLogger(__name__)

TOTAL_SUPPLY = 1_000_000_000.0
MAX_QUEUE = 200_000
BATCH = 5_000
WSOL = "So11111111111111111111111111111111111111112"
# 27.11 (разбор Fn9n…: «его покупка 0.00 SOL, MC 0.0»): пыль и сделки с невозможной ценой — мимо. На кривой
# капитализация бывает только от старта (~28 SOL) до завершения (~411 SOL) — средняя цена сделки вне [20; 600] — мусор
MIN_SOL = 0.001
CURVE_MC = (20.0, 600.0)
# 02.12 (сверка 10 монет с блокчейном, владелец: «делай б»): кривая pump.fun у многих монет идёт не по учебной формуле —
# произведение резервов меняется, цена падает НИЖЕ стартовой (6QQk…: 4.5 SOL, точные резервы из событий TradeEvent) и
# бывает выше 411 (JEGn…: 440.6). Нижняя граница 20 выбрасывала настоящие сделки (B9Jv…: 19 из 40 за первые 30 с), и
# падения монет были не видны. Флаг pumpdata_low_price (config.yaml): нижняя граница — CURVE_MC_LOW, а где формула
# кривой с постоянным произведением ломается (цена после сделки не похожа на её среднюю цену) — средняя цена сделки.
CURVE_MC_LOW = 0.01
MC_AVG_BAND = (0.2, 5.0)                  # цена после сделки / средняя цена: шире — формула кривой неприменима
# 27.11 (владелец: «нет цены выхода» у FUEL3 16, B8n7 12): монету купил отслеживаемый кошелёк или кошелёк охотника —
# все её сделки (без порога min_sol) пишем столько секунд: правило A держит до 30 мин, с запасом 35
HOT_S = 35 * 60


class Row(NamedTuple):
    """Строка market_trades. 27.11 (проверка живого потока): idx — номер транзакции в блоке, в одной транзакции бывает
    несколько сделок (бандл) — sub отличает их (crc32 монеты, кошелька, стороны и токенов)."""
    slot: int
    idx: int
    sub: int
    ts: datetime
    mint: str
    wallet: str
    is_buy: bool
    sol: float
    tokens: float
    mc: float
    pool: str


def _ts(v: Any) -> datetime:
    if isinstance(v, (int, float)) and v > 0:
        return datetime.fromtimestamp(v / 1000 if v > 1e12 else v, timezone.utc)
    if isinstance(v, str) and v:
        try:
            if v.replace(".", "", 1).isdigit():
                return _ts(float(v))
            return datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError:
            pass
    return datetime.now(timezone.utc)


def parse(msg: Any, low_price: bool = False) -> Row | None:
    """Сделка потока → строка market_trades. Пул в другой валюте — мимо; у пулов к SOL quote_mint = WSOL (сумма в
    `sol`, quote_amount — в лампортах); «монета» WSOL (арбитраж SOL↔SOL на тысячи SOL) — мимо.
    low_price (02.12, флаг pumpdata_low_price): сделки кривой дешевле 20 SOL не выбрасываются (см. CURVE_MC_LOW)."""
    if not isinstance(msg, dict) or msg.get("type") != "trade":
        return None
    quote = msg.get("quote_mint")
    mint, wallet, slot, idx = msg.get("mint"), msg.get("wallet"), msg.get("slot"), msg.get("idx")
    if (quote and quote != WSOL) or mint == WSOL:
        return None
    side = str(msg.get("side") or "").lower()
    if not mint or not wallet or slot is None or idx is None or side not in ("buy", "sell", "b", "s"):
        return None
    try:
        sol = msg.get("sol")
        if sol is None and quote == WSOL and msg.get("quote_amount") is not None:
            sol = float(msg["quote_amount"]) / 1e9
        sol, tok = float(sol or 0), float(msg.get("token_amount") or 0)
    except (TypeError, ValueError):
        return None
    if sol > 1e5:
        sol /= 1e9                        # пришло в лампортах
    if tok > 1.1 * TOTAL_SUPPLY:
        tok /= 1e6                        # пришло в сырых единицах (6 знаков)
    if sol < MIN_SOL or tok <= 0:
        return None
    venue = str(msg.get("venue") or "").lower()
    pool = "pump-amm" if ("swap" in venue or "amm" in venue) else "pump"
    sub = zlib.crc32(f"{mint}|{wallet}|{side}|{msg.get('token_amount')}".encode())
    is_buy = side in ("buy", "b")
    avg = sol / tok * TOTAL_SUPPLY
    lo = CURVE_MC_LOW if low_price else CURVE_MC[0]
    if (pool == "pump" and not lo <= avg <= CURVE_MC[1]) or (pool != "pump" and avg < 1.0):
        return None
    if pool == "pump":
        # 27.11: цена ПОСЛЕ сделки, как у остальных источников (v_sol / v_tokens), а не средняя цена сделки — у
        # крупной покупки на кривой средняя ниже итоговой (5 SOL на старте — на 14%), и вход модели «по цене после
        # его покупки» выходил дешевле, чем возможен
        v_sol, v_tok = curve_reserves(sol, tok, is_buy)
        mc = v_sol / v_tok * TOTAL_SUPPLY
        if low_price and not MC_AVG_BAND[0] <= mc / avg <= MC_AVG_BAND[1]:
            mc = avg                      # 02.12: формула кривой неприменима (резервы не те) — честнее средняя цена
    else:
        mc = sol / tok * TOTAL_SUPPLY            # пул PumpSwap глубокий — средняя цена ≈ цена после сделки
    return Row(int(slot), int(idx), sub, _ts(msg.get("block_time") or msg.get("ts")), str(mint), str(wallet),
               is_buy, sol, tok, mc, pool)


def curve_reserves(sol: float, tokens: float, is_buy: bool,
                   k: float = INITIAL_V_SOL * INITIAL_V_TOKENS) -> tuple[float, float]:
    """Виртуальные резервы кривой ПОСЛЕ сделки по её сумме и токенам (v_sol · v_tok = k до и после; комиссия вне
    резервов — погрешность ~1%). Покупка: (v + s)(k/v − t) = k → t·v² + s·t·v − s·k = 0; продажа: t·v² − s·t·v − s·k = 0."""
    st = sol * tokens
    if is_buy:
        v = (-st + (st * st + 4 * tokens * sol * k) ** 0.5) / (2 * tokens)
        v_after = v + sol
    else:
        v = (st + (st * st + 4 * tokens * sol * k) ** 0.5) / (2 * tokens)
        v_after = v - sol
    v_after = max(v_after, 1e-9)
    return v_after, k / v_after


def to_trade(row: Row) -> Trade:
    """Строка потока → событие сделки основного потока (подпись условная: pd:блок:номер:сделка)."""
    slot, idx, sub, ts, mint, wallet, is_buy, sol, tok, mc, pool = row
    if pool == "pump":
        v_sol, v_tok = curve_reserves(sol, tok, is_buy)
        if mc > 0 and abs(v_sol / v_tok * TOTAL_SUPPLY / mc - 1) > 1e-9:
            # 02.12: parse заменил цену на среднюю (флаг pumpdata_low_price) — резервы под эту цену
            v_sol = (mc * INITIAL_V_SOL * INITIAL_V_TOKENS / TOTAL_SUPPLY) ** 0.5
            v_tok = INITIAL_V_SOL * INITIAL_V_TOKENS / v_sol
        real = max(0.0, v_tok - 279_900_000.0)
    else:
        v_sol, v_tok, real = mc, TOTAL_SUPPLY, None
    return Trade(signature=f"pd:{slot}:{idx}:{sub}", mint=mint, trader=wallet, is_buy=is_buy, sol_amount=sol,
                 token_amount=tok, v_sol=v_sol, v_tokens=v_tok, real_tokens=real, pool=pool, slot=slot, ts=ts,
                 source="pumpdata", received_at=datetime.now(timezone.utc))


class PumpDataStream:
    name = "pumpdata"

    def __init__(self, db: Any, url: str, key: str, min_sol: float = 0.2,
                 on_rows: Callable[[int], None] | None = None, route: Callable[[Row], bool] | None = None,
                 feed: Callable[[Trade], None] | None = None, track: Callable[[str], bool] | None = None,
                 low_price: bool = False):
        self.db, self.url, self.key, self.min_sol = db, url, key, float(min_sol)
        self.low_price = bool(low_price)          # 02.12: флаг pumpdata_low_price — сделки кривой дешевле 20 SOL
        self.on_rows = on_rows
        self.route, self.feed = route, feed          # 27.11: сделки новых монет — в основной поток, пока нет PumpPortal
        self.fed = 0
        self.track = track                           # 27.11: кошелёк отслеживается → его монета «горячая» HOT_S
        self.hot: dict[str, float] = {}              # монета → до какого времени (monotonic) писать все её сделки
        self.hot_rows = 0
        self.queue: deque[Row] = deque()
        self.connected = False
        self.events = self.rows = self.dropped = self.reconnects = 0
        self.last_error = ""

    def stream_url(self) -> str:
        # для основного потока и «горячих» монет нужны все сделки — тогда без фильтра сервера, отбор здесь
        if self.feed is not None or self.track is not None:
            return f"{self.url}?key={self.key}&types=trade"
        return f"{self.url}?key={self.key}&types=trade&min_sol={self.min_sol:g}"

    def take(self, raw: str | bytes) -> None:
        """Одно сообщение потока: в очередь (без ожиданий — отстающего клиента поток отключает)."""
        self.events += 1
        try:
            msg = json.loads(raw)
        except ValueError:
            return
        now = time.monotonic()
        for m in (msg if isinstance(msg, list) else [msg]):
            row = parse(m, self.low_price)
            if row is None:
                if isinstance(m, dict) and (m.get("error") or m.get("type") == "error"):
                    self.last_error = str(m.get("error") or m.get("message") or m)[:200]
                continue
            if self.feed is not None and self.route is not None and self.route(row):
                self.feed(to_trade(row))
                self.fed += 1
            if self.track is not None and row.is_buy and self.track(row.wallet):
                self.hot[row.mint] = now + HOT_S
            if row.sol < self.min_sol:
                if self.hot.get(row.mint, 0.0) < now:
                    continue
                self.hot_rows += 1
            if len(self.queue) >= MAX_QUEUE:
                self.dropped += 1
                continue
            self.queue.append(row)

    async def run(self) -> None:
        backoff = 5.0
        while True:
            try:
                async with websockets.connect(self.stream_url(), ping_interval=20, ping_timeout=20, max_size=2**22,
                                              open_timeout=20) as ws:
                    self.connected, backoff = True, 5.0
                    log.info("pumpdata: подключено (сделки от %g SOL)", self.min_sol)
                    async for raw in ws:
                        self.take(raw)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — обрыв: переподключиться
                self.last_error = f"{type(exc).__name__}: {exc}"[:200].replace(self.key, "…") if self.key else \
                    f"{type(exc).__name__}: {exc}"[:200]
                log.warning("pumpdata: %s", self.last_error)
            self.connected = False
            self.reconnects += 1
            await asyncio.sleep(backoff)
            backoff = min(300.0, backoff * 2)

    async def flush(self) -> int:
        if not self.queue:
            return 0
        rows = [self.queue.popleft() for _ in range(min(len(self.queue), BATCH))]
        await self.db.p.executemany(
            """INSERT INTO market_trades(slot, idx, sub, ts, mint, trader, is_buy, sol_amount, token_amount, mc_sol,
                                         pool)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT (slot, idx, sub) DO NOTHING""", rows)
        self.rows += len(rows)
        if self.on_rows is not None:
            self.on_rows(len(rows))
        return len(rows)

    async def flush_loop(self) -> None:
        while True:
            await asyncio.sleep(1.0)
            if len(self.hot) > 2000:
                now = time.monotonic()
                self.hot = {m: t for m, t in self.hot.items() if t > now}
            try:
                while await self.flush() == BATCH:
                    pass
            except Exception:  # noqa: BLE001 — запись не должна ронять приём
                log.exception("pumpdata: запись")

    def health(self) -> dict[str, Any]:
        return {"connected": self.connected, "events": self.events, "rows": self.rows, "queue": len(self.queue),
                "fed": self.fed, "hot": sum(1 for t in self.hot.values() if t > time.monotonic()),
                "hot_rows": self.hot_rows,
                "dropped": self.dropped, "reconnects": self.reconnects, "min_sol": self.min_sol,
                "last_error": self.last_error}
