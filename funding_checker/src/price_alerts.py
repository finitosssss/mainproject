"""Ценовые алерты volume-бота: пара + рынок + биржа + цена → одно сообщение, когда цена коснулась уровня.

Решения владельца (2026-12-23): задержка до минуты; срабатывание — касание (тень минутной свечи дошла до уровня);
один раз, потом алерт выключается, «🔁 Поставить снова» включает заново; цена последней сделки (не mark);
биржи — Binance / Bybit / OKX; алерты — в VOLUME_TRACKER_CHAT_IDS; без заметок.

Направление выбирается само при постановке: цена ниже уровня — ждём роста, выше — падения.
MongoDB: база volume_tracker, коллекция volume_tracker_price_alerts, документ на алерт:
{_id, pair, market, exchange, target, direction: up|down, active, armed_at, created_at, triggered_at, hit_price}.
armed_at — начало минутной свечи биржи, в которую алерт поставили (время биржи, а не сервера: часы могут уйти).
Свечи — публичные эндпоинты (включая текущую, ещё не закрытую минуту).
"""
import asyncio
import html
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Awaitable, Callable, Dict, List, Optional, Tuple

from utils.http import SessionManager
from utils.logger import setup_logger
from volume_tracker import DB_NAME, _get_mongo_client, format_symbol_for_exchange

logger = setup_logger("price_alerts")

COLLECTION = "volume_tracker_price_alerts"
CHECK_SEC = 30
EXCHANGES = ("Binance", "Bybit", "OKX")
MARKET_TAG = {"spot": "СПОТ", "futures": "ФЬЮЧ"}
MARKET_NAME = {"spot": "спот", "futures": "фьюч"}


@dataclass
class Candle:
    ts: int          # начало минуты, мс
    high: float
    low: float
    close: float


def fmt_price(x: float) -> str:
    """45 000 · 43 975.5 · 1.2345 · 0.00012345 — без лишних нулей."""
    if x >= 100:
        s = f"{x:,.2f}"
    elif x >= 1:
        s = f"{x:,.4f}"
    else:
        s = f"{x:.8f}"
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s.replace(",", " ")


def parse_target(text: str, current: Optional[float]) -> Optional[float]:
    """«45000», «45 000», «0,1234», «+5%», «-3%» (от текущей цены) → цена; None — не понял."""
    t = text.strip().replace(" ", "").replace(" ", "").replace(",", ".").lstrip("$")
    try:
        if t.endswith("%"):
            if current is None:
                return None
            value = current * (1 + float(t[:-1]) / 100)
        else:
            value = float(t)
    except ValueError:
        return None
    return value if value > 0 else None


# --- свечи и цена -------------------------------------------------------------------------------------------------

async def _get(url: str, params: dict):
    session = await SessionManager.get_session()
    async with session.get(url, params=params, timeout=15) as r:
        if r.status != 200:
            raise RuntimeError(f"HTTP {r.status}")
        return await r.json(content_type=None)


async def recent_candles(exchange: str, pair: str, market: str, limit: int = 3) -> List[Candle]:
    """Последние минутные свечи, по возрастанию времени, вместе с текущей (незакрытой). [] — нет данных."""
    sym = format_symbol_for_exchange(pair, exchange, market)
    if not sym:
        return []
    if exchange == "Binance":
        url = "https://fapi.binance.com/fapi/v1/klines" if market == "futures" else "https://api.binance.com/api/v3/klines"
        rows = await _get(url, {"symbol": sym, "interval": "1m", "limit": limit})
        out = [Candle(int(k[0]), float(k[2]), float(k[3]), float(k[4])) for k in rows]
    elif exchange == "Bybit":
        data = await _get("https://api.bybit.com/v5/market/kline",
                          {"category": "linear" if market == "futures" else "spot", "symbol": sym, "interval": "1",
                           "limit": limit})
        out = [Candle(int(k[0]), float(k[2]), float(k[3]), float(k[4])) for k in (data.get("result") or {}).get("list") or []]
    elif exchange == "OKX":
        data = await _get("https://www.okx.com/api/v5/market/candles", {"instId": sym, "bar": "1m", "limit": limit})
        out = [Candle(int(k[0]), float(k[2]), float(k[3]), float(k[4])) for k in data.get("data") or []]
    else:
        return []
    return sorted(out, key=lambda c: c.ts)


async def current_point(exchange: str, pair: str, market: str) -> Optional[Tuple[float, int]]:
    """(текущая цена, начало текущей минуты по времени биржи) или None."""
    try:
        candles = await recent_candles(exchange, pair, market, 1)
    except Exception:
        return None
    return (candles[-1].close, candles[-1].ts) if candles else None


async def current_price(exchange: str, pair: str, market: str) -> Optional[float]:
    point = await current_point(exchange, pair, market)
    return point[0] if point else None


# --- хранилище ------------------------------------------------------------------------------------------------------

class PriceAlertStore:
    def _col(self):
        return _get_mongo_client()[DB_NAME][COLLECTION]

    async def list_all(self) -> List[dict]:
        return await asyncio.to_thread(lambda: list(self._col().find({}).sort("created_at", 1)))

    async def list_active(self) -> List[dict]:
        return await asyncio.to_thread(lambda: list(self._col().find({"active": True})))

    async def get(self, aid: str) -> Optional[dict]:
        return await asyncio.to_thread(lambda: self._col().find_one({"_id": aid}))

    async def insert(self, doc: dict):
        await asyncio.to_thread(lambda: self._col().insert_one(doc))

    async def update(self, aid: str, changes: dict):
        await asyncio.to_thread(lambda: self._col().update_one({"_id": aid}, {"$set": changes}))

    async def delete(self, aid: str) -> bool:
        return (await asyncio.to_thread(lambda: self._col().delete_one({"_id": aid}))).deleted_count > 0


def new_alert(pair: str, market: str, exchange: str, target: float, current: float, armed_at: int) -> dict:
    return {"_id": uuid.uuid4().hex[:10], "pair": pair, "market": market, "exchange": exchange, "target": target,
            "direction": "up" if target > current else "down", "active": True, "armed_at": armed_at,
            "created_at": datetime.now(timezone.utc), "triggered_at": None, "hit_price": None}


def rearm_changes(doc: dict, current: float, armed_at: int) -> dict:
    return {"direction": "up" if doc["target"] > current else "down", "active": True, "armed_at": armed_at,
            "triggered_at": None, "hit_price": None}


def describe(doc: dict) -> str:
    """«BTCUSDT · спот · Bybit: ↑ 45 000»."""
    arrow = "↑" if doc["direction"] == "up" else "↓"
    return f"<b>{html.escape(doc['pair'])}</b> · {MARKET_NAME.get(doc['market'], doc['market'])} · {doc['exchange']}: {arrow} {fmt_price(doc['target'])}"


def hit(doc: dict, candles: List[Candle]) -> Optional[Tuple[Candle, float]]:
    """Касание уровня после постановки: (свеча, экстремум) или None.
    Свечи до минуты постановки не смотрим; у самой минуты постановки тень могла быть раньше алерта —
    по ней только текущая цена (close); дальше — максимум (вверх) или минимум (вниз)."""
    armed = int(doc.get("armed_at") or 0)
    up = doc["direction"] == "up"
    for c in candles:
        if c.ts < armed:
            continue
        extreme = c.close if c.ts == armed else (c.high if up else c.low)
        if (up and extreme >= doc["target"]) or (not up and extreme <= doc["target"]):
            return c, extreme
    return None


def alert_text(doc: dict, candle: Candle, extreme: float) -> str:
    up = doc["direction"] == "up"
    t = datetime.fromtimestamp(candle.ts / 1000, timezone.utc).strftime("%H:%M UTC")
    return (f"🎯 <b>{html.escape(doc['pair'])}</b> · {doc['exchange'].upper()} · {MARKET_TAG.get(doc['market'], '')} — "
            f"цена дошла до {fmt_price(doc['target'])} {'↑' if up else '↓'}\n"
            f"Сейчас {fmt_price(candle.close)} (минута {t}, {'максимум' if up else 'минимум'} {fmt_price(extreme)})")


def alert_kb(aid: str) -> List[List[Tuple[str, str]]]:
    return [[("🔁 Поставить снова", f"Pr|{aid}"), ("🗑 Удалить", f"Pd|{aid}")]]


# --- проверка -------------------------------------------------------------------------------------------------------

SendFn = Callable[[str, list], Awaitable[bool]]          # (текст, кнопки) → доставлено хоть в один чат


class PriceAlertChecker:
    def __init__(self, store: PriceAlertStore, send: SendFn,
                 candles: Callable[..., Awaitable[List[Candle]]] = recent_candles):
        self.store = store
        self.send = send
        self.candles = candles

    async def check_once(self) -> int:
        """Один проход: свечи по каждой паре «биржа + рынок + пара» один раз. Возвращает число сработавших."""
        alerts = await self.store.list_active()
        groups: Dict[Tuple[str, str, str], List[dict]] = {}
        for a in alerts:
            groups.setdefault((a["exchange"], a["market"], a["pair"]), []).append(a)
        fired = 0
        for (ex, market, pair), docs in groups.items():
            try:
                candles = await self.candles(ex, pair, market, 3)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"[{ex.upper()}] {pair} {market}: свечи для ценовых алертов не получены: {e}")
                continue
            for doc in docs:
                found = hit(doc, candles)
                if not found:
                    continue
                candle, extreme = found
                if await self.send(alert_text(doc, candle, extreme), alert_kb(doc["_id"])):
                    await self.store.update(doc["_id"], {"active": False, "hit_price": extreme,
                                                         "triggered_at": datetime.now(timezone.utc)})
                    fired += 1
                    logger.info(f"Ценовой алерт: {pair} {market} {ex} {doc['direction']} {doc['target']} — сработал")
            await asyncio.sleep(0.2)              # не долбить биржи подряд
        return fired

    async def run(self):
        logger.info("Ценовые алерты: проверка запущена")
        while True:
            try:
                await self.check_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"Ценовые алерты: ошибка прохода: {e}")
            await asyncio.sleep(CHECK_SEC)
