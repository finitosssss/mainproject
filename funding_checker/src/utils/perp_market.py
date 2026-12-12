"""Публичные данные USDT-перпов Binance / Bybit / OKX: 5-минутные свечи (рост цены) и история фандинга.

Только публичные эндпоинты, без ключей. Нет перпа или биржа не ответила — пустой список / None.
"""
import logging
from typing import List, Optional, Tuple

from utils.http import SessionManager

logger = logging.getLogger(__name__)

MARKET_EXCHANGES = ["Binance", "Bybit", "OKX"]
Candle = Tuple[int, float, float, float]          # (время открытия, мс; high; low; close)


async def _get(url: str, params: dict):
    session = await SessionManager.get_session()
    async with session.get(url, params=params) as resp:
        if resp.status in (418, 429):
            raise RuntimeError(f"rate limit (HTTP {resp.status})")
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
        return await resp.json(content_type=None)


def _candles(rows, ts=0, high=2, low=3, close=4) -> List[Candle]:
    out = []
    for r in rows or []:
        try:
            out.append((int(float(r[ts])), float(r[high]), float(r[low]), float(r[close])))
        except (TypeError, ValueError, IndexError):
            continue
    return sorted(out)


async def candles_5m(exchange: str, token: str, limit: int = 50) -> List[Candle]:
    """Свечи 5 минут по возрастанию времени; последняя — текущая (close = текущая цена)."""
    if exchange == "Binance":
        data = await _get("https://fapi.binance.com/fapi/v1/klines",
                          {"symbol": f"{token}USDT", "interval": "5m", "limit": limit})
        return _candles(data if isinstance(data, list) else [])
    if exchange == "Bybit":
        data = await _get("https://api.bybit.com/v5/market/kline",
                          {"category": "linear", "symbol": f"{token}USDT", "interval": "5", "limit": limit})
        return _candles(((data or {}).get("result") or {}).get("list"))
    if exchange == "OKX":
        data = await _get("https://www.okx.com/api/v5/market/candles",
                          {"instId": f"{token}-USDT-SWAP", "bar": "5m", "limit": limit})
        return _candles((data or {}).get("data"))
    return []


async def funding_history(exchange: str, token: str, hours: float) -> Optional[List[Tuple[int, float]]]:
    """Расчёты фандинга за последние hours часов (отсчёт от последнего расчёта — не зависит от часов машины):
    [(время, % за расчёт)]. None — биржа не поддерживается или не ответила."""
    try:
        if exchange == "Binance":
            data = await _get("https://fapi.binance.com/fapi/v1/fundingRate",
                              {"symbol": f"{token}USDT", "limit": 50})
            rows = [(int(r["fundingTime"]), float(r["fundingRate"]) * 100) for r in data or []]
        elif exchange == "Bybit":
            data = await _get("https://api.bybit.com/v5/market/funding/history",
                              {"category": "linear", "symbol": f"{token}USDT", "limit": 50})
            rows = [(int(r["fundingRateTimestamp"]), float(r["fundingRate"]) * 100)
                    for r in ((data or {}).get("result") or {}).get("list") or []]
        elif exchange == "OKX":
            data = await _get("https://www.okx.com/api/v5/public/funding-rate-history",
                              {"instId": f"{token}-USDT-SWAP", "limit": 50})
            rows = [(int(r["fundingTime"]), float(r.get("realizedRate") or r["fundingRate"]) * 100)
                    for r in (data or {}).get("data") or []]
        else:
            return None
    except Exception as e:
        logger.warning(f"{exchange} {token}: история фандинга не получена: {e}")
        return None
    rows.sort()
    if not rows:
        return []
    edge = rows[-1][0] - hours * 3600 * 1000
    return [r for r in rows if r[0] > edge]


def rise_pct(candles: List[Candle], minutes: int) -> Optional[float]:
    """Рост текущей цены от минимума за последние minutes минут, % (окно — от последней свечи)."""
    if not candles:
        return None
    window = [c for c in candles if c[0] > candles[-1][0] - minutes * 60000]
    if not window:
        return None
    low = min(c[2] for c in window)
    return (candles[-1][3] / low - 1) * 100 if low > 0 else None
