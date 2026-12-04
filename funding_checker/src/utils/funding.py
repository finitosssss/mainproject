"""Фандинг USDT-перпетуалов: ставка, время ближайшего расчёта и интервал расчёта (для перевода в годовые)."""
import time
import logging
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from utils.http import SessionManager
from utils.exchanges import get_exchange_api

logger = logging.getLogger(__name__)

PERP_EXCHANGES = ["Binance", "Bybit", "OKX", "Bitget", "BingX", "Gate", "Hyperliquid", "Asterdex"]
INTERVAL_CACHE_SEC = 6 * 3600


@dataclass
class Funding:
    exchange: str
    rate: float                   # % за один расчёт (шорт получает при > 0, платит при < 0)
    next_time: Optional[int]      # мс, ближайший расчёт
    interval_h: float             # интервал расчёта, часов

    @property
    def apr(self) -> float:
        return self.rate * (24 / self.interval_h) * 365


_interval_cache: Dict[Tuple[str, str], Tuple[float, float]] = {}


def canon_exchange(name: str) -> Optional[str]:
    return {e.lower(): e for e in PERP_EXCHANGES}.get(str(name).strip().lower())


async def fetch_funding(exchange: str, token: str) -> Optional[Funding]:
    """None — перпа нет или биржа не ответила."""
    try:
        api = get_exchange_api(exchange)
    except ValueError:
        return None
    session = await SessionManager.get_session()
    rate, next_time = await api.fetch_funding_rate(session, token)
    if rate is None:
        return None
    key = (exchange, token)
    cached = _interval_cache.get(key)
    if not cached or time.time() - cached[1] > INTERVAL_CACHE_SEC:
        hours = await api.fetch_funding_interval_hours(session, token)
        if hours and hours > 0:
            cached = (float(hours), time.time())
            _interval_cache[key] = cached
    if not cached:
        logger.warning(f"{exchange} {token}: интервал фандинга неизвестен — считаю 8 ч")
    return Funding(exchange, rate, next_time or None, cached[0] if cached else 8.0)
