"""Из каких монет состоит пара и сколько стоит её котировка в $.

• Справочник пар — по спискам инструментов Binance / Bybit / OKX (спот и бессрочные), обновляется раз в час.
  Нужен, когда котировка незнакомая (новый стейбл) или по названию пару можно разрезать двумя способами.
• Курс котировки в $ — для пар не к доллару (EUR, TRY, BTC…): объём таких пар пересчитывается в доллары.
Только публичные эндпоинты.
"""
import asyncio
import time
from typing import Dict, Optional, Tuple

from utils.http import SessionManager
from utils.logger import setup_logger
from utils import stables

logger = setup_logger("pairs")

DIRECTORY_TTL = 3600
RATE_TTL = 300

_directory: Dict[str, Tuple[str, str]] = {}      # "BTCUSDG" → ("BTC", "USDG")
_remembered: Dict[str, Tuple[str, str]] = {}     # из сохранённых пар (MongoDB) — знают и до загрузки справочника
_directory_at = 0.0
_directory_lock = asyncio.Lock()
_rates: Dict[str, Tuple[float, Optional[float]]] = {}


async def _get(url: str, params: Optional[dict] = None):
    session = await SessionManager.get_session()
    async with session.get(url, params=params, timeout=30) as r:
        if r.status != 200:
            raise RuntimeError(f"HTTP {r.status} {url}")
        return await r.json(content_type=None)


def _add(out: Dict[str, Tuple[str, str]], base: str, quote: str):
    base, quote = (base or "").upper(), (quote or "").upper()
    if base and quote:
        out.setdefault(base + quote, (base, quote))


async def _binance(out):
    for x in (await _get("https://api.binance.com/api/v3/exchangeInfo", {"symbolStatus": "TRADING"}))["symbols"]:
        _add(out, x["baseAsset"], x["quoteAsset"])
    for x in (await _get("https://fapi.binance.com/fapi/v1/exchangeInfo"))["symbols"]:
        if x.get("status") == "TRADING" and x.get("contractType") == "PERPETUAL":
            _add(out, x["baseAsset"], x["quoteAsset"])


async def _bybit(out):
    for cat in ("spot", "linear"):
        cursor = None
        for _ in range(10):
            p = {"category": cat, "limit": 1000, **({"cursor": cursor} if cursor else {})}
            res = (await _get("https://api.bybit.com/v5/market/instruments-info", p))["result"]
            for x in res["list"]:
                if x.get("status") == "Trading":
                    _add(out, x["baseCoin"], x["quoteCoin"])
            cursor = res.get("nextPageCursor")
            if not cursor:
                break
            await asyncio.sleep(0.2)


async def _okx(out):
    for kind in ("SPOT", "SWAP"):
        for x in (await _get("https://www.okx.com/api/v5/public/instruments", {"instType": kind}))["data"]:
            if x.get("state") == "live":
                parts = x["instId"].split("-")      # BTC-USDT / BTC-USDT-SWAP
                if len(parts) >= 2:
                    _add(out, parts[0], parts[1])


async def refresh(force: bool = False) -> None:
    """Обновить справочник, если устарел. Ошибка одной биржи не мешает остальным."""
    global _directory, _directory_at
    if not force and _directory and time.time() - _directory_at < DIRECTORY_TTL:
        return
    async with _directory_lock:
        if not force and _directory and time.time() - _directory_at < DIRECTORY_TTL:
            return
        out: Dict[str, Tuple[str, str]] = {}
        results = await asyncio.gather(_binance(out), _bybit(out), _okx(out), return_exceptions=True)
        for name, r in zip(("Binance", "Bybit", "OKX"), results):
            if isinstance(r, Exception):
                logger.warning(f"Справочник пар {name} не загружен: {r}")
        if out:
            _directory, _directory_at = out, time.time()
        elif not _directory:
            _directory_at = time.time() - DIRECTORY_TTL + 300     # всё упало — повторим через 5 минут


def remember(pair: str, base: str, quote: str) -> None:
    if pair and base and quote:
        _remembered[pair.upper()] = (base.upper(), quote.upper())


def lookup(pair: str) -> Optional[Tuple[str, str]]:
    p = (pair or "").upper()
    return _remembered.get(p) or _directory.get(p)


async def resolve(pair: str) -> Optional[Tuple[str, str]]:
    """(база, котировка) по справочнику бирж; None — такой пары нет ни на Binance, ни на Bybit, ни на OKX."""
    try:
        await refresh()
    except Exception as e:
        logger.warning(f"Справочник пар не обновлён: {e}")
    return lookup(pair)


async def _price_in_usdt(coin: str) -> Optional[float]:
    """Цена монеты в USDT по публичным тикерам (Binance → OKX → Bybit), с обратной парой USDT/монета."""
    c = coin.upper()
    tries = [
        ("https://api.binance.com/api/v3/ticker/price", {"symbol": f"{c}USDT"}, lambda d: float(d["price"])),
        ("https://api.binance.com/api/v3/ticker/price", {"symbol": f"USDT{c}"}, lambda d: 1 / float(d["price"])),
        ("https://www.okx.com/api/v5/market/ticker", {"instId": f"{c}-USDT"}, lambda d: float(d["data"][0]["last"])),
        ("https://api.bybit.com/v5/market/tickers", {"category": "spot", "symbol": f"{c}USDT"},
         lambda d: float(d["result"]["list"][0]["lastPrice"])),
    ]
    for url, params, pick in tries:
        try:
            price = pick(await _get(url, params))
            if price > 0:
                return price
        except Exception:
            continue
    return None


async def quote_price(coin: str) -> Optional[float]:
    """Курс монеты к USDT (кэш RATE_TTL). Нужен, чтобы узнать новый стейбл по курсу ≈ 1."""
    c = coin.upper()
    if c == "USDT":
        return 1.0
    cached = _rates.get(c)
    if cached and time.time() - cached[0] < RATE_TTL:
        return cached[1]
    price = await _price_in_usdt(c)
    _rates[c] = (time.time(), price)
    return price


async def usd_rate(quote: Optional[str]) -> Optional[float]:
    """Во сколько $ обходится 1 единица котировки: стейбл — 1, остальное — по курсу к USDT. None — курса нет."""
    if not quote or stables.is_stable(quote):
        return 1.0
    return await quote_price(quote)
