"""Долларовые стейблкоины (≈ 1:1 к $) — общий список для всех ботов.

Базовый список согласован владельцем 2026-12-17 (стейблы, которыми котируются пары на Binance / Bybit / OKX /
Bitget / Gate). Новые добавляются кнопкой в volume-боте («похож на стейбл — считать стейблом?») и хранятся
в MongoDB: база volume_tracker (env MONGO_DB_NAME_VOLUME_TRACKER), коллекция stablecoins,
документ {_id: "added", symbols: [...]}. Все боты перечитывают список раз в CACHE_SEC.
"""
import os
import time
from typing import FrozenSet, Iterable, Optional

from utils.logger import setup_logger

logger = setup_logger("stables")

DEFAULT_STABLES = ("USDT", "USDC", "USD1", "U", "FDUSD", "RLUSD", "USDE", "USDG", "USDS", "XUSD", "GUSD", "USD")
PEG_RANGE = (0.98, 1.02)          # курс к USDT, при котором незнакомая монета «похожа на стейбл»
CACHE_SEC = 300
COLLECTION = "stablecoins"
DOC_ID = "added"

_added: FrozenSet[str] = frozenset()
_loaded_at = 0.0
_client = None


def _collection():
    global _client
    uri = os.getenv("MONGO_URI")
    if not uri:
        return None
    if _client is None:
        from pymongo import MongoClient
        _client = MongoClient(uri, serverSelectionTimeoutMS=5000, socketTimeoutMS=5000)
    return _client[os.getenv("MONGO_DB_NAME_VOLUME_TRACKER", "volume_tracker")][COLLECTION]


def _norm(symbols: Iterable[str]) -> FrozenSet[str]:
    return frozenset(str(s).strip().upper() for s in symbols if str(s).strip())


def added() -> FrozenSet[str]:
    """Добавленные кнопкой (из MongoDB, кэш CACHE_SEC). Mongo недоступна — остаётся прошлый список."""
    global _added, _loaded_at
    if time.time() - _loaded_at < CACHE_SEC:
        return _added
    _loaded_at = time.time()
    try:
        col = _collection()
        if col is not None:
            doc = col.find_one({"_id": DOC_ID}) or {}
            _added = _norm(doc.get("symbols") or [])
    except Exception as e:
        logger.warning(f"Список стейблов из MongoDB не прочитан, работаю с прежним: {e}")
    return _added


def all_stables() -> FrozenSet[str]:
    return frozenset(DEFAULT_STABLES) | added()


def is_stable(symbol: Optional[str]) -> bool:
    return bool(symbol) and str(symbol).strip().upper() in all_stables()


def looks_pegged(price: Optional[float]) -> bool:
    return price is not None and PEG_RANGE[0] <= price <= PEG_RANGE[1]


def add_stable(symbol: str) -> bool:
    """Записать новый стейбл в MongoDB (и сразу в кэш). False — не записалось."""
    global _added
    sym = symbol.strip().upper()
    try:
        col = _collection()
        if col is None:
            return False
        col.update_one({"_id": DOC_ID}, {"$addToSet": {"symbols": sym}}, upsert=True)
    except Exception as e:
        logger.error(f"Стейбл {sym} не записан в MongoDB: {e}")
        return False
    _added = _added | {sym}
    return True


def remove_stable(symbol: str) -> bool:
    """Убрать стейбл, добавленный кнопкой (базовые из кода не убираются)."""
    global _added
    sym = symbol.strip().upper()
    try:
        col = _collection()
        if col is None:
            return False
        col.update_one({"_id": DOC_ID}, {"$pull": {"symbols": sym}})
    except Exception as e:
        logger.error(f"Стейбл {sym} не убран из MongoDB: {e}")
        return False
    _added = _added - {sym}
    return True
