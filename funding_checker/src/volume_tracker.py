import asyncio
import os
import json
import time
import statistics
from datetime import datetime
from pymongo import MongoClient
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple, Set, Any
from dotenv import load_dotenv

from utils.logger import setup_logger
from utils.http import SessionManager
from utils.exchanges import get_exchange_api, ExchangeAPI
from utils.telegram import TelegramManager
from utils import pairs, stables

# Load variables from .env file
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("MONGO_DB_NAME_VOLUME_TRACKER", "volume_tracker")
COLLECTION_NAME = os.getenv("MONGO_COLLECTION_NAME_VOLUME_TRACKER", "volume_tracker_collection")
TOKENS_COLLECTION = "volume_tracker_tokens"   # по документу на пару (_id = "BTCUSDT"), пишет бот
SETTINGS_ID = "settings"                      # общий документ настроек в COLLECTION_NAME

DEFAULT_SETTINGS = {
    "global_tracking": True,
    "anomaly_cooldown_min": 5,        # «аномальный объём» по паре на бирже — не чаще раза в N минут (1 = каждую минуту)
    "max_symbols_per_exchange": 30,   # сколько пар на бирже проверяется за проход
}
_SETTINGS: Dict[str, Any] = dict(DEFAULT_SETTINGS)

# Telegram bot configuration
TOKEN = os.getenv("VOLUME_TRACKER_TOKEN")
CHAT_IDS = [cid.strip() for cid in os.getenv("VOLUME_TRACKER_CHAT_IDS", "").split(",") if cid.strip()]
bot = TelegramManager.get_bot(TOKEN) if TOKEN else None

# Logging configuration
logger = setup_logger("volume_tracker")

# Cache configuration
CONFIG_CACHE_TTL = 60

@dataclass
class CacheEntry:
    data: Any
    timestamp: float
    ttl: float
    
    def is_expired(self) -> bool:
        return time.time() - self.timestamp > self.ttl

_api_cache: Dict[str, CacheEntry] = {}
_config_cache: Dict[str, CacheEntry] = {}
_active_monitors: Dict[str, asyncio.Task] = {}

def get_cached_data(cache_key: str, cache_dict: Dict[str, CacheEntry]) -> Optional[Any]:
    if cache_key in cache_dict:
        entry = cache_dict[cache_key]
        if not entry.is_expired(): return entry.data
        else: del cache_dict[cache_key]
    return None

def set_cache_data(cache_key: str, data: Any, ttl: float, cache_dict: Dict[str, CacheEntry]):
    cache_dict[cache_key] = CacheEntry(data=data, timestamp=time.time(), ttl=ttl)

# Один клиент на весь процесс (pymongo потокобезопасен и держит пул соединений).
# Таймауты 5 с — чтобы недоступная Mongo не подвешивала бота на 30 с по умолчанию.
_mongo_client: Optional[MongoClient] = None
_config_lock = asyncio.Lock()

def _get_mongo_client() -> MongoClient:
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, socketTimeoutMS=5000)
    return _mongo_client

async def get_all_exchanges_config_from_mongo() -> List[Dict]:
    cached = get_cached_data("all_exchange_configs", _config_cache)
    if cached is not None:
        return cached

    # Lock: если кэш истёк, в Mongo идёт один запрос, остальные мониторы ждут его результат
    async with _config_lock:
        cached = get_cached_data("all_exchange_configs", _config_cache)
        if cached is not None:
            return cached
        # Синхронный pymongo — в отдельном потоке, чтобы не блокировать event loop
        # (иначе на время запроса замирают все боты процесса, включая telegram_tracker)
        results = await asyncio.to_thread(_fetch_exchanges_config_from_mongo)
        if results is not None:
            set_cache_data("all_exchange_configs", results, CONFIG_CACHE_TTL, _config_cache)
            return results
        return []

def parse_settings(doc: Optional[Dict]) -> Dict[str, Any]:
    doc = doc or {}
    out = dict(DEFAULT_SETTINGS)
    out["global_tracking"] = doc.get("global_tracking", True) is not False
    for key in ("anomaly_cooldown_min", "max_symbols_per_exchange"):
        try:
            value = int(doc.get(key, DEFAULT_SETTINGS[key]))
            if value >= 1:
                out[key] = value
        except (TypeError, ValueError):
            logger.warning(f"Некорректное значение {key}={doc.get(key)!r} в настройках — беру {DEFAULT_SETTINGS[key]}")
    return out

def legacy_token_config(pair: str, doc: Dict) -> Dict:
    """Документ токена из volume_tracker_tokens → словарь в прежнем формате, который читают проверки ниже."""
    volume = doc.get("volume") or {}
    green = doc.get("green") or {}
    quiet = doc.get("quiet") or {}
    token = {
        "symbol": pair,
        "enabled": True,
        "volume_enabled": bool(volume.get("enabled")),
        "minute_volume": float(volume.get("min_usd") or 0),
        "volatility": float(volume.get("max_volatility") or 0),
    }
    for ex, sym in (doc.get("symbols") or {}).items():
        if sym:
            token[f"{ex.lower()}_symbol"] = sym
    count = int(green.get("count") or 0)
    if green.get("enabled") and count > 0:
        token["green_candles"] = {"count": count,
                                  "volatility_thresholds": [float(green.get("max_volatility") or 0)] * count}
    if quiet.get("enabled") and quiet.get("max_volatility"):
        token["volty_handels"] = float(quiet["max_volatility"])
    return token

MARKETS = ("spot", "futures")       # спот / бессрочные фьючерсы (perpetual) с той же котировкой, что у пары

def market_category(market: str) -> str:
    """Категория для адаптеров бирж: spot или linear (бессрочные USDT/USDC-контракты)."""
    return "spot" if market != "futures" else "linear"

def market_tag(exchange: str, market: str) -> str:
    return f"{exchange.upper()} · {'ФЬЮЧ' if market == 'futures' else 'СПОТ'}"

def normalize_key(raw) -> str:
    """_id документа пары → ключ «ПАРА:рынок»: пара заглавными, рынок строчными (BTCUSDT:spot).
    Раньше переводился в верхний регистр весь ключ — получалось BTCUSDT:SPOT, и бот не узнавал свои пары."""
    s = str(raw).strip()
    if ":" not in s:
        return s.upper()                 # старый формат без рынка
    pair, market = s.split(":", 1)
    return f"{pair.upper()}:{market.lower()}"

def build_exchange_configs(tokens: Dict[str, Dict]) -> List[Dict]:
    """Токены → список «биржа + рынок + токены» (формат, с которым работают мониторы). Пауза — пропуск.
    Ключ токена — «ПАРА:рынок» (BTCUSDT:spot, BTCUSDT:futures): у спота и фьючерса пары свои пороги."""
    exchange_tokens: Dict[Tuple[str, str], List[Dict]] = {}
    for key, doc in sorted(tokens.items()):
        if doc.get("paused"):
            continue
        pair = key.split(":")[0]
        market = doc.get("market") or (key.split(":")[1] if ":" in key else "spot")
        cfg = legacy_token_config(pair, doc)
        for ex in doc.get("exchanges") or []:
            exchange_tokens.setdefault((ex.lower().strip(), market), []).append(cfg)
    return [{"exchange": ex, "market": market, "global_tracking": True, "tokens": toks}
            for (ex, market), toks in exchange_tokens.items()]

def _fetch_exchanges_config_from_mongo() -> Optional[List[Dict]]:
    """Читает настройки и токены из Mongo и группирует токены по биржам. None — при ошибке (не кэшируется)."""
    global _SETTINGS
    try:
        db = _get_mongo_client()[DB_NAME]
        _SETTINGS = parse_settings(db[COLLECTION_NAME].find_one({"_id": SETTINGS_ID}))
        if not _SETTINGS["global_tracking"]:
            return []
        tokens = {normalize_key(d.pop("_id")): d for d in db[TOKENS_COLLECTION].find({})}
        for key, d in tokens.items():
            pairs.remember(key.split(":")[0], d.get("base"), d.get("quote"))   # как пару разрезал бот при сохранении
        return build_exchange_configs(tokens)
    except Exception as e:
        logger.error(f"Error fetching configs from Mongo: {e}")
        return None

# Котировки не в долларах: объём таких пар пересчитывается в $ по курсу (utils/pairs.usd_rate).
# Долларовые стейблы — в utils/stables.py (общий список проекта + добавленные кнопкой в MongoDB).
OTHER_QUOTES = ("EUR", "TRY", "BRL", "JPY", "IDR", "BTC", "ETH", "BNB")

def split_pair(symbol: str) -> Optional[Tuple[str, str]]:
    """BTCUSDT → (BTC, USDT). Сначала — справочник бирж (utils/pairs), потом — по окончанию:
    известные стейблы и OTHER_QUOTES, длинные первыми (USDT раньше U). None — котировка не распознана."""
    known = pairs.lookup(symbol)
    if known:
        return known
    for quote in sorted(stables.all_stables() | set(OTHER_QUOTES), key=len, reverse=True):
        if symbol.endswith(quote) and len(symbol) > len(quote):
            return symbol[:-len(quote)], quote
    return None

def format_symbol_for_exchange(symbol: str, exchange: str, market: str = "spot") -> str:
    """Полная пара (BTCUSDT, BTCUSDC) → формат биржи.
    Спот: OKX/BingX — BTC-USDT, Gate — BTC_USDT, Hyperliquid — BTC, остальные — BTCUSDT.
    Бессрочные фьючерсы: OKX — BTC-USDT-SWAP, BingX — BTC-USDT, Gate — BTC_USDT (только USDT), Hyperliquid — BTC
    (только USDC), Bybit/Bitget USDC — BTCPERP, остальные — BTCUSDT. "" — на этой бирже такого контракта нет."""
    if not symbol: return symbol
    exchange = exchange.lower().strip()
    if "-" in symbol or "_" in symbol:
        return symbol            # уже в формате биржи (например, свой тикер для биржи)
    parts = split_pair(symbol)
    if not parts:
        return symbol
    base, quote = parts
    if market == "futures":
        if exchange == "okx":
            return f"{base}-{quote}-SWAP"
        if exchange == "bingx":
            return f"{base}-{quote}"
        if exchange == "gate":
            return f"{base}_{quote}" if quote == "USDT" else ""
        if exchange == "hyperliquid":
            return base if quote == "USDC" else ""
        if exchange in ["bybit", "bitget"] and quote == "USDC":
            return f"{base}PERP"
        return symbol
    if exchange in ["okx", "bingx"]:
        return f"{base}-{quote}"
    if exchange == "gate":
        return f"{base}_{quote}"
    if exchange == "hyperliquid":
        return base
    return symbol

def get_watchlist_for_exchange(exchange_doc: Dict) -> List[str]:
    result = []
    exchange = exchange_doc.get("exchange", "bybit").lower()
    market = exchange_doc.get("market", "spot")
    if "tokens" in exchange_doc:
        tokens = exchange_doc["tokens"]
        for t in tokens:
            if isinstance(t, str):
                symbol = t
                enabled = True
            else:
                symbol = t.get(f"{exchange}_symbol", t.get("symbol"))
                enabled = t.get("enabled", True)
            
            if symbol and enabled:
                # свой тикер для биржи ({биржа}_symbol) — уже в формате биржи, не переформатируем
                own = not isinstance(t, str) and t.get(f"{exchange}_symbol")
                formatted = symbol if own else format_symbol_for_exchange(symbol, exchange, market)
                if formatted:
                    result.append(formatted)
    return result

def get_token_config_for_exchange(exchange_doc: Dict) -> Dict:
    result = {}
    exchange = exchange_doc.get("exchange", "bybit").lower()
    market = exchange_doc.get("market", "spot")

    if "tokens" in exchange_doc:
        for token in exchange_doc["tokens"]:
            if isinstance(token, str):
                continue
            else:
                own_symbol = token.get(f"{exchange}_symbol")
                raw_symbol = own_symbol or token.get("symbol")
                symbol = own_symbol or format_symbol_for_exchange(raw_symbol, exchange, market)
                
                enabled = token.get("enabled", True)
                if symbol and enabled:
                    config = {
                        "minute_volume": token.get("minute_volume", 0),
                        "volatility": token.get("volatility", 0.0),
                        "volume_enabled": token.get("volume_enabled", True),
                        "enabled": enabled,
                        "quote": (split_pair(token.get("symbol") or "") or (None, None))[1],
                    }
                    
                    if "green_candles" in token:
                        config["green_candles"] = token["green_candles"]
                    if "volty_handels" in token:
                        config["volty_handels"] = token["volty_handels"]
                    elif "solo_volatility" in token:
                        config["volty_handels"] = token["solo_volatility"]
                    if "number_of_handles" in token:
                        config["green_candles"] = {
                            "count": token["number_of_handles"],
                            "volatility_thresholds": [config["volatility"]] * token["number_of_handles"]
                        }
                    result[symbol] = config
    return result

# Exchange API implementations are now imported from utils.exchanges

def calculate_candle_volatility(candle, api: ExchangeAPI):
    ts, o, h, l, c, _ = api.parse_kline(candle)
    if l is not None and h is not None and l > 0:
        return (h - l) / l
    return 0.0

def analyze_green_candles_with_volatility(api: ExchangeAPI, candles, required_count, volatility_thresholds):
    if len(candles) < required_count + 1: return False, []
    if len(volatility_thresholds) != required_count: return False, []
    parsed_candles = []
    for c in candles:
        parsed = api.parse_kline(c)
        if parsed[0] is not None:
            parsed_candles.append((c, parsed))
    sorted_candles = sorted(parsed_candles, key=lambda x: x[1][0], reverse=True)
    consecutive_green = 0
    candle_details = []
    volatility_conditions_met = True
    for i in range(1, min(required_count + 1, len(sorted_candles))):
        raw_c, parsed = sorted_candles[i]
        threshold_index = i - 1
        ts, o, h, l, c, _ = parsed
        if o is None or c is None:
            volatility_conditions_met = False
            break
        is_green = c > o
        vol = calculate_candle_volatility(raw_c, api)
        vol_threshold = volatility_thresholds[threshold_index]
        vol_ok = vol <= vol_threshold
        candle_details.append({
            "time": ts,
            "open": o,
            "close": c,
            "is_green": is_green,
            "volatility": vol,
            "volatility_threshold": vol_threshold,
            "volatility_ok": vol_ok
        })
        if is_green and vol_ok: consecutive_green += 1
        else:
            volatility_conditions_met = False
            break
    pattern_found = consecutive_green >= required_count and volatility_conditions_met
    return pattern_found, candle_details

def _klines_limit_for(config: Optional[Dict]) -> int:
    """Сколько минутных свечей нужно символу, чтобы хватило всем проверкам за цикл:
    основной и solo_volatility — 5, green_candles — count + 3."""
    limit = 5
    green = (config or {}).get("green_candles")
    if isinstance(green, dict):
        count = green.get("count", 0)
        if isinstance(count, (int, float)) and count + 3 > limit:
            limit = int(count) + 3
    return limit

class CycleKlines:
    """Минутные свечи на один проход цикла: каждый символ запрашивается у биржи один раз,
    сразу с запасом под все проверки. Лишние старые свечи проверки не используют —
    все они сортируют свечи по времени или ищут нужную по timestamp."""

    def __init__(self, api: ExchangeAPI, session, symbols_config: Dict, market: str = "spot"):
        self.api = api
        self.session = session
        self.symbols_config = symbols_config
        self.market = market
        self.tag = market_tag(api.exchange_name, market)      # «BYBIT · ФЬЮЧ» — в алертах и логах
        self._data: Dict[str, List[Any]] = {}

    async def get(self, symbol: str) -> List[Any]:
        if symbol not in self._data:
            limit = _klines_limit_for(self.symbols_config.get(symbol))
            self._data[symbol] = await self.api.fetch_klines(self.session, symbol, "1", limit, market_category(self.market))
        return self._data[symbol]

async def check_green_candles_for_symbols(api: ExchangeAPI, symbols_config, klines: CycleKlines):
    for symbol, config in symbols_config.items():
        if not config.get("enabled", True) or 'green_candles' not in config: continue
        green_config = config['green_candles']
        required_count = green_config.get('count', 0)
        volatility_thresholds = green_config.get('volatility_thresholds', [])
        if required_count <= 0 or not volatility_thresholds: continue
        try:
            candles = await klines.get(symbol)
            if not candles: continue
            pattern_found, candle_details = analyze_green_candles_with_volatility(api, candles, required_count, volatility_thresholds)
            if pattern_found:
                msg = f"🟢 [{klines.tag}] {symbol}: Обнаружено {required_count} подряд зеленых свечей с подходящей волатильностью!\n\n"
                for i, detail in enumerate(candle_details):
                    msg += f"Свеча {i+1}: волатильность {detail['volatility']:.3%} (≤{detail['volatility_threshold']:.3%})\n"
                cache_key = f"{api.exchange_name}_{klines.market}_green_vol_{symbol}_{required_count}"
                if get_cached_data(cache_key, _api_cache) is None:
                    await TelegramManager.send_message(TOKEN, CHAT_IDS, msg, use_markdown=False)
                    set_cache_data(cache_key, True, 300, _api_cache)
        except Exception as e:
            logger.warning(f"[{klines.tag}] green_candles check failed for {symbol}: {e}")

async def check_solo_volatility_for_symbols(api: ExchangeAPI, symbols_config, klines: CycleKlines):
    for symbol, config in symbols_config.items():
        if not config.get("enabled", True) or 'volty_handels' not in config: continue
        threshold = config['volty_handels']
        if threshold <= 0: continue
        try:
            candles = await klines.get(symbol)
            if not candles or len(candles) < 4: continue
            parsed_candles = []
            for c in candles:
                parsed = api.parse_kline(c)
                if parsed[0] is not None:
                    parsed_candles.append((c, parsed))
            sorted_candles = sorted(parsed_candles, key=lambda x: x[1][0], reverse=True)
            c1_raw, p1 = sorted_candles[1]
            c2_raw, p2 = sorted_candles[2]
            c3_raw, p3 = sorted_candles[3]
            v1 = calculate_candle_volatility(c1_raw, api)
            v2 = calculate_candle_volatility(c2_raw, api)
            v3 = calculate_candle_volatility(c3_raw, api)
            if v1 == 0.0 or v2 == 0.0 or v3 == 0.0: continue
            if v1 <= threshold and v2 <= threshold and v3 <= threshold:
                import datetime
                t1 = datetime.datetime.fromtimestamp(p1[0] / 1000).strftime('%H:%M')
                t2 = datetime.datetime.fromtimestamp(p2[0] / 1000).strftime('%H:%M')
                t3 = datetime.datetime.fromtimestamp(p3[0] / 1000).strftime('%H:%M')
                msg = (f"📉 [{klines.tag}] {symbol}: Низкая волатильность на 3 свечах!\n\n"
                       f"Свеча 1 ({t1}): {v1:.3%}\n"
                       f"Свеча 2 ({t2}): {v2:.3%}\n"
                       f"Свеча 3 ({t3}): {v3:.3%}\n"
                       f"Порог: ≤{threshold:.3%}")
                cache_key = f"{api.exchange_name}_{klines.market}_solo_vol_{symbol}_{p1[0]}_{p2[0]}_{p3[0]}"
                if get_cached_data(cache_key, _api_cache) is None:
                    await TelegramManager.send_message(TOKEN, CHAT_IDS, msg, use_markdown=False)
                    set_cache_data(cache_key, True, 120, _api_cache)
        except Exception as e:
            logger.warning(f"[{klines.tag}] solo_volatility check failed for {symbol}: {e}")

async def check_volume_rest_for_exchange(exchange_doc: Dict):
    exchange_name = exchange_doc.get("exchange", "bybit")
    market = exchange_doc.get("market", "spot")
    tag = market_tag(exchange_name, market)
    try:
        api = get_exchange_api(exchange_name)
    except ValueError as e:
        logger.warning(f"[{exchange_name.upper()}] биржа не поддерживается, мониторинг не запущен: {e}")
        return
    heartbeat_counter = 0
    while True:
        try:
            all_configs = await get_all_exchanges_config_from_mongo()
            current_doc = next((d for d in all_configs if d.get("exchange", "bybit") == exchange_name
                                and d.get("market", "spot") == market), exchange_doc)
            watchlist = get_watchlist_for_exchange(current_doc)
            token_config = get_token_config_for_exchange(current_doc)
            logger.info(f"[{tag}] Watchlist: {watchlist}")
            if not watchlist:
                await asyncio.sleep(60)
                continue
                
            session = await SessionManager.get_session()
            
            srv_time = await api.get_server_time(session)
            min_start = (int(srv_time) // 60 - 1) * 60
            min_start_ms = min_start * 1000
            min_end_ms = (min_start + 59) * 1000
            
            avail_cache_key = f"{api.exchange_name}_avail_symbols"
            # Список спот-пар биржи для фьючерсов не подходит — там пару при добавлении проверил бот (по свечам)
            avail_symbols = set(watchlist) if market == "futures" else get_cached_data(avail_cache_key, _api_cache)
            if avail_symbols is None:
                avail_symbols = await api.get_available_symbols(session)
                if avail_symbols: 
                    set_cache_data(avail_cache_key, avail_symbols, 300, _api_cache)
                else: 
                    logger.warning(f"[{api.exchange_name.upper()}] get_available_symbols returned empty. Falling back to watchlist.")
                    avail_symbols = set(watchlist)
            
            filtered = [s for s in watchlist if s in avail_symbols][:_SETTINGS["max_symbols_per_exchange"]]
            if not filtered:
                logger.warning(f"[{api.exchange_name.upper()}] No symbols from watchlist found in available symbols.")
                await asyncio.sleep(60)
                continue

            klines = CycleKlines(api, session, token_config, market)
            await check_green_candles_for_symbols(api, token_config, klines)
            await check_solo_volatility_for_symbols(api, token_config, klines)
            
            for symbol in filtered:
                try:
                    cfg = token_config.get(symbol)
                    if not cfg: continue
                    
                    candles = await klines.get(symbol)
                    if not candles: continue
                    
                    volatility = None
                    min_vol = 0.0
                    candle_found = False
                    
                    cand_ts = []
                    for c in candles:
                        ts, o, h, l, cl, v = api.parse_kline(c)
                        if ts is not None: cand_ts.append(ts)
                        if ts is not None and min_start_ms - 30000 <= ts <= min_start_ms + 30000:
                            candle_found = True
                            if l and h and l > 0: 
                                volatility = (h - l) / l
                            if v is not None and cl is not None:
                                min_vol = v * cl          # в валюте котировки; не доллар — пересчёт ниже
                            break
                    
                    logger.debug(f"[{api.exchange_name.upper()}] {symbol} candle TS found: {cand_ts}")
                    if not candle_found:
                        logger.warning(f"[{api.exchange_name.upper()}] {symbol}: No candle found for target minute {time.strftime('%Y-%m-%d %H:%M', time.gmtime(min_start))}")
                        continue
  
                    if not cfg.get("volume_enabled", True):
                        continue
                    quote = cfg.get("quote")
                    if quote and not stables.is_stable(quote):
                        rate = await pairs.usd_rate(quote)
                        if rate is None:
                            logger.warning(f"[{api.exchange_name.upper()}] {symbol}: нет курса {quote} к $, объём не проверен")
                            continue
                        min_vol *= rate
                    if (min_vol > cfg["minute_volume"]) and (volatility is not None and volatility <= cfg["volatility"]):
                        # Антиспам: по паре на бирже — не чаще раза в anomaly_cooldown_min минут (1 = каждую минуту)
                        cooldown_key = f"{api.exchange_name}_{market}_anomaly_{symbol}"
                        if get_cached_data(cooldown_key, _api_cache) is not None:
                            logger.info(f"[{api.exchange_name.upper()}] {symbol}: аномалия, но пауза между алертами ещё идёт")
                            continue
                        msg = f"🚨 [{tag}] АНОМАЛЬНАЯ АКТИВНОСТЬ!\n\n"
                        msg += f"{symbol}: объем за минуту {time.strftime('%Y-%m-%d %H:%M', time.gmtime(min_start))} = {min_vol:.2f} $\n"
                        
                        volty_str = f"{volatility:.4%}" if volatility is not None else "N/A"
                        threshold_str = f"{cfg['volatility']:.4%}" if cfg.get('volatility') is not None else "N/A"
                        
                        msg += f"волатильность: {volty_str} [Пороги: объем>{cfg['minute_volume']}$, волат<={threshold_str}]"
                        logger.info(f"MATCH! Sending Telegram alert for {symbol} on {api.exchange_name}")
                        delivered = False
                        for chat_id in CHAT_IDS:
                            try:
                                if bot:
                                    await bot.send_message(chat_id=chat_id, text=msg)
                                    delivered = True
                            except Exception as te:
                                logger.error(f"Telegram error: {te}")
                        if delivered:   # пауза — только после реальной доставки, иначе алерт потеряется
                            set_cache_data(cooldown_key, True, _SETTINGS["anomaly_cooldown_min"] * 60 - 5, _api_cache)
                    else:
                        volty_val = f"{volatility:.4%}" if volatility is not None else "N/A"
                        logger.info(f"[{api.exchange_name.upper()}] {symbol}: Vol={min_vol:.2f}$ (need >{cfg['minute_volume']}$), Volty={volty_val} (need <={cfg['volatility']:.4%})")

                except Exception as e:
                    logger.error(f"Error processing {symbol} on {api.exchange_name}: {e}")
            
            logger.info(f"[HEARTBEAT] [{tag}] Processed {len(filtered)} symbols via REST.")
            
            heartbeat_counter += 1
            if heartbeat_counter % 10 == 0:
                for d in [_api_cache, _config_cache]:
                    exp = [k for k, v in d.items() if v.is_expired()]
                    for k in exp: del d[k]
        except Exception as e:
            logger.error(f'Error in volume_tracker loop: {e}', exc_info=True)
        sleep_time = 65 - (int(time.time()) % 60)
        if sleep_time > 60:
            sleep_time -= 60
        await asyncio.sleep(max(sleep_time, 1))

async def run_all_exchange_monitors():
    logger.info("Starting all exchange monitors manager...")
    while True:
        try:
            # Re-fetch configurations to pick up new exchanges
            all_exchange_configs = await get_all_exchanges_config_from_mongo()
            current_exchanges = set()
            
            if all_exchange_configs:
                for config in all_exchange_configs:
                    exchange_name = config.get("exchange", "bybit").lower().strip()
                    monitor_key = f"{exchange_name}:{config.get('market', 'spot')}"     # спот и фьючерсы — разные мониторы
                    current_exchanges.add(monitor_key)

                    # If monitor not active or was crashed/finished, start it
                    if monitor_key not in _active_monitors or _active_monitors[monitor_key].done():
                        logger.info(f"Starting monitor task for {monitor_key.upper()}...")
                        task = asyncio.create_task(check_volume_rest_for_exchange(config))
                        _active_monitors[monitor_key] = task
            else:
                logger.warning("No exchange configurations found in MongoDB.")
                
            # Cleanup: Stop monitors for exchanges that are no longer in config
            active_names = list(_active_monitors.keys())
            for name in active_names:
                if name not in current_exchanges:
                    logger.info(f"Stopping monitor task for {name.upper()} (removed from config)...")
                    _active_monitors[name].cancel()
                    del _active_monitors[name]
                    
        except Exception as e:
            logger.error(f"Error in monitor manager: {e}")
            
        await asyncio.sleep(60)

async def run_volume_tracker():
    from volume_bot import run_volume_bot      # здесь, а не наверху: volume_bot импортирует этот модуль
    await asyncio.gather(run_all_exchange_monitors(), run_volume_bot())

if __name__ == "__main__":
    asyncio.run(run_volume_tracker())
