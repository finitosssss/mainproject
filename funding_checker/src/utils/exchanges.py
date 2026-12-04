import aiohttp
import time
import logging
from typing import List, Optional, Tuple, Set, Any

logger = logging.getLogger(__name__)

_FUNDING_INFO_CACHE: dict = {}   # url -> (время загрузки, {symbol: часы})


async def _funding_info_hours(session, url: str, symbol: str, default: float = 8.0) -> Optional[float]:
    """Binance/Asterdex: /fundingInfo перечисляет только символы с нестандартным интервалом. Кэш — 1 час."""
    cached = _FUNDING_INFO_CACHE.get(url)
    if not cached or time.time() - cached[0] > 3600:
        try:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json(content_type=None)
            cached = (time.time(), {x["symbol"]: float(x["fundingIntervalHours"]) for x in data if x.get("fundingIntervalHours")})
            _FUNDING_INFO_CACHE[url] = cached
        except Exception:
            return None
    return cached[1].get(symbol, default)


class ExchangeAPI:
    """Base class for all exchange API implementations."""
    def __init__(self, exchange_name: str):
        self.exchange_name = exchange_name

    async def get_available_symbols(self, session: aiohttp.ClientSession, category: str = "spot") -> Set[str]:
        raise NotImplementedError

    async def fetch_recent_trades(self, session: aiohttp.ClientSession, symbol: str, limit: int) -> List[Any]:
        raise NotImplementedError

    async def fetch_klines(self, session: aiohttp.ClientSession, symbol: str, interval: str, limit: int, category: str = "spot") -> List[Any]:
        raise NotImplementedError

    def parse_kline(self, kline: Any) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[float], Optional[float], Optional[float]]:
        """Returns (timestamp_ms, open, high, low, close, volume)."""
        raise NotImplementedError

    def parse_trade(self, trade: Any) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[str]]:
        """Returns (price, size, timestamp_ms, side)."""
        raise NotImplementedError

    async def get_server_time(self, session: aiohttp.ClientSession) -> float:
        return time.time()

    # New methods for funding rates and futures prices
    async def fetch_funding_rate(self, session: aiohttp.ClientSession, symbol: str) -> Tuple[Optional[float], Optional[int]]:
        """symbol — базовый токен ("BTC"); адаптер сам строит символ USDT-перпетуала биржи.
        Returns (funding_rate_in_percent, next_funding_time_ms)."""
        raise NotImplementedError

    async def fetch_funding_interval_hours(self, session: aiohttp.ClientSession, symbol: str) -> Optional[float]:
        """symbol — базовый токен. Интервал расчёта фандинга USDT-перпетуала в часах (None — неизвестен)."""
        return None

class BybitAPI(ExchangeAPI):
    def __init__(self):
        super().__init__("bybit")

    async def get_available_symbols(self, session, category="spot"):
        url = f"https://api.bybit.com/v5/market/instruments-info?category={category}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return set([item["symbol"] for item in data.get("result", {}).get("list", [])])
        except Exception as e:
            logger.error(f"Error in BybitAPI.get_available_symbols: {e}")
        return set()

    async def fetch_recent_trades(self, session, symbol, limit):
        url = f"https://api.bybit.com/v5/market/recent-trade?category=spot&symbol={symbol}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('result', {}).get('list', [])
        except Exception: pass
        return []

    async def fetch_klines(self, session, symbol, interval, limit, category="spot"):
        url = f"https://api.bybit.com/v5/market/kline?category={category}&symbol={symbol}&interval={interval}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('result', {}).get('list', [])
        except Exception: pass
        return []

    def parse_kline(self, kline):
        try: return float(kline[0]), float(kline[1]), float(kline[2]), float(kline[3]), float(kline[4]), float(kline[5])
        except: return None, None, None, None, None, None

    def parse_trade(self, trade):
        try: return float(trade.get('price', 0)), float(trade.get('size', 0)), float(trade.get('time', 0)), trade.get('side', 'unknown')
        except: return None, None, None, None

    async def get_server_time(self, session):
        url = "https://api.bybit.com/v5/market/time"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return float(data.get("time", time.time() * 1000)) / 1000.0
        except: pass
        return time.time()

    async def fetch_funding_rate(self, session, symbol):
        url = f"https://api.bybit.com/v5/market/tickers?category=linear&symbol={symbol}USDT"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    item = data["result"]["list"][0]
                    rate = float(item["fundingRate"]) * 100
                    next_time = int(item.get("nextFundingTime", 0))
                    return rate, next_time
        except Exception: pass
        return None, None

    async def fetch_funding_interval_hours(self, session, symbol):
        url = f"https://api.bybit.com/v5/market/tickers?category=linear&symbol={symbol}USDT"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    return float(data["result"]["list"][0]["fundingIntervalHour"])
        except Exception: pass
        return None

class BinanceAPI(ExchangeAPI):
    def __init__(self):
        super().__init__("binance")

    async def get_available_symbols(self, session, category="spot"):
        if category == "spot":
            url = "https://api.binance.com/api/v3/exchangeInfo"
        else:
            url = "https://fapi.binance.com/fapi/v1/exchangeInfo"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if category == "spot":
                        return set([item["symbol"] for item in data.get("symbols", []) if item.get("status") == "TRADING" and item.get("isSpotTradingAllowed")])
                    else:
                        return set([item["symbol"] for item in data.get("symbols", []) if item.get("status") == "TRADING"])
        except Exception as e:
            logger.error(f"Error in BinanceAPI.get_available_symbols: {e}")
            return set()
        return set()

    async def fetch_recent_trades(self, session, symbol, limit):
        url = f"https://api.binance.com/api/v3/trades?symbol={symbol}&limit={min(limit, 1000)}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200: return await resp.json()
        except: pass
        return []

    async def fetch_klines(self, session, symbol, interval, limit, category="spot"):
        interval_map = {"1": "1m", "5": "5m", "15": "15m", "30": "30m", "60": "1h", "240": "4h", "D": "1d"}
        bin_interval = interval_map.get(str(interval), "1m")
        if category == "spot":
            url = f"https://api.binance.com/api/v3/klines?symbol={symbol}&interval={bin_interval}&limit={limit}"
        else:
            url = f"https://fapi.binance.com/fapi/v1/klines?symbol={symbol}&interval={bin_interval}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200: return await resp.json()
        except: pass
        return []

    def parse_kline(self, kline):
        try: return float(kline[0]), float(kline[1]), float(kline[2]), float(kline[3]), float(kline[4]), float(kline[5])
        except: return None, None, None, None, None, None

    def parse_trade(self, trade):
        try:
            side = 'Buy' if trade.get('isBuyerMaker', False) else 'Sell'
            return float(trade.get('price', 0)), float(trade.get('qty', 0)), float(trade.get('time', 0)), side
        except: return None, None, None, None

    async def get_server_time(self, session):
        url = "https://api.binance.com/api/v3/time"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return float(data.get("serverTime", time.time() * 1000)) / 1000.0
        except: pass
        return time.time()

    async def fetch_funding_rate(self, session, symbol):
        url = f"https://fapi.binance.com/fapi/v1/premiumIndex?symbol={symbol}USDT"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    rate = float(data["lastFundingRate"]) * 100
                    next_time = int(data.get("nextFundingTime", 0))
                    return rate, next_time
        except Exception: pass
        return None, None

    async def fetch_funding_interval_hours(self, session, symbol):
        # в fundingInfo только символы с нестандартным интервалом, остальные — 8 ч
        return await _funding_info_hours(session, "https://fapi.binance.com/fapi/v1/fundingInfo", f"{symbol}USDT")

class OKXAPI(ExchangeAPI):
    def __init__(self):
        super().__init__("okx")

    async def get_available_symbols(self, session, category="spot"):
        inst_type = "SPOT" if category == "spot" else "SWAP"
        url = f"https://www.okx.com/api/v5/public/instruments?instType={inst_type}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return set([item["instId"] for item in data.get("data", []) if item.get("state") == "live"])
        except Exception as e:
            logger.error(f"Error in OKXAPI.get_available_symbols: {e}")
        return set()

    async def fetch_recent_trades(self, session, symbol, limit):
        url = f"https://www.okx.com/api/v5/market/trades?instId={symbol}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('data', [])
        except: pass
        return []

    async def fetch_klines(self, session, symbol, interval, limit, category="spot"):
        interval_map = {"1": "1m", "5": "5m", "15": "15m", "30": "30m", "60": "1H", "240": "4H", "D": "1D"}
        okx_interval = interval_map.get(str(interval), "1m")
        url = f"https://www.okx.com/api/v5/market/history-candles?instId={symbol}&bar={okx_interval}&limit={limit}"
        # Note: OKX uses same endpoint for spot and swap history
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('data', [])
        except: pass
        return []

    def parse_kline(self, kline):
        try: return float(kline[0]), float(kline[1]), float(kline[2]), float(kline[3]), float(kline[4]), float(kline[5])
        except: return None, None, None, None, None, None

    def parse_trade(self, trade):
        try:
            side = 'Buy' if trade.get('side') == 'buy' else 'Sell'
            return float(trade.get('px', 0)), float(trade.get('sz', 0)), float(trade.get('ts', 0)), side
        except: return None, None, None, None

    async def get_server_time(self, session):
        url = "https://www.okx.com/api/v5/public/time"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    ts = data.get('data', [{}])[0].get('ts', time.time()*1000)
                    return float(ts) / 1000.0
        except: pass
        return time.time()

    async def fetch_funding_rate(self, session, symbol):
        url = f"https://www.okx.com/api/v5/public/funding-rate?instId={symbol}-USDT-SWAP"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    item = data["data"][0]
                    rate = float(item["fundingRate"]) * 100
                    # fundingTime — ближайший расчёт; nextFundingTime — следующий после него (+8 ч)
                    next_time = int(item.get("fundingTime", 0))
                    return rate, next_time
        except Exception: pass
        return None, None

    async def fetch_funding_interval_hours(self, session, symbol):
        url = f"https://www.okx.com/api/v5/public/funding-rate?instId={symbol}-USDT-SWAP"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    item = (await resp.json())["data"][0]
                    return (int(item["nextFundingTime"]) - int(item["fundingTime"])) / 3_600_000
        except Exception: pass
        return None

class BitgetAPI(ExchangeAPI):
    def __init__(self):
        super().__init__("bitget")

    async def get_available_symbols(self, session, category="spot"):
        if category == "spot":
            url = "https://api.bitget.com/api/v2/spot/public/symbols"
        else:
            url = "https://api.bitget.com/api/v2/mix/market/symbols?productType=USDT-FUTURES"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return set([item["symbol"] for item in data.get("data", []) if item.get("status") == "online"])
        except: pass
        return set()

    async def fetch_recent_trades(self, session, symbol, limit):
        url = f"https://api.bitget.com/api/v2/spot/market/fills?symbol={symbol}&limit={min(limit, 500)}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('data', [])
        except: pass
        return []

    async def fetch_klines(self, session, symbol, interval, limit, category="spot"):
        interval_map = {"1": "1min", "5": "5min", "15": "15min", "30": "30min", "60": "1h", "D": "1day", "240": "4h"}
        bitget_interval = interval_map.get(str(interval), "1min")
        if category == "spot":
            url = f"https://api.bitget.com/api/v2/spot/market/candles?symbol={symbol}&granularity={bitget_interval}&limit={limit}"
        else:
            url = f"https://api.bitget.com/api/v2/mix/market/candles?symbol={symbol}&granularity={bitget_interval}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('data', [])
        except: pass
        return []

    def parse_kline(self, kline):
        try: return float(kline[0]), float(kline[1]), float(kline[2]), float(kline[3]), float(kline[4]), float(kline[5])
        except: return None, None, None, None, None, None

    def parse_trade(self, trade):
        try:
            side = 'Buy' if trade.get('side') == 'buy' else 'Sell'
            return float(trade.get('price', 0)), float(trade.get('size', 0)), float(trade.get('ts', 0)), side
        except: return None, None, None, None

    async def get_server_time(self, session):
        url = "https://api.bitget.com/api/v2/public/time"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return float(data.get("data", {}).get("serverTime", time.time() * 1000)) / 1000.0
        except: pass
        return time.time()

    async def fetch_funding_rate(self, session, symbol):
        # V1 API отключён Bitget — используем V2
        base = "https://api.bitget.com/api/v2/mix/market"
        params = f"symbol={symbol}USDT&productType=USDT-FUTURES"
        try:
            async with session.get(f"{base}/ticker?{params}") as resp:
                if resp.status != 200: return None, None
                data = await resp.json()
                if data.get("code") != "00000" or not data.get("data"): return None, None
                rate = float(data["data"][0]["fundingRate"]) * 100
            next_time = 0
            async with session.get(f"{base}/funding-time?{params}") as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if data.get("code") == "00000" and data.get("data"):
                        next_time = int(data["data"][0].get("nextFundingTime", 0))
            return rate, next_time
        except Exception: pass
        return None, None

    async def fetch_funding_interval_hours(self, session, symbol):
        url = f"https://api.bitget.com/api/v2/mix/market/current-fund-rate?symbol={symbol}USDT&productType=USDT-FUTURES"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    return float(data["data"][0]["fundingRateInterval"])
        except Exception: pass
        return None

class BingXAPI(ExchangeAPI):
    def __init__(self):
        super().__init__("bingx")

    async def get_available_symbols(self, session, category="spot"):
        if category == "spot":
            url = "https://open-api.bingx.com/openApi/spot/v1/common/symbols"
        else:
            url = "https://open-api.bingx.com/openApi/swap/v2/quote/allSymbols"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return set([item["symbol"] for item in data.get("data", {}).get("symbols", []) if item.get("status") == 1])
        except: pass
        return set()

    async def fetch_recent_trades(self, session, symbol, limit):
        url = f"https://open-api.bingx.com/openApi/spot/v1/market/trades?symbol={symbol}&limit={min(limit, 100)}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('data', [])
        except: pass
        return []

    async def fetch_klines(self, session, symbol, interval, limit, category="spot"):
        interval_map = {"1": "1m", "5": "5m", "15": "15m", "30": "30m", "60": "1h", "D": "1d", "240": "4h"}
        bingx_interval = interval_map.get(str(interval), "1m")
        if category == "spot":
            url = f"https://open-api.bingx.com/openApi/spot/v2/market/kline?symbol={symbol}&interval={bingx_interval}&limit={limit}"
        else:
            url = f"https://open-api.bingx.com/openApi/swap/v3/quote/klines?symbol={symbol}&interval={bingx_interval}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('data', [])
        except: pass
        return []

    def parse_kline(self, kline):
        try: return float(kline[0]), float(kline[1]), float(kline[2]), float(kline[3]), float(kline[4]), float(kline[5])
        except: return None, None, None, None, None, None

    def parse_trade(self, trade):
        try:
            side = 'Buy' if trade.get('isBuyerMaker') is False else 'Sell'
            return float(trade.get('price', 0)), float(trade.get('qty', 0)), float(trade.get('time', 0)), side
        except: return None, None, None, None

    async def get_server_time(self, session):
        url = "https://open-api.bingx.com/openApi/spot/v1/common/time"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return float(data.get("data", {}).get("serverTime", time.time() * 1000)) / 1000.0
        except: pass
        return time.time()

    async def fetch_funding_rate(self, session, symbol):
        # BingX Swap V2 API
        url = f"https://open-api.bingx.com/openApi/swap/v2/quote/premiumIndex?symbol={symbol}-USDT"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if data.get("code") == 0:
                        item = data["data"]
                        rate = float(item["lastFundingRate"]) * 100
                        next_time = int(item.get("nextFundingTime", 0))
                        return rate, next_time
        except Exception: pass
        return None, None

    async def fetch_funding_interval_hours(self, session, symbol):
        url = f"https://open-api.bingx.com/openApi/swap/v2/quote/premiumIndex?symbol={symbol}-USDT"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    return float(data["data"]["fundingIntervalHours"])
        except Exception: pass
        return None

class GateAPI(ExchangeAPI):
    def __init__(self):
        super().__init__("gate")

    async def get_available_symbols(self, session, category="spot"):
        url = "https://api.gateio.ws/api/v4/spot/currency_pairs"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return set([item["id"] for item in data if item.get("trade_status") == "tradable"])
        except: pass
        return set()

    async def fetch_recent_trades(self, session, symbol, limit):
        url = f"https://api.gateio.ws/api/v4/spot/trades?currency_pair={symbol}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    return await resp.json()
        except: pass
        return []

    async def fetch_klines(self, session, symbol, interval, limit, category="spot"):
        interval_map = {"1": "1m", "5": "5m", "15": "15m", "30": "30m", "60": "1h", "D": "1d", "240": "4h"}
        gate_interval = interval_map.get(str(interval), "1m")
        url = f"https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={symbol}&interval={gate_interval}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    return await resp.json()
        except: pass
        return []

    def parse_kline(self, kline):
        try: # Gate: [ts, объём в котировке (USDT), close, high, low, open, объём в базовой монете, закрыта]
            # volume — в базовой монете, как у остальных бирж (проверки сами умножают на цену)
            return float(kline[0]) * 1000, float(kline[5]), float(kline[3]), float(kline[4]), float(kline[2]), float(kline[6])
        except: return None, None, None, None, None, None

    def parse_trade(self, trade):
        try:
            return float(trade.get('price', 0)), float(trade.get('amount', 0)), float(trade.get('create_time', 0)) * 1000, trade.get('side').capitalize()
        except: return None, None, None, None

    async def fetch_funding_rate(self, session, symbol):
        url = f"https://api.gateio.ws/api/v4/futures/usdt/contracts/{symbol}_USDT"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    rate = float(data.get("funding_rate", 0)) * 100
                    next_time = int(data.get("funding_next_apply", 0)) * 1000
                    return rate, next_time
        except Exception: pass
        return None, None

    async def fetch_funding_interval_hours(self, session, symbol):
        url = f"https://api.gateio.ws/api/v4/futures/usdt/contracts/{symbol}_USDT"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    return float((await resp.json())["funding_interval"]) / 3600
        except Exception: pass
        return None

class HyperliquidAPI(ExchangeAPI):
    def __init__(self):
        super().__init__("hyperliquid")
        self.spot_meta_cache = {}

    async def _get_spot_meta(self, session):
        if not self.spot_meta_cache:
            url = "https://api.hyperliquid.xyz/info"
            payload = {"type": "spotMeta"}
            try:
                async with session.post(url, json=payload) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        for i, token in enumerate(data.get("tokens", [])):
                            name = token.get("name")
                            if name:
                                self.spot_meta_cache[name] = f"@{i}"
            except: pass
        return self.spot_meta_cache

    async def get_available_symbols(self, session, category="spot"):
        meta = await self._get_spot_meta(session)
        return set(meta.keys())

    async def fetch_recent_trades(self, session, symbol, limit):
        meta = await self._get_spot_meta(session)
        coin = meta.get(symbol)
        if not coin: return []
        url = "https://api.hyperliquid.xyz/info"
        payload = {"type": "recentTrades", "coin": coin}
        try:
            async with session.post(url, json=payload) as resp:
                if resp.status == 200: return await resp.json()
        except: pass
        return []

    async def fetch_klines(self, session, symbol, interval, limit, category="spot"):
        meta = await self._get_spot_meta(session)
        coin = meta.get(symbol)
        if not coin: return []
        interval_map = {"1": "1m", "5": "5m", "15": "15m", "30": "30m", "60": "1h", "D": "1d", "240": "4h"}
        hl_interval = interval_map.get(str(interval), "1m")
        url = "https://api.hyperliquid.xyz/info"
        payload = {"type": "candleSnapshot", "req": {"coin": coin, "interval": hl_interval}}
        try:
            async with session.post(url, json=payload) as resp:
                if resp.status == 200: return await resp.json()
        except: pass
        return []

    def parse_kline(self, kline):
        try: # HL: t (open time), T (close time), o, h, l, c, v
            return float(kline.get('t', 0)), float(kline.get('o', 0)), float(kline.get('h', 0)), float(kline.get('l', 0)), float(kline.get('c', 0)), float(kline.get('v', 0))
        except: return None, None, None, None, None, None

    def parse_trade(self, trade):
        try: # HL: px, sz, side (A/B), time, tid
            side = 'Buy' if trade.get('side') == 'B' else 'Sell'
            return float(trade.get('px', 0)), float(trade.get('sz', 0)), float(trade.get('time', 0)), side
        except: return None, None, None, None

    async def fetch_funding_rate(self, session, symbol):
        url = "https://api.hyperliquid.xyz/info"
        payload = {"type": "metaAndAssetCtxs"}
        try:
            async with session.post(url, json=payload) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    # data is [meta, assetCtxs]
                    meta = data[0]
                    asset_ctxs = data[1]
                    for i, m in enumerate(meta.get("universe", [])):
                        if m.get("name") == symbol:
                            ctx = asset_ctxs[i]
                            rate = float(ctx.get("funding", 0)) * 100
                            # Фандинг на Hyperliquid — каждый час ровно в :00; эндпоинт время не отдаёт,
                            # поэтому берём начало следующего часа (а не «сейчас + 1 ч»)
                            next_hour_ms = (int(time.time()) // 3600 + 1) * 3600 * 1000
                            return rate, next_hour_ms
        except Exception: pass
        return None, None

    async def fetch_funding_interval_hours(self, session, symbol):
        return 1.0  # Hyperliquid — фандинг каждый час

class AsterdexAPI(ExchangeAPI):
    def __init__(self):
        super().__init__("asterdex")

    async def get_available_symbols(self, session, category="spot"):
        url = "https://api.asterdex.com/fapi/v1/exchangeInfo"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return set([item["symbol"] for item in data.get("symbols", [])])
        except: pass
        return set()

    async def fetch_recent_trades(self, session, symbol, limit):
        url = f"https://api.asterdex.com/fapi/v1/trades?symbol={symbol}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200: return await resp.json()
        except: pass
        return []

    async def fetch_klines(self, session, symbol, interval, limit, category="spot"):
        interval_map = {"1": "1m", "5": "5m", "15": "15m", "30": "30m", "60": "1h", "D": "1d", "240": "4h"}
        ast_interval = interval_map.get(str(interval), "1m")
        url = f"https://api.asterdex.com/fapi/v1/klines?symbol={symbol}&interval={ast_interval}&limit={limit}"
        try:
            async with session.get(url) as resp:
                if resp.status == 200: return await resp.json()
        except: pass
        return []

    def parse_kline(self, kline):
        try: return float(kline[0]), float(kline[1]), float(kline[2]), float(kline[3]), float(kline[4]), float(kline[5])
        except: return None, None, None, None, None, None

    def parse_trade(self, trade):
        try:
            side = 'Buy' if trade.get('isBuyerMaker', False) is False else 'Sell'
            return float(trade.get('price', 0)), float(trade.get('qty', 0)), float(trade.get('time', 0)), side
        except: return None, None, None, None

    async def fetch_funding_rate(self, session, symbol):
        url = f"https://fapi.asterdex.com/fapi/v1/premiumIndex?symbol={symbol}USDT"
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    rate = float(data.get("lastFundingRate", 0)) * 100
                    next_time = int(data.get("nextFundingTime", 0))
                    return rate, next_time
        except Exception: pass
        return None, None

    async def fetch_funding_interval_hours(self, session, symbol):
        return await _funding_info_hours(session, "https://fapi.asterdex.com/fapi/v1/fundingInfo", f"{symbol}USDT")


def get_exchange_api(name: str) -> ExchangeAPI:
    name = name.lower().strip()
    if name == "bybit": return BybitAPI()
    if name == "binance": return BinanceAPI()
    if name == "okx": return OKXAPI()
    if name == "bitget": return BitgetAPI()
    if name == "bingx": return BingXAPI()
    if name == "gate": return GateAPI()
    if name == "hyperliquid": return HyperliquidAPI()
    if name == "asterdex": return AsterdexAPI()
    # Неизвестная/удалённая биржа — ошибка, а не тихая подмена на Bybit
    raise ValueError(f"Unsupported exchange: {name}")
