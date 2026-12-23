"""Команды бота volume_tracker: токены (полные пары, например BTCUSDT или BTCUSDC) и все их проверки — кнопками.

После пары бот спрашивает рынок: 📈 спот или 📊 бессрочный фьючерс. Спот и фьючерс одной пары — отдельные записи
со своими порогами (ключ «ПАРА:рынок», например BTCUSDT:futures).
Карточка: основное — 🏦 биржи (только где есть пара на выбранном рынке; можно задать свой тикер для биржи) и
🚨 аномальный объём; отдельные проверки свечей, включаются для каждой пары — 🟢 зелёные свечи и 📉 затишье (3 свечи).
Сохранённые токены лежат в MongoDB (volume_tracker_tokens), проверки в volume_tracker.py перечитывают их раз в минуту.
Алерты по-прежнему уходят в VOLUME_TRACKER_CHAT_IDS; управлять могут только VOLUME_TRACKER_ADMIN_IDS.
"""
import os
import re
import html
import time
import asyncio
import itertools
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Awaitable, Callable, Dict, List, Optional, Set, Tuple

from utils.logger import setup_logger
from utils.http import SessionManager
from utils.exchanges import get_exchange_api
from utils.telegram import _mask
from utils.tg_bot import BotApi, kb, rows, force_reply
from volume_tracker import (TOKEN, DB_NAME, COLLECTION_NAME, TOKENS_COLLECTION, SETTINGS_ID, parse_settings,
                            split_pair, format_symbol_for_exchange, _get_mongo_client, MARKETS, market_category,
                            normalize_key, OTHER_QUOTES, CHAT_IDS as ALERT_CHAT_IDS)
from utils import pairs, stables
import price_alerts as pa

logger = setup_logger("volume_bot")

ADMIN_IDS = {c.strip() for c in os.getenv("VOLUME_TRACKER_ADMIN_IDS", "").split(",") if c.strip()}
EXCHANGES = ["Binance", "Bybit", "OKX", "Bitget", "BingX", "Gate", "Hyperliquid", "Asterdex"]   # порядок = индексы в callback
PICK_EXCHANGES = ["Binance", "Bybit", "OKX"]   # что бот предлагает выбрать (решение владельца 2026-12-12)

PAIR_RE = re.compile(r"[A-Z0-9]{3,20}")
TICKER_RE = re.compile(r"[A-Za-z0-9_\-@]{1,30}")
DRAFT_TTL_SEC = 3600
AWAIT_SEC = 600
AVAIL_CACHE_SEC = 300
CANCEL = ("✖ Отмена", "x")
STALE = "Кнопка устарела — начните заново: /add ПАРА"
MARKET_LABEL = {"spot": "📈 Спот", "futures": "📊 Фьючерс"}
MARKET_SHORT = {"spot": "спот", "futures": "фьюч"}
MARKET_WHAT = {"spot": "спот-пара", "futures": "бессрочный фьючерс"}


def make_key(pair: str, market: str) -> str:
    return f"{pair}:{market}"


def split_key(key: str) -> Optional[Tuple[str, str]]:
    """«BTCUSDT:futures» → (BTCUSDT, futures); None — ключ кривой."""
    parts = key.split(":")
    if len(parts) != 2 or parts[1] not in MARKETS or not PAIR_RE.fullmatch(parts[0]) or not split_pair(parts[0]):
        return None
    return parts[0], parts[1]

USD_CHOICES = [10_000, 25_000, 50_000, 100_000, 250_000, 500_000]
VOL_CHOICES = [0.005, 0.01, 0.02, 0.03, 0.04, 0.05]                 # волатильность свечи для «объёма»
GREEN_COUNT_CHOICES = [2, 3, 4, 5, 6, 8, 10]
SMALL_VOL_CHOICES = [0.0005, 0.001, 0.002, 0.003, 0.005, 0.01]      # для свечей и затишья
COOLDOWN_CHOICES = [1, 3, 5, 10, 15, 30, 60]
MAX_SYMBOLS_CHOICES = [10, 20, 30, 50]

DEFAULT_CHECKS = {
    "volume": {"enabled": True, "min_usd": 50_000.0, "max_volatility": 0.04},
    "green": {"enabled": False, "count": 5, "max_volatility": 0.001},
    "quiet": {"enabled": False, "max_volatility": 0.003},
}

CMD_ALIASES = {
    "add": "add", "добавить": "add", "добавь": "add",
    "edit": "edit", "изменить": "edit", "измени": "edit",
    "delete": "delete", "del": "delete", "remove": "delete", "rm": "delete", "удалить": "delete", "удали": "delete",
    "list": "list", "список": "list",
    "check": "check", "проверить": "check", "сейчас": "check",
    "settings": "settings", "настройки": "settings",
    "stables": "stables", "стейблы": "stables",
    "price": "price", "цена": "price", "prices": "prices", "цены": "prices", "алерты": "prices",
    "help": "help", "start": "help", "помощь": "help",
}
BOT_COMMANDS = [
    {"command": "price", "description": "Алерт по цене: /price BTCUSDT → рынок → биржа → цена"},
    {"command": "prices", "description": "Ценовые алерты: список, повтор, удаление"},
    {"command": "add", "description": "Следить за парой: /add BTCUSDT"},
    {"command": "edit", "description": "Изменить биржи и проверки пары"},
    {"command": "delete", "description": "Перестать следить за парой"},
    {"command": "list", "description": "Пары, их проверки, пауза"},
    {"command": "check", "description": "Объём и волатильность последней минуты: /check BTCUSDT"},
    {"command": "settings", "description": "Общие настройки бота"},
    {"command": "stables", "description": "Долларовые стейблы (объём 1:1 в $)"},
    {"command": "help", "description": "Справка"},
]
USAGE = (
    "<b>Команды</b>\n"
    "/add ПАРА — следить за парой (полная пара с любой котировкой: <code>BTCUSDT</code>, <code>BTCUSDG</code>, <code>ETHFDUSD</code>), затем выбрать 📈 спот или 📊 фьючерс\n"
    "/edit — изменить биржи и проверки\n"
    "/delete — перестать следить\n"
    "/list — пары, проверки, ⏸ пауза\n"
    "/check ПАРА — объём и волатильность последней минуты на биржах\n"
    "/settings — вкл/выкл бота, пауза между алертами объёма, лимит пар на биржу\n"
    "/stables — долларовые стейблы: объём пар с ними считается 1:1 в $, с остальными котировками — по курсу\n"
    "/price ПАРА — 🎯 алерт, когда цена на бирже дойдёт до уровня (касание, один раз; «🔁» — поставить снова)\n"
    "/prices — ценовые алерты: список, повтор, удаление\n\n"
    "Проверки в карточке пары:\n"
    "🚨 объём за минуту больше $X при волатильности свечи не выше Y%\n"
    "🟢 N зелёных минуток подряд, каждая с волатильностью не выше Z%\n"
    "📉 затишье: 3 закрытые минутки подряд с волатильностью не выше Z%"
)

Screen = Tuple[str, Optional[dict]]


# ---------- форматирование и разбор ввода

def pct(x: float) -> str:
    return f"{x * 100:g}%"


def usd(x: float) -> str:
    return f"${x:,.0f}".replace(",", " ")


def parse_usd(text: str) -> Optional[float]:
    t = text.strip().lower().replace("$", "").replace(" ", "").replace(",", ".")
    mult = 1
    if t.endswith("k") or t.endswith("к"):
        mult, t = 1_000, t[:-1]
    elif t.endswith("m") or t.endswith("м"):
        mult, t = 1_000_000, t[:-1]
    try:
        value = float(t) * mult
    except ValueError:
        return None
    return value if value > 0 else None


def parse_pct(text: str) -> Optional[float]:
    try:
        value = float(text.strip().replace(",", ".").rstrip("%").strip())
    except ValueError:
        return None
    return value / 100 if 0 < value <= 100 else None


def parse_count(text: str) -> Optional[int]:
    try:
        value = int(text.strip())
    except ValueError:
        return None
    return value if 1 <= value <= 30 else None


def checks_line(doc: dict) -> str:
    v, g, q = (doc.get(k) or {} for k in ("volume", "green", "quiet"))
    parts = []
    if v.get("enabled"):
        parts.append(f"🚨 &gt; {usd(v['min_usd'])} · ≤ {pct(v['max_volatility'])}")
    if g.get("enabled"):
        parts.append(f"🟢 {g['count']} свечей ≤ {pct(g['max_volatility'])}")
    if q.get("enabled"):
        parts.append(f"📉 ≤ {pct(q['max_volatility'])}")
    return "   ".join(parts) if parts else "⛔ все проверки выключены"


# ---------- MongoDB

class VolumeStore:
    def _db(self):
        return _get_mongo_client()[DB_NAME]

    async def load_settings(self) -> dict:
        return parse_settings(await asyncio.to_thread(lambda: self._db()[COLLECTION_NAME].find_one({"_id": SETTINGS_ID})))

    async def update_settings(self, changes: dict):
        await asyncio.to_thread(lambda: self._db()[COLLECTION_NAME].update_one(
            {"_id": SETTINGS_ID}, {"$set": changes}, upsert=True))

    async def load_tokens(self) -> Dict[str, dict]:
        docs = await asyncio.to_thread(lambda: list(self._db()[TOKENS_COLLECTION].find({})))
        out = {normalize_key(d.pop("_id")): d for d in docs}
        for key, d in out.items():
            pairs.remember(key.split(":")[0], d.get("base"), d.get("quote"))
        return out

    async def get_token(self, pair: str) -> Optional[dict]:
        return await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].find_one({"_id": pair}))

    async def save_token(self, pair: str, doc: dict):
        doc = {**doc, "updated_at": datetime.now(timezone.utc)}
        await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].replace_one({"_id": pair}, doc, upsert=True))

    async def set_paused(self, pair: str, paused: bool):
        await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].update_one({"_id": pair}, {"$set": {"paused": paused}}))

    async def delete_token(self, pair: str) -> bool:
        res = await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].delete_one({"_id": pair}))
        return res.deleted_count > 0


async def _false() -> bool:
    return False


async def has_candles(exchange: str, symbol: str, market: str = "spot") -> bool:
    """Есть ли пара на бирже на этом рынке — по факту: биржа отдаёт минутные свечи."""
    if not symbol:
        return False
    try:
        session = await SessionManager.get_session()
        return bool(await get_exchange_api(exchange).fetch_klines(session, symbol, "1", 2, market_category(market)))
    except asyncio.CancelledError:
        raise
    except Exception:
        return False


async def last_minute(exchange: str, symbol: str, market: str = "spot") -> Optional[Tuple[float, float, int]]:
    """Последняя закрытая минута: (объём $, волатильность, время мс) или None."""
    try:
        session = await SessionManager.get_session()
        api = get_exchange_api(exchange)
        candles = [api.parse_kline(c) for c in await api.fetch_klines(session, symbol, "1", 3, market_category(market))]
        candles = sorted((c for c in candles if c[0] is not None), key=lambda c: c[0], reverse=True)
        if len(candles) < 2:
            return None
        ts, o, h, l, c, v = candles[1]
        return (v or 0) * (c or 0), ((h - l) / l if l and h else 0.0), int(ts)
    except asyncio.CancelledError:
        raise
    except Exception:
        return None


# ---------- бот

@dataclass
class Draft:
    pair: str
    exchanges: List[str]
    symbols: Dict[str, str] = field(default_factory=dict)       # свой тикер для биржи
    checks: Dict[str, dict] = field(default_factory=lambda: deepcopy(DEFAULT_CHECKS))
    paused: bool = False
    editing: bool = False
    market: str = "spot"

    @property
    def key(self) -> str:
        return make_key(self.pair, self.market)

    @property
    def title(self) -> str:
        return f"<b>{html.escape(self.pair)}</b> · {MARKET_LABEL[self.market]}"

    def symbol_for(self, exchange: str) -> str:
        return self.symbols.get(exchange) or format_symbol_for_exchange(self.pair, exchange, self.market)

    def to_doc(self) -> dict:
        base, quote = split_pair(self.pair) or (None, None)
        return {"market": self.market, "base": base, "quote": quote, "exchanges": list(self.exchanges),
                "symbols": dict(self.symbols), "paused": self.paused, **deepcopy(self.checks)}

    @classmethod
    def from_doc(cls, key: str, doc: dict) -> "Draft":
        pair, market = split_key(key) or (key.split(":")[0], doc.get("market", "spot"))
        checks = deepcopy(DEFAULT_CHECKS)
        for k in checks:
            checks[k].update(doc.get(k) or {})
        return cls(pair, [e for e in doc.get("exchanges") or [] if e in EXCHANGES], dict(doc.get("symbols") or {}),
                   checks, bool(doc.get("paused")), editing=True, market=market)


class VolumeBot:
    def __init__(self, api, store, admins: Set[str], candles_check: Callable[[str, str], Awaitable[bool]] = has_candles,
                 minute_fetch=last_minute, clock: Callable[[], float] = time.time,
                 prices: Optional["pa.PriceAlertStore"] = None, price_fetch=pa.current_price,
                 point_fetch=pa.current_point):
        self.api = api
        self.store = store
        self.admins = {str(a) for a in admins}
        self.candles_check = candles_check
        self.minute_fetch = minute_fetch
        self.clock = clock
        self.drafts: Dict[str, Tuple[Draft, float]] = {}
        self.awaiting: Dict[str, Tuple[tuple, float]] = {}
        self._ids = itertools.count(1)
        self._avail: Dict[str, Tuple[float, List[str]]] = {}
        self.not_stable: Set[str] = set()      # котировки, про которые ответили «не стейбл» (до перезапуска)
        self.prices = prices if prices is not None else pa.PriceAlertStore()
        self.price_fetch = price_fetch
        self.point_fetch = point_fetch        # (цена, минута по времени биржи) — момент постановки алерта
        self.price_drafts: Dict[str, Tuple[dict, float]] = {}

    # --- данные
    async def available(self, pair: str, market: str = "spot") -> List[str]:
        """Биржи, где есть пара на этом рынке (биржа отдаёт свечи)."""
        key = make_key(pair, market)
        cached = self._avail.get(key)
        if cached and self.clock() - cached[0] < AVAIL_CACHE_SEC:
            return list(cached[1])
        symbols = {ex: format_symbol_for_exchange(pair, ex, market) for ex in PICK_EXCHANGES}
        found = await asyncio.gather(*(self.candles_check(ex, symbols[ex], market) if symbols[ex] else _false()
                                       for ex in PICK_EXCHANGES))
        res = [ex for ex, ok in zip(PICK_EXCHANGES, found) if ok]
        self._avail[key] = (self.clock(), res)
        return list(res)

    def _new_id(self, d: Draft) -> str:
        now = self.clock()
        for k in [k for k, (_, ts) in self.drafts.items() if now - ts > DRAFT_TTL_SEC]:
            self.drafts.pop(k)
        did = format(next(self._ids), "x")
        self.drafts[did] = (d, now)
        return did

    def _draft(self, did: str) -> Optional[Draft]:
        item = self.drafts.get(did)
        if not item or self.clock() - item[1] > DRAFT_TTL_SEC:
            return None
        self.drafts[did] = (item[0], self.clock())
        return item[0]

    # --- экраны
    async def card(self, did: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        c = d.checks
        title = f"✏️ {d.title} — изменение" if d.editing else f"➕ {d.title} — проверьте и сохраните"
        ex_list = ", ".join(f"{ex} ({html.escape(d.symbol_for(ex))})" for ex in d.exchanges) or "<b>не выбраны</b>"
        v, g, q = c["volume"], c["green"], c["quiet"]
        vol_s = (f"🚨 Объём &gt; {usd(v['min_usd'])} за минуту при волатильности ≤ {pct(v['max_volatility'])}"
                 if v.get("enabled") else "🚨 Объём — выкл")
        green_s = (f"🟢 Свечи — вкл: {g['count']} зелёных подряд, каждая ≤ {pct(g['max_volatility'])}"
                   if g.get("enabled") else "🟢 Свечи — выкл")
        quiet_s = (f"📉 Затишье — вкл: 3 свечи подряд ≤ {pct(q['max_volatility'])}"
                   if q.get("enabled") else "📉 Затишье — выкл")
        quote = (split_pair(d.pair) or (None, None))[1]
        if quote and not stables.is_stable(quote):
            vol_s += f"\n💱 Котировка {html.escape(quote)} — не доллар: объём пересчитывается в $ по курсу"
        lines = [title, "", "<b>Основное</b>", f"🏦 Биржи: {ex_list}", vol_s,
                 "", "<b>Отдельные проверки</b>", green_s, quiet_s]
        if not any(x.get("enabled") for x in (v, g, q)):
            lines.append("\n⚠️ Все проверки выключены — алертов по этой паре не будет")
        if d.paused:
            lines.append("\n⏸ Пара на паузе — включите в /list")
        sw = lambda x: "вкл ✅" if x.get("enabled") else "выкл ⛔"
        buttons = [[("🏦 Биржи", f"ex|{did}")],
                   [(f"🚨 {sw(v)}", f"ct|{did}|volume"), ("⚙️ Объём", f"v|{did}")],
                   [(f"🟢 {sw(g)}", f"ct|{did}|green"), ("⚙️ Свечи", f"g|{did}")],
                   [(f"📉 {sw(q)}", f"ct|{did}|quiet"), ("⚙️ Затишье", f"q|{did}")],
                   [("✅ Сохранить", f"sv|{did}"), CANCEL] if d.exchanges else [CANCEL]]
        return "\n".join(lines), kb(buttons)

    async def screen_exchanges(self, did: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        avail = await self.available(d.pair, d.market)
        shown = [ex for ex in EXCHANGES if ex in avail or ex in d.exchanges or ex in d.symbols]
        buttons = [(f"{'✅' if ex in d.exchanges else '▫️'} {ex}", f"et|{did}|{EXCHANGES.index(ex)}") for ex in shown]
        text = (f"🏦 {d.title} — на каких биржах следить?\n"
                f"<i>Отметьте нужные. Показаны биржи из {', '.join(PICK_EXCHANGES)}, где есть {MARKET_WHAT[d.market]}. "
                f"Нет нужной (биржа называет пару иначе) — «✏️ Свой тикер».</i>")
        if not shown:
            text += f"\n\n⚠️ Нигде нет: {MARKET_WHAT[d.market]}."
        return text, kb(rows(buttons, 2) + [[("✏️ Свой тикер", f"eo|{did}"), ("Готово ✓", f"c|{did}")]])

    def screen_override(self, did: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        buttons = [(f"{ex}: {d.symbol_for(ex)}", f"eoi|{did}|{EXCHANGES.index(ex)}")
                   for ex in EXCHANGES if ex in PICK_EXCHANGES or ex in d.exchanges or ex in d.symbols]
        reset = [(f"↺ {ex}", f"eor|{did}|{EXCHANGES.index(ex)}") for ex in d.symbols]
        return (f"✏️ {d.title} — свой тикер для биржи\n"
                f"<i>Нужен, если биржа называет пару иначе. Сейчас у кнопок — тикер, который будет запрошен.</i>",
                kb(rows(buttons, 2) + rows(reset, 3) + [[("← Назад", f"ex|{did}")]]))

    def screen_section(self, did: str, sec: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        c = d.checks[sec]
        p = d.title
        toggle = [(("✅ Включено" if c.get("enabled") else "⛔ Выключено") + " — нажмите, чтобы переключить", f"st|{did}|{sec}")]
        back = [("← Назад", f"c|{did}")]
        mark = lambda cur, val: "• " if abs(float(cur) - float(val)) < 1e-12 else ""
        if sec == "volume":
            text = (f"🚨 {p} — аномальный объём\nАлерт, когда объём минутной свечи больше порога, а её волатильность "
                    f"не выше второго порога.\nСейчас: &gt; {usd(c['min_usd'])}, волатильность ≤ {pct(c['max_volatility'])}")
            b1 = [(mark(c["min_usd"], x) + usd(x).replace(" 000", "k"), f"sp|{did}|volume.min_usd|{x}") for x in USD_CHOICES]
            b2 = [(mark(c["max_volatility"], x) + "≤ " + pct(x), f"sp|{did}|volume.max_volatility|{x}") for x in VOL_CHOICES]
            extra = [("✏️ Свой объём", f"in|{did}|volume.min_usd"), ("✏️ Своя волат.", f"in|{did}|volume.max_volatility")]
            return text, kb([toggle] + rows(b1, 3) + rows(b2, 3) + [extra, back])
        if sec == "green":
            text = (f"🟢 {p} — зелёные свечи\nАлерт, когда N закрытых минуток подряд зелёные и у каждой волатильность "
                    f"не выше порога.\nСейчас: {c['count']} свечей, каждая ≤ {pct(c['max_volatility'])}")
            b1 = [(mark(c["count"], x) + f"{x} свечей", f"sp|{did}|green.count|{x}") for x in GREEN_COUNT_CHOICES]
            b2 = [(mark(c["max_volatility"], x) + "≤ " + pct(x), f"sp|{did}|green.max_volatility|{x}") for x in SMALL_VOL_CHOICES]
            extra = [("✏️ Своё N", f"in|{did}|green.count"), ("✏️ Своя волат.", f"in|{did}|green.max_volatility")]
            return text, kb([toggle] + rows(b1, 4) + rows(b2, 3) + [extra, back])
        text = (f"📉 {p} — затишье\nАлерт, когда у 3 закрытых минуток подряд волатильность не выше порога "
                f"(и не нулевая).\nСейчас: ≤ {pct(c['max_volatility'])}")
        b2 = [(mark(c["max_volatility"], x) + "≤ " + pct(x), f"sp|{did}|quiet.max_volatility|{x}") for x in SMALL_VOL_CHOICES]
        return text, kb([toggle] + rows(b2, 3) + [[("✏️ Своя волат.", f"in|{did}|quiet.max_volatility")], back])

    async def market_choice(self, pair: str) -> Screen:
        """Первый шаг /add: какой рынок отслеживать. Перед ним — вопрос, если котировка похожа на новый стейбл."""
        quote = (split_pair(pair) or (None, None))[1]
        if quote and not stables.is_stable(quote) and quote not in OTHER_QUOTES and quote not in self.not_stable:
            price = await pairs.quote_price(quote)
            if stables.looks_pegged(price):
                return (f"🪙 <b>{html.escape(quote)}</b> похож на долларовый стейбл: курс {price:.4f} к USDT.\n"
                        f"Считать его стейблом? Тогда объём пар с ним считается 1:1 в $, и его как стейбл учитывают "
                        f"все боты (Earn без хеджа, Notion). Иначе объём пересчитывается в $ по курсу.",
                        kb([[("✅ Да, это стейбл", f"sb|{pair}|Y"), ("Нет", f"sb|{pair}|N")], [CANCEL]]))
        have = [m for m in MARKETS if await self.store.get_token(make_key(pair, m))]
        note = ("\n<i>Уже отслеживается: " + ", ".join(MARKET_SHORT[m] for m in have) + " — откроется изменение.</i>") if have else ""
        return (f"➕ <b>{html.escape(pair)}</b> — какой рынок отслеживать?{note}\n"
                f"<i>Спот и фьючерс — отдельные записи со своими порогами.</i>",
                kb([[("📈 Спот", f"mk|{pair}|spot"), ("📊 Фьючерс (бессрочный)", f"mk|{pair}|futures")], [CANCEL]]))

    async def start_draft(self, pair: str, market: str = "spot") -> Screen:
        key = make_key(pair, market)
        existing = await self.store.get_token(key)
        if existing:
            return await self.card(self._new_id(Draft.from_doc(key, existing)))
        avail = await self.available(pair, market)
        if not avail:
            return (f"{MARKET_WHAT[market].capitalize()} <b>{html.escape(pair)}</b> нет ни на одной бирже ({', '.join(PICK_EXCHANGES)}).\n"
                    f"Проверьте написание: нужна полная пара, например <code>BTCUSDT</code>.", None)
        return await self.screen_exchanges(self._new_id(Draft(pair, [], market=market)))   # биржи выбирает владелец

    async def save(self, did: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        if not d.exchanges:
            return await self.card(did)
        await self.store.save_token(d.key, d.to_doc())
        self.drafts.pop(did, None)
        doc = d.to_doc()
        none_on = not any((doc.get(k) or {}).get("enabled") for k in ("volume", "green", "quiet"))
        return (f"✅ {d.title} сохранена: {', '.join(d.exchanges)}\n{checks_line(doc)}"
                + ("\n⚠️ Все проверки выключены — алертов по этой паре не будет" if none_on else "")
                + ("\n⏸ на паузе — включите в /list" if d.paused else "")
                + "\n<i>Проверки подхватят изменения в течение минуты.</i>"), None

    async def screen_list(self) -> Screen:
        tokens = await self.store.load_tokens()
        settings = await self.store.load_settings()
        if not tokens:
            return "Пар нет. Добавьте: <code>/add BTCUSDT</code>", None
        blocks, buttons = [], []
        for key in sorted(tokens):
            doc = tokens[key]
            pair, market = split_key(key) or (key, "spot")
            head = f"<b>{html.escape(pair)}</b> · {MARKET_SHORT[market]}" + (" ⏸ на паузе" if doc.get("paused") else "") \
                   + f" · {', '.join(doc.get('exchanges') or []) or 'биржи не выбраны'}"
            blocks.append(f"{head}\n   {checks_line(doc)}")
            buttons.append((f"{pair} · {MARKET_SHORT[market]}", f"pm|{key}"))
        head = "📋 <b>Пары</b>" + ("" if settings["global_tracking"] else "\n⛔️ Бот выключен в /settings")
        return (head + "\n\n" + "\n\n".join(blocks) + "\n\n<i>Нажмите на пару, чтобы изменить, поставить на паузу или удалить.</i>",
                kb(rows(buttons, 3)))

    async def screen_pair_menu(self, key: str) -> Screen:
        doc = await self.store.get_token(key)
        back = [("← К списку", "L")]
        pair, market = split_key(key)
        name = f"<b>{html.escape(pair)}</b> · {MARKET_LABEL[market]}"
        if not doc:
            return f"{name}: нет в списке", kb([back])
        paused = bool(doc.get("paused"))
        text = (name + (" ⏸ на паузе" if paused else "")
                + f"\n{', '.join(doc.get('exchanges') or []) or 'биржи не выбраны'}\n{checks_line(doc)}")
        return text, kb([[("✏️ Изменить", f"ed|{key}"), ("▶️ Включить" if paused else "⏸ Пауза", f"ps|{key}"),
                          ("🗑 Удалить", f"dl|{key}")], back])

    async def screen_check(self, pair: str) -> Screen:
        """Последняя закрытая минута по паре — отдельно спот и фьючерс."""
        lines = [f"📊 <b>{html.escape(pair)}</b> — последняя закрытая минута"]
        tracked_all = True
        any_targets = False
        for market in MARKETS:
            doc = await self.store.get_token(make_key(pair, market))
            if doc:
                d = Draft.from_doc(make_key(pair, market), doc)
                targets = [(ex, d.symbol_for(ex)) for ex in d.exchanges]
            else:
                tracked_all = False
                targets = [(ex, format_symbol_for_exchange(pair, ex, market)) for ex in await self.available(pair, market)]
            lines += ["", f"{MARKET_LABEL[market]}" + (" (отслеживается)" if doc else "")]
            if not targets:
                lines.append(f"   нигде нет: {MARKET_WHAT[market]}")
                continue
            any_targets = True
            results = await asyncio.gather(*(self.minute_fetch(ex, sym, market) for ex, sym in targets))
            rate = await pairs.usd_rate((split_pair(pair) or (None, None))[1])
            for (ex, sym), r in zip(targets, results):
                if r is None:
                    lines.append(f"   {ex} ({html.escape(sym)}): нет данных")
                else:
                    vol, volat, ts = r
                    t = datetime.fromtimestamp(ts / 1000, timezone.utc).strftime("%H:%M UTC")
                    vol_s = usd(vol * rate) if rate else "нет курса котировки к $"
                    lines.append(f"   {ex} ({html.escape(sym)}), {t}: объём {vol_s} · волатильность {volat * 100:.3f}%")
            if doc:
                lines.append(f"   Пороги: {checks_line(doc)}")
        if not any_targets:
            return f"<b>{html.escape(pair)}</b> нет ни на споте, ни на фьючерсах ни одной биржи", None
        return "\n".join(lines), None if tracked_all else kb([[(f"➕ Следить за {pair}", f"ad|{pair}")]])

    # --- 🎯 ценовые алерты
    def price_market(self, pair: str) -> Screen:
        p = html.escape(pair)
        return (f"🎯 <b>{p}</b> — алерт по цене. Какой рынок?",
                kb([[("📈 Спот", f"Pm|{pair}|spot"), ("📊 Фьючерс", f"Pm|{pair}|futures")], [CANCEL]]))

    async def price_exchanges(self, pair: str, market: str) -> Screen:
        avail = await self.available(pair, market)
        found = await asyncio.gather(*(self.price_fetch(ex, pair, market) for ex in avail))
        buttons = [(f"{ex} · {pa.fmt_price(px)}", f"Pe|{pair}|{market}|{EXCHANGES.index(ex)}")
                   for ex, px in zip(avail, found) if px]
        title = f"🎯 <b>{html.escape(pair)}</b> · {MARKET_LABEL[market]}"
        if not buttons:
            return (f"{title}\nНет ни на одной бирже ({', '.join(PICK_EXCHANGES)}): {MARKET_WHAT[market]}",
                    kb([[("← Назад", f"Pa|{pair}"), CANCEL]]))
        return (f"{title} — на какой бирже следить?\n<i>На кнопках — текущая цена</i>",
                kb(rows(buttons, 3) + [[("← Назад", f"Pa|{pair}"), CANCEL]]))

    def price_confirm(self, pair: str, market: str, ex: str, target: float, cur: float) -> Screen:
        if abs(target - cur) / cur < 1e-9:
            return f"Цена уже {pa.fmt_price(cur)} — укажите другой уровень: /price {html.escape(pair)}", None
        did = format(next(self._ids), "x")
        self.price_drafts[did] = ({"pair": pair, "market": market, "exchange": ex, "target": target, "cur": cur},
                                  self.clock())
        way = "поднимется" if target > cur else "опустится"
        text = (f"🎯 <b>{html.escape(pair)}</b> · {MARKET_SHORT[market]} · {ex}: сообщу, когда цена {way} до "
                f"<b>{pa.fmt_price(target)}</b> (сейчас {pa.fmt_price(cur)}, {(target / cur - 1) * 100:+.2f}%)\n"
                f"<i>Срабатывает один раз при касании (тень минутной свечи), проверка раз в {pa.CHECK_SEC} с.</i>")
        return text, kb([[("✅ Сохранить", f"Ps|{did}"), CANCEL]])

    async def price_save(self, did: str) -> Screen:
        item = self.price_drafts.pop(did, None)
        if not item or self.clock() - item[1] > DRAFT_TTL_SEC:
            return "Кнопка устарела — начните заново: /price ПАРА", None
        d = item[0]
        point = await self.point_fetch(d["exchange"], d["pair"], d["market"])
        if not point:
            self.price_drafts[did] = item
            return f"Не получил цену с {d['exchange']} — нажмите «Сохранить» ещё раз", kb([[("✅ Сохранить", f"Ps|{did}"), CANCEL]])
        doc = pa.new_alert(d["pair"], d["market"], d["exchange"], d["target"], d["cur"], point[1])
        await self.prices.insert(doc)
        return f"✅ Алерт сохранён: {pa.describe(doc)}\nВсе ценовые алерты: /prices", None

    async def screen_prices(self) -> Screen:
        docs = await self.prices.list_all()
        new = [("➕ Новый алерт", "Pn")]
        if not docs:
            return "🎯 Ценовых алертов нет. Добавить: <code>/price BTCUSDT</code>", kb([new])
        lines, buttons = ["🎯 <b>Ценовые алерты</b>", ""], []
        for d in docs:
            short = f"{d['pair']} {pa.fmt_price(d['target'])}"
            if d.get("active"):
                lines.append(f"🟢 {pa.describe(d)}")
                buttons.append([(f"🗑 {short}", f"Pd|{d['_id']}")])
            else:
                when = d.get("triggered_at")
                when_s = when.strftime("%d.%m %H:%M UTC") if isinstance(when, datetime) else "—"
                lines.append(f"✅ {pa.describe(d)} — сработал {when_s}")
                buttons.append([(f"🔁 {short}", f"Pr|{d['_id']}"), (f"🗑 {short}", f"Pd|{d['_id']}")])
        return "\n".join(lines), kb(buttons + [new])

    async def price_rearm(self, aid: str) -> Screen:
        doc = await self.prices.get(aid)
        if not doc:
            return "Этот алерт уже удалён. Новый: /price ПАРА", None
        point = await self.point_fetch(doc["exchange"], doc["pair"], doc["market"])
        if not point:
            return f"Не получил цену с {doc['exchange']} — попробуйте ещё раз", kb(pa.alert_kb(aid))
        cur = point[0]
        changes = pa.rearm_changes(doc, cur, point[1])
        await self.prices.update(aid, changes)
        doc.update(changes)
        return (f"🔁 Снова слежу: {pa.describe(doc)} (сейчас {pa.fmt_price(cur)})",
                kb([[("🗑 Удалить", f"Pd|{aid}")]]))

    async def price_delete(self, aid: str) -> Screen:
        doc = await self.prices.get(aid)
        if not doc or not await self.prices.delete(aid):
            return "Этот алерт уже удалён", None
        return f"🗑 Алерт удалён: {pa.describe(doc)}", None

    def screen_stables(self) -> Screen:
        added = sorted(stables.added())
        text = ("🪙 <b>Долларовые стейблы</b>\nОбъём пар с ними считается 1:1 в $; Earn по ним — без хеджа; "
                "награды в них не пишутся в Notion Hash.\n\n"
                f"Базовые: {', '.join(stables.DEFAULT_STABLES)}\n"
                f"Добавлены кнопкой: {', '.join(added) if added else 'нет'}\n\n"
                "<i>Новый стейбл добавляется сам: при /add пары с незнакомой котировкой с курсом ≈ $1 бот спросит, "
                "считать ли её стейблом.</i>")
        buttons = [(f"🗑 {sym}", f"sr|{sym}") for sym in added]
        return text, kb(rows(buttons, 3)) if buttons else None

    async def screen_settings(self) -> Screen:
        s = await self.store.load_settings()
        text = (f"⚙️ <b>Настройки volume tracker</b>\n\n"
                f"Бот: {'✅ включён' if s['global_tracking'] else '⛔️ выключен'}\n"
                f"Пауза между алертами 🚨 объёма по паре: {s['anomaly_cooldown_min']} мин"
                + (" (каждую минуту)" if s["anomaly_cooldown_min"] == 1 else "") + "\n"
                f"Пар на биржу за проход: до {s['max_symbols_per_exchange']}")
        return text, kb([[("⛔️ Выключить бота" if s["global_tracking"] else "✅ Включить бота", "Sg")],
                         [("⏱ Пауза между алертами", "Scd"), ("🔢 Лимит пар", "Smx")]])

    async def screen_delete(self, key: str) -> Screen:
        pair, market = split_key(key)
        name = f"<b>{html.escape(pair)}</b> · {MARKET_LABEL[market]}"
        if not await self.store.get_token(key):
            return f"{name}: нет в списке", None
        return f"🗑 Перестать следить за {name}?", kb([[("🗑 Да, удалить", f"DL|{key}"), ("← Назад", f"pm|{key}")]])

    async def pick(self, kind: str, title: str, keys: Optional[List[str]] = None) -> Screen:
        keys = sorted(keys if keys is not None else await self.store.load_tokens())
        if not keys:
            return "Пар нет. Добавьте: <code>/add BTCUSDT</code>", None
        labels = [(f"{split_key(k)[0]} · {MARKET_SHORT[split_key(k)[1]]}" if split_key(k) else k, f"{kind}|{k}") for k in keys]
        return title, kb(rows(labels, 2) + [[CANCEL]])

    async def keys_for(self, pair: str) -> List[str]:
        return [make_key(pair, m) for m in MARKETS if await self.store.get_token(make_key(pair, m))]

    # --- ввод значений
    PROMPTS = {
        "volume.min_usd": ("Объём за минуту в $, например <code>75000</code> или <code>75k</code>", "75k"),
        "volume.max_volatility": ("Волатильность свечи в %, например <code>2.5</code>", "2.5"),
        "green.count": ("Сколько свечей подряд (1–30)", "5"),
        "green.max_volatility": ("Волатильность каждой свечи в %, например <code>0.15</code>", "0.15"),
        "quiet.max_volatility": ("Волатильность в %, например <code>0.25</code>", "0.25"),
    }
    PARSERS = {"volume.min_usd": parse_usd, "volume.max_volatility": parse_pct, "green.count": parse_count,
               "green.max_volatility": parse_pct, "quiet.max_volatility": parse_pct}

    def _set(self, d: Draft, path: str, value):
        sec, key = path.split(".")
        d.checks[sec][key] = value
        if key != "enabled":
            d.checks[sec]["enabled"] = True       # выбрали значение — значит, проверка нужна

    async def handle_input(self, what: tuple, text: str, chat_id: str) -> Screen:
        kind = what[0]
        if kind == "pair":
            return await self.market_choice(text.strip().upper().lstrip("$"))
        if kind == "ppair":
            return self.price_market(text.strip().upper().lstrip("$"))
        if kind == "pprice":
            _, pair, market, ex, cur = what
            target = pa.parse_target(text, cur)
            if target is None:
                self.awaiting[chat_id] = (what, self.clock())
                return ("Не понял цену. Напишите число, например <code>45000</code> или <code>0.1234</code>, "
                        "либо процент от текущей: <code>+5%</code>, <code>-3%</code>", force_reply(pa.fmt_price(cur)))
            return self.price_confirm(pair, market, ex, target, cur)
        did = what[1]
        d = self._draft(did)
        if not d:
            return STALE, None
        if kind == "ticker":
            ex = what[2]
            ticker = text.strip()
            if not TICKER_RE.fullmatch(ticker):
                self.awaiting[chat_id] = (what, self.clock())
                return "Некорректный тикер. Пример: <code>UBTC</code> или <code>BTC-USDT</code>", force_reply(ticker[:20])
            if not await self.candles_check(ex, ticker, d.market):
                self.awaiting[chat_id] = (what, self.clock())
                return (f"{ex} не отдаёт свечи по <code>{html.escape(ticker)}</code>. Проверьте тикер и пришлите ещё раз",
                        force_reply("тикер"))
            d.symbols[ex] = ticker
            if ex not in d.exchanges:
                d.exchanges.append(ex)
            return await self.card(did)
        path = what[2]
        value = self.PARSERS[path](text)
        if value is None:
            self.awaiting[chat_id] = (what, self.clock())
            return "Не понял значение. " + self.PROMPTS[path][0], force_reply(self.PROMPTS[path][1])
        self._set(d, path, value)
        return self.screen_section(did, path.split(".")[0])

    # --- команды
    async def handle_command(self, text: str, chat_id: str) -> List[Screen]:
        parts = text.strip().split()
        if not parts:
            return []
        cmd = CMD_ALIASES.get(parts[0].lstrip("/").split("@")[0].lower())
        waiting = self.awaiting.pop(chat_id, None)
        if cmd is None and waiting and self.clock() - waiting[1] < AWAIT_SEC:
            if waiting[0][0] in ("pair", "ppair") and not await self._pair_known(parts[0]):
                return [self._pair_error(parts[0])]
            return [await self.handle_input(waiting[0], text, chat_id)]
        arg = parts[1].upper().lstrip("$") if len(parts) > 1 else ""
        if cmd in ("add", "edit", "delete", "check", "price") and arg and not await self._pair_known(arg):
            return [self._pair_error(arg)]
        if cmd == "add":
            if arg:
                return [await self.market_choice(arg)]
            self.awaiting[chat_id] = (("pair",), self.clock())
            return [("➕ За какой парой следить? Полная пара, например <code>BTCUSDT</code>, <code>BTCUSDC</code> или <code>BTCUSDG</code>",
                     force_reply("BTCUSDT"))]
        if cmd in ("edit", "delete"):
            kind, title = ("ed", "✏️ Какую пару изменить?") if cmd == "edit" else ("dl", "🗑 Какую пару убрать?")
            if not arg:
                return [await self.pick(kind, title)]
            keys = await self.keys_for(arg)
            if not keys:
                return [(f"{html.escape(arg)} нет в списке. Добавьте: <code>/add {html.escape(arg)}</code>", None)]
            if len(keys) > 1:
                return [await self.pick(kind, title, keys)]
            if cmd == "delete":
                return [await self.screen_delete(keys[0])]
            return [await self.card(self._new_id(Draft.from_doc(keys[0], await self.store.get_token(keys[0]))))]
        if cmd == "list":
            return [await self.screen_list()]
        if cmd == "check":
            return [await self.screen_check(arg) if arg else ("Укажите пару: <code>/check BTCUSDT</code>", None)]
        if cmd == "settings":
            return [await self.screen_settings()]
        if cmd == "stables":
            return [self.screen_stables()]
        if cmd == "price":
            if arg:
                return [self.price_market(arg)]
            self.awaiting[chat_id] = (("ppair",), self.clock())
            return [("🎯 По какой паре алерт? Полная пара, например <code>BTCUSDT</code>", force_reply("BTCUSDT"))]
        if cmd == "prices":
            return [await self.screen_prices()]
        return [(USAGE, None)]

    @staticmethod
    async def _pair_known(text: str) -> bool:
        """Пара разрезается на монету и котировку: по справочнику бирж или по известным котировкам."""
        t = text.upper().lstrip("$")
        if not PAIR_RE.fullmatch(t):
            return False
        return bool(await pairs.resolve(t) or split_pair(t))

    @staticmethod
    def _pair_error(text: str) -> Screen:
        return (f"Нужна полная пара: базовая монета + котировка, например <code>BTCUSDT</code> или <code>BTCUSDG</code>. "
                f"Такой пары нет на Binance, Bybit и OKX "
                f"(получено: <code>{html.escape(text[:30])}</code>)", None)

    # --- кнопки
    async def handle_callback(self, data: str, chat_id: str) -> Optional[Screen]:
        parts = data.split("|")
        kind, args = parts[0], parts[1:]
        if kind == "x":
            return "Отменено", None
        if kind in ("c", "ex", "eo", "v", "g", "q", "sv", "st", "ct", "sp", "in", "et", "eoi", "eor"):
            did = args[0] if args else ""
            d = self._draft(did)
            if not d:
                return STALE, None
            if kind == "c":
                return await self.card(did)
            if kind == "ex":
                return await self.screen_exchanges(did)
            if kind == "eo":
                return self.screen_override(did)
            if kind in ("v", "g", "q"):
                return self.screen_section(did, {"v": "volume", "g": "green", "q": "quiet"}[kind])
            if kind == "sv":
                return await self.save(did)
            if kind == "et" and len(args) == 2 and args[1].isdigit() and int(args[1]) < len(EXCHANGES):
                ex = EXCHANGES[int(args[1])]
                if ex in d.exchanges:
                    d.exchanges.remove(ex)
                else:
                    d.exchanges.append(ex)
                d.exchanges.sort(key=EXCHANGES.index)
                return await self.screen_exchanges(did)
            if kind in ("eoi", "eor") and len(args) == 2 and args[1].isdigit() and int(args[1]) < len(EXCHANGES):
                ex = EXCHANGES[int(args[1])]
                if kind == "eor":
                    d.symbols.pop(ex, None)
                    return self.screen_override(did)
                self.awaiting[chat_id] = (("ticker", did, ex), self.clock())
                await self.api.reply(chat_id, f"✏️ Тикер пары <b>{html.escape(d.pair)}</b> на {ex} — как его называет биржа "
                                              f"(например <code>UBTC</code> на Hyperliquid):",
                                     force_reply(d.symbol_for(ex)))
                return None
            if kind == "ct" and len(args) == 2 and args[1] in ("volume", "green", "quiet"):
                d.checks[args[1]]["enabled"] = not d.checks[args[1]].get("enabled")   # быстрый переключатель на карточке
                return await self.card(did)
            if kind == "st" and len(args) == 2 and args[1] in d.checks:
                sec = args[1]
                d.checks[sec]["enabled"] = not d.checks[sec].get("enabled")
                return self.screen_section(did, sec)
            if kind == "sp" and len(args) == 3 and args[1] in self.PARSERS:
                try:
                    value = int(args[2]) if args[1] == "green.count" else float(args[2])
                except ValueError:
                    return STALE, None
                self._set(d, args[1], value)
                return self.screen_section(did, args[1].split(".")[0])
            if kind == "in" and len(args) == 2 and args[1] in self.PROMPTS:
                self.awaiting[chat_id] = (("value", did, args[1]), self.clock())
                prompt, placeholder = self.PROMPTS[args[1]]
                await self.api.reply(chat_id, f"✏️ <b>{html.escape(d.pair)}</b>: {prompt}", force_reply(placeholder))
                return None
            return STALE, None
        arg = args[0] if args else ""
        if kind == "L":
            return await self.screen_list()
        if kind == "ad":
            return await self.market_choice(arg) if await self._pair_known(arg) else (STALE, None)
        if kind == "mk":
            if not await self._pair_known(arg) or len(args) != 2 or args[1] not in MARKETS:
                return STALE, None
            return await self.start_draft(arg, args[1])
        if kind == "sb":
            if not await self._pair_known(arg) or len(args) != 2 or args[1] not in ("Y", "N"):
                return STALE, None
            quote = (split_pair(arg) or (None, None))[1]
            if not quote:
                return STALE, None
            if args[1] == "N":
                self.not_stable.add(quote)
            elif not await asyncio.to_thread(stables.add_stable, quote):
                return "Не получилось сохранить стейбл в базе — попробуйте ещё раз", None
            return await self.market_choice(arg)
        if kind == "Pa":
            return self.price_market(arg) if await self._pair_known(arg) else (STALE, None)
        if kind == "Pm":
            if len(args) != 2 or args[1] not in MARKETS or not await self._pair_known(arg):
                return STALE, None
            return await self.price_exchanges(arg, args[1])
        if kind == "Pe":
            if len(args) != 3 or args[1] not in MARKETS or not args[2].isdigit() or int(args[2]) >= len(EXCHANGES):
                return STALE, None
            pair, market, ex = arg, args[1], EXCHANGES[int(args[2])]
            cur = await self.price_fetch(ex, pair, market)
            if not cur:
                return f"Не получил цену {html.escape(pair)} с {ex} — попробуйте ещё раз", kb([[("← Назад", f"Pm|{pair}|{market}")]])
            self.awaiting[chat_id] = (("pprice", pair, market, ex, cur), self.clock())
            await self.api.reply(chat_id, f"🎯 <b>{html.escape(pair)}</b> · {MARKET_SHORT[market]} · {ex}: сейчас "
                                          f"<b>{pa.fmt_price(cur)}</b>.\nПри какой цене сообщить? Число, например "
                                          f"<code>{pa.fmt_price(cur * 1.05)}</code>, или процент: <code>+5%</code>, <code>-3%</code>",
                                 force_reply(pa.fmt_price(cur)))
            return None
        if kind == "Ps" and args:
            return await self.price_save(arg)
        if kind == "Pr" and args:
            return await self.price_rearm(arg)
        if kind == "Pd" and args:
            return await self.price_delete(arg)
        if kind == "Pn":
            self.awaiting[chat_id] = (("ppair",), self.clock())
            await self.api.reply(chat_id, "🎯 По какой паре алерт? Полная пара, например <code>BTCUSDT</code>",
                                 force_reply("BTCUSDT"))
            return None
        if kind == "Pl":
            return await self.screen_prices()
        if kind == "sr" and args:
            await asyncio.to_thread(stables.remove_stable, arg)
            return self.screen_stables()
        if kind in ("ed", "dl", "DL", "ps", "pm"):
            if not split_key(arg):
                return STALE, None
            key = arg
            pair, market = split_key(key)
            name = f"{html.escape(pair)} · {MARKET_SHORT[market]}"
            if kind == "pm":
                return await self.screen_pair_menu(key)
            if kind == "ed":
                doc = await self.store.get_token(key)
                return await self.card(self._new_id(Draft.from_doc(key, doc))) if doc else (f"{name}: нет в списке", None)
            if kind == "dl":
                return await self.screen_delete(key)
            if kind == "DL":
                deleted = await self.store.delete_token(key)
                return (f"🗑 {name} больше не отслеживается" if deleted else f"{name}: нет в списке"), None
            doc = await self.store.get_token(key)
            if doc:
                await self.store.set_paused(key, not doc.get("paused"))
            return await self.screen_pair_menu(key)
        if kind == "S":
            return await self.screen_settings()
        if kind == "Sg":
            s = await self.store.load_settings()
            await self.store.update_settings({"global_tracking": not s["global_tracking"]})
            return await self.screen_settings()
        if kind == "Scd":
            b = [(f"{n} мин" + (" (каждую)" if n == 1 else ""), f"Sv|cd|{n}") for n in COOLDOWN_CHOICES]
            return "⏱ Пауза между алертами 🚨 объёма по одной паре на бирже:", kb(rows(b, 4) + [[("← Назад", "S")]])
        if kind == "Smx":
            b = [(str(n), f"Sv|mx|{n}") for n in MAX_SYMBOLS_CHOICES]
            return "🔢 Сколько пар на бирже проверять за проход (раз в минуту):", kb([b, [("← Назад", "S")]])
        if kind == "Sv" and len(args) == 2 and args[1].isdigit():
            n = int(args[1])
            if args[0] == "cd" and n in COOLDOWN_CHOICES:
                await self.store.update_settings({"anomaly_cooldown_min": n})
            elif args[0] == "mx" and n in MAX_SYMBOLS_CHOICES:
                await self.store.update_settings({"max_symbols_per_exchange": n})
            else:
                return STALE, None
            return await self.screen_settings()
        return STALE, None

    async def process_update(self, update: dict, started_at: float):
        cb = update.get("callback_query")
        msg = (cb or {}).get("message") or update.get("message") or {}
        sender = str(((cb or update.get("message") or {}).get("from") or {}).get("id", ""))
        chat_id = str((msg.get("chat") or {}).get("id", ""))
        if sender not in self.admins:
            if cb:
                await self.api.answer(cb["id"], "Нет доступа")
            elif (msg.get("text") or "").startswith("/"):
                logger.warning(f"Volume bot: команда от чужого пользователя {_mask(sender)} — игнорирую")
            return
        if cb:
            await self.api.answer(cb["id"])
            try:
                screen = await self.handle_callback(cb.get("data") or "", chat_id)
            except Exception as e:
                logger.exception(f"Volume bot: ошибка кнопки: {e}")
                screen = ("⚠️ Ошибка, попробуйте ещё раз", None)
            if screen:
                await self.api.edit(chat_id, msg.get("message_id"), *screen)
            return
        text = msg.get("text") or ""
        if not text or msg.get("date", 0) < started_at - 60:
            return
        try:
            replies = await self.handle_command(text, chat_id)
        except Exception as e:
            logger.exception(f"Volume bot: ошибка команды: {e}")
            replies = [("⚠️ Ошибка при выполнении команды, попробуйте ещё раз", None)]
        for reply_text, markup in replies:
            await self.api.reply(chat_id, reply_text, markup)


async def run_volume_bot():
    if not TOKEN:
        logger.error("Volume bot: VOLUME_TRACKER_TOKEN не задан — команды недоступны")
        return
    if not ADMIN_IDS:
        logger.error("Volume bot: VOLUME_TRACKER_ADMIN_IDS не задан — управлять ботом некому, команды выключены")
        return
    api = BotApi(TOKEN, "Volume bot")
    bot = VolumeBot(api, VolumeStore(), ADMIN_IDS)
    await api.set_commands(BOT_COMMANDS)
    started_at = time.time()
    logger.info("Volume bot: команды запущены")

    async def send_alert(text: str, buttons: list) -> bool:
        delivered = False
        for chat in ALERT_CHAT_IDS:
            delivered |= bool(await api.reply(chat, text, kb(buttons)))
        return delivered        # не доставили никуда — алерт остаётся активным и сработает на следующем проходе

    checker = pa.PriceAlertChecker(bot.prices, send_alert)
    await asyncio.gather(api.poll(lambda u: bot.process_update(u, started_at)), checker.run())
