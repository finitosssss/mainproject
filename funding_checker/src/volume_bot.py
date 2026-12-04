"""Команды бота volume_tracker: токены (полные пары, например BTCUSDT или BTCUSDC) и все их проверки — кнопками.

Карточка токена: 🏦 биржи (только где есть спот-пара; можно задать свой тикер для биржи), 🚨 аномальный объём,
🟢 зелёные свечи, 📉 затишье (низкая волатильность на 3 свечах), 💰 пачки сделок, 📋 копия настроек другого токена.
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
                            split_pair, format_symbol_for_exchange, parse_token_range, _get_mongo_client)

logger = setup_logger("volume_bot")

ADMIN_IDS = {c.strip() for c in os.getenv("VOLUME_TRACKER_ADMIN_IDS", "").split(",") if c.strip()}
EXCHANGES = ["Binance", "Bybit", "OKX", "Bitget", "BingX", "Gate", "Hyperliquid", "Asterdex"]

PAIR_RE = re.compile(r"[A-Z0-9]{3,20}")
TICKER_RE = re.compile(r"[A-Za-z0-9_\-@]{1,30}")
DRAFT_TTL_SEC = 3600
AWAIT_SEC = 600
AVAIL_CACHE_SEC = 300
CANCEL = ("✖ Отмена", "x")
STALE = "Кнопка устарела — начните заново: /add ПАРА"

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
    "trades": {"enabled": False, "range": ""},
}

CMD_ALIASES = {
    "add": "add", "добавить": "add", "добавь": "add",
    "edit": "edit", "изменить": "edit", "измени": "edit",
    "delete": "delete", "del": "delete", "remove": "delete", "rm": "delete", "удалить": "delete", "удали": "delete",
    "list": "list", "список": "list",
    "check": "check", "проверить": "check", "сейчас": "check",
    "settings": "settings", "настройки": "settings",
    "help": "help", "start": "help", "помощь": "help",
}
BOT_COMMANDS = [
    {"command": "add", "description": "Следить за парой: /add BTCUSDT"},
    {"command": "edit", "description": "Изменить биржи и проверки пары"},
    {"command": "delete", "description": "Перестать следить за парой"},
    {"command": "list", "description": "Пары, их проверки, пауза"},
    {"command": "check", "description": "Объём и волатильность последней минуты: /check BTCUSDT"},
    {"command": "settings", "description": "Общие настройки бота"},
    {"command": "help", "description": "Справка"},
]
USAGE = (
    "<b>Команды</b>\n"
    "/add ПАРА — следить за парой (только полная пара: <code>BTCUSDT</code>, <code>BTCUSDC</code>)\n"
    "/edit — изменить биржи и проверки\n"
    "/delete — перестать следить\n"
    "/list — пары, проверки, ⏸ пауза\n"
    "/check ПАРА — объём и волатильность последней минуты на биржах\n"
    "/settings — вкл/выкл бота, пауза между алертами объёма, лимит пар на биржу\n\n"
    "Проверки в карточке пары:\n"
    "🚨 объём за минуту больше $X при волатильности свечи не выше Y%\n"
    "🟢 N зелёных минуток подряд, каждая с волатильностью не выше Z%\n"
    "📉 затишье: 3 закрытые минутки подряд с волатильностью не выше Z%\n"
    "💰 пачки сделок: за 10 минут 40+ из 50+ сделок с размером в диапазоне (в токенах)"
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


def parse_range(text: str) -> Optional[str]:
    t = text.strip().replace(" ", "").replace(",", ".")
    try:
        if "-" in t:
            a, b = t.split("-", 1)
            normalized = f"{float(a):g}-{float(b):g}"
        else:
            normalized = f"{float(t):g}"
    except ValueError:
        return None
    if "-" in normalized:
        return normalized if parse_token_range(normalized) else None
    return normalized if parse_token_range(float(normalized)) else None


def checks_line(doc: dict) -> str:
    v, g, q, t = (doc.get(k) or {} for k in ("volume", "green", "quiet", "trades"))
    parts = []
    if v.get("enabled"):
        parts.append(f"🚨 &gt; {usd(v['min_usd'])} · ≤ {pct(v['max_volatility'])}")
    if g.get("enabled"):
        parts.append(f"🟢 {g['count']} свечей ≤ {pct(g['max_volatility'])}")
    if q.get("enabled"):
        parts.append(f"📉 ≤ {pct(q['max_volatility'])}")
    if t.get("enabled") and t.get("range"):
        parts.append(f"💰 {html.escape(t['range'])}")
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
        return {str(d.pop("_id")).upper(): d for d in docs}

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


async def has_candles(exchange: str, symbol: str) -> bool:
    """Есть ли спот-пара на бирже — по факту: биржа отдаёт минутные свечи."""
    try:
        session = await SessionManager.get_session()
        return bool(await get_exchange_api(exchange).fetch_klines(session, symbol, "1", 2))
    except asyncio.CancelledError:
        raise
    except Exception:
        return False


async def last_minute(exchange: str, symbol: str) -> Optional[Tuple[float, float, int]]:
    """Последняя закрытая минута: (объём $, волатильность, время мс) или None."""
    try:
        session = await SessionManager.get_session()
        api = get_exchange_api(exchange)
        candles = [api.parse_kline(c) for c in await api.fetch_klines(session, symbol, "1", 3)]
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

    def symbol_for(self, exchange: str) -> str:
        return self.symbols.get(exchange) or format_symbol_for_exchange(self.pair, exchange)

    def to_doc(self) -> dict:
        return {"exchanges": list(self.exchanges), "symbols": dict(self.symbols), "paused": self.paused,
                **deepcopy(self.checks)}

    @classmethod
    def from_doc(cls, pair: str, doc: dict) -> "Draft":
        checks = deepcopy(DEFAULT_CHECKS)
        for k in checks:
            checks[k].update(doc.get(k) or {})
        return cls(pair, [e for e in doc.get("exchanges") or [] if e in EXCHANGES], dict(doc.get("symbols") or {}),
                   checks, bool(doc.get("paused")), editing=True)


class VolumeBot:
    def __init__(self, api, store, admins: Set[str], candles_check: Callable[[str, str], Awaitable[bool]] = has_candles,
                 minute_fetch=last_minute, clock: Callable[[], float] = time.time):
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

    # --- данные
    async def available(self, pair: str) -> List[str]:
        cached = self._avail.get(pair)
        if cached and self.clock() - cached[0] < AVAIL_CACHE_SEC:
            return list(cached[1])
        found = await asyncio.gather(*(self.candles_check(ex, format_symbol_for_exchange(pair, ex)) for ex in EXCHANGES))
        res = [ex for ex, ok in zip(EXCHANGES, found) if ok]
        self._avail[pair] = (self.clock(), res)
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
        p = html.escape(d.pair)
        c = d.checks
        title = f"✏️ <b>{p}</b> — изменение" if d.editing else f"➕ <b>{p}</b> — проверьте и сохраните"
        ex_list = ", ".join(f"{ex} ({html.escape(d.symbol_for(ex))})" for ex in d.exchanges) or "<b>не выбраны</b>"
        v, g, q, t = c["volume"], c["green"], c["quiet"], c["trades"]
        on = lambda x: "✅" if x.get("enabled") else "⛔"
        lines = [title, "",
                 f"🏦 Биржи: {ex_list}",
                 f"🚨 Объём: {on(v)} &gt; {usd(v['min_usd'])} за минуту при волатильности ≤ {pct(v['max_volatility'])}",
                 f"🟢 Свечи: {on(g)} {g['count']} зелёных подряд, каждая ≤ {pct(g['max_volatility'])}",
                 f"📉 Затишье: {on(q)} 3 свечи подряд ≤ {pct(q['max_volatility'])}",
                 f"💰 Сделки: {on(t)} " + (f"размер {html.escape(t['range'])} токенов" if t.get("range") else "диапазон не задан")]
        if d.paused:
            lines.append("\n⏸ Пара на паузе — включите в /list")
        buttons = [[("🏦 Биржи", f"ex|{did}"), ("🚨 Объём", f"v|{did}"), ("🟢 Свечи", f"g|{did}")],
                   [("📉 Затишье", f"q|{did}"), ("💰 Сделки", f"t|{did}"), ("📋 Как у…", f"cp|{did}")],
                   [("✅ Сохранить", f"sv|{did}"), CANCEL] if d.exchanges else [CANCEL]]
        return "\n".join(lines), kb(buttons)

    async def screen_exchanges(self, did: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        avail = await self.available(d.pair)
        shown = [ex for ex in EXCHANGES if ex in avail or ex in d.exchanges or ex in d.symbols]
        buttons = [(f"{'✅' if ex in d.exchanges else '▫️'} {ex}", f"et|{did}|{EXCHANGES.index(ex)}") for ex in shown]
        text = (f"🏦 <b>{html.escape(d.pair)}</b> — на каких биржах следить?\n"
                f"<i>Показаны биржи, где есть спот-пара. Нет нужной (например, другой тикер на Hyperliquid) — "
                f"«✏️ Свой тикер».</i>")
        if not shown:
            text += "\n\n⚠️ Спот-пары нет ни на одной бирже."
        return text, kb(rows(buttons, 2) + [[("✏️ Свой тикер", f"eo|{did}"), ("Готово ✓", f"c|{did}")]])

    def screen_override(self, did: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        buttons = [(f"{ex}: {d.symbol_for(ex)}", f"eoi|{did}|{i}") for i, ex in enumerate(EXCHANGES)]
        reset = [(f"↺ {ex}", f"eor|{did}|{EXCHANGES.index(ex)}") for ex in d.symbols]
        return (f"✏️ <b>{html.escape(d.pair)}</b> — свой тикер для биржи\n"
                f"<i>Нужен, если биржа называет пару иначе. Сейчас у кнопок — тикер, который будет запрошен.</i>",
                kb(rows(buttons, 2) + rows(reset, 3) + [[("← Назад", f"ex|{did}")]]))

    def screen_section(self, did: str, sec: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        c = d.checks[sec]
        p = html.escape(d.pair)
        toggle = [(("✅ Включено" if c.get("enabled") else "⛔ Выключено") + " — нажмите, чтобы переключить", f"st|{did}|{sec}")]
        back = [("← Назад", f"c|{did}")]
        mark = lambda cur, val: "• " if abs(float(cur) - float(val)) < 1e-12 else ""
        if sec == "volume":
            text = (f"🚨 <b>{p}</b> — аномальный объём\nАлерт, когда объём минутной свечи больше порога, а её волатильность "
                    f"не выше второго порога.\nСейчас: &gt; {usd(c['min_usd'])}, волатильность ≤ {pct(c['max_volatility'])}")
            b1 = [(mark(c["min_usd"], x) + usd(x).replace(" 000", "k"), f"sp|{did}|volume.min_usd|{x}") for x in USD_CHOICES]
            b2 = [(mark(c["max_volatility"], x) + "≤ " + pct(x), f"sp|{did}|volume.max_volatility|{x}") for x in VOL_CHOICES]
            extra = [("✏️ Свой объём", f"in|{did}|volume.min_usd"), ("✏️ Своя волат.", f"in|{did}|volume.max_volatility")]
            return text, kb([toggle] + rows(b1, 3) + rows(b2, 3) + [extra, back])
        if sec == "green":
            text = (f"🟢 <b>{p}</b> — зелёные свечи\nАлерт, когда N закрытых минуток подряд зелёные и у каждой волатильность "
                    f"не выше порога.\nСейчас: {c['count']} свечей, каждая ≤ {pct(c['max_volatility'])}")
            b1 = [(mark(c["count"], x) + f"{x} свечей", f"sp|{did}|green.count|{x}") for x in GREEN_COUNT_CHOICES]
            b2 = [(mark(c["max_volatility"], x) + "≤ " + pct(x), f"sp|{did}|green.max_volatility|{x}") for x in SMALL_VOL_CHOICES]
            extra = [("✏️ Своё N", f"in|{did}|green.count"), ("✏️ Своя волат.", f"in|{did}|green.max_volatility")]
            return text, kb([toggle] + rows(b1, 4) + rows(b2, 3) + [extra, back])
        if sec == "quiet":
            text = (f"📉 <b>{p}</b> — затишье\nАлерт, когда у 3 закрытых минуток подряд волатильность не выше порога "
                    f"(и не нулевая).\nСейчас: ≤ {pct(c['max_volatility'])}")
            b2 = [(mark(c["max_volatility"], x) + "≤ " + pct(x), f"sp|{did}|quiet.max_volatility|{x}") for x in SMALL_VOL_CHOICES]
            return text, kb([toggle] + rows(b2, 3) + [[("✏️ Своя волат.", f"in|{did}|quiet.max_volatility")], back])
        text = (f"💰 <b>{p}</b> — пачки сделок\nАлерт, когда за 10 минут из последних 50+ сделок 40+ по размеру попадают "
                f"в диапазон (в токенах). Можно одно число — тогда ±5%.\nСейчас: "
                + (html.escape(c["range"]) if c.get("range") else "диапазон не задан"))
        return text, kb([toggle, [("✏️ Задать диапазон", f"in|{did}|trades.range")], back])

    async def screen_copy(self, did: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        others = [t for t in sorted(await self.store.load_tokens()) if t != d.pair]
        if not others:
            return "Других пар пока нет — копировать не с чего.", kb([[("← Назад", f"c|{did}")]])
        return (f"📋 <b>{html.escape(d.pair)}</b> — скопировать проверки (🚨🟢📉💰) с пары:\n<i>Биржи не копируются.</i>",
                kb(rows([(t, f"cpf|{did}|{t}") for t in others], 3) + [[("← Назад", f"c|{did}")]]))

    async def start_draft(self, pair: str) -> Screen:
        existing = await self.store.get_token(pair)
        if existing:
            return await self.card(self._new_id(Draft.from_doc(pair, existing)))
        avail = await self.available(pair)
        if not avail:
            return (f"Спот-пары <b>{html.escape(pair)}</b> нет ни на одной бирже ({', '.join(EXCHANGES)}).\n"
                    f"Проверьте написание: нужна полная пара, например <code>BTCUSDT</code>.", None)
        return await self.card(self._new_id(Draft(pair, list(avail))))

    async def save(self, did: str) -> Screen:
        d = self._draft(did)
        if not d:
            return STALE, None
        if not d.exchanges:
            return await self.card(did)
        if d.checks["trades"].get("enabled") and not d.checks["trades"].get("range"):
            d.checks["trades"]["enabled"] = False
        await self.store.save_token(d.pair, d.to_doc())
        self.drafts.pop(did, None)
        doc = d.to_doc()
        return (f"✅ <b>{html.escape(d.pair)}</b> сохранена: {', '.join(d.exchanges)}\n{checks_line(doc)}"
                + ("\n⏸ на паузе — включите в /list" if d.paused else "")
                + "\n<i>Проверки подхватят изменения в течение минуты.</i>"), None

    async def screen_list(self) -> Screen:
        tokens = await self.store.load_tokens()
        settings = await self.store.load_settings()
        if not tokens:
            return "Пар нет. Добавьте: <code>/add BTCUSDT</code>", None
        blocks, buttons = [], []
        for pair in sorted(tokens):
            doc = tokens[pair]
            head = f"<b>{html.escape(pair)}</b>" + (" ⏸ на паузе" if doc.get("paused") else "") \
                   + f" · {', '.join(doc.get('exchanges') or []) or 'биржи не выбраны'}"
            blocks.append(f"{head}\n   {checks_line(doc)}")
            buttons.append([(f"✏️ {pair}", f"ed|{pair}"), (f"{'▶️' if doc.get('paused') else '⏸'} {pair}", f"ps|{pair}"),
                            (f"🗑 {pair}", f"dl|{pair}")])
        head = "📋 <b>Пары</b>" + ("" if settings["global_tracking"] else "\n⛔️ Бот выключен в /settings")
        return head + "\n\n" + "\n\n".join(blocks), kb(buttons)

    async def screen_check(self, pair: str) -> Screen:
        doc = await self.store.get_token(pair)
        if doc:
            d = Draft.from_doc(pair, doc)
            targets = [(ex, d.symbol_for(ex)) for ex in d.exchanges]
        else:
            targets = [(ex, format_symbol_for_exchange(pair, ex)) for ex in await self.available(pair)]
        if not targets:
            return f"Спот-пары {html.escape(pair)} нет ни на одной бирже", None
        results = await asyncio.gather(*(self.minute_fetch(ex, sym) for ex, sym in targets))
        lines = [f"📊 <b>{html.escape(pair)}</b> — последняя закрытая минута", ""]
        for (ex, sym), r in zip(targets, results):
            if r is None:
                lines.append(f"{ex} ({html.escape(sym)}): нет данных")
            else:
                vol, volat, ts = r
                t = datetime.fromtimestamp(ts / 1000, timezone.utc).strftime("%H:%M UTC")
                lines.append(f"{ex} ({html.escape(sym)}), {t}: объём {usd(vol)} · волатильность {volat * 100:.3f}%")
        if doc:
            lines += ["", f"Пороги: {checks_line(doc)}"]
        return "\n".join(lines), None if doc else kb([[(f"➕ Следить за {pair}", f"ad|{pair}")]])

    async def screen_settings(self) -> Screen:
        s = await self.store.load_settings()
        text = (f"⚙️ <b>Настройки volume tracker</b>\n\n"
                f"Бот: {'✅ включён' if s['global_tracking'] else '⛔️ выключен'}\n"
                f"Пауза между алертами 🚨 объёма по паре: {s['anomaly_cooldown_min']} мин"
                + (" (каждую минуту)" if s["anomaly_cooldown_min"] == 1 else "") + "\n"
                f"Пар на биржу за проход: до {s['max_symbols_per_exchange']}")
        return text, kb([[("⛔️ Выключить бота" if s["global_tracking"] else "✅ Включить бота", "Sg")],
                         [("⏱ Пауза между алертами", "Scd"), ("🔢 Лимит пар", "Smx")]])

    async def screen_delete(self, pair: str) -> Screen:
        if not await self.store.get_token(pair):
            return f"{html.escape(pair)} нет в списке", None
        return f"🗑 Перестать следить за <b>{html.escape(pair)}</b>?", kb([[("🗑 Да, убрать", f"DL|{pair}"), CANCEL]])

    async def pick(self, kind: str, title: str) -> Screen:
        tokens = sorted(await self.store.load_tokens())
        if not tokens:
            return "Пар нет. Добавьте: <code>/add BTCUSDT</code>", None
        return title, kb(rows([(t, f"{kind}|{t}") for t in tokens], 3) + [[CANCEL]])

    # --- ввод значений
    PROMPTS = {
        "volume.min_usd": ("Объём за минуту в $, например <code>75000</code> или <code>75k</code>", "75k"),
        "volume.max_volatility": ("Волатильность свечи в %, например <code>2.5</code>", "2.5"),
        "green.count": ("Сколько свечей подряд (1–30)", "5"),
        "green.max_volatility": ("Волатильность каждой свечи в %, например <code>0.15</code>", "0.15"),
        "quiet.max_volatility": ("Волатильность в %, например <code>0.25</code>", "0.25"),
        "trades.range": ("Размер сделки в токенах: диапазон <code>100-500</code> или число <code>250</code> (±5%)", "100-500"),
    }
    PARSERS = {"volume.min_usd": parse_usd, "volume.max_volatility": parse_pct, "green.count": parse_count,
               "green.max_volatility": parse_pct, "quiet.max_volatility": parse_pct, "trades.range": parse_range}

    def _set(self, d: Draft, path: str, value):
        sec, key = path.split(".")
        d.checks[sec][key] = value
        if sec == "trades" and key == "range":
            d.checks[sec]["enabled"] = True
        if sec in ("volume", "green", "quiet") and key != "enabled":
            d.checks[sec]["enabled"] = True       # выбрали значение — значит, проверка нужна

    async def handle_input(self, what: tuple, text: str, chat_id: str) -> Screen:
        kind = what[0]
        if kind == "pair":
            return await self.start_draft(text.strip().upper().lstrip("$"))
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
            if not await self.candles_check(ex, ticker):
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
            if waiting[0][0] == "pair" and not self._pair_ok(parts[0]):
                return [self._pair_error(parts[0])]
            return [await self.handle_input(waiting[0], text, chat_id)]
        arg = parts[1].upper().lstrip("$") if len(parts) > 1 else ""
        if cmd in ("add", "edit", "delete", "check") and arg and not self._pair_ok(arg):
            return [self._pair_error(arg)]
        if cmd == "add":
            if arg:
                return [await self.start_draft(arg)]
            self.awaiting[chat_id] = (("pair",), self.clock())
            return [("➕ За какой парой следить? Полная пара, например <code>BTCUSDT</code> или <code>BTCUSDC</code>",
                     force_reply("BTCUSDT"))]
        if cmd == "edit":
            if arg:
                doc = await self.store.get_token(arg)
                if not doc:
                    return [(f"{html.escape(arg)} нет в списке. Добавьте: <code>/add {html.escape(arg)}</code>", None)]
                return [await self.card(self._new_id(Draft.from_doc(arg, doc)))]
            return [await self.pick("ed", "✏️ Какую пару изменить?")]
        if cmd == "delete":
            return [await self.screen_delete(arg) if arg else await self.pick("dl", "🗑 Какую пару убрать?")]
        if cmd == "list":
            return [await self.screen_list()]
        if cmd == "check":
            return [await self.screen_check(arg) if arg else ("Укажите пару: <code>/check BTCUSDT</code>", None)]
        if cmd == "settings":
            return [await self.screen_settings()]
        return [(USAGE, None)]

    @staticmethod
    def _pair_ok(text: str) -> bool:
        t = text.upper().lstrip("$")
        return bool(PAIR_RE.fullmatch(t) and split_pair(t))

    @staticmethod
    def _pair_error(text: str) -> Screen:
        return (f"Нужна полная пара: базовая монета + котировка, например <code>BTCUSDT</code> или <code>BTCUSDC</code> "
                f"(получено: <code>{html.escape(text[:30])}</code>)", None)

    # --- кнопки
    async def handle_callback(self, data: str, chat_id: str) -> Optional[Screen]:
        parts = data.split("|")
        kind, args = parts[0], parts[1:]
        if kind == "x":
            return "Отменено", None
        if kind in ("c", "ex", "eo", "v", "g", "q", "t", "cp", "sv", "st", "sp", "in", "et", "eoi", "eor", "cpf"):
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
            if kind in ("v", "g", "q", "t"):
                return self.screen_section(did, {"v": "volume", "g": "green", "q": "quiet", "t": "trades"}[kind])
            if kind == "cp":
                return await self.screen_copy(did)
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
            if kind == "st" and len(args) == 2 and args[1] in d.checks:
                sec = args[1]
                if sec == "trades" and not d.checks[sec].get("enabled") and not d.checks[sec].get("range"):
                    self.awaiting[chat_id] = (("value", did, "trades.range"), self.clock())
                    await self.api.reply(chat_id, self.PROMPTS["trades.range"][0], force_reply("100-500"))
                    return None
                d.checks[sec]["enabled"] = not d.checks[sec].get("enabled")
                return self.screen_section(did, sec)
            if kind == "sp" and len(args) == 3 and args[1] in self.PARSERS and args[1] != "trades.range":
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
            if kind == "cpf" and len(args) == 2:
                src = await self.store.get_token(args[1])
                if not src:
                    return STALE, None
                d.checks = Draft.from_doc(args[1], src).checks
                return await self.card(did)
            return STALE, None
        pair = args[0] if args else ""
        if kind in ("ed", "dl", "DL", "ps", "ad"):
            if not self._pair_ok(pair):
                return STALE, None
            if kind == "ad":
                return await self.start_draft(pair)
            if kind == "ed":
                doc = await self.store.get_token(pair)
                return await self.card(self._new_id(Draft.from_doc(pair, doc))) if doc else (f"{html.escape(pair)} нет в списке", None)
            if kind == "dl":
                return await self.screen_delete(pair)
            if kind == "DL":
                deleted = await self.store.delete_token(pair)
                return (f"🗑 {html.escape(pair)} больше не отслеживается" if deleted else f"{html.escape(pair)} нет в списке"), None
            doc = await self.store.get_token(pair)
            if doc:
                await self.store.set_paused(pair, not doc.get("paused"))
            return await self.screen_list()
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
    await api.poll(lambda u: bot.process_update(u, started_at))
