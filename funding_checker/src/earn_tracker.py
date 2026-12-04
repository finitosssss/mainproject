"""Earn Tracker — фарм процентов Simple Earn с хеджем шортом.

1) Сводки утром и вечером (по умолчанию 08:00 и 18:00 по Киеву): топ-N токенов с наибольшей разницей
   ставок Simple Earn (гибкие продукты) между Binance, Bybit и OKX, фандинг перпа на бирже с лучшей
   ставкой и блок «Ваши позиции».
2) Позиции — токены, где держите Earn и шорт-хедж (команда /add). Алерты только по ним:
   • чистая доходность = ставка Earn + фандинг шорта в годовых — ниже порога (по умолчанию 0%).
     Подтверждение проверками, повтор со звуком только при заметном ухудшении, тихое «✅» при восстановлении;
   • фандинг на бирже хеджа ниже порога — только в момент расчёта (окно перед расчётом), не чаще раза
     на расчёт, повтор при росте уровня, тихое «✅» при восстановлении.
3) Команды боту (только из чатов EARN_TRACKER_CHAT_IDS): /add, /edit, /delete, /list, /top, /help.
   Биржи позиции выбираются кнопками (Earn → шорт-хедж или «без хеджа» → подтверждение), чтобы их нельзя
   было перепутать; данные выбора лежат в callback_data кнопок, поэтому диалог переживает перезапуск.

Фандинг шорта: положительный — шорт получает, отрицательный — платит. В годовые: ставка за расчёт ×
(24 / интервал расчёта в часах) × 365; интервал берётся с биржи.

Настройки — документ {_id: "settings"} в earn_tracker.earn_tracker_collection, перечитываются каждый проход;
нет поля — значение по умолчанию и одно тихое предупреждение в чат. Позиции — коллекция
earn_tracker_positions, служебное состояние — earn_tracker_state. Ключи бирж не нужны: только публичные API.
"""
import os
import re
import time
import html
import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Dict, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from pymongo import MongoClient

from utils.http import SessionManager
from utils.telegram import TelegramManager, _mask
from utils.exchanges import get_exchange_api
from utils.logger import setup_logger

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))
logger = setup_logger("earn_tracker")

MONGO_URI = os.getenv("MONGO_URI")
BOT_TOKEN = os.getenv("EARN_TRACKER_BOT_TOKEN", "")
CHAT_IDS = [c.strip() for c in os.getenv("EARN_TRACKER_CHAT_IDS", "").split(",") if c.strip()]

DB_NAME = os.getenv("MONGO_DB_NAME_EARN_TRACKER") or "earn_tracker"
CONFIG_COLLECTION = os.getenv("MONGO_COLLECTION_NAME_EARN_TRACKER") or "earn_tracker_collection"
CONFIG_ID = "settings"
POSITIONS_COLLECTION = "earn_tracker_positions"
STATE_COLLECTION = "earn_tracker_state"
DIGEST_STATE_ID = "digest"
POS_STATE_PREFIX = "pos:"

PERP_EXCHANGES = ["Binance", "Bybit", "OKX", "Bitget", "BingX", "Gate", "Hyperliquid", "Asterdex"]
EARN_REFRESH_SEC = 300                # ставки Earn меняются не чаще раза в час — 5 минут достаточно
FUNDING_INTERVAL_CACHE_SEC = 6 * 3600
DIGEST_GRACE = timedelta(hours=2)     # если контейнер лежал в 08:00 — сводка придёт в течение 2 часов
MIN_INTERVAL_SEC = 30
TG_CHUNK_LIMIT = 3800                 # лимит Telegram 4096 символов, оставляем запас
HTTP_HEADERS = {"User-Agent": "Mozilla/5.0"}
LEVEL_EMOJI = {1: "🟡", 2: "🟠", 3: "🔴"}

# ключ настройки → (путь в документе MongoDB, значение по умолчанию)
SCHEMA: Dict[str, Tuple[str, object]] = {
    "global_tracking":           ("global_tracking", True),
    "exchanges":                 ("exchanges", ["Binance", "Bybit", "OKX"]),
    "exclude_tokens":            ("exclude_tokens", []),
    "outage_alert_checks":       ("outage_alert_checks", 6),
    "morning_enabled":           ("digest.morning.enabled", True),
    "morning_time":              ("digest.morning.time", "08:00"),
    "evening_enabled":           ("digest.evening.enabled", True),
    "evening_time":              ("digest.evening.time", "18:00"),
    "timezone":                  ("digest.timezone", "Europe/Kyiv"),
    "top_n":                     ("digest.top_n", 10),
    "min_best_apr":              ("digest.min_best_apr", 20.0),
    "check_interval_sec":        ("positions.check_interval_sec", 60),
    "confirm_checks":            ("positions.confirm_checks", 2),
    "min_net_apr":               ("positions.min_net_apr", 0.0),
    "net_rearm_pp":              ("positions.net_rearm_pp", 10.0),
    "net_escalation_pp":         ("positions.net_escalation_pp", 30.0),
    "funding_threshold":         ("positions.funding_threshold", -0.1),
    "funding_level_multipliers": ("positions.funding_level_multipliers", [1, 3, 10]),
    "funding_window_min":        ("positions.funding_window_min", 10),
    "funding_rearm_ratio":       ("positions.funding_rearm_ratio", 0.2),
}
DEFAULT_SETTINGS = {key: default for key, (_, default) in SCHEMA.items()}


# ---------- Ставки Earn ----------

@dataclass
class Rate:
    apr: float                    # % годовых: максимальная ставка гибкого продукта
    cap: Optional[float] = None   # для ступенчатой ставки — до какого объёма токенов она действует


def _num(value) -> Optional[float]:
    try:
        return float(str(value).strip().rstrip('%'))
    except (TypeError, ValueError):
        return None


async def _get_json(url: str, params: Optional[dict] = None):
    session = await SessionManager.get_session()
    async with session.get(url, params=params, headers=HTTP_HEADERS) as resp:
        if resp.status in (418, 429):
            raise RuntimeError(f"rate limit (HTTP {resp.status})")
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
        return await resp.json(content_type=None)


BINANCE_URL = "https://www.binance.com/bapi/earn/v1/friendly/finance-earn/simple/product/simpleEarnProducts"


async def fetch_binance() -> Dict[str, Rate]:
    """Официальное API Simple Earn требует ключ, поэтому берём публичный эндпоинт сайта
    (тот же, что у страницы binance.com/earn/simple-earn). Он недокументирован и может измениться —
    тогда бот предупредит в чате, что Binance не отвечает."""
    out: Dict[str, Rate] = {}
    page, size = 1, 100
    while page <= 30:
        data = await _get_json(BINANCE_URL, {"pageIndex": page, "pageSize": size})
        body = data.get("data") if isinstance(data, dict) else None
        if not isinstance(data, dict) or str(data.get("code")) != "000000" or not isinstance(body, dict):
            raise RuntimeError(f"неожиданный ответ (code={data.get('code') if isinstance(data, dict) else '?'})")
        items = body.get("list") or []
        for item in items:
            asset = item.get("asset")
            for product in item.get("productDetailList") or []:
                if (product.get("productType") != "LENDING_FLEXIBLE" or product.get("status") != "ENABLE"
                        or product.get("sellOut")):
                    continue
                apy = _num(product.get("apy"))      # уже включает бонус ступенчатой ставки
                if apy is None:
                    continue
                cap = None
                tiers = [t for t in (product.get("apyTierOption") or []) if _num(t.get("ratio")) is not None]
                if tiers:
                    top = max(tiers, key=lambda t: _num(t.get("ratio")))
                    cap = _num(top.get("endAmount"))
                rate = Rate(apy * 100, cap)
                if asset and (asset not in out or rate.apr > out[asset].apr):
                    out[asset] = rate
        total = int(_num(body.get("total")) or 0)
        if not items or page * size >= total:
            break
        page += 1
        await asyncio.sleep(0.5)        # не долбим API: ~5 страниц раз в 5 минут
    if not out:
        raise RuntimeError("пустой список продуктов")
    return out


async def fetch_bybit() -> Dict[str, Rate]:
    data = await _get_json("https://api.bybit.com/v5/earn/product", {"category": "FlexibleSaving"})
    if not isinstance(data, dict) or data.get("retCode") != 0:
        raise RuntimeError(f"retCode={data.get('retCode') if isinstance(data, dict) else '?'}")
    out: Dict[str, Rate] = {}
    for item in (data.get("result") or {}).get("list") or []:
        if item.get("status") != "Available" or not item.get("coin"):
            continue
        best, cap = _num(item.get("estimateApr")), None
        for tier in item.get("tierAprDetails") or []:
            apr = _num(tier.get("estimateApr"))
            if apr is not None and (best is None or apr > best):
                upper = _num(tier.get("max"))
                best, cap = apr, (upper if upper and upper > 0 else None)
        if best is not None:
            out[item["coin"]] = Rate(best, cap)
    if not out:
        raise RuntimeError("пустой список продуктов")
    return out


async def fetch_okx() -> Dict[str, Rate]:
    """Simple Earn (гибкий) на OKX = рынок займов, ставка пересчитывается каждый час.
    preRate — ставка прошлого часа, её показывает страница earn; estRate — прогноз (запасной вариант)."""
    data = await _get_json("https://www.okx.com/api/v5/finance/savings/lending-rate-summary")
    if not isinstance(data, dict) or str(data.get("code")) != "0":
        raise RuntimeError(f"code={data.get('code') if isinstance(data, dict) else '?'}")
    out: Dict[str, Rate] = {}
    for item in data.get("data") or []:
        rate = _num(item.get("preRate"))
        if rate is None:
            rate = _num(item.get("estRate"))
        if rate is not None and item.get("ccy"):
            out[item["ccy"]] = Rate(rate * 100)
    if not out:
        raise RuntimeError("пустой список ставок")
    return out


FETCHERS: Dict[str, Callable[[], Awaitable[Dict[str, Rate]]]] = {
    "Binance": fetch_binance,
    "Bybit": fetch_bybit,
    "OKX": fetch_okx,
}


# ---------- Фандинг ----------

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


async def fetch_funding(exchange: str, token: str) -> Optional[Funding]:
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
    if not cached or time.time() - cached[1] > FUNDING_INTERVAL_CACHE_SEC:
        hours = await api.fetch_funding_interval_hours(session, token)
        if hours and hours > 0:
            cached = (float(hours), time.time())
            _interval_cache[key] = cached
    if not cached:
        logger.warning(f"{exchange} {token}: интервал фандинга неизвестен — считаю 8 ч")
    return Funding(exchange, rate, next_time or None, cached[0] if cached else 8.0)


# ---------- Настройки ----------

def default_settings() -> dict:
    return {k: (list(v) if isinstance(v, list) else v) for k, v in DEFAULT_SETTINGS.items()}


def default_settings_doc() -> dict:
    """Документ настроек для MongoDB со значениями по умолчанию."""
    doc: dict = {"_id": CONFIG_ID}
    for key, (path, _) in SCHEMA.items():
        cur = doc
        *parents, last = path.split(".")
        for part in parents:
            cur = cur.setdefault(part, {})
        value = DEFAULT_SETTINGS[key]
        cur[last] = list(value) if isinstance(value, list) else value
    return doc


def _get_path(doc: dict, path: str):
    cur = doc
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            raise KeyError(path)
        cur = cur[part]
    return cur


def _canon(name: str, allowed) -> Optional[str]:
    return {a.lower(): a for a in allowed}.get(str(name).strip().lower())


def _convert(key: str, value):
    default = DEFAULT_SETTINGS[key]
    if isinstance(default, bool):
        if not isinstance(value, bool):
            raise ValueError
        return value
    if key in ("morning_time", "evening_time"):
        m = re.fullmatch(r"(\d{1,2}):(\d{2})", str(value).strip())
        if not m or int(m.group(1)) > 23 or int(m.group(2)) > 59:
            raise ValueError
        return f"{int(m.group(1)):02d}:{m.group(2)}"
    if key == "timezone":
        try:
            ZoneInfo(str(value))
        except Exception:
            raise ValueError
        return str(value)
    if isinstance(default, (int, float)):
        if isinstance(value, bool):
            raise ValueError
        return int(value) if isinstance(default, int) else float(value)
    if not isinstance(value, list):
        raise ValueError
    if key == "exchanges":
        out = [_canon(v, FETCHERS) for v in value]
        if None in out:
            raise ValueError
        return out
    if key == "funding_level_multipliers":
        out = [float(v) for v in value]
        if not out or any(v <= 0 for v in out) or out != sorted(out):
            raise ValueError
        return out
    return [str(v).strip().upper() for v in value if str(v).strip()]


def merge_settings(doc: Optional[dict]) -> Tuple[dict, List[str]]:
    """Настройки из документа MongoDB → (настройки, список проблем).
    Отсутствующие и некорректные поля берутся из DEFAULT_SETTINGS и попадают в проблемы."""
    settings = default_settings()
    if not doc:
        return settings, ["документ настроек не найден — всё по умолчанию"]
    problems = []
    for key, (path, _) in SCHEMA.items():
        try:
            raw = _get_path(doc, path)
        except KeyError:
            problems.append(f"нет поля {path}")
            continue
        try:
            settings[key] = _convert(key, raw)
        except (TypeError, ValueError):
            problems.append(f"некорректное значение {path} = {raw!r}")
    return settings, problems


# ---------- MongoDB ----------

_mongo_client: Optional[MongoClient] = None


def _db():
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000,
                                    connectTimeoutMS=5000, socketTimeoutMS=10000)
    return _mongo_client[DB_NAME]


async def load_settings() -> Tuple[dict, List[str]]:
    doc = await asyncio.to_thread(lambda: _db()[CONFIG_COLLECTION].find_one({"_id": CONFIG_ID}))
    return merge_settings(doc)


@dataclass
class Position:
    token: str
    earn_ex: str                       # где лежит Earn
    hedge_ex: Optional[str] = None     # где открыт шорт-хедж (None — без хеджа)
    entry_net: Optional[float] = None  # чистая доходность при сохранении, % годовых


class MongoStore:
    async def load_state(self) -> Dict[str, dict]:
        def _load():
            col = _db()[STATE_COLLECTION]
            out, legacy = {}, []
            for d in col.find({}):
                _id = str(d.pop("_id"))
                if _id == DIGEST_STATE_ID or _id.startswith(POS_STATE_PREFIX):
                    out[_id] = d
                else:
                    legacy.append(_id)
            if legacy:   # сигналы старой логики «все токены» больше не нужны
                col.delete_many({"_id": {"$in": legacy}})
                logger.info(f"Earn tracker: удалено старых записей состояния — {len(legacy)}")
            return out
        return await asyncio.to_thread(_load)

    async def save_state(self, state_id: str, doc: dict):
        await asyncio.to_thread(lambda: _db()[STATE_COLLECTION].replace_one({"_id": state_id}, dict(doc), upsert=True))

    async def delete_state(self, state_id: str):
        await asyncio.to_thread(lambda: _db()[STATE_COLLECTION].delete_one({"_id": state_id}))

    async def load_positions(self) -> List[Position]:
        docs = await asyncio.to_thread(lambda: list(_db()[POSITIONS_COLLECTION].find({})))
        out = []
        for d in docs:
            earn_ex = _canon(d.get("earn_exchange") or "", FETCHERS)
            hedge_ex = _canon(d["hedge_exchange"], PERP_EXCHANGES) if d.get("hedge_exchange") else None
            if not earn_ex or (d.get("hedge_exchange") and not hedge_ex):
                logger.warning(f"Earn tracker: у позиции {d.get('_id')} некорректные биржи — пропускаю")
                continue
            out.append(Position(str(d["_id"]).upper(), earn_ex, hedge_ex, d.get("entry_net_apr")))
        return out

    async def save_position(self, pos: Position, now: float):
        doc = {"earn_exchange": pos.earn_ex, "hedge_exchange": pos.hedge_ex,
               "entry_net_apr": pos.entry_net, "added_at": datetime.fromtimestamp(now, timezone.utc)}
        await asyncio.to_thread(lambda: _db()[POSITIONS_COLLECTION].replace_one({"_id": pos.token}, doc, upsert=True))

    async def delete_position(self, token: str) -> bool:
        res = await asyncio.to_thread(lambda: _db()[POSITIONS_COLLECTION].delete_one({"_id": token}))
        return res.deleted_count > 0


# ---------- Расчёты и тексты ----------

@dataclass
class Snapshot:
    rates: Dict[str, Rate]
    best_ex: str
    best: float
    worst_ex: str
    worst: float

    @property
    def diff(self) -> float:
        return self.best - self.worst


def make_snapshot(rates: Dict[str, Rate]) -> Optional[Snapshot]:
    if len(rates) < 2:
        return None
    ordered = sorted(rates.items(), key=lambda kv: kv[1].apr, reverse=True)
    return Snapshot(rates, ordered[0][0], ordered[0][1].apr, ordered[-1][0], ordered[-1][1].apr)


@dataclass
class PositionView:
    pos: Position
    earn_ex: Optional[str]
    earn: Optional[Rate]
    funding: Optional[Funding]

    @property
    def net(self) -> Optional[float]:
        if self.earn is None:
            return None
        if self.pos.hedge_ex is None:
            return self.earn.apr               # без хеджа чистая доходность = ставка Earn
        if self.funding is None:
            return None
        return self.earn.apr + self.funding.apr


def _pct(x: float) -> str:
    return f"{x:.2f}%" if abs(x) < 10 else f"{x:.1f}%"


def _amount(x: float) -> str:
    return f"{x:,.0f}".replace(",", " ") if x >= 1000 else f"{x:g}"


def fmt_funding(f: Funding) -> str:
    return f"{f.rate:+.4f}% / {f.interval_h:g}ч ({f.apr:+.1f}% год.)"


def render_position(v: PositionView, st: dict) -> str:
    p = v.pos
    earn_s = f"💰 Earn {p.earn_ex}: {_pct(v.earn.apr) if v.earn else 'нет данных'}"
    if p.hedge_ex is None:
        hedge_s = "🩳 Без хеджа"
    else:
        hedge_s = f"🩳 Шорт {p.hedge_ex}: {fmt_funding(v.funding) if v.funding else 'нет данных'}"
    net = v.net
    if net is None:
        net_s = "Чистая: нет данных"
    else:
        icon = "✅" if net >= st["min_net_apr"] else "🚨"
        entry = f" (при сохранении {p.entry_net:+.1f}%)" if p.entry_net is not None else ""
        net_s = f"{icon} Чистая: <b>{net:+.1f}% год.</b>{entry}"
    return f"<b>{html.escape(p.token)}</b>\n   {earn_s}\n   {hedge_s}\n   {net_s}"


def render_net_alert(v: PositionView, st: dict, kind: str, prev: Optional[float] = None) -> str:
    t, net, thr = html.escape(v.pos.token), v.net, st["min_net_apr"]
    if kind == "open":
        head = f"🚨 <b>{t}: чистая доходность {'в минусе' if thr == 0 else f'ниже {thr:g}%'}</b>"
    elif kind == "worse":
        head = f"📉 <b>{t}: чистая доходность снизилась ещё</b> ({prev:+.1f}% → {net:+.1f}%)"
    else:
        head = f"✅ <b>{t}: чистая доходность снова выше порога</b>"
    return head + "\n\n" + render_position(v, st)


def render_funding_alert(v: PositionView, level: int, minutes_left: float, escalated: bool) -> str:
    f, t = v.funding, html.escape(v.pos.token)
    head = (f"{LEVEL_EMOJI.get(level, '🔴')} <b>{t} · фандинг {f.exchange} {f.rate:+.4f}% за расчёт</b>"
            + (" — уровень вырос" if escalated else ""))
    lines = [head, f"Расчёт через {max(0, round(minutes_left))} мин · интервал {f.interval_h:g}ч → {f.apr:+.1f}% год."]
    if v.earn is not None and v.net is not None:
        lines.append(f"Earn {v.pos.earn_ex} {_pct(v.earn.apr)} → чистая <b>{v.net:+.1f}% год.</b>")
    return "\n".join(lines)


def chunk_messages(header: str, blocks: List[str], sep: str = "\n\n") -> List[str]:
    """Режет блоки на сообщения <= TG_CHUNK_LIMIT."""
    chunks, text, count = [], header, 0
    for block in blocks:
        candidate = text + sep + block
        if count and len(candidate) > TG_CHUNK_LIMIT:
            chunks.append(text)
            text, count = header + " (продолжение)" + sep + block, 1
        else:
            text, count = candidate, count + 1
    chunks.append(text)
    return chunks


# ---------- Команды ----------

CMD_ALIASES = {
    "add": "add", "добавить": "add", "добавь": "add",
    "edit": "add", "изменить": "add", "измени": "add",
    "delete": "delete", "del": "delete", "remove": "delete", "rm": "delete", "удалить": "delete", "удали": "delete",
    "list": "list", "список": "list", "позиции": "list",
    "top": "top", "топ": "top", "сводка": "top",
    "help": "help", "start": "help", "помощь": "help",
}
BOT_COMMANDS = [
    {"command": "add", "description": "Добавить позицию: /add ТОКЕН, биржи — кнопками"},
    {"command": "edit", "description": "Изменить биржи позиции"},
    {"command": "delete", "description": "Убрать позицию"},
    {"command": "list", "description": "Мои позиции и чистая доходность"},
    {"command": "top", "description": "Сводка прямо сейчас"},
    {"command": "help", "description": "Справка"},
]
USAGE = (
    "<b>Команды</b>\n"
    "/add ТОКЕН — добавить позицию: бот спросит кнопками, где Earn и где шорт\n"
    "/edit — поменять биржи позиции\n"
    "/delete — убрать позицию\n"
    "/list — позиции, чистая доходность, кнопки «изменить/удалить»\n"
    "/top — сводка прямо сейчас\n\n"
    f"Earn: {', '.join(FETCHERS)}\nШорт: {', '.join(PERP_EXCHANGES)}"
)
TOKEN_RE = re.compile(r"[A-Z0-9]{1,20}")
CANCEL_BTN = ("✖ Отмена", "x")
AWAIT_TOKEN_SEC = 600                   # сколько ждать тикер после /add без аргумента
ASK_TOKEN_KB = {"force_reply": True, "input_field_placeholder": "Тикер, например BARD"}


def _kb(rows: List[List[Tuple[str, str]]]) -> dict:
    return {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in row] for row in rows]}


def _rows(buttons: List[Tuple[str, str]], per_row: int) -> List[List[Tuple[str, str]]]:
    return [buttons[i:i + per_row] for i in range(0, len(buttons), per_row)]


Screen = Tuple[str, Optional[dict]]     # (текст, клавиатура)


# ---------- Трекер ----------

SendFn = Callable[[str, bool], Awaitable[bool]]
FundingFn = Callable[[str, str], Awaitable[Optional[Funding]]]


class EarnTracker:
    def __init__(self, earn_fetchers: Dict[str, Callable[[], Awaitable[Dict[str, Rate]]]], funding_fetch: FundingFn,
                 send: SendFn, tg, store, allowed_chats: List[str],
                 clock: Callable[[], float] = time.time, pause: Callable[[float], Awaitable] = asyncio.sleep):
        self.earn_fetchers = earn_fetchers
        self.funding_fetch = funding_fetch
        self.send = send
        self.tg = tg                             # reply(chat, text, kb) / edit(chat, msg, text, kb) / answer(cb_id)
        self.store = store
        self.allowed_chats = {str(c) for c in allowed_chats}
        self.clock = clock
        self.pause = pause
        self.settings = default_settings()
        self.earn: Dict[str, Dict[str, Rate]] = {}
        self.earn_ts = 0.0
        self.pstate: Dict[str, dict] = {}        # токен → состояние алертов позиции (как в MongoDB)
        self.digest_sent: Dict[str, str] = {}    # morning/evening → дата последней отправки
        self.streaks: Dict[Tuple[str, str], int] = {}
        self.fail_streak: Dict[str, int] = {}
        self.outage_reported: Set[str] = set()
        self.config_problems_reported: Optional[Tuple[str, ...]] = None
        self.awaiting_token: Dict[str, float] = {}   # чат → когда спросили тикер после /add без аргумента

    # --- состояние ---

    async def load_state(self):
        docs = await self.store.load_state()
        for state_id, doc in docs.items():
            if state_id == DIGEST_STATE_ID:
                self.digest_sent = {k: v for k, v in doc.items() if k in ("morning", "evening")}
            else:
                self.pstate[state_id[len(POS_STATE_PREFIX):]] = doc
        logger.info(f"Earn tracker: состояние загружено (позиций с алертами: {len(self.pstate)})")

    async def _save_pos_state(self, token: str):
        try:
            if self.pstate.get(token):
                await self.store.save_state(POS_STATE_PREFIX + token, self.pstate[token])
            else:
                await self.store.delete_state(POS_STATE_PREFIX + token)
        except Exception as e:
            logger.error(f"Earn tracker: не удалось сохранить состояние {token}: {e}")

    def _forget(self, token: str):
        self.pstate.pop(token, None)
        for key in [k for k in self.streaks if k[0] == token]:
            self.streaks.pop(key)

    def _streak(self, key: Tuple[str, str], cond: bool) -> int:
        if cond:
            self.streaks[key] = self.streaks.get(key, 0) + 1
            return self.streaks[key]
        self.streaks.pop(key, None)
        return 0

    # --- предупреждения ---

    async def report_config_problems(self, problems: List[str]):
        """Один тихий алерт на каждый новый набор проблем с настройками; исправили — сбрасываем."""
        key = tuple(problems)
        if not problems:
            if self.config_problems_reported:
                logger.info("Earn tracker: настройки в MongoDB снова в порядке")
            self.config_problems_reported = None
            return
        if key == self.config_problems_reported:
            return
        logger.warning(f"Earn tracker: проблемы с настройками: {'; '.join(problems)}")
        text = (f"⚠️ <b>Earn tracker: проблемы с настройками</b> "
                f"({html.escape(DB_NAME)}.{html.escape(CONFIG_COLLECTION)}, _id \"{CONFIG_ID}\")\n"
                + "\n".join(f"• {html.escape(p)}" for p in problems)
                + "\n\nДля этих полей использую значения по умолчанию.")
        if await self.send(text, True):
            self.config_problems_reported = key

    async def _track_outages(self, st: dict, data: dict, failed: Set[str]):
        for ex in data:
            self.fail_streak[ex] = 0
            if ex in self.outage_reported and await self.send(f"✅ Earn tracker: {ex} снова отдаёт ставки", True):
                self.outage_reported.discard(ex)
        for ex in failed:
            self.fail_streak[ex] = self.fail_streak.get(ex, 0) + 1
            if self.fail_streak[ex] >= st["outage_alert_checks"] and ex not in self.outage_reported:
                minutes = self.fail_streak[ex] * EARN_REFRESH_SEC // 60
                text = (f"⚠️ Earn tracker: {ex} не отдаёт ставки Earn уже ~{minutes} мин. "
                        f"Пока биржа не ответит, в сводках и позициях — её последние известные ставки.")
                if await self.send(text, True):
                    self.outage_reported.add(ex)

    # --- данные ---

    async def fetch_all(self, exchanges: List[str]) -> Tuple[Dict[str, Dict[str, Rate]], Set[str]]:
        names = [e for e in exchanges if e in self.earn_fetchers]
        results = await asyncio.gather(*(self.earn_fetchers[n]() for n in names), return_exceptions=True)
        data, failed = {}, set()
        for name, res in zip(names, results):
            if isinstance(res, asyncio.CancelledError):
                raise res
            if isinstance(res, BaseException):
                failed.add(name)
                logger.warning(f"{name}: не удалось получить ставки Earn: {res}")
            else:
                data[name] = res
        return data, failed

    async def refresh_earn(self, st: dict, force: bool = False):
        if not force and self.earn and self.clock() - self.earn_ts < EARN_REFRESH_SEC:
            return
        self.earn_ts = self.clock()
        data, failed = await self.fetch_all(st["exchanges"])
        await self._track_outages(st, data, failed)
        if data:
            # для упавших бирж оставляем последние известные ставки
            merged = {ex: d for ex, d in self.earn.items() if ex in st["exchanges"]}
            merged.update(data)
            self.earn = merged

    def best_earn(self, token: str, exchanges: List[str]) -> Tuple[Optional[str], Optional[Rate]]:
        found = [(ex, self.earn[ex][token]) for ex in exchanges if token in self.earn.get(ex, {})]
        if not found:
            return None, None
        return max(found, key=lambda x: x[1].apr)

    async def _safe_funding(self, exchange: str, token: str) -> Optional[Funding]:
        try:
            return await self.funding_fetch(exchange, token)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"{exchange} {token}: не удалось получить фандинг: {e}")
            return None

    async def view(self, pos: Position, st: dict) -> PositionView:
        earn = self.earn.get(pos.earn_ex, {}).get(pos.token)
        funding = await self._safe_funding(pos.hedge_ex, pos.token) if pos.hedge_ex else None
        return PositionView(pos, pos.earn_ex, earn, funding)

    # --- позиции: алерты ---

    async def check_positions(self, st: dict):
        positions = await self.store.load_positions()
        tokens = {p.token for p in positions}
        for token in [t for t in self.pstate if t not in tokens]:   # позицию удалили (в т.ч. в MongoDB)
            self._forget(token)
            await self._save_pos_state(token)
        views = await asyncio.gather(*(self.view(p, st) for p in positions))
        for v in views:
            await self._check_net(v, st)
            if v.pos.hedge_ex:
                await self._check_funding(v, st)

    async def _check_net(self, v: PositionView, st: dict):
        net, token = v.net, v.pos.token
        if net is None:
            return                      # нет данных — не делаем выводов
        s = self.pstate.setdefault(token, {})
        confirm = max(1, st["confirm_checks"])
        if not s.get("net_open"):
            if self._streak((token, "net_bad"), net < st["min_net_apr"]) >= confirm:
                if await self.send(render_net_alert(v, st, "open"), False):
                    s["net_open"], s["net_alerted"] = True, net
                    self.streaks.pop((token, "net_bad"), None)
                    await self._save_pos_state(token)
            return
        ok = net >= st["min_net_apr"] + st["net_rearm_pp"]
        if self._streak((token, "net_ok"), ok) >= confirm:
            if await self.send(render_net_alert(v, st, "recover"), True):
                s.pop("net_open", None)
                s.pop("net_alerted", None)
                self.streaks.pop((token, "net_ok"), None)
                await self._save_pos_state(token)
            return
        if ok:
            return
        worse = net <= s.get("net_alerted", net) - st["net_escalation_pp"]
        if self._streak((token, "net_worse"), worse) >= confirm:
            prev = s.get("net_alerted", net)
            if await self.send(render_net_alert(v, st, "worse", prev), False):
                s["net_alerted"] = net
                self.streaks.pop((token, "net_worse"), None)
                await self._save_pos_state(token)

    async def _check_funding(self, v: PositionView, st: dict):
        f, token = v.funding, v.pos.token
        if f is None:
            return
        s = self.pstate.setdefault(token, {})
        confirm = max(1, st["confirm_checks"])
        thr = st["funding_threshold"]
        level = sum(1 for m in st["funding_level_multipliers"] if f.rate <= thr * m)

        if s.get("funding_open"):
            recovered = f.rate > thr * (1 - st["funding_rearm_ratio"])
            if self._streak((token, "f_ok"), recovered) >= confirm:
                text = f"✅ <b>{html.escape(token)} · фандинг {f.exchange} снова выше порога</b>: {fmt_funding(f)}"
                if await self.send(text, True):
                    s.pop("funding_open", None)
                    self.streaks.pop((token, "f_ok"), None)
                    await self._save_pos_state(token)
                return

        if f.next_time is None:
            return
        minutes_left = (f.next_time - self.clock() * 1000) / 60000
        in_window = 0 <= minutes_left <= st["funding_window_min"]
        if self._streak((token, "f_bad"), in_window and level >= 1) < confirm:
            return
        alerted = s.setdefault("funding_alerted", {})       # "биржа:время расчёта" → уровень алерта
        key = f"{f.exchange}:{f.next_time}"
        prev = alerted.get(key, 0)
        if level <= prev:
            return                                           # по этому расчёту уже сообщили
        if await self.send(render_funding_alert(v, level, minutes_left, prev > 0), False):
            alerted[key] = level
            while len(alerted) > 20:
                alerted.pop(next(iter(alerted)))
            s["funding_open"] = True
            await self._save_pos_state(token)

    # --- сводки ---

    async def position_views(self, st: dict) -> List[PositionView]:
        positions = await self.store.load_positions()
        return list(await asyncio.gather(*(self.view(p, st) for p in sorted(positions, key=lambda p: p.token))))

    async def build_digest(self, st: dict, title: str) -> List[str]:
        if len(self.earn) < 2:
            return []
        excluded = {t.upper() for t in st["exclude_tokens"]}
        rows = []
        for token in set().union(*(d.keys() for d in self.earn.values())):
            if token.upper() in excluded:
                continue
            s = make_snapshot({ex: d[token] for ex, d in self.earn.items() if token in d})
            if s is not None and s.best >= st["min_best_apr"]:
                rows.append((token, s))
        rows.sort(key=lambda r: r[1].diff, reverse=True)
        rows = rows[:max(1, min(50, st["top_n"]))]
        fundings = await asyncio.gather(*(self._safe_funding(s.best_ex, t) for t, s in rows))

        blocks, tiered = [], False
        for i, ((token, s), f) in enumerate(zip(rows, fundings), 1):
            parts = []
            for ex, rate in sorted(s.rates.items(), key=lambda kv: kv[1].apr, reverse=True):
                mark = "🟢 " if ex == s.best_ex else "🔴 " if ex == s.worst_ex else ""
                star = "*" if rate.cap else ""
                tiered |= bool(rate.cap)
                parts.append(f"{mark}{ex} {_pct(rate.apr)}{star}")
            fund = f"фандинг {s.best_ex}: {fmt_funding(f)}" if f else f"перпа на {s.best_ex} нет"
            blocks.append(f"{i}. <b>{html.escape(token)}</b> — {s.diff:.0f} п.п.\n   {' · '.join(parts)}\n   {fund}")
        if not blocks:
            blocks.append(f"Нет токенов с лучшей ставкой ≥ {st['min_best_apr']:g}%")
        if tiered:
            blocks.append("<i>* ступенчатая ставка — максимум только на первые N токенов</i>")

        views = await self.position_views(st)
        if views:
            blocks.append("💼 <b>Ваши позиции</b>\n\n" + "\n\n".join(render_position(v, st) for v in views))
        header = f"{title}\nТоп-{len(rows)} разниц ставок Earn (гибкие, лучшая ≥ {st['min_best_apr']:g}%)"
        return chunk_messages(header, blocks)

    async def _send_chunks(self, chat_id: Optional[str], texts: List[str]) -> bool:
        """Первое сообщение со звуком, остальные без. True — если первое доставлено."""
        first_ok = False
        for i, text in enumerate(texts):
            if i:
                await self.pause(1)
            ok = await (self.tg.reply(chat_id, text) if chat_id else self.send(text, i > 0))
            if i == 0:
                first_ok = ok
                if not ok:
                    return False
        return first_ok

    async def check_digest(self, st: dict):
        tz = ZoneInfo(st["timezone"])
        now = datetime.fromtimestamp(self.clock(), tz)
        today = now.date().isoformat()
        for slot, title in (("morning", "☀️ <b>Утренняя сводка Earn</b>"), ("evening", "🌙 <b>Вечерняя сводка Earn</b>")):
            if not st[f"{slot}_enabled"] or self.digest_sent.get(slot) == today:
                continue
            hh, mm = map(int, st[f"{slot}_time"].split(":"))
            at = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if not (at <= now < at + DIGEST_GRACE):
                continue
            texts = await self.build_digest(st, f"{title} · {now:%d.%m %H:%M}")
            if not texts:
                logger.warning("Earn tracker: нет ставок для сводки — попробую на следующем проходе")
                continue
            if await self._send_chunks(None, texts):
                self.digest_sent[slot] = today
                try:
                    await self.store.save_state(DIGEST_STATE_ID, dict(self.digest_sent))
                except Exception as e:
                    logger.error(f"Earn tracker: не удалось сохранить отметку сводки: {e}")

    # --- команды и кнопки ---

    async def handle_command(self, text: str, chat_id: str) -> List[Screen]:
        parts = text.strip().split()
        if not parts:
            return []
        cmd = CMD_ALIASES.get(parts[0].lstrip("/").split("@")[0].lower())
        args, st = parts[1:], self.settings
        asked = self.awaiting_token.pop(chat_id, None)
        if cmd is None and asked is not None and self.clock() - asked < AWAIT_TOKEN_SEC and len(parts) == 1:
            token = parts[0].upper().lstrip("$")          # ответ на «Какой токен добавить?»
            if TOKEN_RE.fullmatch(token):
                return [await self.screen_earn(token, st)]
        if cmd in ("add", "delete"):
            token = args[0].upper().lstrip("$") if args else ""
            if token and not TOKEN_RE.fullmatch(token):
                return [("Некорректный тикер — только латиница и цифры, например <code>BARD</code>", None)]
            if cmd == "add":
                if token:
                    return [await self.screen_earn(token, st)]
                if parts[0].lstrip("/").split("@")[0].lower() not in ("edit", "изменить", "измени"):
                    self.awaiting_token[chat_id] = self.clock()
                    return [("➕ Какой токен добавить? Напишите тикер, например <code>BARD</code>", ASK_TOKEN_KB)]
                return [await self.screen_pick("e", "✏️ Какую позицию изменить?")]
            return [await self.screen_delete(token) if token else await self.screen_pick("d", "🗑 Какую позицию убрать?")]
        if cmd == "list":
            return await self.screen_list(st)
        if cmd == "top":
            await self.refresh_earn(st)
            texts = await self.build_digest(st, "📊 <b>Сводка Earn по запросу</b>")
            if not texts:
                return [("Нет данных по ставкам Earn — попробуйте через пару минут", None)]
            await self._send_chunks(chat_id, texts)
            return []
        return [(USAGE, None)]

    async def handle_callback(self, data: str) -> Screen:
        """Нажатие кнопки → новое содержимое того же сообщения."""
        st = self.settings
        parts = data.split("|")
        kind, args = parts[0], parts[1:]
        if kind == "x":
            return "Отменено", None
        token = args[0] if args else ""
        if not TOKEN_RE.fullmatch(token):
            return "Кнопка устарела — начните заново: /add ТОКЕН", None
        if kind == "e" and len(args) == 1:
            return await self.screen_earn(token, st)
        if kind == "d" and len(args) == 1:
            return await self.screen_delete(token)
        if kind == "D" and len(args) == 1:
            return await self.do_delete(token)
        earn_ex = _canon(args[1], FETCHERS) if len(args) > 1 else None
        if not earn_ex:
            return "Кнопка устарела — начните заново: /add ТОКЕН", None
        if kind == "h" and len(args) == 2:
            return await self.screen_hedge(token, earn_ex, st)
        if kind in ("c", "s") and len(args) == 3:
            hedge_ex = None if args[2] == "-" else _canon(args[2], PERP_EXCHANGES)   # "-" — без хеджа
            if args[2] == "-" or hedge_ex:
                if kind == "c":
                    return await self.screen_confirm(token, earn_ex, hedge_ex, st)
                return await self.do_save(token, earn_ex, hedge_ex, st)
        return "Кнопка устарела — начните заново: /add ТОКЕН", None

    async def _find_position(self, token: str) -> Optional[Position]:
        return next((p for p in await self.store.load_positions() if p.token == token), None)

    async def screen_earn(self, token: str, st: dict) -> Screen:
        await self.refresh_earn(st)
        t = html.escape(token)
        opts = sorted(((ex, self.earn[ex][token]) for ex in st["exchanges"] if token in self.earn.get(ex, {})),
                      key=lambda x: x[1].apr, reverse=True)
        if not opts:
            return f"{t} нет в гибком Earn на {', '.join(st['exchanges'])}", None
        existing = await self._find_position(token)
        head = f"{'✏️ Изменение позиции' if existing else '➕ Новая позиция'} <b>{t}</b> · шаг 1 из 2"
        if existing:
            head += f"\nСейчас: Earn {existing.earn_ex}, {('шорт ' + existing.hedge_ex) if existing.hedge_ex else 'без хеджа'}"
        buttons = [(f"{ex} · {_pct(r.apr)}{'*' if r.cap else ''}", f"h|{token}|{ex}") for ex, r in opts]
        note = "\n<i>* ступенчатая ставка — максимум только на первые N токенов</i>" if any(r.cap for _, r in opts) else ""
        return head + "\n\n💰 <b>На какой бирже Earn?</b>" + note, _kb(_rows(buttons, 3) + [[CANCEL_BTN]])

    async def screen_hedge(self, token: str, earn_ex: str, st: dict) -> Screen:
        await self.refresh_earn(st)
        t, rate = html.escape(token), self.earn.get(earn_ex, {}).get(token)
        if rate is None:
            return f"На {earn_ex} больше нет гибкого Earn по {t}", _kb([[("← Назад", f"e|{token}"), CANCEL_BTN]])
        found = [f for f in await asyncio.gather(*(self._safe_funding(ex, token) for ex in PERP_EXCHANGES)) if f]
        found.sort(key=lambda f: f.apr, reverse=True)       # сверху — где шорт дешевле всего
        buttons = [(f"{f.exchange} · {f.apr:+.0f}% год.", f"c|{token}|{earn_ex}|{f.exchange}") for f in found]
        text = (f"<b>{t}</b> · шаг 2 из 2\n💰 Earn: {earn_ex} — {_pct(rate.apr)}\n\n"
                f"🩳 <b>На какой бирже открыт шорт-хедж?</b>\n<i>На кнопках — фандинг шорта в годовых</i>")
        if not found:
            text += "\n\nUSDT-перпа ни на одной бирже нет."
        rows = _rows(buttons, 2) + [[("Без хеджа", f"c|{token}|{earn_ex}|-")], [("← Назад", f"e|{token}"), CANCEL_BTN]]
        return text, _kb(rows)

    async def screen_confirm(self, token: str, earn_ex: str, hedge_ex: Optional[str], st: dict) -> Screen:
        v = await self.view(Position(token, earn_ex, hedge_ex), st)
        back = [("← Изменить", f"e|{token}"), CANCEL_BTN]
        if v.earn is None:
            return f"На {earn_ex} больше нет гибкого Earn по {html.escape(token)}", _kb([back])
        if hedge_ex and v.funding is None:
            return f"Не удалось получить фандинг {hedge_ex} по {html.escape(token)} — попробуйте ещё раз", _kb([back])
        text = f"<b>Проверьте позицию:</b>\n\n{render_position(v, st)}"
        return text, _kb([[("✅ Сохранить", f"s|{token}|{earn_ex}|{hedge_ex or '-'}")], back])

    async def do_save(self, token: str, earn_ex: str, hedge_ex: Optional[str], st: dict) -> Screen:
        await self.refresh_earn(st)
        v = await self.view(Position(token, earn_ex, hedge_ex), st)
        if v.earn is None or (hedge_ex and v.funding is None):
            return "Не удалось получить ставки для сохранения — попробуйте ещё раз", _kb([[("← Изменить", f"e|{token}"), CANCEL_BTN]])
        pos = Position(token, earn_ex, hedge_ex, v.net)
        await self.store.save_position(pos, self.clock())
        self._forget(token)
        await self._save_pos_state(token)
        v.pos = pos
        return "✅ <b>Позиция сохранена</b>\n\n" + render_position(v, st), None

    async def screen_pick(self, kind: str, title: str) -> Screen:
        """Выбор позиции кнопками (для /edit и /delete без тикера)."""
        tokens = sorted(p.token for p in await self.store.load_positions())
        if not tokens:
            return "Позиций нет. Добавьте: <code>/add ТОКЕН</code>", None
        return title, _kb(_rows([(t, f"{kind}|{t}") for t in tokens], 3) + [[CANCEL_BTN]])

    async def screen_delete(self, token: str) -> Screen:
        t = html.escape(token)
        if not await self._find_position(token):
            return f"{t} нет в позициях", None
        return f"🗑 Удалить позицию <b>{t}</b>?", _kb([[("🗑 Да, удалить", f"D|{token}"), CANCEL_BTN]])

    async def do_delete(self, token: str) -> Screen:
        deleted = await self.store.delete_position(token)
        self._forget(token)
        await self._save_pos_state(token)
        t = html.escape(token)
        return (f"🗑 {t} убран из позиций" if deleted else f"{t} нет в позициях"), None

    async def screen_list(self, st: dict) -> List[Screen]:
        await self.refresh_earn(st)
        views = await self.position_views(st)
        if not views:
            return [("Позиций нет. Добавьте: <code>/add ТОКЕН</code>", None)]
        texts = chunk_messages("💼 <b>Ваши позиции</b>", [render_position(v, st) for v in views])
        buttons = [[(f"✏️ {v.pos.token}", f"e|{v.pos.token}"), (f"🗑 {v.pos.token}", f"d|{v.pos.token}")] for v in views]
        return [(t, None) for t in texts[:-1]] + [(texts[-1], _kb(buttons))]

    async def process_update(self, update: dict, started_at: float):
        cb = update.get("callback_query")
        msg = (cb or {}).get("message") or update.get("message") or {}
        chat_id = str((msg.get("chat") or {}).get("id", ""))
        if chat_id not in self.allowed_chats:
            logger.warning(f"Earn tracker: запрос из чужого чата {_mask(chat_id)} — игнорирую")
            if cb:
                await self.tg.answer(cb["id"])
            return
        if cb:
            await self.tg.answer(cb["id"])          # убираем «часики» на кнопке сразу
            try:
                text, kb = await self.handle_callback(cb.get("data") or "")
            except Exception as e:
                logger.exception(f"Earn tracker: ошибка кнопки: {e}")
                text, kb = "⚠️ Ошибка, попробуйте ещё раз: /add ТОКЕН", None
            await self.tg.edit(chat_id, msg.get("message_id"), text, kb)
            return
        text = msg.get("text") or ""
        if not text or msg.get("date", 0) < started_at - 60:
            return                                  # команды, отправленные до перезапуска, не выполняем
        try:
            replies = await self.handle_command(text, chat_id)
        except Exception as e:
            logger.exception(f"Earn tracker: ошибка команды: {e}")
            replies = [("⚠️ Ошибка при выполнении команды, попробуйте ещё раз", None)]
        for reply_text, kb in replies:
            await self.tg.reply(chat_id, reply_text, kb)

    async def poll_commands(self, get_updates: Callable[[Optional[int]], Awaitable[list]], started_at: float):
        offset = None
        while True:
            try:
                updates = await get_updates(offset)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"Earn tracker: getUpdates: {_clean(e)}")
                await self.pause(10)
                continue
            for update in updates:
                offset = update["update_id"] + 1
                await self.process_update(update, started_at)

    # --- главный цикл ---

    async def run_loop(self):
        while True:
            started = time.monotonic()
            try:
                self.settings, problems = await load_settings()
                await self.report_config_problems(problems)
            except Exception as e:
                # MongoDB недоступна — это не проблема настроек, работаем на последних прочитанных
                logger.warning(f"Earn tracker: конфиг из MongoDB не прочитан, беру прошлые настройки: {e}")
            st = self.settings
            if st["global_tracking"]:
                for step in (self.refresh_earn, self.check_positions, self.check_digest):
                    try:
                        await step(st)
                    except Exception as e:
                        logger.exception(f"Earn tracker: ошибка шага {step.__name__}: {e}")
            interval = max(MIN_INTERVAL_SEC, st["check_interval_sec"])
            await asyncio.sleep(max(1.0, interval - (time.monotonic() - started)))


# ---------- Telegram ----------

def _clean(e) -> str:
    """Текст ошибки без токена бота (aiohttp кладёт URL с токеном в сообщения об ошибках)."""
    return str(e).replace(BOT_TOKEN, "***") if BOT_TOKEN else str(e)


async def _tg_api(method: str, **params):
    session = await SessionManager.get_session()
    async with session.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", json=params) as resp:
        data = await resp.json(content_type=None)
    if not data.get("ok"):
        raise RuntimeError(f"{method}: {data.get('error_code')} {data.get('description')}")
    return data["result"]


async def _get_updates(offset: Optional[int]) -> list:
    params = {"timeout": 25, "allowed_updates": ["message", "callback_query"]}   # < 30 с — таймаут aiohttp-сессии
    if offset is not None:
        params["offset"] = offset
    return await _tg_api("getUpdates", **params)


async def _send_all(text: str, silent: bool) -> bool:
    return bool(await TelegramManager.send_html(BOT_TOKEN, CHAT_IDS, text, silent=silent))


class TelegramUI:
    """Ответы на команды и кнопки через Bot API (с inline-клавиатурами)."""

    async def reply(self, chat_id: str, text: str, kb: Optional[dict] = None) -> bool:
        params = {"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
        if kb:
            params["reply_markup"] = kb
        try:
            await _tg_api("sendMessage", **params)
            return True
        except Exception as e:
            logger.error(f"Earn tracker: не удалось ответить в {_mask(chat_id)}: {_clean(e)}")
            return False

    async def edit(self, chat_id: str, message_id: int, text: str, kb: Optional[dict] = None) -> bool:
        params = {"chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": "HTML",
                  "disable_web_page_preview": True}
        if kb:
            params["reply_markup"] = kb
        try:
            await _tg_api("editMessageText", **params)
            return True
        except Exception as e:
            if "not modified" in str(e):
                return True
            logger.error(f"Earn tracker: не удалось обновить сообщение в {_mask(chat_id)}: {_clean(e)}")
            return False

    async def answer(self, callback_id: str, text: Optional[str] = None):
        try:
            await _tg_api("answerCallbackQuery", callback_query_id=callback_id, **({"text": text} if text else {}))
        except Exception as e:
            logger.warning(f"Earn tracker: answerCallbackQuery: {_clean(e)}")


async def run_earn_tracker():
    if not BOT_TOKEN or not CHAT_IDS:
        logger.error("Earn tracker: EARN_TRACKER_BOT_TOKEN или EARN_TRACKER_CHAT_IDS не заданы — не запускаюсь")
        return
    tracker = EarnTracker(FETCHERS, fetch_funding, _send_all, TelegramUI(), MongoStore(), CHAT_IDS)
    while True:
        try:
            await tracker.load_state()
            break
        except Exception as e:
            # без состояния после рестарта пришли бы повторные алерты — ждём MongoDB
            logger.error(f"Earn tracker: MongoDB недоступна, повтор через 60 с: {e}")
            await asyncio.sleep(60)
    started_at = time.time()
    try:
        await _tg_api("setMyCommands", commands=BOT_COMMANDS)
    except Exception as e:
        logger.warning(f"Earn tracker: не удалось задать меню команд: {_clean(e)}")
    logger.info("Earn tracker запущен")
    await asyncio.gather(tracker.run_loop(), tracker.poll_commands(_get_updates, started_at))


if __name__ == "__main__":
    asyncio.run(run_earn_tracker())
