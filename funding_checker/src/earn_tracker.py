"""Earn Tracker — фарм процентов Simple Earn с хеджем шортом.

1) Сводки утром и вечером (по умолчанию 08:00 и 18:00 по Киеву): топ-N токенов по чистой доходности
   (лучший Earn + фандинг самого дешёвого шорта из Binance, OKX, Bybit), под каждым — фандинг на трёх биржах,
   блок «Ваши позиции» и кнопка «✅ Участвую» (токены сводки — в состоянии list:<id>).
2) Позиции (вилка Earn + шорт): «✅ Участвую» или /add → биржа Earn → биржа шорта → количество → маржа USDT (кросс).
   Цена входа фиксируется сама (перп биржи хеджа или Binance/Bybit/OKX). Алерты:
   • выгодность: чистая = Earn (с учётом ступеней на ваше количество) + средний фандинг за funding_avg_hours;
     🟢 / 🟡 ниже net_warn_apr / 🔴 ниже min_net_apr; состояние должно продержаться net_confirm_min минут,
     ухудшение — со звуком (+ подсказка, если шорт на другой бирже дешевле), улучшение — тихо и с запасом
     net_rearm_pp; одно и то же состояние — не чаще раза в net_cooldown_h часов;
   • цена (риск шорта): рост от базы на price_levels (🟡/🟠/🔴), резкий рост за окна sharp_minutes на sharp_pct,
     путь до примерной ликвидации liq_levels %; всё — одним сообщением, повтор только на более высоком уровне,
     уровень взводится после отката; «🔁 Перебалансировал» переносит базу на текущую цену;
   • фандинг на бирже хеджа ниже порога — только в окне перед расчётом, не чаще раза на расчёт.
3) Команды боту (только из чатов EARN_TRACKER_CHAT_IDS): /add, /edit, /delete, /list, /top, /help.
   Биржи — кнопками, количество и маржа — числом в чат; данные выбора лежат в callback_data кнопок.
   Путь до ликвидации ≥ wake_liq_level-го уровня (70%) — будильник: повтор со звуком каждые wake_repeat_sec
   до wake_minutes минут, пока не нажмут «✅ Вижу» или цена не отойдёт.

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
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Dict, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from pymongo import MongoClient

from utils.http import SessionManager
from utils.telegram import TelegramManager, _mask
from utils.funding import PERP_EXCHANGES, Funding, fetch_funding
from utils import perp_market
from utils.stables import is_stable
from utils.tg_bot import BotApi, kb as _kb, rows as _rows, force_reply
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
LIST_STATE_PREFIX = "list:"           # токены отправленной сводки — для кнопки «✅ Участвую»
KEEP_DIGEST_LISTS = 14

EARN_REFRESH_SEC = 300                # ставки Earn меняются не чаще раза в час — 5 минут достаточно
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
    "top_n":                     ("digest.top_n", 5),
    "min_best_apr":              ("digest.min_best_apr", 20.0),
    "check_interval_sec":        ("positions.check_interval_sec", 60),
    "confirm_checks":            ("positions.confirm_checks", 2),
    "min_net_apr":               ("positions.min_net_apr", 0.0),
    "net_warn_apr":              ("positions.net_warn_apr", 20.0),
    "net_rearm_pp":              ("positions.net_rearm_pp", 10.0),
    "net_confirm_min":           ("positions.net_confirm_min", 60),
    "net_cooldown_h":            ("positions.net_cooldown_h", 6.0),
    "funding_avg_hours":         ("positions.funding_avg_hours", 8.0),
    "price_levels":              ("positions.price_levels", [3.0, 5.0, 10.0]),
    "price_rearm_pp":            ("positions.price_rearm_pp", 1.5),
    "sharp_minutes":             ("positions.sharp_minutes", [15, 60, 240]),
    "sharp_pct":                 ("positions.sharp_pct", [3.0, 5.0, 10.0]),
    "liq_levels":                ("positions.liq_levels", [50.0, 70.0, 85.0]),
    "maint_margin_pct":          ("positions.maint_margin_pct", 1.0),
    "wake_liq_level":            ("positions.wake_liq_level", 2),
    "wake_repeat_sec":           ("positions.wake_repeat_sec", 60),
    "wake_minutes":              ("positions.wake_minutes", 30),
    "funding_threshold":         ("positions.funding_threshold", -0.1),
    "funding_level_multipliers": ("positions.funding_level_multipliers", [1, 3, 10]),
    "funding_window_min":        ("positions.funding_window_min", 10),
    "funding_rearm_ratio":       ("positions.funding_rearm_ratio", 0.2),
}
RISK_NAME = {1: "низкий", 2: "средний", 3: "высокий"}
LIQ_REARM_PP = 10.0                  # уровень «до ликвидации» взводится снова после отката на 10 п.п. пути
HEDGE_TIP_PP = 20.0                  # подсказать другую биржу для шорта, если там дешевле на 20+ п.п. годовых
# Биржи, чей текущий фандинг показывается под каждым токеном в сводке; на лучшей из них считается хедж
DIGEST_FUNDING_EXCHANGES = ["Binance", "OKX", "Bybit"]
DIGEST_FUNDING_CONCURRENCY = 6       # одновременных запросов фандинга при сборе сводки

DEFAULT_SETTINGS = {key: default for key, (_, default) in SCHEMA.items()}


# ---------- Ставки Earn ----------

@dataclass
class Rate:
    apr: float                    # % годовых: максимальная ставка гибкого продукта
    cap: Optional[float] = None   # для ступенчатой ставки — до какого объёма токенов она действует
    base: Optional[float] = None  # ставка сверх cap (если биржа её отдаёт)


def effective_apr(rate: "Rate", amount: Optional[float]) -> float:
    """Средняя ставка на amount токенов: максимум только на первые cap, дальше — base."""
    if not rate.cap or not amount or amount <= rate.cap or rate.base is None:
        return rate.apr
    return (rate.apr * rate.cap + rate.base * (amount - rate.cap)) / amount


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
                cap = base = None
                tiers = [t for t in (product.get("apyTierOption") or []) if _num(t.get("ratio")) is not None]
                if tiers:
                    top = max(tiers, key=lambda t: _num(t.get("ratio")))
                    cap = _num(top.get("endAmount"))
                    market = _num(product.get("marketApr"))      # сверх лимита — рыночная ставка без бонуса
                    base = market * 100 if market is not None else None
                rate = Rate(apy * 100, cap, base)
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
        tier_aprs = []
        for tier in item.get("tierAprDetails") or []:
            apr = _num(tier.get("estimateApr"))
            if apr is None:
                continue
            tier_aprs.append(apr)
            if best is None or apr > best:
                upper = _num(tier.get("max"))
                best, cap = apr, (upper if upper and upper > 0 else None)
        if best is not None:
            base = min(tier_aprs) if cap and len(tier_aprs) > 1 else None
            out[item["coin"]] = Rate(best, cap, base)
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
    if key in ("funding_level_multipliers", "price_levels", "sharp_pct", "liq_levels", "sharp_minutes"):
        out = [int(v) if key == "sharp_minutes" else float(v) for v in value]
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
    amount: Optional[float] = None     # сколько токенов в Earn (и в шорте)
    margin: Optional[float] = None     # USDT на фьючерсном счёте, которые держат этот шорт (кросс-маржа)
    entry_price: Optional[float] = None
    base_price: Optional[float] = None # от неё считается рост цены; «Перебалансировал» переносит на текущую


class MongoStore:
    async def load_state(self) -> Dict[str, dict]:
        def _load():
            col = _db()[STATE_COLLECTION]
            out, legacy = {}, []
            for d in col.find({}):
                _id = str(d.pop("_id"))
                if _id == DIGEST_STATE_ID or _id.startswith(POS_STATE_PREFIX) or _id.startswith(LIST_STATE_PREFIX):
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
            out.append(Position(str(d["_id"]).upper(), earn_ex, hedge_ex, d.get("entry_net_apr"), d.get("amount"),
                                d.get("margin"), d.get("entry_price"), d.get("base_price") or d.get("entry_price")))
        return out

    async def save_position(self, pos: Position, now: float):
        doc = {"earn_exchange": pos.earn_ex, "hedge_exchange": pos.hedge_ex, "entry_net_apr": pos.entry_net,
               "amount": pos.amount, "margin": pos.margin, "entry_price": pos.entry_price,
               "base_price": pos.base_price, "added_at": datetime.fromtimestamp(now, timezone.utc)}
        await asyncio.to_thread(lambda: _db()[POSITIONS_COLLECTION].replace_one({"_id": pos.token}, doc, upsert=True))

    async def update_position(self, token: str, fields: dict):
        await asyncio.to_thread(lambda: _db()[POSITIONS_COLLECTION].update_one({"_id": token}, {"$set": fields}))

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


def hedge_net(earn_apr: float, fundings: List[Optional[Funding]]) -> Optional[Tuple[float, Funding]]:
    """Чистая доходность Earn + хедж (шорт перпа) на бирже с самым выгодным фандингом. Перпа нет нигде — None."""
    avail = [f for f in fundings if f is not None]
    if not avail:
        return None
    best = max(avail, key=lambda f: f.apr)
    return earn_apr + best.apr, best


def fmt_net(earn_apr: float, net: float, f: Funding) -> str:
    return f"чистыми {_pct(net)} (Earn {_pct(earn_apr)} {f.apr:+.1f}% фандинг {f.exchange})"


@dataclass
class PositionView:
    pos: Position
    earn_ex: Optional[str]
    earn: Optional[Rate]
    funding: Optional[Funding]
    funding_avg: Optional[float] = None          # средний фандинг шорта за funding_avg_hours, % годовых
    candles: List[perp_market.Candle] = field(default_factory=list)

    @property
    def earn_apr(self) -> Optional[float]:
        return effective_apr(self.earn, self.pos.amount) if self.earn else None

    @property
    def hedge_apr(self) -> Optional[float]:
        if self.funding_avg is not None:
            return self.funding_avg
        return self.funding.apr if self.funding else None

    @property
    def net(self) -> Optional[float]:
        if self.earn is None:
            return None
        if self.pos.hedge_ex is None:
            return self.earn_apr               # без хеджа чистая доходность = ставка Earn
        if self.hedge_apr is None:
            return None
        return self.earn_apr + self.hedge_apr

    @property
    def price(self) -> Optional[float]:
        return self.candles[-1][3] if self.candles else None


def liq_price(pos: Position, maint_pct: float) -> Optional[float]:
    """Примерная цена ликвидации шорта при кросс-марже: капитал = маржа + (вход − цена) × кол-во падает до
    поддерживающей маржи (maint_pct % от объёма по цене) → цена = (маржа + вход × кол-во) / (кол-во × (1 + mm))."""
    if not pos.margin or not pos.amount or not pos.entry_price:
        return None
    return (pos.margin + pos.entry_price * pos.amount) / (pos.amount * (1 + maint_pct / 100))


def rise_from(base: Optional[float], price: Optional[float]) -> Optional[float]:
    return (price / base - 1) * 100 if base and price else None


def liq_used(v: "PositionView", st: dict) -> Optional[float]:
    """Сколько пути до ликвидации уже пройдено, % (0 — у базы, 100 — ликвидация)."""
    liq, base, price = liq_price(v.pos, st["maint_margin_pct"]), v.pos.base_price, v.price
    if not liq or not price or not base:
        return None
    if liq <= base:
        return 100.0                    # уже за расчётной ликвидацией
    return max(0.0, (price - base) / (liq - base) * 100)


def net_state(net: float, st: dict) -> int:
    """0 — выгодно, 1 — на грани (ниже net_warn_apr), 2 — в минусе (ниже min_net_apr)."""
    return 2 if net < st["min_net_apr"] else 1 if net < st["net_warn_apr"] else 0


def fmt_price(x: float) -> str:
    return f"${x:.6g}"


def _pct(x: float) -> str:
    return f"{x:.2f}%" if abs(x) < 10 else f"{x:.1f}%"


def _amount(x: float) -> str:
    return f"{x:,.0f}".replace(",", " ") if x >= 1000 else f"{x:g}"


def fmt_funding(f: Funding) -> str:
    return f"{f.rate:+.4f}% / {f.interval_h:g}ч ({f.apr:+.1f}% год.)"


NET_ICON = {0: "🟢", 1: "🟡", 2: "🔴"}


def render_position(v: PositionView, st: dict) -> str:
    p = v.pos
    if v.earn:
        eff = v.earn_apr
        earn_s = f"💰 Earn {p.earn_ex}: {_pct(v.earn.apr)}"
        if p.amount and abs(eff - v.earn.apr) > 0.05:
            earn_s += f" (на {_amount(p.amount)} токенов в среднем {_pct(eff)})"
    else:
        earn_s = f"💰 Earn {p.earn_ex}: нет данных"
    lines = [f"<b>{html.escape(p.token)}</b>", "   " + earn_s]
    if p.hedge_ex is None:
        lines.append("   🩳 Без хеджа")
    else:
        hedge_s = f"🩳 Шорт {p.hedge_ex}: {fmt_funding(v.funding) if v.funding else 'нет данных'}"
        if v.funding_avg is not None:
            hedge_s += f" · ср. {st['funding_avg_hours']:g}ч {v.funding_avg:+.1f}% год."
        lines.append("   " + hedge_s)
    if p.amount:
        size = f"📦 {_amount(p.amount)} токенов"
        if p.margin:
            size += f" · маржа {_amount(p.margin)} USDT"
            if p.entry_price:
                size += f" (≈ {p.amount * p.entry_price / p.margin:.1f}x)"
        if p.entry_price:
            size += f" · вход {fmt_price(p.entry_price)}"
        lines.append("   " + size)
    if p.hedge_ex and v.price:
        rise = rise_from(p.base_price, v.price)
        price_s = f"📈 Цена {fmt_price(v.price)}"
        if rise is not None:
            price_s += f" ({rise:+.1f}% от {'базы' if p.base_price != p.entry_price else 'входа'})"
        liq = liq_price(p, st["maint_margin_pct"])
        if liq:
            used = liq_used(v, st)
            price_s += f" · ликвидация ≈ {fmt_price(liq)}" + (f" (пройдено {used:.0f}%)" if used is not None else "")
        lines.append("   " + price_s)
    net = v.net
    if net is None:
        lines.append("   Чистая: нет данных")
    else:
        entry = f" (при сохранении {p.entry_net:+.1f}%)" if p.entry_net is not None else ""
        day = ""
        if p.amount and v.price:
            day = f" · ≈ ${p.amount * v.price * net / 100 / 365:,.2f}/день".replace(",", " ")
        lines.append(f"   {NET_ICON[net_state(net, st)]} Чистая: <b>{net:+.1f}% год.</b>{entry}{day}")
    return "\n".join(lines)


def render_net_alert(v: PositionView, st: dict, state: int, worse: bool, tip: str = "") -> str:
    t, net = html.escape(v.pos.token), v.net
    if not worse:
        head = f"✅ <b>{t}: вилка снова выгодна</b> ({net:+.1f}% год.)" if state == 0 else \
            f"🟡 <b>{t}: вилка вышла из минуса, но на грани</b> ({net:+.1f}% год.)"
    elif state == 2:
        head = f"🔴 <b>{t}: вилка в минусе</b> — чистая {net:+.1f}% год. держится больше {st['net_confirm_min']} мин"
    else:
        head = (f"🟡 <b>{t}: вилка на грани</b> — чистая {net:+.1f}% год. (ниже {st['net_warn_apr']:g}%)"
                f" держится больше {st['net_confirm_min']} мин")
    return head + "\n\n" + render_position(v, st) + (f"\n\n{tip}" if tip else "")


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
    "✅ Участвую под сводкой — зайти в вилку из сводки\n"
    "/add ТОКЕН — добавить позицию: где Earn, где шорт, сколько токенов, маржа\n"
    "/edit — поменять биржи позиции\n"
    "/delete — убрать позицию\n"
    "/list — позиции, чистая доходность, кнопки «изменить / удалить / 🔁 перебалансировал»\n"
    "/top — сводка прямо сейчас\n\n"
    f"Earn: {', '.join(FETCHERS)}\nШорт: {', '.join(PERP_EXCHANGES)}"
)
TOKEN_RE = re.compile(r"[A-Z0-9]{1,20}")


def _parse_num(text: str) -> Optional[float]:
    t = str(text).strip().lower().replace(" ", "").replace("\u00a0", "").rstrip("x").replace(",", ".")
    try:
        v = float(t)
    except ValueError:
        return None
    return v if v == v and v not in (float("inf"), float("-inf")) else None


def _num_s(x: float) -> str:
    """Число для callback_data без экспоненты: 1500, 0.25."""
    return f"{x:.8f}".rstrip("0").rstrip(".")
CANCEL_BTN = ("✖ Отмена", "x")
AWAIT_TOKEN_SEC = 600                   # сколько ждать тикер после /add без аргумента
ASK_TOKEN_KB = force_reply("Тикер, например BARD")


Screen = Tuple[str, Optional[dict]]     # (текст, клавиатура)


# ---------- Трекер ----------

SendFn = Callable[[str, bool], Awaitable[bool]]
FundingFn = Callable[[str, str], Awaitable[Optional[Funding]]]


class EarnTracker:
    def __init__(self, earn_fetchers: Dict[str, Callable[[], Awaitable[Dict[str, Rate]]]], funding_fetch: FundingFn,
                 send: SendFn, tg, store, allowed_chats: List[str],
                 clock: Callable[[], float] = time.time, pause: Callable[[float], Awaitable] = asyncio.sleep,
                 funding_link=None):
        self.earn_fetchers = earn_fetchers
        self.funding_link = funding_link         # funding_monitor.FundingStore: шорт вилки → фандинг-монитор (None — нет)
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
        self.awaiting_input: Dict[str, dict] = {}    # чат → ждём количество/маржу: {step, token, earn, hedge, amount, at}
        self.digest_lists: Dict[str, List[str]] = {} # id сводки → её токены по порядку (кнопка «✅ Участвую»)
        self.last_digest_tokens: List[str] = []

    # --- состояние ---

    async def load_state(self):
        docs = await self.store.load_state()
        for state_id, doc in docs.items():
            if state_id == DIGEST_STATE_ID:
                self.digest_sent = {k: v for k, v in doc.items() if k in ("morning", "evening")}
            elif state_id.startswith(LIST_STATE_PREFIX):
                self.digest_lists[state_id[len(LIST_STATE_PREFIX):]] = list(doc.get("tokens") or [])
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
        if not pos.hedge_ex:
            return PositionView(pos, pos.earn_ex, earn, None)
        funding, candles = await asyncio.gather(self._safe_funding(pos.hedge_ex, pos.token),
                                                self._candles(pos.hedge_ex, pos.token))
        return PositionView(pos, pos.earn_ex, earn, funding, await self._funding_avg(pos.hedge_ex, pos.token, funding, st),
                            candles)

    async def _candles(self, hedge_ex: str, token: str) -> List[perp_market.Candle]:
        """Свечи перпа: с биржи хеджа, а если её нет среди Binance/Bybit/OKX — с первой, где перп есть."""
        order = [hedge_ex] + [e for e in perp_market.MARKET_EXCHANGES if e != hedge_ex]
        for ex in order:
            if ex not in perp_market.MARKET_EXCHANGES:
                continue
            try:
                c = await perp_market.candles_5m(ex, token)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"{ex} {token}: свечи не получены: {e}")
                continue
            if c:
                return c
        return []

    async def _funding_avg(self, ex: str, token: str, current: Optional[Funding], st: dict) -> Optional[float]:
        """Средний фандинг за funding_avg_hours (прошедшие расчёты + текущий), % годовых; None — истории нет."""
        if current is None:
            return None
        hist = await perp_market.funding_history(ex, token, st["funding_avg_hours"])
        if hist is None:
            return None
        rates = [r for _, r in hist] + [current.rate]
        return sum(rates) / len(rates) * (24 / current.interval_h) * 365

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
                await self._check_price(v, st)
                await self._check_funding(v, st)

    async def _check_net(self, v: PositionView, st: dict):
        """Выгодность вилки: 🟢 / 🟡 (ниже net_warn_apr) / 🔴 (ниже min_net_apr), по среднему фандингу.
        Новое состояние должно продержаться net_confirm_min минут. Ухудшение — со звуком, улучшение — тихо
        и только с запасом net_rearm_pp. Одно и то же состояние — не чаще раза в net_cooldown_h часов."""
        net, token = v.net, v.pos.token
        if net is None or is_stable(token):
            return                      # нет данных — не делаем выводов; стейбл без хеджа — не вилка
        s = self.pstate.setdefault(token, {})
        cur = s.get("net_state", 0)
        raw = net_state(net, st)
        if raw < cur:                   # улучшение засчитываем только с запасом, чтобы не дёргаться у порога
            raw = net_state(net - st["net_rearm_pp"], st)
            raw = min(max(raw, 0), cur)
        now = self.clock()
        if raw == cur:
            if s.pop("net_cand", None) is not None:
                s.pop("net_cand_at", None)
                await self._save_pos_state(token)
            return
        if s.get("net_cand") != raw:
            s["net_cand"], s["net_cand_at"] = raw, now
            await self._save_pos_state(token)
            return
        if now - s.get("net_cand_at", now) < st["net_confirm_min"] * 60:
            return
        worse = raw > cur
        sent_at = s.setdefault("net_sent", {})
        key = f"{raw}{'w' if worse else 'b'}"
        quiet = now - sent_at.get(key, 0) < st["net_cooldown_h"] * 3600
        if not quiet:
            tip = await self._hedge_tip(v) if worse else ""
            if not await self.send(render_net_alert(v, st, raw, worse, tip), not worse):
                return                  # не доставили — попробуем на следующем проходе
            sent_at[key] = now
        s["net_state"] = raw
        s.pop("net_cand", None)
        s.pop("net_cand_at", None)
        await self._save_pos_state(token)

    async def _broadcast(self, text: str, kb: dict) -> bool:
        """Сообщение со звуком и кнопками во все чаты трекера."""
        ok = False
        for chat in sorted(self.allowed_chats):
            ok = await self.tg.reply(chat, text, kb) or ok
        return ok

    async def _hedge_tip(self, v: PositionView) -> str:
        """Подсказка, если шорт на другой из Binance/OKX/Bybit заметно дешевле (по текущему фандингу)."""
        if not v.pos.hedge_ex or v.funding is None:
            return ""
        others = [ex for ex in DIGEST_FUNDING_EXCHANGES if ex != v.pos.hedge_ex]
        found = [f for f in await asyncio.gather(*(self._safe_funding(ex, v.pos.token) for ex in others)) if f]
        if not found:
            return ""
        best = max(found, key=lambda f: f.apr)
        if best.apr - v.funding.apr < HEDGE_TIP_PP:
            return ""
        return (f"💡 Шорт на {best.exchange} сейчас дешевле: {best.apr:+.1f}% год. против "
                f"{v.funding.apr:+.1f}% на {v.pos.hedge_ex}")

    async def _check_price(self, v: PositionView, st: dict):
        """Рост цены — риск для шорта. Три сигнала в одном сообщении:
        • от базы (вход или последняя перебалансировка): price_levels, повтор только на более высоком уровне,
          уровень «взводится» снова, когда цена откатится на price_rearm_pp ниже него;
        • резкий рост за окна sharp_minutes на sharp_pct; повтор — только если цена выросла ещё на первый уровень
          от прошлого такого сигнала или риск стал выше;
        • путь до ликвидации (если указана маржа): liq_levels % пройдено; от wake_liq_level — будильник (повторы до «✅ Вижу»)."""
        price, token = v.price, v.pos.token
        if not price:
            return
        s = dict(self.pstate.get(token) or {})     # копия: если сообщение не уйдёт, состояние не меняем
        lv = st["price_levels"]
        level, lines, changed, wake = 0, [], False, False
        now = self.clock()

        rise = rise_from(v.pos.base_price, price)
        if rise is not None:
            alerted = s.get("price_lvl", 0)
            while alerted and rise < lv[alerted - 1] - st["price_rearm_pp"]:
                alerted -= 1
            now_lvl = sum(1 for x in lv if rise >= x)
            if now_lvl > alerted:
                level = max(level, now_lvl)
                lines.append(f"📈 {rise:+.1f}% от {'базы' if v.pos.base_price != v.pos.entry_price else 'входа'}"
                             f" ({fmt_price(v.pos.base_price)} → {fmt_price(price)})")
                alerted = now_lvl
            if alerted != s.get("price_lvl", 0):
                s["price_lvl"], changed = alerted, True

        sharp = [(m, r) for m, pct in zip(st["sharp_minutes"], st["sharp_pct"])
                 for r in [perp_market.rise_pct(v.candles, m)] if r is not None and r >= pct]
        if sharp:
            m, r = max(sharp, key=lambda x: x[1])
            sharp_lvl = max(1, sum(1 for x in lv if r >= x))
            last_price, last_lvl = s.get("sharp_price"), s.get("sharp_lvl", 0)
            if last_price is None or price >= last_price * (1 + lv[0] / 100) or sharp_lvl > last_lvl:
                level = max(level, sharp_lvl)
                lines.append(f"⚡ Резкий рост: +{r:.1f}% за {m if m < 60 else m // 60}{' мин' if m < 60 else ' ч'}")
                s["sharp_price"], s["sharp_lvl"], changed = price, sharp_lvl, True
        elif s.get("sharp_price") and rise is not None and rise < lv[0] - st["price_rearm_pp"]:
            s.pop("sharp_price", None)          # всё успокоилось — следующий памп снова сообщим
            s.pop("sharp_lvl", None)
            changed = True

        used = liq_used(v, st)
        if used is not None:
            liq_alerted = s.get("liq_lvl", 0)
            while liq_alerted and used < st["liq_levels"][liq_alerted - 1] - LIQ_REARM_PP:
                liq_alerted -= 1
            now_liq = sum(1 for x in st["liq_levels"] if used >= x)
            if now_liq > liq_alerted:
                level = max(level, now_liq)
                liq = liq_price(v.pos, st["maint_margin_pct"])
                lines.append(f"☠️ До ликвидации пройдено {used:.0f}% пути (≈ {fmt_price(liq)}, маржа {_amount(v.pos.margin)} USDT)")
                if now_liq >= st["wake_liq_level"]:
                    wake = True             # будильник: повторы до «✅ Вижу»
                    s["alarm"] = {"until": now + st["wake_minutes"] * 60, "next": now + st["wake_repeat_sec"], "n": 0}
                liq_alerted = now_liq
            if liq_alerted != s.get("liq_lvl", 0):
                s["liq_lvl"], changed = liq_alerted, True
        stop_alarm = s.get("alarm") and (used is None or s.get("liq_lvl", 0) < st["wake_liq_level"])

        if lines:
            head = f"{LEVEL_EMOJI.get(min(level, 3), '🔴')} <b>{html.escape(token)}: цена растёт — риск для шорта " \
                   f"{v.pos.hedge_ex} ({RISK_NAME.get(min(level, 3), 'высокий')})</b>"
            text = head + "\n" + "\n".join(lines) + "\n\n" + render_position(v, st) + \
                "\n\n<i>Добавили маржу или переоткрыли шорт — /list → позиция → «🔁 Перебалансировал».</i>"
            if wake:
                text += (f"\n\n🚨 <b>Будильник:</b> буду повторять каждые {st['wake_repeat_sec']} с "
                         f"(до {st['wake_minutes']} мин), пока не нажмёте «✅ Вижу»")
                ok = await self._broadcast(text, _kb([[("✅ Вижу", f"ack|{token}")]]))
            else:
                ok = await self.send(text, False)
            if not ok:
                return                          # не доставили — состояние не сохраняем, повторим
        elif stop_alarm:
            s.pop("alarm", None)
            changed = True
            await self.send(f"✅ <b>{html.escape(token)}: цена отошла от ликвидации</b> — будильник остановлен", True)
        elif s.get("alarm"):
            alarm = s["alarm"]
            if now >= alarm["until"]:
                s.pop("alarm", None)
                changed = True
            elif now >= alarm["next"]:
                liq = liq_price(v.pos, st["maint_margin_pct"])
                text = (f"🚨🚨 <b>{html.escape(token)}: ликвидация близко!</b> Пройдено {used:.0f}% пути · цена "
                        f"{fmt_price(price)} · ликвидация ≈ {fmt_price(liq)} · шорт {v.pos.hedge_ex}\n"
                        f"Повтор {alarm['n'] + 1} — нажмите «✅ Вижу», чтобы остановить")
                if await self._broadcast(text, _kb([[("✅ Вижу", f"ack|{token}")]])):
                    alarm.update(next=now + st["wake_repeat_sec"], n=alarm["n"] + 1)
                    changed = True
        if changed:
            self.pstate[token] = s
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
        n = len(DIGEST_FUNDING_EXCHANGES)
        sem = asyncio.Semaphore(DIGEST_FUNDING_CONCURRENCY)

        async def funding(ex: str, token: str) -> Optional[Funding]:
            async with sem:
                return await self._safe_funding(ex, token)

        hedged = [(t, s) for t, s in rows if not is_stable(t)]       # стейблы не хеджируют: чистыми = ставка Earn
        fundings = await asyncio.gather(*(funding(ex, t) for t, _ in hedged for ex in DIGEST_FUNDING_EXCHANGES))
        ranked = [(s.best, token, s, None, []) for token, s in rows if is_stable(token)]
        for i, (token, s) in enumerate(hedged):
            fs = fundings[i * n:(i + 1) * n]
            r = hedge_net(s.best, fs)
            if r is not None:
                ranked.append((r[0], token, s, r[1], fs))
        ranked.sort(key=lambda x: x[0], reverse=True)
        ranked = ranked[:max(1, min(50, st["top_n"]))]
        self.last_digest_tokens = [token for _, token, *_ in ranked]

        blocks, tiered = [], False
        for i, (net, token, s, hedge, fs) in enumerate(ranked, 1):
            parts = []
            for ex, rate in sorted(s.rates.items(), key=lambda kv: kv[1].apr, reverse=True):
                mark = "🟢 " if ex == s.best_ex else "🔴 " if ex == s.worst_ex else ""
                star = "*" if rate.cap else ""
                tiered |= bool(rate.cap)
                parts.append(f"{mark}{ex} {_pct(rate.apr)}{star}")
            if hedge is None:          # стейбл
                blocks.append(f"{i}. <b>{html.escape(token)}</b> — чистыми {_pct(net)} (стейбл, без хеджа)\n"
                              f"   {' · '.join(parts)}")
                continue
            fund = "\n".join(
                f"   {ex}: {fmt_funding(f) if f else 'перпа нет'}"
                for ex, f in zip(DIGEST_FUNDING_EXCHANGES, fs))
            blocks.append(f"{i}. <b>{html.escape(token)}</b> — {fmt_net(s.best, net, hedge)}\n   {' · '.join(parts)}\n"
                          f"   📉 фандинг:\n{fund}")
        if not blocks:
            blocks.append(f"Нет токенов с лучшей ставкой ≥ {st['min_best_apr']:g}% и перпом на {', '.join(DIGEST_FUNDING_EXCHANGES)}")
        if tiered:
            blocks.append("<i>* ступенчатая ставка — максимум только на первые N токенов</i>")

        views = await self.position_views(st)
        if views:
            blocks.append("💼 <b>Ваши позиции</b>\n\n" + "\n\n".join(render_position(v, st) for v in views))
        header = (f"{title}\nТоп-{len(ranked)} по чистой доходности Earn + хедж (гибкие, лучшая ≥ {st['min_best_apr']:g}%;"
                  f" хедж — лучший фандинг из {', '.join(DIGEST_FUNDING_EXCHANGES)}; стейблы — без хеджа)")
        return chunk_messages(header, blocks)

    async def _remember_digest(self) -> Optional[dict]:
        """Кнопка «✅ Участвую» под сводкой; токены сводки — в состоянии (переживают перезапуск)."""
        if not self.last_digest_tokens:
            return None
        lid = str(int(self.clock()))
        self.digest_lists[lid] = list(self.last_digest_tokens)
        try:
            await self.store.save_state(LIST_STATE_PREFIX + lid, {"tokens": self.digest_lists[lid]})
            for old in sorted(self.digest_lists, key=int)[:-KEEP_DIGEST_LISTS]:
                self.digest_lists.pop(old, None)
                await self.store.delete_state(LIST_STATE_PREFIX + old)
        except Exception as e:
            logger.error(f"Earn tracker: не удалось сохранить список сводки: {e}")
        return _kb([[("✅ Участвую", f"J|{lid}")]])

    async def _send_chunks(self, chat_id: Optional[str], texts: List[str], markup: Optional[dict] = None) -> bool:
        """Первое сообщение со звуком, остальные без; кнопки — под последним. True — если первое доставлено."""
        first_ok = False
        for i, text in enumerate(texts):
            if i:
                await self.pause(1)
            kb = markup if i == len(texts) - 1 else None
            if chat_id:
                ok = await self.tg.reply(chat_id, text, kb)
            elif kb:
                ok = False
                for chat in sorted(self.allowed_chats):
                    ok = await self.tg.reply(chat, text, kb) or ok
            else:
                ok = await self.send(text, i > 0)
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
            if await self._send_chunks(None, texts, await self._remember_digest()):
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
        wait = self.awaiting_input.get(chat_id)
        if cmd is None and wait and self.clock() - wait["at"] < AWAIT_TOKEN_SEC:
            num = _parse_num(text)
            if num is None or num <= 0:
                what = "количество токенов, например <code>1500</code>" if wait["step"] == "amount" else \
                    "маржу в USDT, например <code>200</code>"
                return [(f"Не понял число. Напишите {what}", None)]
            if wait["step"] == "amount":
                return [await self.screen_margin(wait["token"], wait["earn"], wait["hedge"], num, chat_id)]
            self.awaiting_input.pop(chat_id, None)
            if wait["step"] == "rb":
                return [await self.do_rebalance(wait["token"], num)]
            return [await self.screen_confirm(wait["token"], wait["earn"], wait["hedge"], st, wait["amount"], num)]
        if cmd is not None:
            self.awaiting_input.pop(chat_id, None)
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
            await self._send_chunks(chat_id, texts, await self._remember_digest())
            return []
        return [(USAGE, None)]

    async def handle_callback(self, data: str, chat_id: str = "") -> Screen:
        """Нажатие кнопки → новое содержимое того же сообщения."""
        st = self.settings
        parts = data.split("|")
        kind, args = parts[0], parts[1:]
        if kind not in ("l", "rb"):
            self.awaiting_input.pop(chat_id, None)
        if kind == "x":
            return "Отменено", None
        if kind == "L":
            return (await self.screen_list(st))[-1]
        if kind == "J" and len(args) == 1:
            return self.screen_join(args[0])
        token = args[0] if args else ""
        if not TOKEN_RE.fullmatch(token):
            return "Кнопка устарела — начните заново: /add ТОКЕН", None
        if kind == "pm" and len(args) == 1:
            return await self.screen_position_menu(token)
        if kind == "rb" and len(args) == 1:
            return await self.screen_rebalance(token, chat_id)
        if kind == "rbk" and len(args) == 1:
            return await self.do_rebalance(token, None)
        if kind == "ack" and len(args) == 1:
            s = self.pstate.get(token) or {}
            if s.pop("alarm", None) is not None:
                await self._save_pos_state(token)
                return (f"✅ <b>{html.escape(token)}: будильник остановлен</b>. Добавили маржу — "
                        f"/list → позиция → «🔁 Перебалансировал»"), _kb([[("💼 К позиции", f"pm|{token}")]])
            return f"✅ {html.escape(token)}: будильник уже остановлен", None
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
        hedge_ex = None
        if len(args) > 2:
            hedge_ex = None if args[2] == "-" else _canon(args[2], PERP_EXCHANGES)   # "-" — без хеджа
            if args[2] != "-" and not hedge_ex:
                return "Кнопка устарела — начните заново: /add ТОКЕН", None
        nums = [_parse_num(a) for a in args[3:]]
        if None in nums:
            return "Кнопка устарела — начните заново: /add ТОКЕН", None
        if kind == "q" and len(args) == 3:
            return await self.screen_amount(token, earn_ex, hedge_ex, chat_id)
        if kind == "l" and len(args) == 4:
            return await self.screen_margin(token, earn_ex, hedge_ex, nums[0], chat_id)
        if kind in ("c", "s") and len(args) == 5:
            if kind == "c":
                return await self.screen_confirm(token, earn_ex, hedge_ex, st, nums[0], nums[1])
            return await self.do_save(token, earn_ex, hedge_ex, st, nums[0], nums[1])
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
        head = f"{'✏️ Изменение позиции' if existing else '➕ Новая позиция'} <b>{t}</b> · шаг 1 из 4"
        if existing:
            head += f"\nСейчас: Earn {existing.earn_ex}, {('шорт ' + existing.hedge_ex) if existing.hedge_ex else 'без хеджа'}"
        nxt = (lambda ex: f"q|{token}|{ex}|-") if is_stable(token) else (lambda ex: f"h|{token}|{ex}")   # стейбл — без хеджа
        buttons = [(f"{ex} · {_pct(r.apr)}{'*' if r.cap else ''}", nxt(ex)) for ex, r in opts]
        note = "\n<i>* ступенчатая ставка — максимум только на первые N токенов</i>" if any(r.cap for _, r in opts) else ""
        return head + "\n\n💰 <b>На какой бирже Earn?</b>" + note, _kb(_rows(buttons, 3) + [[CANCEL_BTN]])

    async def screen_hedge(self, token: str, earn_ex: str, st: dict) -> Screen:
        await self.refresh_earn(st)
        t, rate = html.escape(token), self.earn.get(earn_ex, {}).get(token)
        if rate is None:
            return f"На {earn_ex} больше нет гибкого Earn по {t}", _kb([[("← Назад", f"e|{token}"), CANCEL_BTN]])
        found = [f for f in await asyncio.gather(*(self._safe_funding(ex, token) for ex in PERP_EXCHANGES)) if f]
        found.sort(key=lambda f: f.apr, reverse=True)       # сверху — где шорт дешевле всего
        buttons = [(f"{f.exchange} · {f.apr:+.0f}% год.", f"q|{token}|{earn_ex}|{f.exchange}") for f in found]
        text = (f"<b>{t}</b> · шаг 2 из 4\n💰 Earn: {earn_ex} — {_pct(rate.apr)}\n\n"
                f"🩳 <b>На какой бирже открыт шорт-хедж?</b>\n<i>На кнопках — фандинг шорта в годовых</i>")
        if not found:
            text += "\n\nUSDT-перпа ни на одной бирже нет."
        rows = _rows(buttons, 2) + [[("Без хеджа", f"q|{token}|{earn_ex}|-")], [("← Назад", f"e|{token}"), CANCEL_BTN]]
        return text, _kb(rows)

    def screen_join(self, lid: str) -> Screen:
        tokens = self.digest_lists.get(lid)
        if not tokens:
            return "Эта сводка устарела. Добавьте позицию командой: /add ТОКЕН", None
        buttons = [(f"{i}. {t}", f"e|{t}") for i, t in enumerate(tokens, 1)]
        return "✅ <b>В какую вилку зашли?</b>", _kb(_rows(buttons, 3) + [[CANCEL_BTN]])

    async def screen_amount(self, token: str, earn_ex: str, hedge_ex: Optional[str], chat_id: str) -> Screen:
        self.awaiting_input[chat_id] = {"step": "amount", "token": token, "earn": earn_ex, "hedge": hedge_ex,
                                        "at": self.clock()}
        hedge = hedge_ex or "-"
        rows = []
        existing = await self._find_position(token)
        if existing and existing.amount:
            rows.append([(f"Как сейчас: {_amount(existing.amount)}", f"l|{token}|{earn_ex}|{hedge}|{_num_s(existing.amount)}")])
        rows.append([("← Назад", f"e|{token}" if is_stable(token) else f"h|{token}|{earn_ex}"), CANCEL_BTN])
        text = (f"<b>{html.escape(token)}</b> · шаг 3 из 4\n💰 Earn: {earn_ex} · 🩳 {('шорт ' + hedge_ex) if hedge_ex else 'без хеджа'}"
                f"\n\n📦 <b>Сколько токенов?</b> Напишите число в чат, например <code>1500</code>")
        return text, _kb(rows)

    async def screen_margin(self, token: str, earn_ex: str, hedge_ex: Optional[str], amount: float,
                            chat_id: str) -> Screen:
        if not hedge_ex:
            self.awaiting_input.pop(chat_id, None)
            return await self.screen_confirm(token, earn_ex, None, self.settings, amount, 0)
        self.awaiting_input[chat_id] = {"step": "margin", "token": token, "earn": earn_ex, "hedge": hedge_ex,
                                        "amount": amount, "at": self.clock()}
        base = f"c|{token}|{earn_ex}|{hedge_ex}|{_num_s(amount)}|"
        rows = []
        existing = await self._find_position(token)
        if existing and existing.margin:
            rows.append([(f"Как сейчас: {_amount(existing.margin)} USDT", base + _num_s(existing.margin))])
        rows.append([("Без расчёта ликвидации", base + "0")])
        rows.append([("← Назад", f"q|{token}|{earn_ex}|{hedge_ex}"), CANCEL_BTN])
        text = (f"<b>{html.escape(token)}</b> · шаг 4 из 4\n💰 Earn: {earn_ex} · 🩳 шорт {hedge_ex} · 📦 {_amount(amount)} токенов"
                f"\n\n💵 <b>Сколько USDT маржи держит этот шорт?</b> Напишите число в чат"
                f"\n<i>Кросс-маржа: баланс фьючерсного счёта, который отведён под шорт. По нему бот считает примерную "
                f"цену ликвидации и будит повторами при 70% и 85% пути до неё.</i>")
        return text, _kb(rows)

    async def screen_confirm(self, token: str, earn_ex: str, hedge_ex: Optional[str], st: dict,
                             amount: float, margin: float) -> Screen:
        await self.refresh_earn(st)
        existing = await self._find_position(token)
        pos = self._new_position(token, earn_ex, hedge_ex, amount, margin, existing)
        v = await self.view(pos, st)
        back = [("← Изменить", f"e|{token}"), CANCEL_BTN]
        if v.earn is None:
            return f"На {earn_ex} больше нет гибкого Earn по {html.escape(token)}", _kb([back])
        if hedge_ex and v.funding is None:
            return f"Не удалось получить фандинг {hedge_ex} по {html.escape(token)} — попробуйте ещё раз", _kb([back])
        if pos.entry_price is None and v.price:
            v.pos.entry_price = v.pos.base_price = v.price
        text = f"<b>Проверьте позицию:</b>\n\n{render_position(v, st)}"
        if hedge_ex and not v.price:
            text += "\n\n⚠️ Цену перпа получить не удалось — алерты по цене начнутся, когда она появится."
        save = f"s|{token}|{earn_ex}|{hedge_ex or '-'}|{_num_s(amount)}|{_num_s(margin)}"
        return text, _kb([[("✅ Сохранить", save)], back])

    def _new_position(self, token: str, earn_ex: str, hedge_ex: Optional[str], amount: float, margin: float,
                      existing: Optional[Position]) -> Position:
        """Цену входа сохраняем при правке, если шорт на той же бирже (поменяли Earn/количество)."""
        keep = existing and existing.hedge_ex == hedge_ex and existing.entry_price
        return Position(token, earn_ex, hedge_ex, None, amount or None, margin or None,
                        existing.entry_price if keep else None, existing.base_price if keep else None)

    async def do_save(self, token: str, earn_ex: str, hedge_ex: Optional[str], st: dict,
                      amount: float, margin: float) -> Screen:
        await self.refresh_earn(st)
        pos = self._new_position(token, earn_ex, hedge_ex, amount, margin, await self._find_position(token))
        v = await self.view(pos, st)
        if v.earn is None or (hedge_ex and v.funding is None):
            return "Не удалось получить ставки для сохранения — попробуйте ещё раз", _kb([[("← Изменить", f"e|{token}"), CANCEL_BTN]])
        if pos.entry_price is None and v.price:
            pos.entry_price = pos.base_price = v.price
        pos.entry_net = v.net
        await self.store.save_position(pos, self.clock())
        self._forget(token)
        await self._save_pos_state(token)
        link = await self._sync_funding(token, hedge_ex)
        return ("✅ <b>Позиция сохранена</b> — слежу за ценой и выгодностью\n\n" + render_position(v, st)
                + (f"\n\n{link}" if link else "")), None

    async def screen_rebalance(self, token: str, chat_id: str) -> Screen:
        pos = await self._find_position(token)
        if not pos or not pos.hedge_ex:
            return await self.do_rebalance(token, None)
        self.awaiting_input[chat_id] = {"step": "rb", "token": token, "earn": pos.earn_ex, "hedge": pos.hedge_ex,
                                        "at": self.clock()}
        now = f" (сейчас {_amount(pos.margin)})" if pos.margin else ""
        return (f"🔁 <b>{html.escape(token)}: перебалансировка</b>\n\n💵 Сколько USDT маржи теперь держит шорт{now}? "
                f"Напишите число в чат.\n<i>База для роста цены перенесётся на текущую цену.</i>"), \
            _kb([[("Маржа не менялась", f"rbk|{token}")], [("← Назад", f"pm|{token}")]])

    async def do_rebalance(self, token: str, margin: Optional[float]) -> Screen:
        pos = await self._find_position(token)
        if not pos:
            return f"{html.escape(token)} нет в позициях", None
        if not pos.hedge_ex:
            return "У позиции без хеджа нет шорта — перебалансировать нечего", _kb([[("← Назад", f"pm|{token}")]])
        await self.refresh_earn(self.settings)
        v = await self.view(pos, self.settings)
        if not v.price:
            return "Не удалось получить цену — попробуйте ещё раз", _kb([[("← Назад", f"pm|{token}")]])
        fields = {"base_price": v.price, **({"margin": margin} if margin else {})}
        await self.store.update_position(token, fields)
        if margin:
            v.pos.margin = margin
        s = self.pstate.setdefault(token, {})
        for k in ("price_lvl", "liq_lvl"):
            s.pop(k, None)
        s["sharp_price"] = v.price          # о пампе, который уже был, второй раз не сообщаем
        await self._save_pos_state(token)
        v.pos.base_price = v.price
        return (f"🔁 <b>База перенесена на {fmt_price(v.price)}</b>" + (f", маржа {_amount(margin)} USDT" if margin else "")
                + ": рост цены и путь до ликвидации считаю от неё\n\n"
                + render_position(v, self.settings)), _kb([[("← К позиции", f"pm|{token}")]])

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
        return f"🗑 Удалить позицию <b>{t}</b>?", _kb([[("🗑 Да, удалить", f"D|{token}"), ("← Назад", f"pm|{token}")]])

    async def do_delete(self, token: str) -> Screen:
        deleted = await self.store.delete_position(token)
        self._forget(token)
        await self._save_pos_state(token)
        t = html.escape(token)
        link = await self._sync_funding(token, None) if deleted else ""
        return (f"🗑 {t} убран из позиций" if deleted else f"{t} нет в позициях") + (f"\n{link}" if link else ""), None

    async def _sync_funding(self, token: str, hedge_ex: Optional[str]) -> str:
        """Шорт вилки → фандинг-монитор: есть шорт — добавить (или перенести на новую биржу), нет — убрать.
        Ошибка не мешает сохранению позиции — только предупреждение."""
        if not self.funding_link:
            return ""
        try:
            if hedge_ex:
                return await self.funding_link.link_hedge(token, hedge_ex)
            return await self.funding_link.unlink_hedge(token)
        except Exception as e:
            logger.exception(f"Earn tracker: фандинг-монитор не обновлён для {token}: {e}")
            return "⚠️ Фандинг-монитор обновить не удалось — добавьте или уберите токен там вручную"

    async def screen_list(self, st: dict) -> List[Screen]:
        await self.refresh_earn(st)
        views = await self.position_views(st)
        if not views:
            return [("Позиций нет. Добавьте: <code>/add ТОКЕН</code>", None)]
        texts = chunk_messages("💼 <b>Ваши позиции</b>", [render_position(v, st) for v in views])
        buttons = [(v.pos.token, f"pm|{v.pos.token}") for v in views]
        texts[-1] += "\n\n<i>Нажмите на позицию, чтобы изменить биржи или удалить.</i>"
        return [(t, None) for t in texts[:-1]] + [(texts[-1], _kb(_rows(buttons, 3)))]

    async def screen_position_menu(self, token: str) -> Screen:
        pos = await self._find_position(token)
        back = [("← К списку", "L")]
        if not pos:
            return f"{html.escape(token)} нет в позициях", _kb([back])
        await self.refresh_earn(self.settings)
        v = await self.view(pos, self.settings)
        rows = [[("✏️ Изменить", f"e|{token}"), ("🗑 Удалить", f"d|{token}")]]
        if pos.hedge_ex:
            rows.append([("🔁 Перебалансировал", f"rb|{token}")])
        return render_position(v, self.settings), _kb(rows + [back])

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
                text, kb = await self.handle_callback(cb.get("data") or "", chat_id)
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

async def _send_all(text: str, silent: bool) -> bool:
    return bool(await TelegramManager.send_html(BOT_TOKEN, CHAT_IDS, text, silent=silent))


async def run_earn_tracker():
    if not BOT_TOKEN or not CHAT_IDS:
        logger.error("Earn tracker: EARN_TRACKER_BOT_TOKEN или EARN_TRACKER_CHAT_IDS не заданы — не запускаюсь")
        return
    api = BotApi(BOT_TOKEN, "Earn tracker")
    from funding_monitor import FundingStore             # тот же процесс; импорт здесь — чтобы не тянуть его в тесты
    tracker = EarnTracker(FETCHERS, fetch_funding, _send_all, api, MongoStore(), CHAT_IDS,
                          funding_link=FundingStore())
    while True:
        try:
            await tracker.load_state()
            break
        except Exception as e:
            # без состояния после рестарта пришли бы повторные алерты — ждём MongoDB
            logger.error(f"Earn tracker: MongoDB недоступна, повтор через 60 с: {e}")
            await asyncio.sleep(60)
    started_at = time.time()
    await api.set_commands(BOT_COMMANDS)
    logger.info("Earn tracker запущен")
    await asyncio.gather(tracker.run_loop(), api.poll(lambda u: tracker.process_update(u, started_at)))


if __name__ == "__main__":
    asyncio.run(run_earn_tracker())
