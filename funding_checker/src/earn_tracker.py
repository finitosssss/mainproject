"""Earn Tracker — сравнивает ставки Simple Earn (только гибкие продукты) на Binance, Bybit и OKX
и шлёт алерт своим ботом (EARN_TRACKER_BOT_TOKEN → EARN_TRACKER_CHAT_IDS), когда по токену большая разница ставок между биржами.

Сигнал (все три условия):
  лучшая ставка − худшая >= min_diff_pp (п.п.),
  лучшая / худшая       >= min_ratio (если худшая > 0),
  лучшая ставка         >= min_best_apr (%).
Сравнивается максимальная ставка продукта, включая ступенчатую (повышенную на первые N токенов).

Антиспам: пробой подтверждается confirm_checks проходами подряд; по токену — один алерт,
повтор только если разница выросла на escalation_ratio; закрытие (тихо) — когда разница
ушла ниже порогов с запасом rearm_ratio. Все новые сигналы прохода — одним сообщением.
Открытые сигналы хранятся в MongoDB (база earn_tracker, коллекция earn_tracker_state) и фиксируются
только после реальной доставки в Telegram.

Настройки — документ {_id: "settings"} в earn_tracker.earn_tracker_collection (имена — из env
MONGO_DB_NAME_EARN_TRACKER / MONGO_COLLECTION_NAME_EARN_TRACKER), перечитываются каждый проход.
Если документа или поля нет — берутся DEFAULT_SETTINGS и в чат уходит одно тихое предупреждение.
Ключи бирж не нужны: только публичные эндпоинты.
"""
import os
import time
import html
import asyncio
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, List, Optional, Set, Tuple

from dotenv import load_dotenv
from pymongo import MongoClient

from utils.http import SessionManager
from utils.telegram import TelegramManager
from utils.logger import setup_logger

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))
logger = setup_logger("earn_tracker")

MONGO_URI = os.getenv("MONGO_URI")
BOT_TOKEN = os.getenv("EARN_TRACKER_BOT_TOKEN", "")
CHAT_IDS = [c.strip() for c in os.getenv("EARN_TRACKER_CHAT_IDS", "").split(",") if c.strip()]

DB_NAME = os.getenv("MONGO_DB_NAME_EARN_TRACKER") or "earn_tracker"
CONFIG_COLLECTION = os.getenv("MONGO_COLLECTION_NAME_EARN_TRACKER") or "earn_tracker_collection"
CONFIG_ID = "settings"
STATE_COLLECTION = "earn_tracker_state"
LEGACY_STATE_COLLECTION = "state"   # старое имя: при первом старте сигналы переносятся оттуда

# Значения на случай, если документа/поля в MongoDB нет (бот тогда тихо предупреждает в чат).
DEFAULT_SETTINGS = {
    "global_tracking": True,
    "exchanges": ["Binance", "Bybit", "OKX"],
    "check_interval_sec": 300,
    "exclude_tokens": [],         # тикеры, которые не сравниваем
    "min_diff_pp": 30.0,          # разница лучшей и худшей ставки, п.п.
    "min_ratio": 3.0,             # лучшая ставка во столько раз выше худшей
    "min_best_apr": 20.0,         # лучшая ставка не ниже, % годовых
    "confirm_checks": 2,          # проходов подряд для подтверждения пробоя/закрытия
    "rearm_ratio": 0.2,           # закрытие — когда ниже любого порога на 20%
    "escalation_ratio": 0.3,      # повтор — когда разница выросла на 30% от последнего алерта
    "outage_alert_checks": 6,     # биржа не отвечает столько проходов подряд — тихое предупреждение
}
# В документе MongoDB часть полей вложена в группы: {"signal": {...}, "antispam": {...}}
SETTINGS_GROUPS = {
    "min_diff_pp": "signal", "min_ratio": "signal", "min_best_apr": "signal",
    "confirm_checks": "antispam", "rearm_ratio": "antispam",
    "escalation_ratio": "antispam", "outage_alert_checks": "antispam",
}
MIN_INTERVAL_SEC = 60
TG_CHUNK_LIMIT = 3800             # лимит Telegram 4096 символов, оставляем запас
HTTP_HEADERS = {"User-Agent": "Mozilla/5.0"}


# ---------- Ставки бирж ----------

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


# ---------- Настройки и состояние ----------

def default_settings() -> dict:
    return {k: (list(v) if isinstance(v, list) else v) for k, v in DEFAULT_SETTINGS.items()}


def default_settings_doc() -> dict:
    """Документ настроек для MongoDB со значениями по умолчанию (поля сгруппированы)."""
    doc = {"_id": CONFIG_ID}
    for key, value in default_settings().items():
        group = SETTINGS_GROUPS.get(key)
        if group:
            doc.setdefault(group, {})[key] = value
        else:
            doc[key] = value
    return doc


def _convert(key: str, value):
    default = DEFAULT_SETTINGS[key]
    if isinstance(default, bool):
        if not isinstance(value, bool):
            raise ValueError
        return value
    if isinstance(default, (int, float)):
        if isinstance(value, bool):
            raise ValueError
        return int(value) if isinstance(default, int) else float(value)
    if not isinstance(value, list):
        raise ValueError
    if key == "exchanges":
        canon = {name.lower(): name for name in FETCHERS}
        if any(str(v).lower() not in canon for v in value):
            raise ValueError
        return [canon[str(v).lower()] for v in value]
    return [str(v).strip().upper() for v in value if str(v).strip()]


def merge_settings(doc: Optional[dict]) -> Tuple[dict, List[str]]:
    """Настройки из документа MongoDB. Возвращает (настройки, список проблем).
    Отсутствующие и некорректные поля берутся из DEFAULT_SETTINGS и попадают в проблемы."""
    settings = default_settings()
    if not doc:
        return settings, ["документ настроек не найден — всё по умолчанию"]
    problems = []
    for key in DEFAULT_SETTINGS:
        group = SETTINGS_GROUPS.get(key)
        source = doc.get(group) if group else doc
        path = f"{group}.{key}" if group else key
        if not isinstance(source, dict) or key not in source:
            problems.append(f"нет поля {path}")
            continue
        try:
            settings[key] = _convert(key, source[key])
        except (TypeError, ValueError):
            problems.append(f"некорректное значение {path} = {source[key]!r}")
    return settings, problems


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


def _load_state_docs() -> List[dict]:
    db = _db()
    docs = list(db[STATE_COLLECTION].find({}))
    if not docs and LEGACY_STATE_COLLECTION in db.list_collection_names():
        # одноразовый перенос из старой коллекции state, чтобы после переименования не было повторных алертов
        legacy = list(db[LEGACY_STATE_COLLECTION].find({}))
        if legacy:
            db[STATE_COLLECTION].insert_many(legacy)
            logger.info(f"Earn tracker: перенесено {len(legacy)} сигналов из {LEGACY_STATE_COLLECTION} в {STATE_COLLECTION}")
        db.drop_collection(LEGACY_STATE_COLLECTION)
        docs = legacy
    return docs


class MongoStateStore:
    async def load_all(self) -> Dict[str, dict]:
        docs = await asyncio.to_thread(_load_state_docs)
        return {d.pop("_id"): d for d in docs}

    async def save(self, token: str, doc: dict):
        await asyncio.to_thread(
            lambda: _db()[STATE_COLLECTION].replace_one({"_id": token}, dict(doc), upsert=True))

    async def delete(self, token: str):
        await asyncio.to_thread(lambda: _db()[STATE_COLLECTION].delete_one({"_id": token}))


# ---------- Логика сигнала ----------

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

    @property
    def ratio(self) -> Optional[float]:
        return self.best / self.worst if self.worst > 0 else None


def make_snapshot(rates: Dict[str, Rate]) -> Optional[Snapshot]:
    if len(rates) < 2:
        return None
    ordered = sorted(rates.items(), key=lambda kv: kv[1].apr, reverse=True)
    return Snapshot(rates, ordered[0][0], ordered[0][1].apr, ordered[-1][0], ordered[-1][1].apr)


def is_breach(s: Optional[Snapshot], st: dict) -> bool:
    return (s is not None and s.diff >= st["min_diff_pp"] and s.best >= st["min_best_apr"]
            and (s.ratio is None or s.ratio >= st["min_ratio"]))


def is_clear(s: Optional[Snapshot], st: dict) -> bool:
    """Гистерезис: закрываем, только когда ниже любого из порогов с запасом rearm_ratio."""
    if s is None:
        return True
    k = 1 - st["rearm_ratio"]
    return (s.diff < st["min_diff_pp"] * k or s.best < st["min_best_apr"] * k
            or (s.ratio is not None and s.ratio < st["min_ratio"] * k))


# ---------- Тексты ----------

def _pct(x: float) -> str:
    return f"{x:.2f}%" if abs(x) < 10 else f"{x:.1f}%"


def _amount(x: float) -> str:
    return f"{x:,.0f}".replace(",", " ") if x >= 1000 else f"{x:g}"


def render_block(token: str, s: Snapshot, prev_diff: Optional[float] = None) -> str:
    t = html.escape(token)
    ratio = f" (×{s.ratio:.1f})" if s.ratio is not None else ""
    if prev_diff is None:
        head = f"🆕 <b>{t}</b> — разница <b>{s.diff:.0f} п.п.</b>{ratio}"
    else:
        head = f"📈 <b>{t}</b> — разница выросла: {prev_diff:.0f} → <b>{s.diff:.0f} п.п.</b>{ratio}"
    lines = [head]
    for ex, rate in sorted(s.rates.items(), key=lambda kv: kv[1].apr, reverse=True):
        mark = "🟢" if ex == s.best_ex else "🔴" if ex == s.worst_ex else "⚪️"
        cap = f" · ступенчатая, до {_amount(rate.cap)} {t}" if rate.cap else ""
        lines.append(f"   {mark} {html.escape(ex)}: {_pct(rate.apr)}{cap}")
    return "\n".join(lines)


def render_closed_line(token: str, s: Optional[Snapshot]) -> str:
    t = html.escape(token)
    if s is None:
        return f"• <b>{t}</b> — продукт есть меньше чем на двух биржах"
    return f"• <b>{t}</b> — {s.diff:.0f} п.п. ({html.escape(s.best_ex)} {_pct(s.best)} / {html.escape(s.worst_ex)} {_pct(s.worst)})"


def chunk_messages(header: str, blocks: List[Tuple[str, object]], sep: str = "\n\n") -> List[Tuple[str, list]]:
    """Режет блоки на сообщения <= TG_CHUNK_LIMIT. Возвращает [(текст, [ключи блоков])]."""
    chunks: List[Tuple[str, list]] = []
    text, keys = header, []
    for block, key in blocks:
        candidate = text + sep + block
        if keys and len(candidate) > TG_CHUNK_LIMIT:
            chunks.append((text, keys))
            text, keys = header + " (продолжение)" + sep + block, [key]
        else:
            text, keys = candidate, keys + [key]
    if keys:
        chunks.append((text, keys))
    return chunks


# ---------- Трекер ----------

SendFn = Callable[[str, bool], Awaitable[bool]]


class EarnTracker:
    def __init__(self, fetchers: Dict[str, Callable[[], Awaitable[Dict[str, Rate]]]], send: SendFn,
                 store, clock: Callable[[], float] = time.time, pause: Callable[[float], Awaitable] = asyncio.sleep):
        self.fetchers = fetchers
        self.send = send
        self.store = store
        self.clock = clock
        self.pause = pause
        self.incidents: Dict[str, dict] = {}
        self.open_streak: Dict[str, int] = {}
        self.close_streak: Dict[str, int] = {}
        self.esc_streak: Dict[str, int] = {}
        self.fail_streak: Dict[str, int] = {}
        self.outage_reported: Set[str] = set()
        self.config_problems_reported: Optional[Tuple[str, ...]] = None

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

    async def load_state(self):
        self.incidents = await self.store.load_all()
        logger.info(f"Earn tracker: открытых сигналов из MongoDB — {len(self.incidents)}")

    async def fetch_all(self, exchanges: List[str]) -> Tuple[Dict[str, Dict[str, Rate]], Set[str]]:
        names = [e for e in exchanges if e in self.fetchers]
        results = await asyncio.gather(*(self.fetchers[n]() for n in names), return_exceptions=True)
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

    async def run_pass(self, st: dict):
        if not st["global_tracking"]:
            return
        data, failed = await self.fetch_all(st["exchanges"])
        await self._track_outages(st, data, failed)
        if len(data) < 2:
            logger.warning("Earn tracker: ставки есть меньше чем с двух бирж — проход пропущен")
            return

        excluded = {str(t).upper() for t in st["exclude_tokens"]}
        for token in [t for t in self.incidents if t.upper() in excluded]:
            # токен убрали из сравнения — закрываем молча
            self.incidents.pop(token, None)
            self.close_streak.pop(token, None)
            self.esc_streak.pop(token, None)
            try:
                await self.store.delete(token)
            except Exception as e:
                logger.error(f"Earn tracker: не удалось удалить состояние {token}: {e}")

        confirm = max(1, st["confirm_checks"])
        opened, escalated, closed = [], [], []
        tokens = set(self.incidents).union(*(d.keys() for d in data.values()))
        for token in sorted(t for t in tokens if t.upper() not in excluded):
            s = make_snapshot({ex: d[token] for ex, d in data.items() if token in d})
            inc = self.incidents.get(token)

            if inc is None:
                if is_breach(s, st):
                    self.open_streak[token] = self.open_streak.get(token, 0) + 1
                    if self.open_streak[token] >= confirm:
                        opened.append((token, s))
                else:
                    self.open_streak.pop(token, None)
                continue

            # Биржа с лучшей/худшей ставкой не ответила — не делаем выводов по неполным данным
            if failed & {inc.get("best_ex"), inc.get("worst_ex")}:
                continue
            if is_clear(s, st):
                self.esc_streak.pop(token, None)
                self.close_streak[token] = self.close_streak.get(token, 0) + 1
                if self.close_streak[token] >= confirm:
                    closed.append((token, s))
                continue
            self.close_streak.pop(token, None)
            inc["best_ex"], inc["worst_ex"] = s.best_ex, s.worst_ex
            if is_breach(s, st) and s.diff >= inc["last_alert_diff"] * (1 + st["escalation_ratio"]):
                self.esc_streak[token] = self.esc_streak.get(token, 0) + 1
                if self.esc_streak[token] >= confirm:
                    escalated.append((token, s))
            else:
                self.esc_streak.pop(token, None)

        await self._deliver_alerts(opened, escalated)
        await self._deliver_closed(closed)

    async def _deliver_alerts(self, opened, escalated):
        if not opened and not escalated:
            return
        items = sorted(opened, key=lambda x: x[1].diff, reverse=True)
        items += sorted(escalated, key=lambda x: x[1].diff, reverse=True)
        snaps = dict(items)
        blocks = [(render_block(token, s, None if token not in self.incidents
                                else self.incidents[token]["last_alert_diff"]), token)
                  for token, s in items]
        chunks = chunk_messages("💰 <b>Earn: большая разница ставок</b>", blocks)
        for i, (text, tokens) in enumerate(chunks):
            if i:
                await self.pause(1)
            # звук только у первого сообщения прохода — остальные без звука
            if not await self.send(text, i > 0):
                logger.error("Earn tracker: алерт не доставлен — повторю на следующем проходе")
                return
            for token in tokens:
                s = snaps[token]
                inc = self.incidents.get(token) or {"opened_at": self.clock()}
                inc.update(last_alert_diff=s.diff, best_ex=s.best_ex, worst_ex=s.worst_ex)
                self.incidents[token] = inc
                self.open_streak.pop(token, None)
                self.esc_streak.pop(token, None)
                try:
                    await self.store.save(token, inc)
                except Exception as e:
                    logger.error(f"Earn tracker: не удалось сохранить состояние {token}: {e}")

    async def _deliver_closed(self, closed):
        if not closed:
            return
        blocks = [(render_closed_line(token, s), token) for token, s in closed]
        for i, (text, tokens) in enumerate(chunk_messages("✅ <b>Earn: разница закрылась</b>", blocks, "\n")):
            if i:
                await self.pause(1)
            if not await self.send(text, True):
                logger.error("Earn tracker: сообщение о закрытии не доставлено — повторю на следующем проходе")
                return
            for token in tokens:
                self.incidents.pop(token, None)
                self.close_streak.pop(token, None)
                try:
                    await self.store.delete(token)
                except Exception as e:
                    logger.error(f"Earn tracker: не удалось удалить состояние {token}: {e}")

    async def _track_outages(self, st: dict, data: dict, failed: Set[str]):
        for ex in data:
            self.fail_streak[ex] = 0
            if ex in self.outage_reported and await self.send(f"✅ Earn tracker: {ex} снова отдаёт ставки", True):
                self.outage_reported.discard(ex)
        for ex in failed:
            self.fail_streak[ex] = self.fail_streak.get(ex, 0) + 1
            if self.fail_streak[ex] >= st["outage_alert_checks"] and ex not in self.outage_reported:
                minutes = self.fail_streak[ex] * max(MIN_INTERVAL_SEC, st["check_interval_sec"]) // 60
                text = (f"⚠️ Earn tracker: {ex} не отдаёт ставки уже ~{minutes} мин. "
                        f"Пока биржа не ответит, её ставки не сравниваются.")
                if await self.send(text, True):
                    self.outage_reported.add(ex)


# ---------- Запуск ----------

async def _send(text: str, silent: bool) -> bool:
    return bool(await TelegramManager.send_html(BOT_TOKEN, CHAT_IDS, text, silent=silent))


async def run_earn_tracker():
    if not BOT_TOKEN or not CHAT_IDS:
        logger.error("Earn tracker: EARN_TRACKER_BOT_TOKEN или EARN_TRACKER_CHAT_IDS не заданы — не запускаюсь")
        return
    tracker = EarnTracker(FETCHERS, _send, MongoStateStore())
    while True:
        try:
            await tracker.load_state()
            break
        except Exception as e:
            # без состояния после рестарта пришли бы повторные алерты — ждём MongoDB
            logger.error(f"Earn tracker: MongoDB недоступна, повтор через 60 с: {e}")
            await asyncio.sleep(60)

    settings = default_settings()
    logger.info("Earn tracker запущен")
    while True:
        started = time.monotonic()
        try:
            settings, problems = await load_settings()
            await tracker.report_config_problems(problems)
        except Exception as e:
            # MongoDB недоступна — это не проблема настроек, работаем на последних прочитанных
            logger.warning(f"Earn tracker: конфиг из MongoDB не прочитан, беру прошлые настройки: {e}")
        try:
            await tracker.run_pass(settings)
        except Exception as e:
            logger.exception(f"Earn tracker: ошибка прохода: {e}")
        interval = max(MIN_INTERVAL_SEC, settings["check_interval_sec"])
        await asyncio.sleep(max(1.0, interval - (time.monotonic() - started)))


if __name__ == "__main__":
    asyncio.run(run_earn_tracker())
