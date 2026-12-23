"""Support bot — наблюдения по запросу владельца: постоянные и «до даты», список задач, уведомления.

Типы наблюдений — библиотека WATCHERS (проверки делает код, без ИИ):
  bybit_token_splash — новые кампании Bybit Token Splash;
  okx_flash_earn     — новые кампании OKX Flash Earn (торговые, в т.ч. фьючерсные, и стейкинг-проекты);
  okx_x_launch       — новые кампании OKX Boost X Launch.
Источники — публичные внутренние API страниц бирж (без ключей); если источник перестал отвечать,
бот один раз предупреждает и сообщает, когда он снова заработал.

Задача: id, тип, понятное название, постоянная или с датой окончания (expires_at — по наступлении бот
присылает «задача завершена» и удаляет её полностью), интервал проверки, пауза, состояние (что уже видели).
Первый проход — отправная точка: бот один раз тихо присылает, что активно сейчас, дальше — только новое.

Под каждой новой акцией — кнопка «✅ Участвую»: акция попадает в список /my, её даты (период, финиш, итоги)
записываются на страницу Notion Plans в формате владельца (utils/notion.py), бот напоминает за час до финиша
и в день итогов, после итогов уносит акцию в архив. «❌ Не участвую» — убирает из списка и стирает строки в Notion.
Не нажал — ничего не происходит. /active — все идущие акции (и присланные раньше) с той же кнопкой.

Команды (только владелец — SUPPORT_BOT_CHAT_IDS): /my, /active, /tasks, /add, /help. Свободный текст пока
сохраняется в коллекцию requests — позже его будет разбирать Claude (нужен ANTHROPIC_API_KEY).
MongoDB: база support_bot — tasks (задачи), promos (акции и участие), requests (свободный текст), settings.
"""
import os
import re
import json
import html
import time
import asyncio
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Awaitable, Callable, Dict, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
from pymongo import MongoClient

from utils import pairs
from utils.http import SessionManager
from utils.logger import setup_logger
from utils.notion import NotionApi, NotionPlans
from birthdays import Birthdays
from utils.telegram import _mask
from utils.tg_bot import BotApi, kb, rows

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))
logger = setup_logger("support_bot")

BOT_TOKEN = os.getenv("SUPPORT_BOT_TOKEN", "")
CHAT_IDS = [c.strip() for c in os.getenv("SUPPORT_BOT_CHAT_IDS", "").split(",") if c.strip()]
MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = "support_bot"
NOTION_TOKEN = os.getenv("NOTION_TOKEN", "")                  # внутренняя интеграция владельца
NOTION_PLANS_PAGE_ID = os.getenv("NOTION_PLANS_PAGE_ID", "")  # страница Plans (интеграция подключена к ней)
NOTION_BIRTHDAYS_PAGE_ID = os.getenv("NOTION_BIRTHDAYS_PAGE_ID", "")  # страница с таблицей «Дни рождения»

LOOP_SEC = 20
ERROR_ALERT_STREAK = 3          # подряд неудачных проверок — тихое «источник не отвечает»
SEEN_LIMIT = 500
DAY_MS = 86_400_000
KYIV = ZoneInfo("Europe/Kyiv")
HTTP_HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                              "(KHTML, like Gecko) Chrome/124 Safari/537.36"}


def now_ts() -> float:
    return time.time()


def fmt_num(x) -> str:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return str(x)
    return f"{v:,.0f}".replace(",", " ") if v >= 100 else f"{v:g}"


def fmt_dt(ms) -> str:
    try:
        ms = int(ms)
    except (TypeError, ValueError):
        return "—"
    if ms <= 0:
        return "—"
    return datetime.fromtimestamp(ms / 1000, KYIV).strftime("%d.%m %H:%M")


def fmt_d(ms) -> str:
    return fmt_dt(ms).split(" ")[0]


def first_ts(*values) -> int:
    """Первая ненулевая метка времени (мс) из перечисленных; 0 — если нет ни одной."""
    for v in values:
        try:
            if int(v) > 0:
                return int(v)
        except (TypeError, ValueError):
            pass
    return 0


def date_lines(start: int, end: int, result: int, result_label: str, result_date_only: bool = False) -> List[str]:
    lines = []
    if start:
        lines.append(f"🟢 Старт: {fmt_dt(start)} (Киев)")
    if end:
        lines.append(f"🏁 Финиш: {fmt_dt(end)}")
    if result:
        lines.append(f"🏆 {result_label}: {fmt_d(result) if result_date_only else fmt_dt(result)}")
    return lines


def top_multiplier(days: List[Tuple[date, float]]) -> Optional[dict]:
    """Дни с самым высоким множителем: {"mult": 2.0, "spans": [["2026-12-09", "2026-12-10"], …]} (подряд идущие —
    одним диапазоном). None — если данных нет или множитель везде ×1."""
    days = sorted(days)
    if not days or max(m for _, m in days) <= 1:
        return None
    top = max(m for _, m in days)
    groups: List[List[date]] = []
    for d in (d for d, m in days if m == top):
        if groups and (d - groups[-1][-1]).days == 1:
            groups[-1].append(d)
        else:
            groups.append([d])
    return {"mult": top, "spans": [[g[0].isoformat(), g[-1].isoformat()] for g in groups]}


def top_multiplier_line(top: Optional[dict]) -> str:
    """«🚀 Макс. множитель ×2: 09.12–10.12»; пусто — множителя нет."""
    if not top:
        return ""
    fmt = lambda iso: date.fromisoformat(iso).strftime("%d.%m")
    spans = [fmt(a) + (f"–{fmt(b)}" if b != a else "") for a, b in top["spans"]]
    return f"🚀 Макс. множитель ×{top['mult']:g}: {', '.join(spans)}"


def streak_multiplier(tiers: List[Tuple[float, float]]) -> Optional[dict]:
    """Множитель за торговлю дни подряд: tiers — (с какого дня подряд, множитель). Берём только самый высокий:
    {"mult": 1.3, "days": 5} — ×1.3 с 5-го дня подряд. None — если везде ×1."""
    tiers = [(d, m) for d, m in tiers if d is not None and m is not None]
    if not tiers or max(m for _, m in tiers) <= 1:
        return None
    top = max(m for _, m in tiers)
    return {"mult": top, "days": int(min(d for d, m in tiers if m == top))}


def streak_line(streak: Optional[dict]) -> str:
    return f"🔥 За дни подряд: ×{streak['mult']:g} с {streak['days']}-го дня подряд" if streak else ""


def _float(x) -> Optional[float]:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def date_short(start: int, end: int, result: int, result_label: str) -> str:
    if start and end:
        out = f"{fmt_d(start)} → {fmt_d(end)}"
    elif end:
        out = f"до {fmt_d(end)}"
    else:
        return ""
    return out + (f", {result_label} {fmt_d(result)}" if result else "")


async def get_text(url: str) -> Tuple[str, str]:
    """(текст, конечный URL после редиректов)."""
    session = await SessionManager.get_session()
    async with session.get(url, headers=HTTP_HEADERS) as resp:
        if resp.status in (403, 418, 429):
            raise RuntimeError(f"доступ ограничен (HTTP {resp.status})")
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
        return await resp.text(), str(resp.url)


async def get_json(url: str, params: Optional[dict] = None):
    session = await SessionManager.get_session()
    async with session.get(url, params=params, headers=HTTP_HEADERS) as resp:
        if resp.status in (403, 418, 429):
            raise RuntimeError(f"доступ ограничен (HTTP {resp.status})")
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
        return await resp.json(content_type=None)


# ---------------------------------------------------------------- библиотека наблюдений

class DetailCache:
    """Детальные карточки кампаний: тянем один раз и держим ttl, чтобы не дёргать биржу каждую проверку."""

    def __init__(self, loader: Callable[[str], Awaitable[dict]], ttl: float = 3600, clock=now_ts):
        self.loader, self.ttl, self.clock = loader, ttl, clock
        self.data: Dict[str, tuple] = {}

    async def get(self, key: str, label: str) -> dict:
        hit = self.data.get(key)
        if hit and self.clock() - hit[0] < self.ttl:
            return hit[1]
        try:
            detail = await self.loader(key) or {}
        except Exception as e:
            logger.warning(f"{label}: детали {key} не получены: {e}")
            return hit[1] if hit else {}
        self.data[key] = (self.clock(), detail)
        return detail

    def keep(self, keys: Set[str]):
        for k in list(self.data):
            if k not in keys:
                del self.data[k]


@dataclass
class Item:
    key: str            # уникальный ключ кампании — по нему понимаем «новое»
    data: dict


class Watcher:
    type: str = ""
    title: str = ""            # название задачи в списке
    about: str = ""            # что именно отслеживается — для каталога /add
    interval_sec: int = 300
    notify_only: bool = False  # только уведомление с кнопкой-ссылкой: без «Участвую», Notion и стартового списка

    async def fetch(self, params: dict) -> List[Item]:
        raise NotImplementedError

    def link(self, item: Item) -> str:
        return ""

    async def render_new(self, item: Item) -> str:
        raise NotImplementedError

    def render_short(self, item: Item) -> str:
        raise NotImplementedError

    def promo(self, item: Item) -> dict:
        """Ключевые даты для «Участвую»: title, notion_name (None — формат Notion не задан), start/end/result (мс),
        result_date_only, url."""
        raise NotImplementedError


class BybitTokenSplash(Watcher):
    type = "bybit_token_splash"
    title = "Bybit · новые Token Splash"
    about = "новые кампании Token Splash на Bybit"
    URL = "https://api2.bybit.com/spot/api/deposit-activity/v2/project/ongoing/projectList"
    DETAIL_URL = "https://api2.bybit.com/spot/api/deposit-activity/v2/project/detail"
    WEIGHT_URL = "https://api2.bybit.com/spot/api/deposit-activity/v1/project/weightConfig"   # множители по дням

    def __init__(self):
        self.details = DetailCache(self._load_detail)
        self.weights = DetailCache(self._load_weights)

    async def _load_weights(self, code: str) -> dict:
        data = await get_json(self.WEIGHT_URL, {"projectCode": code})
        if not isinstance(data, dict) or data.get("ret_code") != 0:
            raise RuntimeError(f"ret_code={data.get('ret_code') if isinstance(data, dict) else '?'}")
        return data.get("result") or {}

    @staticmethod
    def top_multiplier(p: dict) -> Optional[dict]:
        """dailyWeightConfig: {"2026-12-09": "1.3", …} — множитель объёма по датам."""
        days = []
        for d, m in ((p.get("_weights") or {}).get("dailyWeightConfig") or {}).items():
            try:
                days.append((date.fromisoformat(str(d)), float(m)))
            except (TypeError, ValueError):
                pass
        return top_multiplier(days)

    @staticmethod
    def streak(p: dict) -> Optional[dict]:
        """activeDaysWeightConfig: {"1": "1", "3": "1.2", "5": "1.3"} — с N-го дня торговли подряд."""
        cfg = (p.get("_weights") or {}).get("activeDaysWeightConfig") or {}
        return streak_multiplier([(_float(d), _float(m)) for d, m in cfg.items()])

    async def _load_detail(self, code: str) -> dict:
        data = await get_json(self.DETAIL_URL, {"projectCode": code})
        if not isinstance(data, dict) or data.get("ret_code") != 0:
            raise RuntimeError(f"ret_code={data.get('ret_code') if isinstance(data, dict) else '?'}")
        return data.get("result") or {}

    async def fetch(self, params: dict) -> List[Item]:
        data = await get_json(self.URL)
        if not isinstance(data, dict) or data.get("ret_code") != 0:
            raise RuntimeError(f"ответ Bybit: ret_code={data.get('ret_code') if isinstance(data, dict) else '?'}")
        items = [Item(str(p["code"]), dict(p)) for p in (data.get("result") or []) if isinstance(p, dict) and p.get("code")]
        self.details.keep({i.key for i in items})
        self.weights.keep({i.key for i in items})
        for i in items:       # даты старта/итогов есть только в детальной карточке, множители — в weightConfig
            i.data["_detail"] = await self.details.get(i.key, "Bybit Token Splash")
            i.data["_weights"] = await self.weights.get(i.key, "Bybit Token Splash (множители)")
        return items

    @staticmethod
    def _dates(p: dict):
        """(старт, финиш, результаты) в мс: торговые задачи — trade*, депозитные — deposit*; 0 — нет данных."""
        d = p.get("_detail") or {}
        start = first_ts(d.get("tradeStart"), d.get("depositStart"), d.get("applyStart"),
                         p.get("depositStart"), p.get("applyStart"))
        end = first_ts(d.get("tradeEnd"), d.get("depositEnd"), p.get("depositEnd"), p.get("applyEnd"))
        result = first_ts(d.get("tradePublishTime"), d.get("publishTime"), p.get("publishTime"))
        return start, end, result

    @staticmethod
    def _pool(p: dict) -> str:
        parts = []
        if p.get("totalPrizePool"):
            parts.append(f"{fmt_num(p['totalPrizePool'])} {p.get('prizeToken') or p.get('token') or ''}".strip())
        if p.get("prizePool") and p.get("awardToken"):
            parts.append(f"{fmt_num(p['prizePool'])} {p['awardToken']}")
        return " + ".join(parts) or "—"

    async def render_new(self, item: Item) -> str:
        p = item.data
        token = html.escape(str(p.get("token") or "?"))
        lines = [f"🆕 <b>Bybit Token Splash: {token}</b>"]
        if p.get("tokenFullName") and p["tokenFullName"] != p.get("token"):
            lines[0] += f" ({html.escape(str(p['tokenFullName']))})"
        lines.append(f"💰 Пул: {html.escape(self._pool(p))}")
        if p.get("tokenList"):
            lines.append(f"🪙 Активы: {html.escape(', '.join(map(str, p['tokenList'])))}")
        start, end, result = self._dates(p)
        lines += date_lines(start, end, result, "Результаты")
        for extra in (top_multiplier_line(self.top_multiplier(p)), streak_line(self.streak(p))):
            if extra:
                lines.append(extra)
        apply_end = first_ts(p.get("applyEnd"))
        if apply_end and apply_end != end:
            lines.append(f"⏳ Регистрация до {fmt_dt(apply_end)}")
        if p.get("participants") is not None:
            lines.append(f"👥 Участников: {fmt_num(p['participants'])}")
        lines.append(f"🔗 https://www.bybit.com/en/trade/spot/token-splash/detail?code={html.escape(item.key)}")
        return "\n".join(lines)

    @staticmethod
    def reward_tokens(p: dict) -> List[str]:
        d = p.get("_detail") or {}
        out = [p.get("prizeToken") or p.get("token") if p.get("totalPrizePool") else None,
               p.get("awardToken") if p.get("prizePool") else None, d.get("tradePrizeToken")]
        return list(dict.fromkeys(str(t).strip() for t in out if t and str(t).strip()))

    def promo(self, item: Item) -> dict:
        token = str(item.data.get("token") or "?")
        start, end, result = self._dates(item.data)
        return {"title": f"Bybit Token Splash: {token}", "notion_name": f"TokenSplash Bybit {token}", "exchange": "Bybit",
                "start": start, "end": end, "result": result, "result_date_only": False,
                "top_mult": self.top_multiplier(item.data), "streak_mult": self.streak(item.data),
                "token": token, "reward_tokens": self.reward_tokens(item.data) or [token], "hash_exchange": "Bybit",
                "rewards_prefix": "bybit", "last_day_line": True,
                "url": f"https://www.bybit.com/en/trade/spot/token-splash/detail?code={item.key}"}

    def render_short(self, item: Item) -> str:
        p = item.data
        dates = date_short(*self._dates(p), "итоги")
        return (f"• <b>{html.escape(str(p.get('token') or '?'))}</b> — пул {html.escape(self._pool(p))}"
                + (f" · {dates}" if dates else ""))


class OkxFlashEarn(Watcher):
    type = "okx_flash_earn"
    title = "OKX · новые Flash Earn"
    about = "новые кампании OKX Flash Earn: торговые (в т.ч. фьючерсные) и стейкинг-проекты"
    TRADE_URL = "https://www.okx.com/priapi/v5/rubik/flash-earn-trade/public/list"
    TRADE_DETAIL_URL = "https://www.okx.com/priapi/v5/rubik/flash-earn-trade/public/detail/{}"
    STAKE_URL = "https://www.okx.com/priapi/v3/stake-earn/projects"
    PAGE = "https://www.okx.com/ru/flash-earn"
    SECTION = {"PERP": "фьючерсы", "SPOT": "спот"}

    def __init__(self):
        self.details = DetailCache(self._load_detail)

    async def _load_detail(self, activity_id: str) -> dict:
        data = await get_json(self.TRADE_DETAIL_URL.format(activity_id))
        if not isinstance(data, dict) or str(data.get("code")) != "0":
            raise RuntimeError(f"code={data.get('code') if isinstance(data, dict) else '?'}")
        return data.get("data") or {}

    async def fetch(self, params: dict) -> List[Item]:
        items: List[Item] = []
        trade = await get_json(self.TRADE_URL, {"status": "ALL", "page": 1, "pageSize": 50})
        if not isinstance(trade, dict) or str(trade.get("code")) != "0":
            raise RuntimeError(f"ответ OKX (trade): code={trade.get('code') if isinstance(trade, dict) else '?'}")
        for a in (trade.get("data") or {}).get("items") or []:
            if a.get("status") in ("LIVE", "UPCOMING") and a.get("activityId"):
                items.append(Item(f"trade:{a['activityId']}", {**a, "_kind": "trade"}))
        trade_ids = {str(i.data["activityId"]) for i in items}
        self.details.keep(trade_ids)
        for i in items:       # короткая ссылка и срок выплаты есть только в детальной карточке
            i.data["_detail"] = await self.details.get(str(i.data["activityId"]), "OKX Flash Earn")
        stake = await get_json(self.STAKE_URL)
        if not isinstance(stake, dict) or stake.get("code") not in (0, "0"):
            raise RuntimeError(f"ответ OKX (stake): code={stake.get('code') if isinstance(stake, dict) else '?'}")
        for bucket in ("ongoingProjects", "upcomingProjects"):
            for p in (stake.get("data") or {}).get(bucket) or []:
                if p.get("projectId") is not None:
                    items.append(Item(f"stake:{p['projectId']}", {**p, "_kind": "stake", "_bucket": bucket}))
        return items

    @staticmethod
    def _pairs(a: dict) -> str:
        return ", ".join(p.get("instName", "?") for p in a.get("relatedPairs") or []) or "все пары"

    @staticmethod
    def _rewards(p: dict) -> str:
        return " + ".join(f"{fmt_num(r.get('totalRewardAmount'))} {r.get('currencyName', '')}".strip()
                          for r in p.get("rewardDetails") or []) or "—"

    @staticmethod
    def _dates(a: dict):
        """(старт, финиш, результаты): результаты, как и на Bybit, — на следующий день после финиша (точного
        времени OKX не даёт, поэтому показываем только дату; payoutDeadline в API — крайний срок, а не день выплаты)."""
        d = a.get("_detail") or {}
        end = first_ts(a.get("endTime"), d.get("endTime"))
        return first_ts(a.get("startTime"), d.get("startTime")), end, end + DAY_MS if end else 0

    @staticmethod
    def top_multiplier(a: dict) -> Optional[dict]:
        """timeCoefficients: [{"date": 1, "mult": "2"}, …] — множитель за N-й день кампании (день 1 = дата старта, UTC)."""
        d = a.get("_detail") or {}
        start = first_ts(a.get("startTime"), d.get("startTime"))
        if not start:
            return None
        day1 = datetime.fromtimestamp(start / 1000, timezone.utc).date()
        days = []
        for c in d.get("timeCoefficients") or []:
            n, m = _float(c.get("date")), _float(c.get("mult"))
            if n is not None and m is not None:
                days.append((day1 + timedelta(days=int(n) - 1), m))
        return top_multiplier(days)

    @staticmethod
    def streak(a: dict) -> Optional[dict]:
        """cumulativeCoefficients: [{"minDays": 3, "maxDays": 4, "mult": "1.1"}, …] — за дни торговли подряд."""
        return streak_multiplier([(_float(c.get("minDays")), _float(c.get("mult")))
                                  for c in (a.get("_detail") or {}).get("cumulativeCoefficients") or []])

    async def render_new(self, item: Item) -> str:
        a = item.data
        dates = date_lines(*self._dates(a), "Результаты", result_date_only=True)
        if a["_kind"] == "trade":
            dates += [x for x in (top_multiplier_line(self.top_multiplier(a)), streak_line(self.streak(a))) if x]
            link = (a.get("_detail") or {}).get("shortLink") or self.PAGE
            section = self.SECTION.get(a.get("tradexSection"), a.get("tradexSection") or "")
            soon = " · ⏳ скоро старт" if a.get("status") == "UPCOMING" else ""
            return "\n".join([
                f"🆕 <b>OKX Flash Earn: {html.escape(self._pairs(a))}</b>" + (f" ({section})" if section else "") + soon,
                f"💰 Пул: {fmt_num(a.get('prizePoolTotal'))} {html.escape(str(a.get('prizePoolCurrency') or ''))}",
                *dates,
                f"👥 Участников: {fmt_num(a.get('enrolledCount'))}",
                f"🔗 {html.escape(link)}"])
        soon = " · ⏳ скоро старт" if a.get("_bucket") == "upcomingProjects" else ""
        return "\n".join([f"🆕 <b>OKX Flash Earn (стейкинг): {html.escape(self._rewards(a))}</b>{soon}",
                          *dates, f"🔗 {self.PAGE}"])

    def promo(self, item: Item) -> dict:
        a = item.data
        start, end, result = self._dates(a)
        if a["_kind"] == "trade":
            coins = list(dict.fromkeys(str(p.get("instName") or "?").split("-")[0] for p in a.get("relatedPairs") or []))
            coins = coins or [str(a.get("prizePoolCurrency") or "?")]
            title, url = f"OKX Flash Earn: {self._pairs(a)}", (a.get("_detail") or {}).get("shortLink") or self.PAGE
            rewards = [str(a.get("prizePoolCurrency") or "")]
        else:
            coins = list(dict.fromkeys(str(r.get("currencyName") or "?") for r in a.get("rewardDetails") or [])) or ["?"]
            title, url = f"OKX Flash Earn (стейкинг): {self._rewards(a)}", self.PAGE
            rewards = list(coins)
        return {"title": title, "notion_name": f"Flash Earn OKX {'/'.join(coins)}", "exchange": "OKX", "start": start, "end": end,
                "result": result, "result_date_only": True, "url": url,
                "top_mult": self.top_multiplier(a) if a["_kind"] == "trade" else None,
                "streak_mult": self.streak(a) if a["_kind"] == "trade" else None,
                "token": "/".join(coins), "reward_tokens": [t for t in rewards if t and t != "?"], "hash_exchange": "OKX",
                "rewards_prefix": "okx", "last_day_line": a["_kind"] == "trade"}

    def render_short(self, item: Item) -> str:
        a = item.data
        dates = date_short(*self._dates(a), "итоги")
        tail = f" · {dates}" if dates else ""
        if a["_kind"] == "trade":
            section = self.SECTION.get(a.get("tradexSection"), "")
            return (f"• <b>{html.escape(self._pairs(a))}</b>" + (f" ({section})" if section else "")
                    + f" — пул {fmt_num(a.get('prizePoolTotal'))} {html.escape(str(a.get('prizePoolCurrency') or ''))}"
                    + tail)
        return f"• стейкинг: <b>{html.escape(self._rewards(a))}</b>{tail}"


class OkxXLaunch(Watcher):
    """OKX Boost · X Launch. Публичный API (priapi/v1/dapp/boost/launchpool/list) без браузерных cookies отдаёт
    устаревший архив, поэтому список берём так же, как сайт: из данных страницы (window.__INIT_STATE__ →
    BoostLaunchpool.launchpool.pools) — там только текущие и предстоящие кампании."""
    type = "okx_x_launch"
    title = "OKX · новые X Launch"
    about = "новые кампании OKX Boost X Launch (торговые кампании за объём в OKX Wallet)"
    PAGE = "https://web3.okx.com/boost/x-launch"
    API = "https://web3.okx.com/priapi/v1/dapp/boost/launchpool/list"    # type=1 — текущие (может быть пусто)
    STATE_RE = re.compile(r'window\.__INIT_STATE__\.appContext = parseData\(("(?:[^"\\]|\\.)*")')
    CHAINS = {"1": "Ethereum", "56": "BNB Chain", "196": "X Layer", "501": "Solana", "784": "Sui",
              "8453": "Base", "42161": "Arbitrum", "59144": "Linea", "9745": "Plasma", "1672": "Pharos"}
    ENDED = 5

    @classmethod
    def parse(cls, page: str) -> List[dict]:
        m = cls.STATE_RE.search(page)
        if not m:
            raise RuntimeError("на странице X Launch не найдены данные (__INIT_STATE__)")
        state = json.loads(json.loads(m.group(1)))
        try:
            return state["appContext"]["initialProps"]["BoostLaunchpool"]["launchpool"]["pools"] or []
        except (KeyError, TypeError):
            raise RuntimeError("X Launch: изменилась структура данных страницы") from None

    async def _pools(self) -> List[dict]:
        """Сначала страница, если в ней нет данных — запасной API. Оба пусто — ошибка с тем, что ответил сервер."""
        page, final_url = await get_text(self.PAGE)
        try:
            return self.parse(page)
        except RuntimeError as page_error:
            title = re.search(r"<title[^>]*>(.*?)</title>", page, re.S)
            diag = (f"{page_error}; страница: {final_url}, {len(page)} симв., "
                    f"title «{(title.group(1).strip()[:80] if title else '—')}»")
        api = await get_json(self.API, {"type": 1})
        pools = ((api or {}).get("data") or {}).get("pools") if isinstance(api, dict) else None
        if pools:
            return pools
        total = ((api or {}).get("data") or {}).get("total") if isinstance(api, dict) else "?"
        raise RuntimeError(f"{diag}; запасной API: code={(api or {}).get('code') if isinstance(api, dict) else '?'}, "
                           f"total={total}")

    async def fetch(self, params: dict) -> List[Item]:
        pools = await self._pools()
        now_ms = now_ts() * 1000
        items = []
        for p in pools:
            claim_end = int((p.get("times") or {}).get("claimEndTime") or 0)
            if p.get("id") is None or p.get("status") == self.ENDED or (claim_end and claim_end < now_ms):
                continue
            items.append(Item(str(p["id"]), p))
        return items

    @staticmethod
    def phase(p: dict, now_ms: Optional[float] = None) -> str:
        t = p.get("times") or {}
        now_ms = now_ms if now_ms is not None else now_ts() * 1000
        js, je, cs = (int(t.get(k) or 0) for k in ("joinStartTime", "joinEndTime", "claimStartTime"))
        if js and now_ms < js:
            return "⏳ скоро старт"
        if je and now_ms < je:
            return "🟢 идёт торговля"
        if cs and now_ms < cs:
            return "🧮 подсчёт итогов"
        return "🎁 идёт клейм"

    def _reward(self, p: dict) -> str:
        r = p.get("reward") or {}
        chain = self.CHAINS.get(str(r.get("chainId")), f"сеть {r.get('chainId')}")
        return f"{fmt_num(r.get('amount'))} {r.get('token') or ''}".strip() + f" · {chain}"

    async def render_new(self, item: Item) -> str:
        p, t = item.data, item.data.get("times") or {}
        name = html.escape(str(p.get("name") or p.get("homeName") or "?").strip())
        kind = " (акции/RWA)" if p.get("activitySubType") == "rwa" else ""
        lines = [f"🆕 <b>OKX X Launch: {name}</b>{kind} · {self.phase(p)}",
                 f"💰 Награды: {html.escape(self._reward(p))}",
                 f"🟢 Старт: {fmt_dt(t.get('joinStartTime'))} (Киев)",
                 f"🏁 Финиш: {fmt_dt(t.get('joinEndTime'))}",
                 f"🏆 Клейм наград: {fmt_dt(t.get('claimStartTime'))} → {fmt_dt(t.get('claimEndTime'))}",
                 f"👥 Участников: {fmt_num(p.get('participants'))}"]
        if p.get("tokenDesc"):
            lines.append(f"📝 {html.escape(str(p['tokenDesc'])[:200])}")
        lines.append(f"🔗 {self.PAGE}/{html.escape(str(p.get('navName') or ''))}")
        return "\n".join(lines)

    def promo(self, item: Item) -> dict:
        p, t = item.data, item.data.get("times") or {}
        name = str(p.get("name") or p.get("homeName") or "?").strip()
        token = str((p.get("reward") or {}).get("token") or name).strip()
        return {"title": f"OKX X Launch: {name}", "notion_name": f"X Launch OKX {token}", "kind": "xlaunch",
                "exchange": "X Launch", "token": token, "reward_tokens": [token], "hash_exchange": "OKX",
                "rewards_prefix": "x launch okx", "last_day_line": False,
                "start": first_ts(t.get("joinStartTime")), "end": first_ts(t.get("joinEndTime")),
                "result": first_ts(t.get("claimStartTime")), "result_date_only": False,
                "url": f"{self.PAGE}/{p.get('navName') or ''}"}

    def render_short(self, item: Item) -> str:
        p, t = item.data, item.data.get("times") or {}
        name = html.escape(str(p.get("homeName") or p.get("name") or "?").strip())
        return (f"• <b>{name}</b> — {html.escape(self._reward(p))} · {fmt_d(t.get('joinStartTime'))} → "
                f"{fmt_d(t.get('joinEndTime'))}, клейм {fmt_d(t.get('claimStartTime'))} · {self.phase(p)}")


# ---------------------------------------------------------------- крупные промо (только уведомление)
# Решение владельца 2026-12-23: из центра кампаний OKX и промо Bybit — только акции с призовым фондом
# от BIG_PRIZE_USD, доступные в СНГ, без партнёрских, для новичков, обучения, карт и т.п. Только новые после запуска.

BIG_PRIZE_USD = 50_000
LOW_USERS, LOW_USERS_AFTER_MS = 20, 3 * DAY_MS     # мало участников спустя 3 дня (Four Pillars Cup: 0 за 16 дней)
PROMO_REGION = re.compile(
    r"\b(mena|sea|latam|nigeria|ngn|africa\w*|south asia|arab\w*|turk\w*|türkiye|india\w*|pakistan|brazil\w*|brasil|"
    r"bolivia|argentin\w*|mexic\w*|colombia|peru|chile|german\w*|deutsch\w*|austria\w*|europe\w*|eea|uk|japan\w*|"
    r"korea\w*|vietnam\w*|indonesia\w*|philippin\w*|thai\w*|malaysia\w*|uae|dubai|souq|australia\w*|singapore)\b|"
    r"[؀-ۿ฀-๿぀-ヿ一-鿿가-힯]|"        # арабский, тайский, CJK, корейский
    r"[ăđơưạảấầẩẫậắằẳẵặẹẻẽếềểễệỉịọỏốồổỗộớờởỡợụủứừửữựỳỵỷỹ]|"                     # вьетнамский
    r"[ñ¿¡ãõç]|\b(gana|hasta|bienvenid\w*|vuelve|impulsa|diciembre|retirables|recompensas|ganhe|até)\b",
    re.I)
PROMO_REGION_SLUG = re.compile(r"^(tr|ae|af|sea|mena|nea|au|br|in|id|vn|th|ph|ng|za|de|at|eu|uk|jp|kr)-|-(tr|ae|mena|sea|latam|br)$",
                               re.I)
PROMO_AFFILIATE = re.compile(r"affiliate|exclusive for|trade with|referral|refer a friend|referral code|invite|"
                             r"\bx okx\b|okx x |community|blogger|kol\b", re.I)
PROMO_NEWBIE = re.compile(r"new user|newcomer|новичк|new vip|welcome|journey|bring your vip|back to vip|way back|to vip ?1|"
                          r"road to vip|level up|first api|first trade|non-vip|\bnub\b", re.I)
PROMO_JUNK = re.compile(r"\bcard\b|карт[аыу]|money app|creator|ambassador|campaigns? hub|school|learn|educat|skills|"
                        r"обуч|школ|\bama\b|p2p|bybit pay|recap|rewind|update:|featured ads|orbit|research|report|"
                        r"copy ?trad|lead trader|лид-трейдер|копитрейд|man city|partnership|now available|"
                        r"покупка bitcoin|инвестируйте|рынок криптовалют|blockchain|блокчейн|cashback|кэшбэк|"
                        r"spend the year|puzzle hunt|demo arena|token splash", re.I)
PROMO_BAD_CATEGORY = {"AFFILIATE_CHANNEL_ACTIVITY", "USER_LANDING_PAGE"}
PRIZE_WORD = re.compile(r"prize|pool|reward|share|airdrop|giveaway|\bwin\b|\bearn\b|bonus|приз|наград|фонд|пул|разыгр|"
                        r"делите|распредел|бонус|выигр", re.I)
# в тексте страницы много порогов объёма («Reach 1,250,000 USDT in Trading Volume»): там считаем только суммы
# вплотную к «prize pool / в наградах / фонд»
STRONG_PRIZE_BEFORE = re.compile(r"(prize pool|reward pool|pool of|share( up to| a)?|призов\w* фонд\w*|фонд\w*|"
                                 r"total rewards?|в общей сложности)\W{0,25}(is\W{0,3}|of\W{0,3}|up to\W{0,3}|до\W{0,3})?\$?\s?$",
                                 re.I)
STRONG_PRIZE_AFTER = re.compile(r"^\s?(\w+\s?)?(prize pool|reward pool|in rewards|in prizes|rewards? pool|в наградах|"
                                r"призов\w* фонд\w*|наград)", re.I)
NOT_PRIZE_BEFORE = re.compile(r"(volume|объ[её]м\w*|актив\w*|asset\w*|balance|minimum|at least|минимум|не менее|"
                              r"эквивалент\w*|deposit\w*|депозит\w*|reach\w*|achiev\w*|достиг\w*|наберите|trade|≥|>=)"
                              r"\W{0,12}(of\W{0,3})?(up to\W{0,3})?\$?\s?$", re.I)
NOT_PRIZE_AFTER = re.compile(r"^\s?(in |of )?(trading )?(vol|объ[её]м|оборот|deposit|депозит|net deposit)", re.I)
AMOUNT_RE = re.compile(
    r"(?<![\w.,])(?:\$\s?(?P<d>\d[\d\s.,]*\d|\d)\s?(?P<du>(?i:млрд|млн|тыс|million|mln|billion|bn|[mkb]))?(?![\w])"
    r"|(?P<n>\d[\d\s.,]*\d|\d)\s?(?P<nu>(?i:млрд|млн|тыс|million|mln|billion|[mkb]))?\s?(?P<tok>[A-Z][A-Z0-9]{0,9})\b)")
UNIT = {"k": 1e3, "тыс": 1e3, "m": 1e6, "mln": 1e6, "million": 1e6, "млн": 1e6, "b": 1e9, "bn": 1e9, "billion": 1e9,
        "млрд": 1e9}


def parse_number(raw: str, has_unit: bool) -> Optional[float]:
    """«3 053 300», «1,000,000», «5.000.000», «1.5», «3» → число."""
    s = re.sub(r"[\s  ]", "", raw)
    if "," in s and "." in s:
        s = s.replace(",", "") if s.rfind(".") > s.rfind(",") else s.replace(".", "").replace(",", ".")
    for sep in (",", "."):
        if sep in s:
            parts = s.split(sep)
            thousands = len(parts) > 2 or (len(parts[-1]) == 3 and not has_unit)
            s = s.replace(sep, "") if thousands else s.replace(sep, ".")
    try:
        return float(s)
    except ValueError:
        return None


async def prize_usd(text: str, rate: Callable[[str], Awaitable[Optional[float]]] = None,
                    strict: bool = False) -> Tuple[float, str]:
    """Призовой фонд в тексте, в $: суммы рядом со словами «фонд / наград / prize / share…», но не пороги объёма
    и активов. Суммы в токенах — по курсу к USDT. → ($, как написано).
    Обычный режим (название, описание) — самая крупная сумма. strict (текст страницы) — только суммы вплотную
    к «prize pool / в наградах», и берётся самая частая: на страницах OKX бывают опечатки вроде «2500,000 USDT»."""
    rate = rate or pairs.usd_rate
    best, shown = 0.0, ""
    found: Dict[float, list] = {}
    for m in AMOUNT_RE.finditer(text or ""):
        num, unit, token = (m.group("d"), m.group("du"), "USD") if m.group("d") else (m.group("n"), m.group("nu"), m.group("tok"))
        before, after = text[max(0, m.start() - 70):m.start()], text[m.end():m.end() + 45]
        if NOT_PRIZE_BEFORE.search(before) or NOT_PRIZE_AFTER.search(after):
            continue
        if strict and not (STRONG_PRIZE_BEFORE.search(before) or STRONG_PRIZE_AFTER.search(after)):
            continue
        if not strict and not PRIZE_WORD.search(before + " " + after):
            continue
        if token in ("USD", "USDT", "USDC") or token.startswith("USD"):
            usd_per = 1.0
        elif token in ("APR", "APY", "X", "PM", "AM", "UTC", "VIP", "TOP", "API", "NFT"):
            continue
        else:
            usd_per = await rate(token)
            if not usd_per:
                continue
        value = parse_number(num, bool(unit))
        if value is None:
            continue
        usd = value * UNIT.get((unit or "").lower(), 1) * usd_per
        hit = found.setdefault(round(usd), [0, re.sub(r"\s+", " ", m.group(0)).strip()])
        hit[0] += 1
    if not found:
        return best, shown
    pick = (max(found, key=lambda v: (found[v][0], v)) if strict else max(found))
    return float(pick), found[pick][1]


def promo_skip_reason(title: str, desc: str, slug: str, category: str = "", users: Optional[int] = None,
                      start_ms: int = 0, now_ms: Optional[float] = None) -> Optional[str]:
    """Почему акция не подходит владельцу (None — подходит, дальше решает размер фонда)."""
    text = f"{title} {desc}"
    if category in PROMO_BAD_CATEGORY or PROMO_AFFILIATE.search(text) or PROMO_AFFILIATE.search(slug):
        return "партнёрская"
    if PROMO_REGION.search(text) or PROMO_REGION.search(slug.replace("-", " ")) or PROMO_REGION_SLUG.search(slug):
        return "не для СНГ"
    if PROMO_NEWBIE.search(text) or PROMO_NEWBIE.search(slug.replace("-", " ")):
        return "для новичков"
    if PROMO_JUNK.search(text) or PROMO_JUNK.search(slug.replace("-", " ")):
        return "не промо"
    now_ms = now_ms if now_ms is not None else now_ts() * 1000
    if users is not None and users < LOW_USERS and start_ms and now_ms - start_ms > LOW_USERS_AFTER_MS:
        return "мало участников"
    return None


class BigPromoWatcher(Watcher):
    """Общее для крупных промо: фильтр, фонд в $, уведомление с кнопкой-ссылкой."""
    notify_only = True
    interval_sec = 1800
    exchange = ""

    async def candidates(self) -> List[dict]:
        """[{key, title, desc, slug, category, users, start, end, url, body?}]"""
        raise NotImplementedError

    async def body(self, c: dict) -> str:
        """Текст страницы акции — если фонда нет в названии и описании (None — не удалось получить)."""
        return ""

    async def fetch(self, params: dict) -> List[Item]:
        now_ms = now_ts() * 1000
        items = []
        for c in await self.candidates():
            if c.get("end") and c["end"] < now_ms:
                continue
            if promo_skip_reason(c["title"], c.get("desc", ""), c.get("slug", ""), c.get("category", ""),
                                 c.get("users"), c.get("start") or 0, now_ms):
                continue
            usd, shown = await prize_usd(f"{c['title']}. {c.get('desc', '')}")
            if usd < BIG_PRIZE_USD:
                extra = await self.body(c)
                if extra is None:
                    continue                            # страница не ответила — попробую в следующий раз
                body_usd, body_shown = await prize_usd(extra, strict=True)
                if body_usd > usd:
                    usd, shown = body_usd, body_shown
            if usd >= BIG_PRIZE_USD:
                items.append(Item(c["key"], {**c, "prize_usd": usd, "prize_text": shown}))
        return items

    def link(self, item: Item) -> str:
        return item.data.get("url") or ""

    @staticmethod
    def _usd(x: float) -> str:
        return f"${x / 1e6:.1f} млн".replace(".0 ", " ") if x >= 1e6 else f"${fmt_num(round(x))}"

    def _prize(self, d: dict) -> str:
        usd, shown = d.get("prize_usd") or 0, d.get("prize_text") or ""
        approx = "" if shown.startswith("$") or re.search(r"USD", shown) else f" (≈ {self._usd(usd)})"
        return f"{html.escape(shown)}{approx}" if shown else self._usd(usd)

    async def render_new(self, item: Item) -> str:
        d = item.data
        lines = [f"🔥 <b>{self.exchange}: {html.escape(d['title'])}</b>", f"💰 Призовой фонд: {self._prize(d)}"]
        period = date_short(d.get("start") or 0, d.get("end") or 0, 0, "")
        if period:
            lines.append(f"📅 {period} (Киев)")
        if d.get("users"):
            lines.append(f"👥 Участников: {fmt_num(d['users'])}")
        if d.get("desc") and d["desc"].strip() != d["title"].strip():
            lines.append(f"📝 {html.escape(d['desc'][:250])}")
        return "\n".join(lines)

    def render_short(self, item: Item) -> str:
        d = item.data
        period = date_short(d.get("start") or 0, d.get("end") or 0, 0, "")
        return f"• <b>{html.escape(d['title'])}</b> — {self._prize(d)}" + (f" · {period}" if period else "")


class OkxBigPromos(BigPromoWatcher):
    """Центр кампаний OKX (публичный список сайта) + скрытые из списка кампании (турнир «Финал года» и т.п. видны
    только в баннерах приложения) — их берём из карты сайта landingpage001.xml, детали — из данных страницы."""
    type = "okx_big_promos"
    title = "OKX · крупные промо (фонд от $50 000)"
    about = "акции центра кампаний OKX с призовым фондом от $50 000 — только уведомление со ссылкой"
    exchange = "OKX"
    LIST = "https://www.okx.com/priapi/v3/growth/portal/common/campaign-center/list"
    SITEMAP = "https://www.okx.com/landingpage001.xml"
    PAGE = "https://www.okx.com/ru/campaigns/{}"
    STATE_RE = re.compile(r'window\.__INIT_STATE__\.appContext = parseData\(("(?:[^"\\]|\\.)*")')
    PAUSE = 1.2

    def __init__(self):
        self.pages = DetailCache(self._load_page, ttl=6 * 3600)

    @staticmethod
    def _texts(row: dict) -> Tuple[str, str]:
        c = {x.get("fieldName"): x.get("content") or "" for x in ((row.get("i18nContents") or {}).get("contents") or [])}
        return c.get("rewardsCenterCard_name", "").strip(), c.get("rewardsCenterCard_description", "").strip()

    async def _list(self) -> List[dict]:
        out, page = [], 1
        while page <= 10:
            data = await get_json(self.LIST, {"targetMarket": "global", "pageNo": page, "pageSize": 50})
            d = (data or {}).get("data") or {}
            if d.get("degraded"):
                raise RuntimeError("центр кампаний OKX отдал упрощённый ответ (degraded)")
            out += d.get("rows") or []
            if not d.get("hasNextPage"):
                break
            page += 1
            await asyncio.sleep(self.PAUSE)
        return out

    async def _load_page(self, slug: str) -> dict:
        await asyncio.sleep(self.PAUSE)
        page, _ = await get_text(self.PAGE.format(slug))
        title = re.search(r"<title[^>]*>(.*?)</title>", page, re.S)
        meta = re.search(r'<meta name="description" content="([^"]*)"', page)
        m = self.STATE_RE.search(page)
        raw = json.loads(m.group(1)) if m else ""

        def num(key: str) -> int:
            x = re.search(r'"%s":"?(\d+)' % key, raw)
            return int(x.group(1)) if x else 0

        cat = re.search(r'"activityCategory":"([^"]*)"', raw)
        text = html.unescape(re.sub(r"<[^>]+>|\\u003c[^>]*?\\u003e|\\[nrt]", " ", raw))
        return {"title": html.unescape(title.group(1)).replace("| OKX", "").strip() if title else slug,
                "desc": re.sub(r"^OKX\s*-\s*", "", html.unescape(meta.group(1))).strip() if meta else "",
                "category": cat.group(1) if cat else "", "start": num("startTime"), "end": num("endTime"),
                "body": re.sub(r"\s+", " ", text)[:60_000]}

    async def candidates(self) -> List[dict]:
        out, listed = [], set()
        for r in await self._list():
            slug = str(r.get("urlSlug") or "")
            if not slug:
                continue
            listed.add(slug)
            if int(r.get("status") or 0) not in (0, 1):     # 1 — идёт, 0 — скоро; 2 — закончилась
                continue
            title, desc = self._texts(r)
            out.append({"key": slug, "slug": slug, "title": title or slug, "desc": desc,
                        "category": r.get("activityCategory") or "", "users": r.get("joinedUsersCount"),
                        "start": int(r.get("startTime") or 0), "end": int(r.get("endTime") or 0),
                        "url": self.PAGE.format(slug)})
        try:
            await asyncio.sleep(self.PAUSE)
            xml, _ = await get_text(self.SITEMAP)
            hidden = [s for s in dict.fromkeys(re.findall(r"<loc>https://www\.okx\.com/campaigns/([\w-]+)</loc>", xml))
                      if s not in listed]
        except Exception as e:
            logger.warning(f"OKX промо: карта сайта не получена: {e}")
            hidden = []
        now_ms = now_ts() * 1000
        for slug in hidden:
            if promo_skip_reason("", "", slug):               # отсекаем по адресу ещё до запроса страницы
                continue
            p = await self.pages.get(slug, "OKX промо")
            if not p or (p.get("end") and p["end"] < now_ms):
                continue
            out.append({"key": slug, "slug": slug, "title": p["title"], "desc": p["desc"], "category": p["category"],
                        "users": None, "start": p["start"], "end": p["end"], "url": self.PAGE.format(slug),
                        "body": p["body"]})
        self.pages.keep(set(hidden) | listed)
        return out

    async def body(self, c: dict) -> Optional[str]:
        if "body" in c:
            return c["body"]
        p = await self.pages.get(c["slug"], "OKX промо")
        return p.get("body") if p else None


class BybitBigPromos(BigPromoWatcher):
    """Официальный API объявлений Bybit: «Latest Campaigns» (в т.ч. акции Earn) + Launchpool из новых листингов."""
    type = "bybit_big_promos"
    title = "Bybit · крупные промо (фонд от $50 000)"
    about = "промоакции Bybit (кампании, Earn, Launchpool) с призовым фондом от $50 000 — только уведомление со ссылкой"
    exchange = "Bybit"
    API = "https://api.bybit.com/v5/announcements/index"
    PAGES = 2

    async def _type(self, kind: str) -> List[dict]:
        out = []
        for page in range(1, self.PAGES + 1):
            data = await get_json(self.API, {"locale": "en-US", "type": kind, "limit": 50, "page": page})
            if not isinstance(data, dict) or data.get("retCode") != 0:
                raise RuntimeError(f"retCode={data.get('retCode') if isinstance(data, dict) else '?'}")
            out += (data.get("result") or {}).get("list") or []
            await asyncio.sleep(1)
        return out

    async def candidates(self) -> List[dict]:
        rows = await self._type("latest_activities")
        rows += [r for r in await self._type("new_crypto") if "launchpool" in str(r.get("title", "")).lower()]
        out, now_ms = [], now_ts() * 1000
        for r in rows:
            end = int(r.get("endDateTimestamp") or 0)
            if not end and now_ms - int(r.get("publishTime") or 0) > 30 * DAY_MS:
                continue                                  # без даты конца и старше месяца — уже неактуально
            url = str(r.get("url") or "")
            slug = url.rstrip("/").split("/")[-1]
            out.append({"key": slug or str(r.get("title")), "slug": "", "title": str(r.get("title") or "").strip(),
                        "desc": str(r.get("description") or "").strip(), "users": None,
                        "start": int(r.get("startDateTimestamp") or 0), "end": end, "url": url})
        return out


WATCHERS: Dict[str, Watcher] = {w.type: w for w in (BybitTokenSplash(), OkxFlashEarn(), OkxXLaunch(),
                                                    OkxBigPromos(), BybitBigPromos())}
DEFAULT_TASKS = ["bybit_token_splash", "okx_flash_earn", "okx_x_launch",   # каждая создаётся один раз
                 "okx_big_promos", "bybit_big_promos"]
LEGACY_DEFAULTS = {"bybit_token_splash", "okx_flash_earn"}                  # были до флагов seeded_<тип>


# ---------------------------------------------------------------- MongoDB

_mongo_client: Optional[MongoClient] = None


def _db():
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, socketTimeoutMS=10000)
    return _mongo_client[DB_NAME]


class SupportStore:
    async def load_tasks(self) -> List[dict]:
        return await asyncio.to_thread(lambda: list(_db()["tasks"].find({})))

    async def get_task(self, task_id: str) -> Optional[dict]:
        return await asyncio.to_thread(lambda: _db()["tasks"].find_one({"_id": task_id}))

    async def save_task(self, task: dict):
        await asyncio.to_thread(lambda: _db()["tasks"].replace_one({"_id": task["_id"]}, task, upsert=True))

    async def update_task(self, task_id: str, fields: dict):
        await asyncio.to_thread(lambda: _db()["tasks"].update_one({"_id": task_id}, {"$set": fields}))

    async def delete_task(self, task_id: str) -> bool:
        res = await asyncio.to_thread(lambda: _db()["tasks"].delete_one({"_id": task_id}))
        return res.deleted_count > 0

    async def get_flag(self, name: str) -> bool:
        doc = await asyncio.to_thread(lambda: _db()["settings"].find_one({"_id": "flags"})) or {}
        return bool(doc.get(name))

    async def set_flag(self, name: str):
        await asyncio.to_thread(lambda: _db()["settings"].update_one({"_id": "flags"}, {"$set": {name: True}}, upsert=True))

    async def save_request(self, text: str):
        await asyncio.to_thread(lambda: _db()["requests"].insert_one({"text": text, "created_at": datetime.now(timezone.utc)}))

    # аккаунты владельца по биржам (для «Участвую»): settings → {_id: "accounts", "Bybit": [...], "OKX": [...]}
    async def get_accounts(self) -> Dict[str, List[str]]:
        doc = await asyncio.to_thread(lambda: _db()["settings"].find_one({"_id": "accounts"})) or {}
        return {ex: list(doc.get(ex) or []) for ex in ACCOUNT_EXCHANGES}

    async def save_accounts(self, exchange: str, names: List[str]):
        await asyncio.to_thread(lambda: _db()["settings"].update_one({"_id": "accounts"}, {"$set": {exchange: names}},
                                                                      upsert=True))

    async def get_settings(self, sid: str) -> dict:
        return await asyncio.to_thread(lambda: _db()["settings"].find_one({"_id": sid})) or {}

    async def set_settings(self, sid: str, fields: dict):
        await asyncio.to_thread(lambda: _db()["settings"].update_one({"_id": sid}, {"$set": fields}, upsert=True))

    # дни рождения (birthdays.py): _id = id строки таблицы Notion
    async def list_birthdays(self) -> List[dict]:
        return await asyncio.to_thread(lambda: list(_db()["birthdays"].find({})))

    async def save_birthday(self, doc: dict):
        await asyncio.to_thread(lambda: _db()["birthdays"].replace_one({"_id": doc["_id"]}, doc, upsert=True))

    async def delete_birthday(self, uid: str):
        await asyncio.to_thread(lambda: _db()["birthdays"].delete_one({"_id": uid}))

    # промоакции: _id = «префикс:ключ», status seen | joined | archived
    async def upsert_promo(self, pid: str, fields: dict) -> dict:
        def _do():
            col = _db()["promos"]
            col.update_one({"_id": pid}, {"$set": fields, "$setOnInsert": {"status": "seen", "created_at": now_ts()}},
                           upsert=True)
            return col.find_one({"_id": pid})
        return await asyncio.to_thread(_do)

    async def get_promo(self, pid: str) -> Optional[dict]:
        return await asyncio.to_thread(lambda: _db()["promos"].find_one({"_id": pid}))

    async def update_promo(self, pid: str, fields: dict):
        await asyncio.to_thread(lambda: _db()["promos"].update_one({"_id": pid}, {"$set": fields}))

    async def list_promos(self, status: str, limit: int = 0) -> List[dict]:
        docs = await asyncio.to_thread(lambda: list(_db()["promos"].find({"status": status})))
        if status == "archived":       # сортируем здесь: Cosmos DB не сортирует по полям без индекса
            docs.sort(key=lambda d: float(d.get("archived_at") or 0), reverse=True)
        return docs[:limit] if limit else docs


def new_task(watcher: Watcher, task_id: Optional[str] = None, name: Optional[str] = None,
             params: Optional[dict] = None, expires_at: Optional[float] = None) -> dict:
    return {"_id": task_id or watcher.type, "type": watcher.type, "name": name or watcher.title,
            "params": params or {}, "interval_sec": watcher.interval_sec, "paused": False,
            "expires_at": expires_at, "created_at": now_ts(),
            "state": {"initialized": False, "seen": []}, "last_check": 0, "last_error": None, "error_streak": 0}


# ---------------------------------------------------------------- «Участвую»

PROMO_PREFIX = {"bybit_token_splash": "bts", "okx_flash_earn": "ofe", "okx_x_launch": "oxl"}
ACCOUNT_EXCHANGES = ["Bybit", "OKX", "X Launch"]
REMIND_BEFORE_FINISH_MIN = 60
RESULT_DAY_REMIND_HOUR = 10          # итоги без точного времени (OKX Flash Earn) — напоминание в 10:00 по Киеву
REMIND_LATE_LIMIT_MS = 12 * 3600_000  # бот лежал дольше — старое напоминание уже не шлём


def promo_id(watcher: Watcher, item: Item) -> str:
    return f"{PROMO_PREFIX.get(watcher.type, watcher.type)}:{item.key}"


def day_at(ms: int, hour: int) -> int:
    d = datetime.fromtimestamp(ms / 1000, KYIV).replace(hour=hour, minute=0, second=0, microsecond=0)
    return int(d.timestamp() * 1000)


class Promos:
    """Акции, в которых владелец участвует: список, запись дат в Notion, напоминания, архив после итогов."""

    def __init__(self, store, plans=None, send: Optional[Callable[..., Awaitable[bool]]] = None,
                 clock: Callable[[], float] = now_ts):
        self.store, self.plans, self.send, self.clock = store, plans, send, clock

    async def remember(self, watcher: Watcher, item: Item) -> dict:
        info = watcher.promo(item)
        return await self.store.upsert_promo(promo_id(watcher, item), {
            **info, "type": watcher.type, "key": item.key, "html": await watcher.render_new(item),
            "updated_at": self.clock()})

    async def account_list(self, doc: dict) -> List[str]:
        return (await self.store.get_accounts()).get(doc.get("exchange") or "", []) if doc.get("exchange") else []

    async def set_draft(self, pid: str, change: Callable[[List[str], List[str]], List[str]]) -> Optional[dict]:
        """Черновик выбора аккаунтов (галочки) — draft_accounts; change(черновик, весь список) → новый черновик."""
        doc = await self.store.get_promo(pid)
        if not doc:
            return None
        names = await self.account_list(doc)
        draft = [n for n in change(list(doc.get("draft_accounts") or []), names) if n in names]
        draft = [n for n in names if n in draft]               # порядок — как в списке
        await self.store.update_promo(pid, {"draft_accounts": draft})
        doc["draft_accounts"] = draft
        return doc

    async def confirm_accounts(self, pid: str) -> Optional[dict]:
        """«Готово»: аккаунты из черновика → участие и строки в Notion (если уже были — переписываем)."""
        doc = await self.store.get_promo(pid)
        if not doc:
            return None
        accounts = list(doc.get("draft_accounts") or [])
        changed = accounts != list(doc.get("accounts") or [])
        await self.store.update_promo(pid, {"accounts": accounts})
        doc["accounts"] = accounts
        if changed and doc.get("rewards_block") and self.plans:
            if not await self.plans.remove([doc["rewards_block"]]):      # перепишется в tick с новыми аккаунтами
                await self.store.update_promo(pid, {"rewards_block": None, "rewards_written": False})
                doc.update(rewards_block=None, rewards_written=False)
        if changed and doc.get("notion_blocks") and self.plans:
            left = await self.plans.remove(doc["notion_blocks"])
            if left:
                err = "не удалось удалить старые строки из Notion — удалите вручную"
                await self.store.update_promo(pid, {"notion_blocks": left, "notion_error": err})
                doc.update(notion_blocks=left, notion_error=err)
                return doc
            await self.store.update_promo(pid, {"notion_blocks": []})
            doc["notion_blocks"] = []
        return await self.join(pid, doc)

    async def join(self, pid: str, doc: Optional[dict] = None) -> Optional[dict]:
        doc = doc or await self.store.get_promo(pid)
        if not doc:
            return None
        if doc.get("status") != "joined":
            fields = {"status": "joined", "joined_at": self.clock(), "reminded_finish": False,
                      "reminded_result": False, "archived_at": None}
            await self.store.update_promo(pid, fields)
            doc.update(fields)
        if not doc.get("notion_blocks"):
            await self.write_notion(doc)
        return doc

    async def write_notion(self, doc: dict):
        if not doc.get("notion_name") or not self.plans:
            return
        hashes = list(doc.get("hash_blocks") or [])
        blocks: List[str] = []
        try:
            blocks = await self.plans.add_promo(doc, self.clock() * 1000)
            if not hashes:                     # Hash пишем один раз: там владелец потом правит цифры руками
                hashes = await self.plans.add_hash(doc)
            err = None
        except Exception as e:
            logger.warning(f"Support bot: Notion не записан ({doc['_id']}): {e}")
            await self.plans.remove(blocks)    # не оставляем половину
            blocks, err = [], str(e)[:200]
        fields = {"notion_blocks": blocks, "hash_blocks": hashes, "notion_error": err}
        doc.update(fields)
        await self.store.update_promo(doc["_id"], fields)

    async def write_rewards(self, doc: dict):
        """После финиша — строка в Rewards waiting (одна на акцию)."""
        if not self.plans or doc.get("rewards_block") or not doc.get("notion_name"):
            return
        try:
            bid = await self.plans.add_rewards(doc)
        except Exception as e:
            logger.warning(f"Support bot: Rewards waiting не записан ({doc['_id']}): {e}")
            await self.store.update_promo(doc["_id"], {"rewards_try_at": self.clock()})
            return
        await self.store.update_promo(doc["_id"], {"rewards_block": bid, "rewards_written": True})
        doc.update(rewards_block=bid, rewards_written=True)

    async def leave(self, pid: str) -> Optional[dict]:
        doc = await self.store.get_promo(pid)
        if not doc:
            return None
        ids = list(doc.get("notion_blocks") or []) + list(doc.get("hash_blocks") or []) + \
            ([doc["rewards_block"]] if doc.get("rewards_block") else [])
        left = await self.plans.remove(ids) if self.plans else ids
        fields = {"status": "seen", "notion_blocks": left, "hash_blocks": [], "rewards_block": None,
                  "rewards_written": False, "accounts": [], "draft_accounts": [],
                  "notion_error": "не удалось удалить строки из Notion — удалите вручную" if left else None}
        await self.store.update_promo(pid, fields)
        doc.update(fields)
        return doc

    def status_line(self, doc: dict) -> str:
        if doc.get("status") == "archived":
            return "📦 <i>В архиве — итоги прошли</i>"
        if doc.get("status") != "joined":
            return "⚠️ " + html.escape(doc["notion_error"]) if doc.get("notion_error") else ""
        line = "✅ <b>Участвую</b>"
        if doc.get("notion_blocks"):
            n = len(doc["notion_blocks"]) + len(doc.get("hash_blocks") or []) + (1 if doc.get("rewards_block") else 0)
            line += f" · 📝 в Notion: {n} стр."
        elif doc.get("notion_error"):
            line += f"\n⚠️ Notion: {html.escape(doc['notion_error'])}"
        elif not doc.get("notion_name"):
            line += " · формат Notion для этой акции ещё не задан"
        elif not self.plans:
            line += " · Notion не подключён (нет NOTION_TOKEN)"
        if doc.get("accounts"):
            line += f"\n👥 Аккаунты ({len(doc['accounts'])}): {html.escape(', '.join(doc['accounts']))}"
        return line

    def buttons(self, doc: dict, cb: Callable[[str], str]) -> List[Tuple[str, str]]:
        if doc.get("status") != "joined":
            return [("✅ Участвую", cb("j"))]
        out = [("❌ Не участвую", cb("u"))]
        if doc.get("exchange"):
            out.append(("👥 Аккаунты", cb("e")))
        if doc.get("notion_error") and self.plans and doc.get("notion_name") and not doc.get("notion_blocks"):
            out.append(("🔁 Повторить Notion", cb("n")))
        return out

    def view(self, doc: dict) -> str:
        line = self.status_line(doc)
        return doc.get("html", html.escape(doc.get("title", ""))) + (f"\n\n{line}" if line else "")

    async def tick(self):
        """Напоминания: за час до финиша и в момент/день итогов; после итогов — в архив."""
        now = self.clock() * 1000
        for doc in await self.store.list_promos("joined"):
            pid, title = doc["_id"], html.escape(doc.get("title") or "")
            end, result = int(doc.get("end") or 0), int(doc.get("result") or 0)
            link = f"\n🔗 {html.escape(doc['url'])}" if doc.get("url") else ""
            if (end and now >= end and not doc.get("rewards_written") and doc.get("notion_blocks")
                    and now / 1000 - float(doc.get("rewards_try_at") or 0) >= 600):
                await self.write_rewards(doc)
            if end and not doc.get("reminded_finish") and now >= end - REMIND_BEFORE_FINISH_MIN * 60_000:
                if now < end:
                    await self.send(f"⏰ <b>Через {max(1, round((end - now) / 60_000))} мин финиш</b>: {title}\n"
                                    f"🏁 {fmt_dt(end)} (Киев) — хедж, если ещё не сделан{link}", False)
                await self.store.update_promo(pid, {"reminded_finish": True})
            if result:
                due = day_at(result, RESULT_DAY_REMIND_HOUR) if doc.get("result_date_only") else result
                if not doc.get("reminded_result") and now >= due:
                    if now < due + REMIND_LATE_LIMIT_MS:
                        when = "сегодня" if doc.get("result_date_only") else fmt_dt(result)
                        await self.send(f"🏆 <b>Итоги {when}</b>: {title} — проверить награду и продать{link}", False)
                    await self.store.update_promo(pid, {"reminded_result": True})
                archive_at = (day_at(result, 0) + DAY_MS) if doc.get("result_date_only") else result + REMIND_LATE_LIMIT_MS
            else:
                archive_at = end + DAY_MS if end else 0
            if archive_at and now >= archive_at:
                await self.store.update_promo(pid, {"status": "archived", "archived_at": self.clock()})


# ---------------------------------------------------------------- движок

class SupportEngine:
    def __init__(self, store, send: Callable[..., Awaitable[bool]], watchers: Dict[str, Watcher] = WATCHERS,
                 clock: Callable[[], float] = now_ts, promos: Optional[Promos] = None):
        self.store = store
        self.send = send                  # send(text, silent, markup=None) -> доставлено ли
        self.watchers = watchers
        self.clock = clock
        self.promos = promos or Promos(store, None, send, clock)
        self._lock = asyncio.Lock()

    async def seed_defaults(self):
        """Наблюдения по умолчанию создаются один раз — если владелец их удалит, после рестарта не вернутся."""
        legacy = await self.store.get_flag("defaults_seeded")      # старый общий флаг — первые два типа
        existing = {t["_id"] for t in await self.store.load_tasks()}
        for wtype in DEFAULT_TASKS:
            flag = f"seeded_{wtype}"
            if await self.store.get_flag(flag):
                continue
            if not (legacy and wtype in LEGACY_DEFAULTS) and wtype not in existing and wtype in self.watchers:
                await self.store.save_task(new_task(self.watchers[wtype]))
            await self.store.set_flag(flag)
        await self.store.set_flag("defaults_seeded")

    async def tick(self):
        async with self._lock:
            for task in await self.store.load_tasks():
                try:
                    await self._tick_task(task)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.exception(f"Support bot: ошибка задачи {task.get('_id')}: {e}")

    async def _tick_task(self, task: dict):
        now = self.clock()
        if task.get("expires_at") and now >= float(task["expires_at"]):
            await self.send(f"⏳ <b>{html.escape(task['name'])}</b> — срок вышел, задача завершена и удалена.", True)
            await self.store.delete_task(task["_id"])
            return
        if task.get("paused") or now - float(task.get("last_check") or 0) < int(task.get("interval_sec") or 300):
            return
        await self.run_check(task)

    async def run_check(self, task: dict):
        watcher = self.watchers.get(task["type"])
        if not watcher:
            return
        state = task.setdefault("state", {"initialized": False, "seen": []})
        try:
            items = await watcher.fetch(task.get("params") or {})
        except asyncio.CancelledError:
            raise
        except Exception as e:
            streak = int(task.get("error_streak") or 0) + 1
            fields = {"last_check": self.clock(), "last_error": str(e)[:300], "error_streak": streak}
            logger.warning(f"Support bot: {task['_id']}: источник не ответил ({streak}): {e}")
            if streak == ERROR_ALERT_STREAK:
                await self.send(f"⚠️ <b>{html.escape(task['name'])}</b>: источник не отвечает уже {streak} проверки подряд "
                                f"({html.escape(str(e)[:150])}). Слежу дальше, сообщу, когда заработает.", True)
            await self.store.update_task(task["_id"], fields)
            return
        if int(task.get("error_streak") or 0) >= ERROR_ALERT_STREAK:
            await self.send(f"✅ <b>{html.escape(task['name'])}</b>: источник снова отвечает", True)

        seen: List[str] = list(state.get("seen") or [])
        seen_set = set(seen)
        if not state.get("initialized"):
            # отправная точка: тихо сообщаем, что активно сейчас, дальше — только новое
            if watcher.notify_only:    # владелец просил только новые — без списка текущих
                await self.send(f"👀 Слежу: <b>{html.escape(task['name'])}</b>\nПришлю новые акции, когда появятся.", True)
            else:
                listing = "\n".join(watcher.render_short(i) for i in items) or "сейчас ничего не идёт"
                await self.send(f"👀 Слежу: <b>{html.escape(task['name'])}</b>\nСейчас активно:\n{listing}", True)
            seen = [i.key for i in items]
            state.update(initialized=True)
        else:
            for item in items:
                if item.key in seen_set:
                    continue
                if watcher.notify_only:
                    url = watcher.link(item)
                    markup = {"inline_keyboard": [[{"text": "🔗 Открыть акцию", "url": url}]]} if url else None
                    sent = await self.send(await watcher.render_new(item), False, markup)
                else:
                    doc = await self.promos.remember(watcher, item)
                    pid = doc["_id"]
                    sent = await self.send(doc["html"], False, kb([self.promos.buttons(doc, lambda op: f"x|{op}|p|{pid}")]))
                if sent:
                    seen.append(item.key)
                    seen_set.add(item.key)
                else:
                    logger.error(f"Support bot: уведомление {item.key} не доставлено — повторю на следующей проверке")
        state["seen"] = seen[-SEEN_LIMIT:]
        await self.store.update_task(task["_id"], {"state": state, "last_check": self.clock(),
                                                   "last_error": None, "error_streak": 0})


# ---------------------------------------------------------------- бот

CMD_ALIASES = {"tasks": "tasks", "задачи": "tasks", "list": "tasks", "add": "add", "добавить": "add",
               "my": "my", "мои": "my", "active": "active", "акции": "active", "accounts": "accounts", "аккаунты": "accounts",
               "help": "help", "start": "help", "помощь": "help"}
BOT_COMMANDS = [
    {"command": "my", "description": "Акции, в которых участвую"},
    {"command": "active", "description": "Идущие сейчас акции — отметить участие"},
    {"command": "accounts", "description": "Списки аккаунтов Bybit и OKX"},
    {"command": "tasks", "description": "Активные наблюдения"},
    {"command": "add", "description": "Добавить наблюдение из каталога"},
    {"command": "help", "description": "Справка"},
]
USAGE = ("<b>Акции</b>\n"
         "Под каждой новой акцией — кнопка ✅ Участвую: акция попадает в /my, даты финиша и итогов — в Notion "
         "(страница Plans), бот напомнит за час до финиша и в день итогов. ❌ Не участвую — убирает из списка и из Notion.\n"
         "После «Участвую» — галочками аккаунты, которые участвуют (Bybit / OKX), и «Готово»: в Notion у каждой строки "
         "будет «+ аккаунты …». Состав можно поменять кнопкой 👥 Аккаунты.\n"
         "/my — где участвую сейчас (+ архив)\n"
         "/accounts — списки аккаунтов: добавить, удалить\n"
         "/active — все идущие сейчас акции, в т.ч. присланные раньше, с кнопкой участия\n\n"
         "<b>Наблюдения</b>\n"
         "/tasks — список: 🔁 постоянные и ⏳ до даты; по нажатию — пауза, проверить сейчас, удалить\n"
         "/add — добавить наблюдение из каталога\n\n"
         "Свободным текстом («следи за …») — скоро: запрос разберёт ИИ и предложит задачу. "
         "Пока такие сообщения сохраняю, чтобы ничего не потерять.")


class SupportBot:
    def __init__(self, api, store, engine: SupportEngine, admins: Set[str]):
        self.api = api
        self.store = store
        self.engine = engine
        self.admins = {str(a) for a in admins}
        self.awaiting_accounts: Optional[Tuple[str, float]] = None    # (биржа, когда спросили) — ждём имя аккаунта

    async def screen_tasks(self):
        tasks = sorted(await self.store.load_tasks(), key=lambda t: (bool(t.get("expires_at")), t.get("name", "")))
        if not tasks:
            return "Наблюдений нет. Добавьте: /add", kb([[("➕ Добавить", "A")]])
        lines, buttons = ["📋 <b>Наблюдения</b>"], []
        perm = [t for t in tasks if not t.get("expires_at")]
        temp = [t for t in tasks if t.get("expires_at")]
        for title, group in (("🔁 Постоянные", perm), ("⏳ До даты", temp)):
            if not group:
                continue
            lines += ["", title]
            for t in group:
                icon = "⏸" if t.get("paused") else ("⚠️" if int(t.get("error_streak") or 0) >= ERROR_ALERT_STREAK else "✅")
                until = f" · до {datetime.fromtimestamp(float(t['expires_at']), KYIV).strftime('%d.%m')}" if t.get("expires_at") else ""
                lines.append(f"   {icon} {html.escape(t['name'])}{until}")
                buttons.append((f"{icon} {t['name']}", f"tm|{t['_id']}"))
        lines.append("\n<i>Нажмите на наблюдение: пауза, проверить сейчас, удалить.</i>")
        return "\n".join(lines), kb(rows(buttons, 1) + [[("➕ Добавить", "A")]])

    async def screen_task(self, task_id: str):
        t = await self.store.get_task(task_id)
        back = [("← К списку", "L")]
        if not t:
            return "Наблюдения уже нет", kb([back])
        last = (datetime.fromtimestamp(float(t["last_check"]), KYIV).strftime("%d.%m %H:%M")
                if t.get("last_check") else "ещё не было")
        status = "⏸ на паузе" if t.get("paused") else "✅ работает"
        if int(t.get("error_streak") or 0) >= ERROR_ALERT_STREAK:
            status = f"⚠️ источник не отвечает: {html.escape(str(t.get('last_error') or ''))[:150]}"
        kind = (f"⏳ до {datetime.fromtimestamp(float(t['expires_at']), KYIV).strftime('%d.%m %H:%M')} (потом удалю сам)"
                if t.get("expires_at") else "🔁 постоянное")
        text = (f"<b>{html.escape(t['name'])}</b>\n{kind}\nСтатус: {status}\n"
                f"Проверка раз в {int(t.get('interval_sec') or 300) // 60} мин · последняя: {last}")
        return text, kb([[("▶️ Включить" if t.get("paused") else "⏸ Пауза", f"tp|{task_id}"),
                          ("📊 Сейчас", f"tn|{task_id}"), ("🗑 Удалить", f"td|{task_id}")], back])

    async def screen_now(self, task_id: str):
        t = await self.store.get_task(task_id)
        if not t or t["type"] not in self.engine.watchers:
            return "Наблюдения уже нет", kb([[("← К списку", "L")]])
        watcher = self.engine.watchers[t["type"]]
        try:
            items = await watcher.fetch(t.get("params") or {})
        except Exception as e:
            return f"⚠️ Источник не ответил: {html.escape(str(e)[:200])}", kb([[("← Назад", f"tm|{task_id}")]])
        listing = "\n".join(watcher.render_short(i) for i in items) or "сейчас ничего не идёт"
        return f"📊 <b>{html.escape(t['name'])}</b> — сейчас активно:\n{listing}", kb([[("← Назад", f"tm|{task_id}")]])

    async def screen_catalog(self):
        have = {t["type"] for t in await self.store.load_tasks()}
        free = [w for w in self.engine.watchers.values() if w.type not in have]
        lines = ["➕ <b>Каталог наблюдений</b>"] + [f"• <b>{html.escape(w.title)}</b> — {html.escape(w.about)}"
                                                    for w in self.engine.watchers.values()]
        if not free:
            lines.append("\nВсе наблюдения из каталога уже добавлены.")
        return "\n".join(lines), kb([[(f"➕ {w.title}", f"ad|{w.type}")] for w in free] + [[("← К списку", "L")]])

    # --- акции

    def _promo_line(self, doc: dict) -> str:
        end, result = int(doc.get("end") or 0), int(doc.get("result") or 0)
        parts = [f"🏁 {fmt_dt(end)}"] if end else []
        if result:
            parts.append(f"🏆 {fmt_d(result) if doc.get('result_date_only') else fmt_dt(result)}")
        line = f"• <b>{html.escape(doc.get('title') or '')}</b>" + (f"\n   {' · '.join(parts)}" if parts else "")
        if doc.get("status") == "joined" and doc.get("accounts"):
            line += f"\n   👥 {html.escape(', '.join(doc['accounts']))}"
        return line

    async def screen_my(self):
        joined = sorted(await self.store.list_promos("joined"), key=lambda d: int(d.get("end") or 0))
        archive = [("📦 Архив", "AR")]
        if not joined:
            return ("Сейчас ни в чём не участвую. Нажмите ✅ Участвую под акцией или откройте /active.",
                    kb([archive + [("📋 Текущие акции", "V")]]))
        lines = ["✅ <b>Участвую сейчас</b>"] + [self._promo_line(d) for d in joined]
        buttons = [(d.get("title") or d["_id"], f"x|v|m|{d['_id']}") for d in joined]
        return "\n".join(lines), kb(rows(buttons, 1) + [archive])

    async def screen_archive(self):
        docs = await self.store.list_promos("archived", limit=10)
        if not docs:
            return "Архив пуст", kb([[("← Мои акции", "M")]])
        lines = ["📦 <b>Архив</b> (последние 10)"] + [self._promo_line(d) for d in docs]
        buttons = [(d.get("title") or d["_id"], f"x|v|a|{d['_id']}") for d in docs]
        return "\n".join(lines), kb(rows(buttons, 1) + [[("← Мои акции", "M")]])

    async def screen_active(self):
        types = {t["type"] for t in await self.store.load_tasks() if not t.get("paused")}
        docs, errors = [], []
        for wtype, watcher in self.engine.watchers.items():
            if wtype not in types:
                continue
            try:
                items = await watcher.fetch({})
            except Exception as e:
                errors.append(f"⚠️ {html.escape(watcher.title)}: {html.escape(str(e)[:100])}")
                continue
            for item in items:
                docs.append(await self.engine.promos.remember(watcher, item))
        if not docs:
            return "\n".join(["Сейчас акций нет."] + errors), kb([[("✅ Мои акции", "M")]])
        docs.sort(key=lambda d: int(d.get("end") or 0))
        lines = ["📋 <b>Идущие акции</b> — ✅ отмечены те, где участвую"]
        lines += [("✅ " if d.get("status") == "joined" else "") + self._promo_line(d) for d in docs[:30]]
        buttons = [(("✅ " if d.get("status") == "joined" else "") + (d.get("title") or d["_id"]), f"x|v|v|{d['_id']}")
                   for d in docs[:30]]
        return "\n".join(lines + errors), kb(rows(buttons, 1) + [[("✅ Мои акции", "M")]])

    BACK = {"m": ("← Мои акции", "M"), "v": ("← Текущие акции", "V"), "a": ("← Архив", "AR")}

    async def screen_promo(self, op: str, origin: str, pid: str, extra: str = ""):
        """Акция: в сообщении о ней (origin «p») или карточкой из /my, /active, архива (m / v / a).
        op: v показать, j участвую, u не участвую, n повторить Notion, e изменить аккаунты,
        t переключить аккаунт №extra, A выбрать все, N снять все, d готово, c отмена выбора."""
        promos = self.engine.promos
        back = [[self.BACK[origin]]] if origin in self.BACK else []
        cb = lambda o, x="": f"x|{o}|{origin}|{pid}" + (f"|{x}" if x else "")
        doc = await self.store.get_promo(pid)
        if not doc:
            return "Акция не найдена — откройте /active", kb(back) if back else None
        picking = False
        if op == "j":
            if await promos.account_list(doc):
                doc, picking = await promos.set_draft(pid, lambda d, names: []), True       # выбор с нуля
            else:
                doc = await promos.join(pid)
        elif op == "e":
            doc, picking = await promos.set_draft(pid, lambda d, names: list(doc.get("accounts") or [])), True
        elif op in ("t", "A", "N"):
            def change(draft, names):
                if op == "A":
                    return list(names)
                if op == "N":
                    return []
                try:
                    name = names[int(extra)]
                except (ValueError, IndexError):
                    return draft
                return [n for n in draft if n != name] if name in draft else draft + [name]
            doc, picking = await promos.set_draft(pid, change), True
        elif op == "d":
            doc = await promos.confirm_accounts(pid)
        elif op == "u":
            doc = await promos.leave(pid)
        elif op == "n" and not doc.get("notion_blocks"):
            await promos.write_notion(doc)
        if picking:
            names = await promos.account_list(doc)
            draft = set(doc.get("draft_accounts") or [])
            toggles = [(("✅ " if n in draft else "▫️ ") + n, cb("t", str(i))) for i, n in enumerate(names)]
            text = (promos.view(doc) + f"\n\n👥 <b>Аккаунты {html.escape(doc.get('exchange') or '')}</b> — "
                    f"отметьте, кто участвует (выбрано {len(draft)} из {len(names)}), и нажмите «Готово»")
            per_row = 3 if all(len(n) <= 12 for n in names) else 2           # короткие имена — по три в ряд
            return text, kb(rows(toggles, per_row) + [[("☑️ Выбрать все", cb("A")), ("▫️ Снять все", cb("N"))],
                                                [("✅ Готово", cb("d")), ("✖️ Отмена", cb("c"))]])
        return promos.view(doc), kb([promos.buttons(doc, cb)] + back)

    # --- аккаунты

    async def screen_accounts(self, exchange: str = ""):
        accounts = await self.store.get_accounts()
        if exchange not in accounts:
            lines = ["👥 <b>Аккаунты</b> — их отмечаю галочками после «✅ Участвую»"]
            lines += [f"• {ex}: {len(accounts[ex])}" for ex in ACCOUNT_EXCHANGES]
            return "\n".join(lines), kb([[(f"{ex} ({len(accounts[ex])})", f"ac|E|{ex}")] for ex in ACCOUNT_EXCHANGES])
        names = accounts[exchange]
        text = (f"👥 <b>Аккаунты {exchange}</b> ({len(names)})\n" + ("\n".join(f"• {html.escape(n)}" for n in names) or "пусто")
                + "\n\n<i>Нажмите на аккаунт, чтобы удалить его.</i>")
        buttons = [(f"🗑 {n}", f"ac|r|{exchange}|{i}") for i, n in enumerate(names)]
        return text, kb(rows(buttons, 2) + [[("➕ Добавить", f"ac|+|{exchange}"), ("← Биржи", "ac|L")]])

    async def handle_accounts_callback(self, arg: str):
        op, _, rest = arg.partition("|")
        exchange, _, idx = rest.partition("|")
        if op == "L" or exchange not in ACCOUNT_EXCHANGES:
            return await self.screen_accounts()
        if op == "E":
            return await self.screen_accounts(exchange)
        if op == "+":
            self.awaiting_accounts = (exchange, now_ts())
            return (f"✍️ Пришлите имя нового аккаунта {exchange} (можно несколько — каждое с новой строки).",
                    kb([[("✖️ Отмена", f"ac|E|{exchange}")]]))
        names = (await self.store.get_accounts())[exchange]
        try:
            name = names[int(idx)]
        except (ValueError, IndexError):
            return await self.screen_accounts(exchange)
        if op == "r":
            return (f"🗑 Удалить аккаунт <b>{html.escape(name)}</b> из списка {exchange}?",
                    kb([[("🗑 Да, удалить", f"ac|R|{exchange}|{idx}"), ("← Назад", f"ac|E|{exchange}")]]))
        if op == "R":
            await self.store.save_accounts(exchange, [n for n in names if n != name])
        return await self.screen_accounts(exchange)

    async def add_accounts(self, text: str):
        exchange, _ = self.awaiting_accounts
        self.awaiting_accounts = None
        names = (await self.store.get_accounts())[exchange]
        new = [n for n in (" ".join(line.split()) for line in text.splitlines()) if n and n not in names]
        await self.store.save_accounts(exchange, names + new)
        head = f"➕ Добавлено: {html.escape(', '.join(new))}\n\n" if new else "Ничего нового не добавлено\n\n"
        text, markup = await self.screen_accounts(exchange)
        return head + text, markup

    async def handle_callback(self, data: str):
        kind, _, arg = data.partition("|")
        if kind == "M":
            return await self.screen_my()
        if kind == "V":
            return await self.screen_active()
        if kind == "AR":
            return await self.screen_archive()
        if kind == "ac":
            return await self.handle_accounts_callback(arg)
        if kind == "x":                                # акция: x|операция|откуда|id[|номер]
            op, _, rest = arg.partition("|")
            origin, _, rest = rest.partition("|")
            pid, _, extra = rest.partition("|")
            return await self.screen_promo(op, origin, pid, extra)
        if kind in ("pj", "pu", "pn"):                 # кнопки сообщений, отправленных до появления x|
            return await self.screen_promo(kind[1], "p", arg)
        if kind in ("pc", "cj", "cu", "cn"):
            origin, _, pid = arg.partition("|")
            return await self.screen_promo("v" if kind == "pc" else kind[1], origin, pid)
        if kind == "L":
            return await self.screen_tasks()
        if kind == "A":
            return await self.screen_catalog()
        if kind == "ad":
            w = self.engine.watchers.get(arg)
            if not w:
                return "Кнопка устарела — откройте /add заново", None
            if not await self.store.get_task(w.type):
                await self.store.save_task(new_task(w))
                await self.engine.tick()          # сразу первая проверка: пришлёт, что активно сейчас
            return await self.screen_task(w.type)
        t = await self.store.get_task(arg) if arg else None
        if kind in ("tm", "tp", "tn", "td", "tD") and not t:
            return "Наблюдения уже нет", kb([[("← К списку", "L")]])
        if kind == "tm":
            return await self.screen_task(arg)
        if kind == "tp":
            await self.store.update_task(arg, {"paused": not t.get("paused")})
            return await self.screen_task(arg)
        if kind == "tn":
            return await self.screen_now(arg)
        if kind == "td":
            return (f"🗑 Удалить наблюдение <b>{html.escape(t['name'])}</b>?",
                    kb([[("🗑 Да, удалить", f"tD|{arg}"), ("← Назад", f"tm|{arg}")]]))
        if kind == "tD":
            await self.store.delete_task(arg)
            return f"🗑 {html.escape(t['name'])} удалено", kb([[("← К списку", "L")]])
        return "Кнопка устарела — откройте /tasks заново", None

    async def handle_text(self, text: str):
        word = text.strip().split()[0].lstrip("/").split("@")[0].lower() if text.strip().startswith("/") else ""
        cmd = CMD_ALIASES.get(word)
        if self.awaiting_accounts and not word:
            if now_ts() - self.awaiting_accounts[1] < 600:
                return await self.add_accounts(text)
            self.awaiting_accounts = None
        if cmd:
            self.awaiting_accounts = None
        if cmd == "accounts":
            return await self.screen_accounts()
        if cmd == "my":
            return await self.screen_my()
        if cmd == "active":
            return await self.screen_active()
        if cmd == "tasks":
            return await self.screen_tasks()
        if cmd == "add":
            return await self.screen_catalog()
        if cmd == "help" or text.strip().startswith("/"):
            return USAGE, None
        await self.store.save_request(text.strip())
        return ("📝 Запрос сохранил. Свободные запросы («следи за …») заработают, когда подключим ИИ — "
                "тогда разберу его и предложу задачу.\nСейчас доступно: /my, /active, /accounts, /tasks, /add"), None

    async def process_update(self, update: dict, started_at: float):
        cb = update.get("callback_query")
        msg = (cb or {}).get("message") or update.get("message") or {}
        sender = str(((cb or update.get("message") or {}).get("from") or {}).get("id", ""))
        chat_id = str((msg.get("chat") or {}).get("id", ""))
        if sender not in self.admins:
            if cb:
                await self.api.answer(cb["id"], "Нет доступа")
            elif (msg.get("text") or "").startswith("/"):
                logger.warning(f"Support bot: команда от чужого пользователя {_mask(sender)} — игнорирую")
            return
        if cb:
            await self.api.answer(cb["id"])
            try:
                screen = await self.handle_callback(cb.get("data") or "")
            except Exception as e:
                logger.exception(f"Support bot: ошибка кнопки: {e}")
                screen = ("⚠️ Ошибка, попробуйте ещё раз", None)
            await self.api.edit(chat_id, msg.get("message_id"), *screen)
            return
        text = msg.get("text") or ""
        if not text or msg.get("date", 0) < started_at - 60:
            return
        try:
            screen = await self.handle_text(text)
        except Exception as e:
            logger.exception(f"Support bot: ошибка: {e}")
            screen = ("⚠️ Ошибка, попробуйте ещё раз", None)
        await self.api.reply(chat_id, *screen)


# ---------------------------------------------------------------- запуск

async def engine_loop(engine: SupportEngine, birthdays: Optional[Birthdays] = None):
    steps = [engine.tick, engine.promos.tick] + ([birthdays.tick] if birthdays else [])
    while True:
        for step in steps:
            try:
                await step()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"Support bot: ошибка цикла: {e}")
        await asyncio.sleep(LOOP_SEC)


async def run_support_bot():
    if not BOT_TOKEN or not CHAT_IDS:
        logger.error("Support bot: SUPPORT_BOT_TOKEN или SUPPORT_BOT_CHAT_IDS не заданы — не запускаюсь")
        return
    api = BotApi(BOT_TOKEN, "Support bot")

    async def send(text: str, silent: bool, markup: Optional[dict] = None) -> bool:
        ok = False
        extra = {"reply_markup": markup} if markup else {}
        for chat in CHAT_IDS:
            try:
                await api.call("sendMessage", chat_id=chat, text=text, parse_mode="HTML",
                               disable_web_page_preview=True, disable_notification=silent, **extra)
                ok = True
            except Exception as e:
                logger.error(f"Support bot: не доставлено в {_mask(chat)}: {api.clean(e)}")
        return ok

    store = SupportStore()
    plans = NotionPlans(NotionApi(NOTION_TOKEN), NOTION_PLANS_PAGE_ID) if NOTION_TOKEN and NOTION_PLANS_PAGE_ID else None
    if not plans:
        logger.warning("Support bot: NOTION_TOKEN / NOTION_PLANS_PAGE_ID не заданы — «Участвую» без записи в Notion")
    engine = SupportEngine(store, send, promos=Promos(store, plans, send))
    birthdays = None
    if plans and NOTION_BIRTHDAYS_PAGE_ID:
        birthdays = Birthdays(store, plans, plans.api, NOTION_BIRTHDAYS_PAGE_ID)
    else:
        logger.info("Support bot: NOTION_BIRTHDAYS_PAGE_ID не задан — дни рождения не синхронизируются")
    while True:
        try:
            await engine.seed_defaults()
            break
        except Exception as e:
            logger.error(f"Support bot: MongoDB недоступна, повтор через 60 с: {e}")
            await asyncio.sleep(60)
    bot = SupportBot(api, store, engine, set(CHAT_IDS))
    await api.set_commands(BOT_COMMANDS)
    started_at = time.time()
    logger.info("Support bot запущен")
    await asyncio.gather(engine_loop(engine, birthdays), api.poll(lambda u: bot.process_update(u, started_at)))


if __name__ == "__main__":
    asyncio.run(run_support_bot())
