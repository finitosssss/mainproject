"""Дни рождения: таблица в Notion → строки в Plans → Tasks.

Таблица «Дни рождения» (Имя, Дата, Комментарий) лежит на отдельной странице владельца (NOTION_BIRTHDAYS_PAGE_ID,
интеграция подключена к ней). Если таблицы на странице нет — бот создаёт её сам. Раз в 10 минут бот читает таблицу и
ставит в Plans → Tasks по дате: «ДД.ММ.ГГ через 2 недели ДР Имя — купить подарок» и «ДД.ММ.ГГ ДР Имя»;
на следующий день после ДР — такие же строки на следующий год. Прошедшие даты не пишутся.
Комментарий (идеи подарка) бот не трогает. Состояние — support_bot.birthdays (_id = id строки таблицы),
id таблицы — support_bot.settings → {_id: "birthdays"}. Имена людей живут только в Notion и MongoDB — не в коде.
"""
import time
import asyncio
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Callable, List, Optional, Tuple
from zoneinfo import ZoneInfo

from utils.notion import NotionApi, NotionPlans

logger = logging.getLogger(__name__)

KYIV = ZoneInfo("Europe/Kyiv")
SYNC_EVERY_SEC = 600
REMIND_DAYS = 14
DB_TITLE = "Дни рождения"
P_NAME, P_DATE, P_NOTE = "Имя", "Дата", "Комментарий"
DB_PROPERTIES = {P_NAME: {"title": {}}, P_DATE: {"date": {}}, P_NOTE: {"rich_text": {}}}


@dataclass
class Birthday:
    uid: str             # id строки таблицы
    name: str
    start: date          # дата рождения (если год неизвестен — любой)


def _plain(prop: dict) -> str:
    return "".join(r.get("plain_text") or (r.get("text") or {}).get("content", "")
                   for r in prop.get(prop.get("type") or "") or []).strip()


def parse_row(row: dict) -> Optional[Birthday]:
    """Строка таблицы → Birthday; None — в корзине или не заполнены имя/дата."""
    if row.get("in_trash") or row.get("archived"):
        return None
    props = row.get("properties") or {}
    title = next((p for p in props.values() if p.get("type") == "title"), None)
    when = props.get(P_DATE) if (props.get(P_DATE) or {}).get("type") == "date" else \
        next((p for p in props.values() if p.get("type") == "date"), None)
    name = _plain(title) if title else ""
    start = ((when or {}).get("date") or {}).get("start") or ""
    if not name or len(start) < 10:
        return None
    try:
        return Birthday(row["id"], name, date.fromisoformat(start[:10]))
    except ValueError:
        return None


# ---------------------------------------------------------------- даты и строки

def occurrence(start: date, year: int) -> date:
    try:
        return start.replace(year=year)
    except ValueError:                 # 29 февраля в невисокосный год
        return date(year, 2, 28)


def next_birthday(start: date, today: date) -> date:
    d = occurrence(start, today.year)
    return d if d >= today else occurrence(start, today.year + 1)


def plan_lines(name: str, bd: date, today: date) -> List[Tuple[str, str]]:
    remind = bd - timedelta(days=REMIND_DAYS)
    out = []
    if remind >= today:
        out.append(("tasks", f"{remind:%d.%m.%y} через 2 недели ДР {name} — купить подарок"))
    out.append(("tasks", f"{bd:%d.%m.%y} ДР {name}"))
    return out


# ---------------------------------------------------------------- синхронизация

class Birthdays:
    def __init__(self, store, plans: NotionPlans, api: NotionApi, page_id: str, clock: Callable[[], float] = time.time):
        self.store, self.plans, self.api, self.page_id = store, plans, api, page_id
        self.clock = clock
        self.last_sync = 0.0

    async def tick(self):
        if self.clock() - self.last_sync < SYNC_EVERY_SEC:
            return
        self.last_sync = self.clock()
        await self.sync()

    async def _data_source(self) -> str:
        """id таблицы: из настроек; иначе первая таблица на странице; иначе создаём новую."""
        cfg = await self.store.get_settings("birthdays")
        if cfg.get("data_source_id") and cfg.get("page_id") == self.page_id:
            return cfg["data_source_id"]
        db = next((b for b in await self.api.children(self.page_id) if b.get("type") == "child_database"), None)
        if db:
            db_id, ds_id = db["id"], await self.api.database_source(db["id"])
        else:
            db_id, ds_id = await self.api.create_database(self.page_id, DB_TITLE, DB_PROPERTIES)
            logger.info("Дни рождения: создана таблица в Notion")
        await self.store.set_settings("birthdays", {"page_id": self.page_id, "database_id": db_id, "data_source_id": ds_id})
        return ds_id

    async def sync(self):
        ds_id = await self._data_source()
        rows = await self.api.query(ds_id)
        people = [b for b in map(parse_row, rows) if b]
        today = datetime.fromtimestamp(self.clock(), KYIV).date()
        state = {d["_id"]: d for d in await self.store.list_birthdays()}
        for b in people:
            try:
                await self._sync_one(b, state.get(b.uid) or {"_id": b.uid}, today)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Дни рождения: ошибка записи в Plans: {e}")
        if not rows and len(state) > 1:
            logger.warning("Дни рождения: таблица пуста, а людей в базе несколько — ничего не удаляю")
            return
        uids = {b.uid for b in people}
        for uid, doc in state.items():
            if uid not in uids:     # строку удалили (или стёрли имя/дату) — убираем её будущие строки из Tasks
                if (doc.get("cycle") or "") >= today.isoformat():
                    await self.plans.remove(doc.get("blocks") or [])
                await self.store.delete_birthday(uid)

    async def _sync_one(self, b: Birthday, doc: dict, today: date):
        bd = next_birthday(b.start, today)
        changed = doc.get("name") != b.name or doc.get("start") != b.start.isoformat()
        if doc.get("cycle") == bd.isoformat() and not changed:
            return
        if (doc.get("cycle") or "") >= today.isoformat():     # будущие строки со старыми данными — заменить
            await self.plans.remove(doc.get("blocks") or [])
        doc["blocks"] = await self.plans.add_entries(plan_lines(b.name, bd, today))
        doc.update(cycle=bd.isoformat(), name=b.name, start=b.start.isoformat())
        await self.store.save_birthday(doc)
