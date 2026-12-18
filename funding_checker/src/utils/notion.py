"""Notion API (внутренняя интеграция владельца, ключ NOTION_TOKEN) + запись промоакций на страницу Plans.

Ключ даёт доступ только к страницам, к которым владелец подключил интеграцию (••• → Connections).
Версия API 2026-03-11: вставка в нужное место — position.after_block (старый параметр after убран).
"""
import re
import time
import asyncio
import logging
from datetime import date, datetime
from typing import List, Optional, Tuple
from zoneinfo import ZoneInfo

from utils.http import SessionManager
from utils.stables import is_stable

logger = logging.getLogger(__name__)

API = "https://api.notion.com/v1"
VERSION = "2026-03-11"
KYIV = ZoneInfo("Europe/Kyiv")


class NotionError(RuntimeError):
    pass


class NotionApi:
    def __init__(self, token: str):
        self.token = token

    async def _call(self, method: str, path: str, body: Optional[dict] = None, params: Optional[dict] = None):
        headers = {"Authorization": f"Bearer {self.token}", "Notion-Version": VERSION,
                   "Content-Type": "application/json"}
        session = await SessionManager.get_session()
        for attempt in range(4):
            async with session.request(method, API + path, json=body, params=params, headers=headers) as resp:
                data = await resp.json(content_type=None)
                if resp.status == 429 or resp.status >= 500:
                    await asyncio.sleep(float(resp.headers.get("Retry-After") or 1 + attempt))
                    continue
                if resp.status >= 400:
                    code = (data or {}).get("code") if isinstance(data, dict) else None
                    msg = (data or {}).get("message") if isinstance(data, dict) else None
                    raise NotionError(f"Notion {resp.status} {code}: {str(msg)[:200]}")
                return data
        raise NotionError("Notion не отвечает (429/5xx)")

    async def children(self, block_id: str) -> List[dict]:
        out, cursor = [], None
        while True:
            params = {"page_size": 100, **({"start_cursor": cursor} if cursor else {})}
            data = await self._call("GET", f"/blocks/{block_id}/children", params=params)
            out += data.get("results") or []
            if not data.get("has_more"):
                return out
            cursor = data.get("next_cursor")

    async def append_after(self, parent_id: str, after_id: Optional[str], blocks: List[dict]) -> List[dict]:
        body = {"children": blocks}
        if after_id and after_id != parent_id:
            body["position"] = {"type": "after_block", "after_block": {"id": after_id}}
        return (await self._call("PATCH", f"/blocks/{parent_id}/children", body)).get("results") or []

    # --- таблицы (database → data source → страницы-строки) ---

    async def create_database(self, parent_page_id: str, title: str, properties: dict) -> Tuple[str, str]:
        """Встроенная таблица на странице; (database_id, data_source_id)."""
        data = await self._call("POST", "/databases", {
            "parent": {"type": "page_id", "page_id": parent_page_id}, "is_inline": True,
            "title": [{"type": "text", "text": {"content": title}}],
            "initial_data_source": {"properties": properties}})
        sources = data.get("data_sources") or []
        return data["id"], sources[0]["id"] if sources else await self.database_source(data["id"])

    async def database_source(self, database_id: str) -> str:
        sources = (await self._call("GET", f"/databases/{database_id}")).get("data_sources") or []
        if not sources:
            raise NotionError("у таблицы Notion нет data source")
        return sources[0]["id"]

    async def query(self, data_source_id: str) -> List[dict]:
        """Все строки таблицы (страницы data source)."""
        out, cursor = [], None
        while True:
            body = {"page_size": 100, **({"start_cursor": cursor} if cursor else {})}
            data = await self._call("POST", f"/data_sources/{data_source_id}/query", body)
            out += data.get("results") or []
            if not data.get("has_more"):
                return out
            cursor = data.get("next_cursor")

    async def delete(self, block_id: str):
        try:
            await self._call("DELETE", f"/blocks/{block_id}")
        except NotionError as e:
            if is_gone(e):
                return            # уже удалён руками — это не ошибка
            raise


# ---------------------------------------------------------------- страница Plans

DATE_RE = re.compile(r"^\s*(\d{2})\.(\d{2})\.(\d{2})(?:\s+(\d{1,2})\s(\d{2})\b)?")


def block_text(block: dict) -> str:
    body = block.get(block.get("type") or "") or {}
    return "".join(r.get("plain_text") or (r.get("text") or {}).get("content", "") for r in body.get("rich_text") or [])


def date_key(text: str) -> Optional[Tuple[int, int, int, int, int]]:
    """Ключ сортировки по началу строки «ДД.ММ.ГГ [ЧЧ ММ] …»; None — строка без даты."""
    m = DATE_RE.match(text or "")
    if not m:
        return None
    d, mo, y, h, mi = m.groups()
    return int(y), int(mo), int(d), int(h or 0), int(mi or 0)


def fmt_day(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, KYIV).strftime("%d.%m.%y")


def fmt_day_time(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, KYIV).strftime("%d.%m.%y %H %M")


def plan_entries(promo: dict, now_ms: Optional[float] = None) -> List[Tuple[str, str]]:
    """(раздел, текст) — формат владельца, как его записи Token Splash NXPC на странице Plans.
    Уже прошедшее не пишем: дни максимального множителя до сегодняшнего, финиш / утро последнего дня /
    результаты / награды, время которых наступило (now_ms — сейчас, мс; по умолчанию — текущее время)."""
    name = promo.get("notion_name")
    if not name:
        return []
    now_ms = time.time() * 1000 if now_ms is None else now_ms
    today = datetime.fromtimestamp(now_ms / 1000, KYIV).date()
    future = lambda ms: ms and ms > now_ms
    if promo.get("accounts"):
        name += " + аккаунты " + ", ".join(promo["accounts"])
    start, end, result = (int(promo.get(k) or 0) for k in ("start", "end", "result"))
    if promo.get("kind") == "xlaunch":           # формат владельца для OKX X Launch (2026-12-11)
        out = []
        if start and future(end):
            out.append(("tasks_top", f"{fmt_day(start)}-{fmt_day(end)} {name}"))
        if future(end):
            out.append(("tasks", f"{fmt_day(end)} утро последний день {name} + последняя торговля до "
                                 f"{datetime.fromtimestamp(end / 1000, KYIV).strftime('%H %M')}"))
        if future(result):
            out.append(("tasks", f"{fmt_day_time(result)} награды {name}"))
        return out
    out = []
    top = promo.get("top_mult")
    if top and top.get("spans"):     # в самый верх Tasks: оставшиеся дни максимального множителя
        spans = []
        for a, b in top["spans"]:
            a, b = date.fromisoformat(a), date.fromisoformat(b)
            if b < today:
                continue                                  # эти дни уже прошли
            a = max(a, today)
            spans.append(a.strftime("%d.%m.%y") + (f"-{b.strftime('%d.%m.%y')}" if b != a else ""))
        if spans:
            out.append(("tasks_top", f"{', '.join(spans)} максимальный множитель x{float(top['mult']):g} {name}"))
    if start and future(end):
        streak = promo.get("streak_mult")
        tail = (f" + торговать каждый день подряд (множитель x{float(streak['mult']):g} с {streak['days']}-го дня)"
                if streak else "")
        out.append(("everyday", f"{fmt_day(start)}-{fmt_day(end)} {name}{tail}"))
    if future(end) and promo.get("last_day_line"):     # утро дня финиша — всегда 09 00 (так решил владелец)
        out.append(("tasks", f"{fmt_day(end)} 09 00 утро последний день множителя вторговать {name}"))
    if future(end):
        out.append(("tasks", f"{fmt_day_time(end)} финиш {name} + хедж если еще не сделал"))
    if result and (future(result) if not promo.get("result_date_only")
                   else datetime.fromtimestamp(result / 1000, KYIV).date() >= today):
        when = fmt_day(result) if promo.get("result_date_only") else fmt_day_time(result)
        out.append(("tasks", f"{when} результаты {name} + продать все"))
    return out


def hash_entries(promo: dict) -> List[str]:
    """Раздел Hash: «NXPC Bybit Hash 0/0 не финал» — по строке на каждый токен награды, кроме долларовых стейблов
    (utils/stables: награду в них хеджировать не нужно)."""
    ex = promo.get("hash_exchange")
    tokens = [t for t in promo.get("reward_tokens") or [] if t and not is_stable(t)]
    return [f"{t} {ex} Hash 0/0 не финал" for t in dict.fromkeys(tokens)] if ex else []


def rewards_entry(promo: dict) -> Optional[str]:
    """Раздел Rewards waiting после финиша: «bybit NXPC + Andryy и Lera»."""
    if not promo.get("rewards_prefix") or not promo.get("token"):
        return None
    acc = list(promo.get("accounts") or [])
    who = (", ".join(acc[:-1]) + " и " + acc[-1]) if len(acc) > 1 else (acc[0] if acc else "")
    return f"{promo['rewards_prefix']} {promo['token']}" + (f" + {who}" if who else "")


def find_section(blocks: List[dict], section: str) -> Optional[int]:
    return next((i for i, b in enumerate(blocks)
                 if b.get("type") in ("paragraph", "heading_1", "heading_2", "heading_3")
                 and block_text(b).strip().lower() == section), None)


def section_lines(blocks: List[dict], section: str) -> Tuple[Optional[str], List[dict]]:
    """(id последнего непустого блока раздела — или заголовка, если пусто; блоки раздела)."""
    start = find_section(blocks, section)
    if start is None:
        return None, []
    anchor, body = blocks[start]["id"], []
    for b in blocks[start + 1:]:
        if b.get("type") in ("divider", "heading_1", "heading_2", "heading_3"):
            break
        body.append(b)
        if block_text(b).strip():
            anchor = b["id"]
    return anchor, body


def is_gone(e: Exception) -> bool:
    """Ошибка Notion «объекта нет / он в корзине» (удалён руками), а не сбой сети."""
    t = f" {e} ".lower()
    return " 404 " in t or "object_not_found" in t or "archived" in t or "in_trash" in t or "trash" in t


def todo_block(text: str, color: str = "yellow_background") -> dict:
    return {"object": "block", "type": "to_do",
            "to_do": {"rich_text": [{"type": "text", "text": {"content": text[:1900]}}], "checked": False, "color": color}}


def find_anchor(blocks: List[dict], section: str, key: Tuple) -> Optional[str]:
    """id блока, после которого вставить строку с датой key: раздел начинается с абзаца-заголовка
    (Everyday / Tasks) и идёт до разделителя; строки там по возрастанию даты."""
    start = find_section(blocks, section)
    if start is None:
        return None
    anchor = blocks[start]["id"]
    for b in blocks[start + 1:]:
        if b.get("type") in ("divider", "heading_1", "heading_2", "heading_3"):
            break
        text = block_text(b)
        k = date_key(text)
        if k is None:
            if text.strip() and b.get("type") in ("bulleted_list_item", "numbered_list_item"):
                anchor = b["id"]          # подпункты списка держатся за строкой над ними
            continue
        if k > key:
            break
        anchor = b["id"]
    return anchor


class NotionPlans:
    def __init__(self, api: NotionApi, page_id: str):
        self.api, self.page_id = api, page_id

    async def add_promo(self, promo: dict, now_ms: Optional[float] = None) -> List[str]:
        """Записывает даты акции; возвращает id созданных блоков (чтобы потом удалить)."""
        return await self.add_entries(plan_entries(promo, now_ms))

    async def add_entries(self, entries: List[Tuple[str, str]]) -> List[str]:
        """Строки (раздел, текст) по дате в свои разделы; при ошибке откатывает уже вставленные."""
        created: List[str] = []
        try:
            for section, text in entries:
                blocks = await self.api.children(self.page_id)
                if section == "tasks_top":           # сразу под заголовком Tasks
                    section, key = "tasks", (0, 0, 0, 0, 0)
                else:
                    key = date_key(text)
                anchor = find_anchor(blocks, section, key)
                if anchor is None:
                    raise NotionError(f"на странице нет раздела «{section.capitalize()}»")
                res = await self.api.append_after(self.page_id, anchor, [todo_block(text)])
                created += [b["id"] for b in res if b.get("type") == "to_do" and block_text(b) == text[:1900]][:1]
        except Exception:
            for bid in created:                # не оставляем половину записей
                try:
                    await self.api.delete(bid)
                except Exception as e:
                    logger.warning(f"Notion: не удалось откатить блок: {e}")
            raise
        return created

    async def _append_end(self, section: str, text: str, color: str) -> str:
        anchor, _ = section_lines(await self.api.children(self.page_id), section)
        if anchor is None:
            raise NotionError(f"на странице нет раздела «{section.capitalize()}»")
        res = await self.api.append_after(self.page_id, anchor, [todo_block(text, color)])
        return next(b["id"] for b in res if b.get("type") == "to_do")

    async def add_hash(self, promo: dict) -> List[str]:
        """Строки в Hash (в конец раздела); токен, по которому строка уже есть, пропускаем."""
        created = []
        for text in hash_entries(promo):
            _, body = section_lines(await self.api.children(self.page_id), "hash")
            head = text.split(" Hash ")[0].lower() + " hash"
            if any(block_text(b).strip().lower().startswith(head) for b in body):
                continue
            created.append(await self._append_end("hash", text, "yellow_background"))
        return created

    async def add_rewards(self, promo: dict) -> Optional[str]:
        text = rewards_entry(promo)
        return await self._append_end("rewards waiting", text, "default") if text else None

    async def remove(self, block_ids: List[str]) -> List[str]:
        """Удаляет блоки; возвращает те, что удалить не вышло."""
        left = []
        for bid in block_ids:
            try:
                await self.api.delete(bid)
            except Exception as e:
                logger.warning(f"Notion: блок не удалён: {e}")
                left.append(bid)
        return left
