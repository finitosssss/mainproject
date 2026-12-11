"""Notion API (внутренняя интеграция владельца, ключ NOTION_TOKEN) + запись промоакций на страницу Plans.

Ключ даёт доступ только к страницам, к которым владелец подключил интеграцию (••• → Connections).
Версия API 2026-03-11: вставка в нужное место — position.after_block (старый параметр after убран).
"""
import re
import asyncio
import logging
from datetime import datetime
from typing import List, Optional, Tuple
from zoneinfo import ZoneInfo

from utils.http import SessionManager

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

    async def delete(self, block_id: str):
        try:
            await self._call("DELETE", f"/blocks/{block_id}")
        except NotionError as e:
            if " 404 " in f" {e} " or "archived" in str(e).lower() or "in_trash" in str(e).lower():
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


def plan_entries(promo: dict) -> List[Tuple[str, str]]:
    """(раздел, текст) — формат владельца, как его записи Token Splash NXPC на странице Plans."""
    name = promo.get("notion_name")
    if not name:
        return []
    if promo.get("accounts"):
        name += " + аккаунты " + ", ".join(promo["accounts"])
    start, end, result = (int(promo.get(k) or 0) for k in ("start", "end", "result"))
    if promo.get("kind") == "xlaunch":           # формат владельца для OKX X Launch (2026-12-11)
        out = []
        if start and end:
            out.append(("tasks_top", f"{fmt_day(start)}-{fmt_day(end)} {name}"))
        if end:
            out.append(("tasks", f"{fmt_day(end)} утро последний день {name} + последняя торговля до "
                                 f"{datetime.fromtimestamp(end / 1000, KYIV).strftime('%H %M')}"))
        if result:
            out.append(("tasks", f"{fmt_day_time(result)} награды {name}"))
        return out
    out = []
    top = promo.get("top_mult")
    if top and top.get("spans"):     # в самый верх Tasks: дни максимального множителя
        day = lambda iso: datetime.fromisoformat(iso).strftime("%d.%m.%y")
        spans = ", ".join(day(a) + (f"-{day(b)}" if b != a else "") for a, b in top["spans"])
        out.append(("tasks_top", f"{spans} максимальный множитель x{float(top['mult']):g} {name}"))
    if start and end:
        streak = promo.get("streak_mult")
        tail = (f" + торговать каждый день подряд (множитель x{float(streak['mult']):g} с {streak['days']}-го дня)"
                if streak else "")
        out.append(("everyday", f"{fmt_day(start)}-{fmt_day(end)} {name}{tail}"))
    if end:
        out.append(("tasks", f"{fmt_day_time(end)} финиш {name} + хедж если еще не сделал"))
    if result:
        when = fmt_day(result) if promo.get("result_date_only") else fmt_day_time(result)
        out.append(("tasks", f"{when} результаты {name} + продать все"))
    return out


def todo_block(text: str, color: str = "yellow_background") -> dict:
    return {"object": "block", "type": "to_do",
            "to_do": {"rich_text": [{"type": "text", "text": {"content": text[:1900]}}], "checked": False, "color": color}}


def find_anchor(blocks: List[dict], section: str, key: Tuple) -> Optional[str]:
    """id блока, после которого вставить строку с датой key: раздел начинается с абзаца-заголовка
    (Everyday / Tasks) и идёт до разделителя; строки там по возрастанию даты."""
    start = next((i for i, b in enumerate(blocks)
                  if b.get("type") in ("paragraph", "heading_1", "heading_2", "heading_3")
                  and block_text(b).strip().lower() == section), None)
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

    async def add_promo(self, promo: dict) -> List[str]:
        """Записывает даты акции; возвращает id созданных блоков (чтобы потом удалить)."""
        created: List[str] = []
        try:
            for section, text in plan_entries(promo):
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
