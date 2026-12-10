"""LaunchX OKX bot — управление набором объёма в кампаниях OKX X Launch (логика — launchx_okx_trader.py).

Свой бот LAUNCHX_BOT_TOKEN, команды — только от LAUNCHX_CHAT_IDS. Карточка кампании: все параметры кнопками,
💱 котировка, 👛 кошелёк, 🧪 проверка без сделок, 🚀 1 реальный круг / до цели — только с подтверждением, ⏹ стоп.
Одновременно работает один прогон (кошелёк один). После перезапуска контейнера прогон не продолжается сам —
бот пишет об этом, запуск — снова из карточки.
"""
import asyncio
import html
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Tuple
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

import launchx_okx_trader as T
from utils.telegram import _mask
from utils.tg_bot import BotApi, force_reply, kb

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))
logger = T.logger

BOT_TOKEN = os.getenv("LAUNCHX_BOT_TOKEN", "")
CHAT_IDS = [c.strip() for c in os.getenv("LAUNCHX_CHAT_IDS", "").split(",") if c.strip()]
KYIV = ZoneInfo("Europe/Kyiv")
AWAIT_SEC = 600
DRY_ROUNDS = 5
QUOTE_SIZES = [20, 50, 100, 200, 500]
ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")

Screen = Tuple[str, Optional[dict]]
STALE = ("Кнопка устарела — откройте /campaigns", None)

BOT_COMMANDS = [
    {"command": "campaigns", "description": "Кампании и их карточки"},
    {"command": "new", "description": "Новая кампания по адресу токена"},
    {"command": "status", "description": "Как идёт текущий прогон"},
    {"command": "stop", "description": "Остановить прогон"},
    {"command": "wallet", "description": "Кошелёк и балансы"},
]

# поле → (подпись, единица, подсказка, мин, макс)
FIELDS = {
    "target_volume_usd": ("🎯 Цель по объёму", "$", "8000", 10, 10_000_000),
    "manual_volume_usd": ("✋ Уже набрано руками", "$", "0", 0, 10_000_000),
    "round_usd": ("💵 Размер круга (покупка)", "$", "100", 5, 100_000),
    "max_round_loss_pct": ("📉 Макс. цена круга", "%", "0.4", 0.01, 3),
    "max_total_loss_pct": ("🛑 Стоп: средние потери", "%", "0.4", 0.01, 3),
    "max_total_loss_usd": ("🛑 Стоп: потери в $", "$", "35", 0.5, 100_000),
    "slippage_pct": ("↔️ Проскальзывание", "%", "0.5", 0.05, 3),
    "pause_sec": ("⏱ Пауза между кругами", "сек", "20", 1, 3600),
}
FIELD_CODES = {"tv": "target_volume_usd", "mv": "manual_volume_usd", "ru": "round_usd", "rl": "max_round_loss_pct",
               "tl": "max_total_loss_pct", "tu": "max_total_loss_usd", "sl": "slippage_pct", "ps": "pause_sec",
               "en": "end_utc"}


def fmt_usd(x: float) -> str:
    return f"${x:,.0f}".replace(",", " ")


def short(addr: str) -> str:
    return f"{addr[:6]}…{addr[-4:]}"


def parse_number(text: str) -> Optional[float]:
    t = text.strip().replace("$", "").replace("%", "").replace(" ", "").replace(",", ".").lower()
    mult = 1000 if t.endswith("k") or t.endswith("к") else 1
    t = t.rstrip("kк")
    try:
        return float(t) * mult
    except ValueError:
        return None


def parse_end(text: str, now: Optional[datetime] = None) -> Optional[str]:
    """«11.12 12:00» (Киев) → ISO UTC. Год — текущий (или следующий, если дата уже прошла)."""
    m = re.fullmatch(r"\s*(\d{1,2})\.(\d{1,2})(?:\.(\d{4}))?\s+(\d{1,2}):(\d{2})\s*", text)
    if not m:
        return None
    day, month, year, hh, mm = m.groups()
    now = now or datetime.now(timezone.utc)
    try:
        local = datetime(int(year or now.year), int(month), int(day), int(hh), int(mm), tzinfo=KYIV)
    except ValueError:
        return None
    if not year and local.astimezone(timezone.utc) < now - timedelta(days=180):   # «05.01» в декабре — след. год
        local = local.replace(year=local.year + 1)
    return local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fmt_end(c: T.Campaign) -> str:
    return c.end.astimezone(KYIV).strftime("%d.%m %H:%M") + " Киев" if c.end else "не задано"


class LaunchxBot:
    def __init__(self, api: BotApi, store: T.LaunchxStore, allowed: set, chat_ids: List[str],
                 dex: Optional[T.OkxDex] = None, chain_factory=None, clock=time.time):
        self.api, self.store, self.allowed, self.chat_ids = api, store, allowed, chat_ids
        self.dex = dex or T.OkxDex()
        self.chain_factory = chain_factory or (lambda: T.Chain(T.XLAYER_RPC_URL, T.WALLET_PRIVATE_KEY or None))
        self.clock = clock
        self.awaiting = {}                       # chat_id → ((что ждём…), время)
        self.engine: Optional[T.Engine] = None
        self.task: Optional[asyncio.Task] = None

    # ---------------------------------------------------------------- уведомления и прогон

    async def notify(self, text: str):
        for chat in self.chat_ids:
            await self.api.reply(chat, text)

    def running(self) -> bool:
        return self.task is not None and not self.task.done()

    async def start_run(self, cid: str, live: bool, rounds: Optional[int]) -> str:
        if self.running():
            return "Уже идёт прогон — сначала ⏹ Стоп."
        if live:
            if not T.WALLET_PRIVATE_KEY:
                return "LAUNCHX_WALLET_PRIVATE_KEY не задан в .env — реальные обмены невозможны."
            chain = self.chain_factory()
            await asyncio.to_thread(chain.check_chain)
            executor = T.LiveExecutor(self.dex, chain)
        else:
            executor = T.DryRunExecutor(self.dex)
        self.engine = T.Engine(self.store, executor, cid, self.notify, max_rounds=rounds)
        await self.store.set_state(cid, running=executor.mode)
        self.task = asyncio.create_task(self._run(cid))
        return ""

    async def _run(self, cid: str):
        engine = self.engine
        try:
            out = await engine.run()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception(f"LaunchX: прогон упал: {e}")
            await self.notify(f"⚠️ Прогон остановлен из-за ошибки: {html.escape(str(e)[:300])}")
            await self.store.set_state(cid, running=None)
            return
        await self.store.set_state(cid, running=None)
        if out.holding_token_raw:
            await self.store.set_state(cid, stuck_raw=str(out.holding_token_raw))
            await self.notify(f"⚠️ <b>Продажа не прошла после повторов</b> — токен остался на кошельке.\n"
                              f"Откройте карточку: кнопка «💸 Продать остаток».\n" + engine.status_text())
            return
        await self.notify(f"⏹ Стоп: {html.escape(out.reason)}\n" + engine.status_text())

    async def stop_run(self) -> str:
        if not self.running():
            return "Сейчас ничего не запущено."
        self.engine.request_stop()
        return "🛑 Останавливаю — круг, который идёт, завершится (покупка всегда продаётся обратно)."

    async def recover_after_restart(self):
        for c in await self.store.campaigns():
            st = await self.store.state(c.id)
            if st.get("running"):
                await self.store.set_state(c.id, running=None)
                await self.notify(f"♻️ Бот перезапустился — прогон {html.escape(c.token_symbol)} "
                                  f"({st['running']}) остановлен. Запустите снова из карточки: /campaigns")

    async def seed(self):
        if await self.store.get_flag("defaults_seeded"):
            return
        if not await self.store.campaign(T.STRN_DEFAULT.id):
            await self.store.save(T.STRN_DEFAULT)
        await self.store.set_flag("defaults_seeded")

    # ---------------------------------------------------------------- экраны

    async def screen_list(self) -> Screen:
        cs = await self.store.campaigns()
        if not cs:
            return "Кампаний нет. Добавьте: /new", kb([[("➕ Новая кампания", "N")]])
        rows = [[(f"{'▶️ ' if self.running() and self.engine.cid == c.id else ''}{c.token_symbol}"
                  f" · цель {fmt_usd(c.target_volume_usd)} · до {fmt_end(c)}", f"c|{c.id}")] for c in cs]
        return "🚀 <b>Кампании X Launch</b>", kb(rows + [[("➕ Новая кампания", "N")]])

    async def card(self, cid: str, note: str = "") -> Screen:
        c = await self.store.campaign(cid)
        if not c:
            return STALE
        st = await self.store.state(cid)
        live = await self.store.totals(cid, "live")
        run_here = self.running() and self.engine.cid == cid
        counted = c.manual_volume_usd + live.volume_usd
        lines = [f"🚀 <b>{html.escape(c.token_symbol)}</b>" + (f" · {html.escape(c.name)}" if c.name else ""),
                 f"Токен: <code>{c.token_address}</code> · стейбл {html.escape(c.quote_symbol)}",
                 "",
                 f"🎯 Цель: <b>{fmt_usd(c.target_volume_usd)}</b> · набрано {fmt_usd(counted)} "
                 f"(руками {fmt_usd(c.manual_volume_usd)} + ботом {fmt_usd(live.volume_usd)})",
                 f"💵 Круг: {fmt_usd(c.round_usd)} (≈ {fmt_usd(c.round_usd * 2)} объёма) · пауза {c.pause_sec:g} с",
                 f"📉 Круг дороже {c.max_round_loss_pct:g}% — пропуск · ↔️ проскальзывание {c.slippage_pct:g}%",
                 f"🛑 Стоп: потери > {c.max_total_loss_pct:g}% объёма или > ${c.max_total_loss_usd:g}",
                 f"⏰ Конец: {fmt_end(c)} (стоп за {c.stop_before_end_min} мин)"]
        if live.rounds:
            lines.append(f"📒 Ботом (live): {live.rounds} кругов, потери ${live.loss_usd:,.2f} ({live.loss_pct:.3f}%)")
        if st.get("stuck_raw"):
            lines.append("⚠️ <b>На кошельке остался токен после неудачной продажи</b>")
        if run_here:
            lines += ["", self.engine.status_text()]
        problems = c.problems()
        if problems:
            lines.append("❗ Заполните: " + ", ".join(problems))
        if note:
            lines += ["", note]
        rows = [[("🎯 Цель", f"e|{cid}|tv"), ("✋ Руками", f"e|{cid}|mv"), ("💵 Круг", f"e|{cid}|ru")],
                [("📉 Цена круга", f"e|{cid}|rl"), ("🛑 Стоп %", f"e|{cid}|tl"), ("🛑 Стоп $", f"e|{cid}|tu")],
                [("⏰ Конец", f"e|{cid}|en"), ("↔️ Проскальз.", f"e|{cid}|sl"), ("⏱ Пауза", f"e|{cid}|ps")],
                [("🪙 Стейбл", f"u|{cid}"), ("💱 Котировка", f"q|{cid}"), ("👛 Кошелёк", f"w|{cid}")]]
        if run_here:
            rows.append([("⏹ Стоп", f"s|{cid}"), ("🔄 Обновить", f"c|{cid}")])
        else:
            rows.append([(f"🧪 Проверка ×{DRY_ROUNDS}", f"r|{cid}"), ("🚀 1 реальный круг", f"L|{cid}|1")])
            rows.append([("🚀 Live до цели", f"L|{cid}|all")])
            if st.get("stuck_raw"):
                rows.append([("💸 Продать остаток", f"P|{cid}")])
        rows.append([("🗑 Удалить", f"d|{cid}"), ("← Кампании", "l")])
        return "\n".join(lines), kb(rows)

    async def screen_stable(self, cid: str) -> Screen:
        c = await self.store.campaign(cid)
        if not c:
            return STALE
        btn = [[(("✅ " if s == c.quote_symbol else "") + s, f"U|{cid}|{s}")] for s in T.STABLES]
        return (f"🪙 Каким стейблом торговать {html.escape(c.token_symbol)}?\n"
                f"Он должен лежать на кошельке в сети X Layer.", kb(btn + [[("← Назад", f"c|{cid}")]]))

    async def screen_quote(self, cid: str) -> Screen:
        c = await self.store.campaign(cid)
        if not c:
            return STALE
        if not T.api_keys_set():
            return "Ключи OKX DEX API не заданы в .env (OKX_DEX_*).", kb([[("← Назад", f"c|{cid}")]])
        ex = T.DryRunExecutor(self.dex)
        lines = [f"💱 <b>Цена круга {html.escape(c.token_symbol)}</b> (купить → сразу продать), без сделок", ""]
        for usd in QUOTE_SIZES:
            try:
                rq = await ex.quote_round(c, usd)
            except Exception as e:
                lines.append(f"{fmt_usd(usd)}: ошибка — {html.escape(str(e)[:150])}")
                continue
            total = rq.loss_pct + 2 * c.gas_usd_estimate / rq.stable_in * 100
            mark = "✅" if total <= c.max_round_loss_pct else "❌"
            lines.append(f"{mark} {fmt_usd(usd)} → вернётся ${rq.stable_back:,.3f} · потери {total:.3f}% "
                         f"(impact {rq.impact_buy_pct:.2f}/{rq.impact_sell_pct:.2f}%)")
        lines += ["", f"✅ — дешевле лимита {c.max_round_loss_pct:g}%. Газ оценочно ${c.gas_usd_estimate:g} × 2.",
                  f"Объём круга ≈ ×2 суммы (покупка + продажа)."]
        return "\n".join(lines), kb([[("🔄 Ещё раз", f"q|{cid}"), ("← Назад", f"c|{cid}")]])

    async def screen_wallet(self, cid: Optional[str]) -> Screen:
        back = kb([[("← Назад", f"c|{cid}" if cid else "l")]])
        if not T.WALLET_PRIVATE_KEY:
            return "👛 Кошелёк не задан: LAUNCHX_WALLET_PRIVATE_KEY в .env (отдельный кошелёк под кампании).", back
        chain = self.chain_factory()
        c = await self.store.campaign(cid) if cid else None

        def read():
            chain.check_chain()
            out = [f"👛 <code>{chain.address}</code> (X Layer)", f"OKB (газ): {chain.balance(T.NATIVE) / 1e18:.5f}"]
            for sym, addr in T.STABLES.items():
                out.append(f"{sym}: {chain.balance(addr) / 1e6:,.2f}")
            if c:
                _, dec = chain.token_info(c.token_address)
                out.append(f"{c.token_symbol}: {chain.balance(c.token_address) / 10 ** dec:,.4f}")
            return out
        try:
            lines = await asyncio.to_thread(read)
        except Exception as e:
            lines = [f"👛 Ошибка чтения балансов: {html.escape(str(e)[:200])}"]
        return "\n".join(lines), back

    async def screen_live_confirm(self, cid: str, scope: str) -> Screen:
        c = await self.store.campaign(cid)
        if not c:
            return STALE
        if c.problems():
            return "❗ Сначала заполните: " + ", ".join(c.problems()), kb([[("← Назад", f"c|{cid}")]])
        what = ("<b>1 реальный круг</b> — проверить, что объём засчитывается (смотрите «My trading vol.» "
                "на странице кампании)") if scope == "1" else (
            f"<b>реальные круги до цели {fmt_usd(c.target_volume_usd)}</b>")
        text = (f"⚠️ Подтвердите РЕАЛЬНЫЕ обмены {html.escape(c.token_symbol)}\n\n{what}\n"
                f"Круг {fmt_usd(c.round_usd)} {html.escape(c.quote_symbol)} → {html.escape(c.token_symbol)} → обратно.\n"
                f"Стоп: потери > {c.max_total_loss_pct:g}% или > ${c.max_total_loss_usd:g}, конец {fmt_end(c)}.\n\n"
                f"Правила кампании запрещают wash trades — организатор может исключить кошелёк.")
        return text, kb([[("✅ Запустить реальные обмены", f"R|{cid}|{scope}")], [("✖ Отмена", f"c|{cid}")]])

    async def screen_delete(self, cid: str) -> Screen:
        c = await self.store.campaign(cid)
        if not c:
            return STALE
        return (f"🗑 Удалить кампанию {html.escape(c.token_symbol)}? Журнал кругов останется в базе.",
                kb([[("🗑 Да, удалить", f"D|{cid}"), ("✖ Отмена", f"c|{cid}")]]))

    # ---------------------------------------------------------------- ввод значений

    def ask(self, chat_id: str, what: tuple, prompt: str, placeholder: str) -> Screen:
        self.awaiting[chat_id] = (what, self.clock())
        return prompt, force_reply(placeholder)

    async def new_campaign(self, address: str) -> Screen:
        address = address.lower()
        def read():
            chain = T.Chain(T.XLAYER_RPC_URL)
            chain.check_chain()
            return chain.token_info(address)
        try:
            symbol, _ = await asyncio.to_thread(read)
        except Exception as e:
            return f"Не удалось прочитать токен {short(address)} в X Layer: {html.escape(str(e)[:150])}", None
        cid = re.sub(r"[^a-z0-9]", "", symbol.lower())[:20] or address[2:10]
        if await self.store.campaign(cid):
            return await self.card(cid, "Такая кампания уже есть.")
        await self.store.save(T.Campaign(id=cid, token_address=address, token_symbol=symbol))
        return await self.card(cid, "✅ Кампания создана. Задайте ⏰ конец и 🎯 цель.")

    async def handle_text(self, text: str, chat_id: str) -> List[Screen]:
        waiting = self.awaiting.pop(chat_id, None)
        if not text.startswith("/") and waiting and self.clock() - waiting[1] < AWAIT_SEC:
            what = waiting[0]
            if what[0] == "new":
                if not ADDRESS_RE.fullmatch(text.strip()):
                    return [self.ask(chat_id, what, "Нужен адрес контракта 0x… (40 символов)", "0x…")]
                return [await self.new_campaign(text.strip())]
            if what[0] == "field":
                cid, fname = what[1], what[2]
                if fname == "end_utc":
                    value = parse_end(text)
                    if not value:
                        return [self.ask(chat_id, what, "Формат: <code>11.12 12:00</code> (время Киева)",
                                         "11.12 12:00")]
                    await self.store.update(cid, {"end_utc": value})
                    return [await self.card(cid, "✅ Конец кампании обновлён")]
                label, unit, hint, lo, hi = FIELDS[fname]
                value = parse_number(text)
                if value is None or not lo <= value <= hi:
                    return [self.ask(chat_id, what, f"Нужно число от {lo:g} до {hi:g} ({unit}). Например {hint}",
                                     hint)]
                await self.store.update(cid, {fname: value})
                return [await self.card(cid, f"✅ {label}: {value:g} {unit}")]
        cmd = text.strip().split()[0].lstrip("/").split("@")[0].lower() if text.strip() else ""
        arg = text.strip().split()[1] if len(text.strip().split()) > 1 else ""
        if cmd in ("start", "campaigns", "help"):
            return [await self.screen_list()]
        if cmd == "new":
            if ADDRESS_RE.fullmatch(arg):
                return [await self.new_campaign(arg)]
            return [self.ask(chat_id, ("new",), "➕ Адрес контракта токена кампании (сеть X Layer):", "0x…")]
        if cmd == "status":
            if not self.running():
                return [("Сейчас ничего не запущено. /campaigns", None)]
            return [(self.engine.status_text(), kb([[("⏹ Стоп", f"s|{self.engine.cid}")]]))]
        if cmd == "stop":
            return [(await self.stop_run(), None)]
        if cmd == "wallet":
            return [await self.screen_wallet(None)]
        return [("Команды: /campaigns · /new · /status · /stop · /wallet", None)]

    # ---------------------------------------------------------------- кнопки

    async def handle_callback(self, data: str, chat_id: str) -> Optional[Screen]:
        p = data.split("|")
        op, cid = p[0], (p[1] if len(p) > 1 else "")
        if op == "l":
            return await self.screen_list()
        if op == "N":
            await self.api.reply(chat_id, *self.ask(chat_id, ("new",), "➕ Адрес контракта токена (X Layer):", "0x…"))
            return None
        if op == "c":
            return await self.card(cid)
        if op == "e" and len(p) == 3 and p[2] in FIELD_CODES:
            fname = FIELD_CODES[p[2]]
            if fname == "end_utc":
                prompt = self.ask(chat_id, ("field", cid, fname), "⏰ Конец кампании, время Киева: <code>ДД.ММ ЧЧ:ММ</code>",
                                  "11.12 12:00")
            else:
                label, unit, hint, lo, hi = FIELDS[fname]
                prompt = self.ask(chat_id, ("field", cid, fname), f"{label}, {unit} (от {lo:g} до {hi:g}):", hint)
            await self.api.reply(chat_id, *prompt)
            return None
        if op == "u":
            return await self.screen_stable(cid)
        if op == "U" and len(p) == 3 and p[2] in T.STABLES:
            if self.running() and self.engine.cid == cid:
                return await self.card(cid, "Стейбл меняется только при остановленном прогоне.")
            await self.store.update(cid, {"quote_symbol": p[2]})
            return await self.card(cid, f"✅ Стейбл: {p[2]}")
        if op == "q":
            return await self.screen_quote(cid)
        if op == "w":
            return await self.screen_wallet(cid)
        if op == "r":
            if not T.api_keys_set():
                return await self.card(cid, "❗ Ключи OKX DEX API не заданы в .env.")
            err = await self.start_run(cid, live=False, rounds=DRY_ROUNDS)
            return await self.card(cid, err or f"🧪 Запущена проверка: {DRY_ROUNDS} кругов на реальных котировках, "
                                                "без сделок.")
        if op == "L" and len(p) == 3 and p[2] in ("1", "all"):
            return await self.screen_live_confirm(cid, p[2])
        if op == "R" and len(p) == 3 and p[2] in ("1", "all"):
            c = await self.store.campaign(cid)
            if not c or c.problems():
                return await self.card(cid, "❗ Кампания не заполнена.")
            if not T.api_keys_set():
                return await self.card(cid, "❗ Ключи OKX DEX API не заданы в .env.")
            try:
                err = await self.start_run(cid, live=True, rounds=1 if p[2] == "1" else None)
            except Exception as e:
                err = f"Не удалось подключиться к X Layer: {html.escape(str(e)[:200])}"
            return await self.card(cid, err or "🚀 Реальные обмены запущены.")
        if op == "s":
            note = await self.stop_run()
            return await self.card(cid, note) if cid else (note, None)
        if op == "P":
            return await self.sell_leftover(cid)
        if op == "d":
            return await self.screen_delete(cid)
        if op == "D":
            if self.running() and self.engine.cid == cid:
                return await self.card(cid, "Сначала ⏹ Стоп.")
            await self.store.delete(cid)
            return await self.screen_list()
        return STALE

    async def sell_leftover(self, cid: str) -> Screen:
        c = await self.store.campaign(cid)
        if not c:
            return STALE
        if self.running():
            return await self.card(cid, "Сначала ⏹ Стоп.")
        if not T.WALLET_PRIVATE_KEY or not T.api_keys_set():
            return await self.card(cid, "❗ Нужны ключ кошелька и ключи OKX DEX API.")
        try:
            ex = T.LiveExecutor(self.dex, self.chain_factory())
            leg = await ex.sell_all(c)
        except Exception as e:
            return await self.card(cid, f"⚠️ Продать не удалось: {html.escape(str(e)[:200])}")
        await self.store.set_state(cid, stuck_raw=None)
        if not leg:
            return await self.card(cid, "На кошельке нет этого токена — продавать нечего.")
        await self.store.log({"kind": "leftover_sell", "campaign": cid, "mode": "live",
                              "back_usd": leg.amount_out_raw / 1e6, "tx": leg.tx_hash})
        return await self.card(cid, f"✅ Продано, вернулось ${leg.amount_out_raw / 1e6:,.2f}")

    # ---------------------------------------------------------------- обновления

    async def process_update(self, update: dict, started_at: float):
        cb = update.get("callback_query")
        msg = (cb or {}).get("message") or update.get("message") or {}
        sender = str(((cb or update.get("message") or {}).get("from") or {}).get("id", ""))
        chat_id = str((msg.get("chat") or {}).get("id", ""))
        if sender not in self.allowed:
            logger.warning(f"LaunchX: запрос от чужого пользователя {_mask(sender)} — игнорирую")
            if cb:
                await self.api.answer(cb["id"], "Нет доступа")
            return
        if cb:
            await self.api.answer(cb["id"])
            try:
                screen = await self.handle_callback(cb.get("data") or "", chat_id)
            except Exception as e:
                logger.exception(f"LaunchX: ошибка кнопки: {e}")
                screen = ("⚠️ Ошибка, попробуйте ещё раз", None)
            if screen:
                await self.api.edit(chat_id, msg.get("message_id"), *screen)
            return
        text = msg.get("text") or ""
        if not text or msg.get("date", 0) < started_at - 60:
            return
        try:
            replies = await self.handle_text(text, chat_id)
        except Exception as e:
            logger.exception(f"LaunchX: ошибка команды: {e}")
            replies = [("⚠️ Ошибка при выполнении команды, попробуйте ещё раз", None)]
        for reply_text, markup in replies:
            await self.api.reply(chat_id, reply_text, markup)


async def run_launchx_okx():
    logger.info("=== ЗАПУСК LAUNCHX OKX BOT ===")
    if not BOT_TOKEN or not CHAT_IDS:
        logger.error("LaunchX: LAUNCHX_BOT_TOKEN или LAUNCHX_CHAT_IDS не заданы — не запускаюсь")
        return
    allowed = {c for c in CHAT_IDS if not c.startswith("-")}
    api = BotApi(BOT_TOKEN, "LaunchX")
    bot = LaunchxBot(api, T.LaunchxStore(), allowed, CHAT_IDS)
    try:
        await bot.seed()
        await bot.recover_after_restart()
    except Exception as e:
        logger.error(f"LaunchX: MongoDB при старте: {e}")
    await api.set_commands(BOT_COMMANDS)
    started_at = time.time()
    await api.poll(lambda u: bot.process_update(u, started_at))
