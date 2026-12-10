"""LaunchX OKX trader — набор объёма в кампаниях OKX Boost · X Launch (сеть X Layer).

Круг: купить токен кампании за стейбл через OKX DEX Aggregator → сразу продать обратно. В зачёт кампании идут
обе стороны (проверено владельцем вручную). Круги — до цели по объёму, со стопами по потерям, времени и /stop.

Режимы: dry-run — только котировки, ничего не подписывается (по умолчанию); live — реальные обмены, запускаются
только из бота с подтверждением. Один кошелёк (LAUNCHX_WALLET_PRIVATE_KEY): мультикошельки правилами кампаний
запрещены. Управление — launchx_okx_bot.py. MongoDB: база launchx_trader — campaigns, rounds, settings.

OKX DEX API v6 — пути и подпись по официальному SDK okx/okx-dex-sdk (core/http-client.ts, api/dex.ts):
подпись = Base64(HMAC-SHA256(secret, timestamp + METHOD + path + "?query")), timestamp ISO с мс и 'Z'.
"""
import asyncio
import base64
import hashlib
import hmac
import logging
import os
import time
from dataclasses import dataclass, field, fields
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, Dict, List, Optional
from urllib.parse import urlencode

from dotenv import load_dotenv
from pymongo import MongoClient
from yarl import URL

from utils.http import SessionManager
from utils.logger import setup_logger

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))
logger = setup_logger("launchx_okx")

OKX_DEX_API_KEY = os.getenv("OKX_DEX_API_KEY", "")
OKX_DEX_SECRET_KEY = os.getenv("OKX_DEX_SECRET_KEY", "")
OKX_DEX_PASSPHRASE = os.getenv("OKX_DEX_PASSPHRASE", "")
OKX_DEX_PROJECT_ID = os.getenv("OKX_DEX_PROJECT_ID", "")
WALLET_PRIVATE_KEY = os.getenv("LAUNCHX_WALLET_PRIVATE_KEY", "")
XLAYER_RPC_URL = os.getenv("XLAYER_RPC_URL") or "https://rpc.xlayer.tech"
MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = "launchx_trader"

CHAIN_INDEX = "196"                                   # X Layer mainnet
CHAIN_ID = 196
EXPLORER_TX = "https://web3.okx.com/explorer/x-layer/tx/"
NATIVE = "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"     # OKB — газ
STABLES = {                                           # стейблы X Layer (проверены через RPC: decimals 6)
    "USDT": "0x1e4a5963abfd975d8c9021ce480b42188849d41d",
    "USD₮0": "0x779ded0c9e1022225f8e0630b35a9b54be713736",
    "USDC": "0x74b7f16337b8972027f6196a17a631ac6de26d22",
}
SKIP_ALERT = 10                                       # столько пропусков подряд — одно уведомление


def api_keys_set() -> bool:
    return all((OKX_DEX_API_KEY, OKX_DEX_SECRET_KEY, OKX_DEX_PASSPHRASE, OKX_DEX_PROJECT_ID))


# ---------------------------------------------------------------- кампания

@dataclass
class Campaign:
    id: str                                  # символ токена в нижнем регистре
    token_address: str
    token_symbol: str
    quote_symbol: str = "USDT"
    target_volume_usd: float = 8000.0        # порог последнего места + запас
    manual_volume_usd: float = 0.0           # набрано руками — входит в цель
    round_usd: float = 100.0                 # круг: покупка на $X + продажа ≈ $2X объёма
    max_round_loss_pct: float = 0.4          # котировка круга дороже — пропуск
    max_total_loss_pct: float = 0.4          # средние фактические потери выше — стоп
    max_total_loss_usd: float = 35.0
    max_price_impact_pct: float = 0.5
    slippage_pct: float = 0.5
    pause_sec: float = 20.0
    end_utc: str = ""                        # ISO, конец кампании
    stop_before_end_min: int = 30
    min_rounds_for_avg_check: int = 3
    max_consecutive_errors: int = 5
    sell_retries: int = 4
    gas_usd_estimate: float = 0.01
    report_every_rounds: int = 10
    count_both_sides: bool = True
    name: str = ""

    @property
    def quote_address(self) -> str:
        return STABLES[self.quote_symbol]

    @property
    def end(self) -> Optional[datetime]:
        if not self.end_utc:
            return None
        dt = datetime.fromisoformat(self.end_utc.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)

    @classmethod
    def from_doc(cls, doc: dict) -> "Campaign":
        known = {f.name for f in fields(cls)}
        data = {k: v for k, v in doc.items() if k in known}
        data["id"] = doc["_id"]
        return cls(**data)

    def to_doc(self) -> dict:
        d = {f.name: getattr(self, f.name) for f in fields(self)}
        d["_id"] = d.pop("id")
        return d

    def problems(self) -> List[str]:
        out = []
        if not (self.token_address.startswith("0x") and len(self.token_address) == 42):
            out.append("адрес токена")
        if self.quote_symbol not in STABLES:
            out.append("стейбл")
        if not self.end:
            out.append("время конца кампании")
        for name in ("target_volume_usd", "round_usd", "max_round_loss_pct", "max_total_loss_pct",
                     "max_total_loss_usd", "max_price_impact_pct", "slippage_pct"):
            if not getattr(self, name) > 0:
                out.append(name)
        return out


STRN_DEFAULT = Campaign(id="strn", token_address="0x9b0189b80c7041c98ce354531e039b8f0fa7258d", token_symbol="STRN",
                        name="Saturn X Launch", end_utc="2026-12-11T10:00:00Z")


# ---------------------------------------------------------------- OKX DEX API

class OkxApiError(RuntimeError):
    def __init__(self, message: str, code: str = ""):
        super().__init__(message)
        self.code = code


def okx_sign(secret: str, timestamp: str, method: str, path: str, query: str = "") -> str:
    msg = (timestamp + method.upper() + path + query).encode()
    return base64.b64encode(hmac.new(secret.encode(), msg, hashlib.sha256).digest()).decode()


def iso_timestamp(now: Optional[datetime] = None) -> str:
    now = now or datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


class OkxDex:
    BASE_URL = "https://web3.okx.com"
    QUOTE = "/api/v6/dex/aggregator/quote"
    SWAP = "/api/v6/dex/aggregator/swap"
    APPROVE = "/api/v6/dex/aggregator/approve-transaction"
    CHAIN = "/api/v6/dex/aggregator/supported/chain"
    RATE_LIMIT_CODES = {"50011", "429"}

    def __init__(self, api_key=OKX_DEX_API_KEY, secret_key=OKX_DEX_SECRET_KEY, passphrase=OKX_DEX_PASSPHRASE,
                 project_id=OKX_DEX_PROJECT_ID, fetch=None, sleep=asyncio.sleep, retries: int = 3):
        self.api_key, self.secret_key, self.passphrase, self.project_id = api_key, secret_key, passphrase, project_id
        self.fetch = fetch or self._fetch
        self.sleep, self.retries = sleep, retries

    def _clean(self, text: str) -> str:
        for s in (self.api_key, self.secret_key, self.passphrase):
            if s:
                text = text.replace(s, "***")
        return text

    @staticmethod
    async def _fetch(url: str, headers: dict):
        session = await SessionManager.get_session()
        async with session.get(URL(url, encoded=True), headers=headers) as resp:   # без перекодирования query
            return resp.status, await resp.json(content_type=None)

    async def get(self, path: str, params: Dict[str, object]) -> List[dict]:
        clean = {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in params.items() if v is not None}
        query = "?" + urlencode(clean) if clean else ""
        last: Optional[Exception] = None
        for attempt in range(self.retries):
            ts = iso_timestamp()
            headers = {"Content-Type": "application/json", "OK-ACCESS-KEY": self.api_key,
                       "OK-ACCESS-SIGN": okx_sign(self.secret_key, ts, "GET", path, query),
                       "OK-ACCESS-TIMESTAMP": ts, "OK-ACCESS-PASSPHRASE": self.passphrase,
                       "OK-ACCESS-PROJECT": self.project_id}
            try:
                status, body = await self.fetch(self.BASE_URL + path + query, headers)
            except Exception as e:
                last = OkxApiError(self._clean(f"{path}: сеть: {e}"))
                await self.sleep(2 * (attempt + 1))
                continue
            body = body if isinstance(body, dict) else {}
            code = str(body.get("code", status))
            if status == 429 or code in self.RATE_LIMIT_CODES:
                last = OkxApiError(f"{path}: лимит запросов", code)
                await self.sleep(2 * (attempt + 1))
                continue
            if status != 200 or code != "0":
                raise OkxApiError(self._clean(f"{path}: HTTP {status}, code={code}, {body.get('msg')}"), code)
            return body.get("data") or []
        raise last or OkxApiError(f"{path}: нет ответа")

    async def chain_info(self) -> dict:
        data = await self.get(self.CHAIN, {"chainIndex": CHAIN_INDEX})
        if not data:
            raise OkxApiError("supported/chain: пустой ответ")
        return data[0]

    async def quote(self, from_token: str, to_token: str, amount_raw: int, slippage_pct: float) -> dict:
        data = await self.get(self.QUOTE, {"chainIndex": CHAIN_INDEX, "fromTokenAddress": from_token,
                                           "toTokenAddress": to_token, "amount": amount_raw,
                                           "slippagePercent": slippage_pct})
        if not data:
            raise OkxApiError("quote: пустой ответ")
        return data[0]

    async def swap(self, from_token: str, to_token: str, amount_raw: int, slippage_pct: float, wallet: str) -> dict:
        data = await self.get(self.SWAP, {"chainIndex": CHAIN_INDEX, "fromTokenAddress": from_token,
                                          "toTokenAddress": to_token, "amount": amount_raw,
                                          "slippagePercent": slippage_pct, "userWalletAddress": wallet})
        if not data or not data[0].get("tx"):
            raise OkxApiError("swap: нет данных транзакции")
        return data[0]

    async def approve_spender(self, token: str, amount_raw: int) -> str:
        data = await self.get(self.APPROVE, {"chainIndex": CHAIN_INDEX, "tokenContractAddress": token,
                                             "approveAmount": amount_raw})
        spender = (data[0] if data else {}).get("dexContractAddress")
        if not spender:
            raise OkxApiError("approve-transaction: нет dexContractAddress")
        return spender


# ---------------------------------------------------------------- X Layer (web3, синхронно — вызывать через to_thread)

ERC20_ABI = [
    {"name": "balanceOf", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "a", "type": "address"}], "outputs": [{"name": "", "type": "uint256"}]},
    {"name": "allowance", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "o", "type": "address"}, {"name": "s", "type": "address"}],
     "outputs": [{"name": "", "type": "uint256"}]},
    {"name": "approve", "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "s", "type": "address"}, {"name": "v", "type": "uint256"}],
     "outputs": [{"name": "", "type": "bool"}]},
    {"name": "decimals", "type": "function", "stateMutability": "view", "inputs": [],
     "outputs": [{"name": "", "type": "uint8"}]},
    {"name": "symbol", "type": "function", "stateMutability": "view", "inputs": [],
     "outputs": [{"name": "", "type": "string"}]},
]


class ChainError(RuntimeError):
    pass


@dataclass
class TxResult:
    tx_hash: str
    gas_native_wei: int                      # газ L2 + L1-комиссия (OP Stack)


class Chain:
    """Приватный ключ живёт только в памяти процесса; наружу уходит лишь подписанная транзакция."""

    def __init__(self, rpc_url: str = XLAYER_RPC_URL, private_key: Optional[str] = None, confirm_timeout: int = 90):
        from web3 import Web3                # тяжёлый импорт — только когда нужен
        self.Web3 = Web3
        self.w3 = Web3(Web3.HTTPProvider(rpc_url, request_kwargs={"timeout": 20}))
        self.account = self.w3.eth.account.from_key(private_key) if private_key else None
        self.confirm_timeout = confirm_timeout

    @property
    def address(self) -> str:
        if not self.account:
            raise ChainError("кошелёк не задан (LAUNCHX_WALLET_PRIVATE_KEY)")
        return self.account.address

    def check_chain(self):
        cid = self.w3.eth.chain_id
        if cid != CHAIN_ID:
            raise ChainError(f"RPC указывает на сеть {cid}, нужна X Layer ({CHAIN_ID})")

    def erc20(self, token: str):
        return self.w3.eth.contract(address=self.Web3.to_checksum_address(token), abi=ERC20_ABI)

    def token_info(self, token: str):
        c = self.erc20(token)
        return c.functions.symbol().call(), c.functions.decimals().call()

    def balance(self, token: str, owner: Optional[str] = None) -> int:
        owner = self.Web3.to_checksum_address(owner or self.address)
        if token.lower() == NATIVE:
            return self.w3.eth.get_balance(owner)
        return self.erc20(token).functions.balanceOf(owner).call()

    def allowance(self, token: str, spender: str) -> int:
        return self.erc20(token).functions.allowance(self.address, self.Web3.to_checksum_address(spender)).call()

    def _fees(self, api_gas_price: Optional[str] = None, api_priority: Optional[str] = None) -> dict:
        if api_gas_price and api_gas_price != "0":
            if api_priority and api_priority != "0":
                return {"maxFeePerGas": int(api_gas_price), "maxPriorityFeePerGas": int(api_priority)}
            return {"gasPrice": int(api_gas_price)}
        base = self.w3.eth.get_block("latest").get("baseFeePerGas")
        if base is not None:
            prio = self.w3.eth.max_priority_fee
            return {"maxFeePerGas": base * 2 + prio, "maxPriorityFeePerGas": prio}
        return {"gasPrice": self.w3.eth.gas_price}

    def send(self, tx: dict) -> TxResult:
        tx = {**tx, "chainId": CHAIN_ID, "from": self.address,
              "nonce": self.w3.eth.get_transaction_count(self.address, "pending")}
        if not tx.get("gas"):
            tx["gas"] = int(self.w3.eth.estimate_gas(tx) * 1.3)
        signed = self.account.sign_transaction(tx)
        tx_hash = self.w3.eth.send_raw_transaction(signed.raw_transaction)
        receipt = self.w3.eth.wait_for_transaction_receipt(tx_hash, timeout=self.confirm_timeout, poll_latency=1)
        h = "0x" + bytes(tx_hash).hex().removeprefix("0x")
        gas = int(receipt["gasUsed"]) * int(receipt.get("effectiveGasPrice", 0)) + int(receipt.get("l1Fee", 0) or 0)
        if receipt["status"] != 1:
            raise ChainError(f"транзакция откатилась: {h}")
        return TxResult(h, gas)

    def approve(self, token: str, spender: str, amount_raw: int) -> TxResult:
        fn = self.erc20(token).functions.approve(self.Web3.to_checksum_address(spender), int(amount_raw))
        tx = fn.build_transaction({"from": self.address, "chainId": CHAIN_ID, **self._fees(),
                                   "nonce": self.w3.eth.get_transaction_count(self.address, "pending")})
        return self.send({k: v for k, v in tx.items() if k != "nonce"})

    def send_swap(self, api_tx: dict) -> TxResult:
        """Транзакция из ответа /swap — перед подписью проверяем, что она для нашего кошелька."""
        if api_tx.get("from") and api_tx["from"].lower() != self.address.lower():
            raise ChainError("swap: транзакция собрана не для нашего кошелька")
        if not api_tx.get("to") or not api_tx.get("data"):
            raise ChainError("swap: нет адреса или данных")
        tx = {"to": self.Web3.to_checksum_address(api_tx["to"]), "data": api_tx["data"],
              "value": int(api_tx.get("value") or 0),
              **self._fees(api_tx.get("gasPrice"), api_tx.get("maxPriorityFeePerGas"))}
        if api_tx.get("gas"):
            tx["gas"] = int(int(api_tx["gas"]) * 1.5)
        return self.send(tx)


# ---------------------------------------------------------------- исполнители круга

@dataclass
class RoundQuote:
    stable_in_raw: int
    token_out_raw: int
    stable_back_raw: int
    stable_decimals: int
    impact_buy_pct: float
    impact_sell_pct: float
    honeypot: bool
    tax_pct: float

    @property
    def stable_in(self) -> float:
        return self.stable_in_raw / 10 ** self.stable_decimals

    @property
    def stable_back(self) -> float:
        return self.stable_back_raw / 10 ** self.stable_decimals

    @property
    def loss_usd(self) -> float:
        return self.stable_in - self.stable_back

    @property
    def loss_pct(self) -> float:
        return self.loss_usd / self.stable_in * 100 if self.stable_in else 0.0


@dataclass
class Leg:
    amount_in_raw: int
    amount_out_raw: int
    gas_usd: float
    tx_hash: Optional[str] = None


def _f(x, default=0.0) -> float:
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


class DryRunExecutor:
    mode = "dry-run"

    def __init__(self, api: OkxDex):
        self.api = api

    async def quote_round(self, c: Campaign, usd: float) -> RoundQuote:
        """Котировка круга: сколько токена за usd и сколько стейбла вернётся при продаже этого же количества."""
        stable_in = int(usd * 10 ** 6)                     # все стейблы X Layer из STABLES — 6 знаков
        buy = await self.api.quote(c.quote_address, c.token_address, stable_in, c.slippage_pct)
        token_out = int(buy["toTokenAmount"])
        sell = await self.api.quote(c.token_address, c.quote_address, token_out, c.slippage_pct)
        tok = buy.get("toToken") or {}
        return RoundQuote(stable_in, token_out, int(sell["toTokenAmount"]), int(buy["fromToken"]["decimal"]),
                          abs(_f(buy.get("priceImpactPercent"))), abs(_f(sell.get("priceImpactPercent"))),
                          bool(tok.get("isHoneyPot")), _f(tok.get("taxRate")))

    async def native_usd(self, c: Campaign) -> float:
        q = await self.api.quote(NATIVE, c.quote_address, 10 ** 16, c.slippage_pct)      # 0.01 OKB
        return int(q["toTokenAmount"]) / 10 ** int(q["toToken"]["decimal"]) / 0.01

    async def buy(self, c: Campaign, stable_raw: int, rq: RoundQuote) -> Leg:
        return Leg(stable_raw, rq.token_out_raw, c.gas_usd_estimate)

    async def sell(self, c: Campaign, token_raw: int, rq: Optional[RoundQuote]) -> Leg:
        return Leg(token_raw, rq.stable_back_raw if rq else 0, c.gas_usd_estimate)


class LiveExecutor(DryRunExecutor):
    mode = "live"

    def __init__(self, api: OkxDex, chain: Chain):
        super().__init__(api)
        self.chain = chain
        self._okb_usd: Optional[float] = None

    async def okb_usd(self, c: Campaign) -> float:
        if self._okb_usd is None:
            self._okb_usd = await self.native_usd(c)
        return self._okb_usd

    async def _ensure_allowance(self, c: Campaign, token: str, amount_raw: int) -> float:
        """approve ровно на нужную сумму (не «бесконечный»). Возвращает газ в $."""
        spender = await self.api.approve_spender(token, amount_raw)
        if await asyncio.to_thread(self.chain.allowance, token, spender) >= amount_raw:
            return 0.0
        res = await asyncio.to_thread(self.chain.approve, token, spender, amount_raw)
        return res.gas_native_wei / 1e18 * await self.okb_usd(c)

    async def _swap(self, c: Campaign, from_token: str, to_token: str, amount_raw: int) -> Leg:
        gas_usd = await self._ensure_allowance(c, from_token, amount_raw)
        before = await asyncio.to_thread(self.chain.balance, to_token)
        data = await self.api.swap(from_token, to_token, amount_raw, c.slippage_pct, self.chain.address)
        tx = data["tx"]
        if int(tx.get("value") or 0) != 0:
            raise RuntimeError("swap: транзакция хочет списать OKB — отмена")
        if tx.get("maxSpendAmount") and int(tx["maxSpendAmount"]) > amount_raw:
            raise RuntimeError("swap: списание больше запрошенного — отмена")
        res = await asyncio.to_thread(self.chain.send_swap, tx)
        got = await asyncio.to_thread(self.chain.balance, to_token) - before
        return Leg(amount_raw, got, gas_usd + res.gas_native_wei / 1e18 * await self.okb_usd(c), res.tx_hash)

    async def buy(self, c: Campaign, stable_raw: int, rq: RoundQuote) -> Leg:
        if await asyncio.to_thread(self.chain.balance, c.quote_address) < stable_raw:
            raise RuntimeError(f"не хватает {c.quote_symbol} на круг")
        return await self._swap(c, c.quote_address, c.token_address, stable_raw)

    async def sell(self, c: Campaign, token_raw: int, rq: Optional[RoundQuote]) -> Leg:
        return await self._swap(c, c.token_address, c.quote_address, token_raw)

    async def sell_all(self, c: Campaign) -> Optional[Leg]:
        bal = await asyncio.to_thread(self.chain.balance, c.token_address)
        return await self.sell(c, bal, None) if bal > 0 else None


# ---------------------------------------------------------------- MongoDB

_mongo: Optional[MongoClient] = None


def _db():
    global _mongo
    if _mongo is None:
        _mongo = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, socketTimeoutMS=10000)
    return _mongo[DB_NAME]


@dataclass
class Totals:
    rounds: int = 0
    volume_usd: float = 0.0
    loss_usd: float = 0.0
    gas_usd: float = 0.0

    @property
    def loss_pct(self) -> float:
        return self.loss_usd / self.volume_usd * 100 if self.volume_usd else 0.0


class LaunchxStore:
    async def campaigns(self) -> List[Campaign]:
        docs = await asyncio.to_thread(lambda: list(_db()["campaigns"].find({})))
        return [Campaign.from_doc(d) for d in docs]

    async def campaign(self, cid: str) -> Optional[Campaign]:
        doc = await asyncio.to_thread(lambda: _db()["campaigns"].find_one({"_id": cid}))
        return Campaign.from_doc(doc) if doc else None

    async def save(self, c: Campaign):
        doc = c.to_doc()
        await asyncio.to_thread(lambda: _db()["campaigns"].replace_one({"_id": doc["_id"]}, doc, upsert=True))

    async def update(self, cid: str, fields_: dict):
        await asyncio.to_thread(lambda: _db()["campaigns"].update_one({"_id": cid}, {"$set": fields_}))

    async def delete(self, cid: str):
        await asyncio.to_thread(lambda: _db()["campaigns"].delete_one({"_id": cid}))

    async def state(self, cid: str) -> dict:
        """Служебное: running (режим или None), stuck_raw — токен на руках после неудачной продажи."""
        doc = await asyncio.to_thread(lambda: _db()["campaigns"].find_one({"_id": cid}, {"_state": 1}))
        return (doc or {}).get("_state") or {}

    async def set_state(self, cid: str, **kv):
        await asyncio.to_thread(lambda: _db()["campaigns"].update_one(
            {"_id": cid}, {"$set": {f"_state.{k}": v for k, v in kv.items()}}))

    async def log(self, record: dict):
        record = {"ts": time.time(), **record}
        await asyncio.to_thread(lambda: _db()["rounds"].insert_one(record))

    async def totals(self, cid: str, mode: str) -> Totals:
        docs = await asyncio.to_thread(lambda: list(_db()["rounds"].find(
            {"campaign": cid, "mode": mode, "kind": "round"}, {"volume_usd": 1, "loss_usd": 1, "gas_usd": 1})))
        t = Totals()
        for d in docs:
            t.rounds += 1
            t.volume_usd += d.get("volume_usd", 0.0)
            t.loss_usd += d.get("loss_usd", 0.0)
            t.gas_usd += d.get("gas_usd", 0.0)
        return t

    async def get_flag(self, name: str) -> bool:
        doc = await asyncio.to_thread(lambda: _db()["settings"].find_one({"_id": name}))
        return bool(doc)

    async def set_flag(self, name: str):
        await asyncio.to_thread(lambda: _db()["settings"].update_one({"_id": name}, {"$set": {"on": True}},
                                                                     upsert=True))


# ---------------------------------------------------------------- движок

@dataclass
class Outcome:
    reason: str
    totals: Totals
    holding_token_raw: int = 0


class Engine:
    """Круги до цели. Параметры кампании перечитываются из базы каждый круг — правки в боте действуют сразу."""

    def __init__(self, store, executor, campaign_id: str, notify: Callable[[str], Awaitable[None]],
                 max_rounds: Optional[int] = None, now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
                 sleep=asyncio.sleep):
        self.store, self.ex, self.cid, self.notify = store, executor, campaign_id, notify
        self.max_rounds, self.now, self.sleep = max_rounds, now, sleep
        self.c: Optional[Campaign] = None
        self.totals = Totals()
        self.session_rounds = 0
        self.errors = 0
        self.skips = 0
        self.stop_requested = False
        self.last_skip: str = ""
        self._stop_event = asyncio.Event()

    def request_stop(self):
        self.stop_requested = True
        self._stop_event.set()

    async def _pause(self, sec: float):
        """Пауза между кругами, которую прерывает «Стоп»."""
        if self.sleep is not asyncio.sleep:              # тесты подставляют свой sleep
            await self.sleep(sec)
            return
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=max(0.0, sec))
        except asyncio.TimeoutError:
            pass

    @property
    def mode(self) -> str:
        return self.ex.mode

    def counted_volume(self) -> float:
        manual = self.c.manual_volume_usd if (self.c and self.mode == "live") else 0.0
        return manual + self.totals.volume_usd

    def status_text(self) -> str:
        c, t = self.c, self.totals
        if not c:
            return "—"
        if self.max_rounds and self.mode == "dry-run":
            goal = f"проверка {self.session_rounds}/{self.max_rounds} кругов"
        else:
            goal = (f"${self.counted_volume():,.0f} из ${c.target_volume_usd:,.0f} "
                    f"(осталось ${max(0.0, c.target_volume_usd - self.counted_volume()):,.0f})")
        lines = [f"{'🚀' if self.mode == 'live' else '🧪'} <b>{c.token_symbol} · {self.mode}</b>",
                 f"Объём: {goal}",
                 f"Кругов: {t.rounds} · потери ${t.loss_usd:,.2f} ({t.loss_pct:.3f}% объёма) · газ ${t.gas_usd:,.3f}"]
        if self.skips:
            lines.append(f"⏸ Пропусков подряд: {self.skips} — {self.last_skip}")
        return "\n".join(lines)

    def stop_reason(self) -> Optional[str]:
        c = self.c
        if c is None:
            return "кампания удалена"
        if self.stop_requested:
            return "остановлено командой"
        if self.max_rounds is not None and self.session_rounds >= self.max_rounds:
            return f"выполнено кругов: {self.max_rounds}"
        if self.counted_volume() >= c.target_volume_usd:
            return "цель по объёму достигнута"
        if not c.end or self.now() >= c.end - timedelta(minutes=c.stop_before_end_min):
            return "кампания заканчивается" if c.end else "не задано время конца кампании"
        if self.totals.loss_usd >= c.max_total_loss_usd:
            return f"потери достигли ${self.totals.loss_usd:.2f} (лимит ${c.max_total_loss_usd:g})"
        if self.totals.rounds >= c.min_rounds_for_avg_check and self.totals.loss_pct > c.max_total_loss_pct:
            return f"средние потери {self.totals.loss_pct:.3f}% > {c.max_total_loss_pct:g}%"
        if self.errors >= c.max_consecutive_errors:
            return f"{self.errors} ошибок подряд"
        return None

    def check_quote(self, rq: RoundQuote) -> Optional[str]:
        c = self.c
        if rq.honeypot:
            return "токен помечен как honeypot"
        if rq.tax_pct > 0:
            return f"у токена налог {rq.tax_pct:g}%"
        impact = max(rq.impact_buy_pct, rq.impact_sell_pct)
        if impact > c.max_price_impact_pct:
            return f"влияние на цену {impact:.3f}% > {c.max_price_impact_pct:g}%"
        total = rq.loss_pct + (2 * c.gas_usd_estimate / rq.stable_in * 100 if rq.stable_in else 0)
        if total > c.max_round_loss_pct:
            return f"круг стоит {total:.3f}% > {c.max_round_loss_pct:g}%"
        return None

    async def do_round(self) -> Optional[int]:
        """Один круг. Возвращает количество токена на руках, если продать не удалось."""
        c = self.c
        rq = await self.ex.quote_round(c, c.round_usd)     # последний круг тоже полный: маленький дорог из-за газа
        skip = self.check_quote(rq)
        if skip:
            self.skips += 1
            self.last_skip = skip
            await self.store.log({"kind": "skip", "campaign": c.id, "mode": self.mode, "reason": skip})
            if self.skips == SKIP_ALERT:
                await self.notify(f"⏸ {SKIP_ALERT} кругов подряд пропущено: {skip}. Жду, пока станет дешевле — "
                                  f"или поменяйте размер круга / лимит в карточке.")
            return None
        self.skips = 0
        buy = await self.ex.buy(c, rq.stable_in_raw, rq)
        sell, last_error = None, None
        for attempt in range(c.sell_retries):
            try:
                sell = await self.ex.sell(c, buy.amount_out_raw, rq)
                break
            except Exception as e:                           # продажа обязана пройти — повторяем
                last_error = e
                logger.warning(f"LaunchX: продажа не прошла ({attempt + 1}): {e}")
                await self.sleep(3 * (attempt + 1))
        if sell is None:
            await self.store.log({"kind": "stuck", "campaign": c.id, "mode": self.mode,
                                  "holding_raw": str(buy.amount_out_raw), "error": str(last_error)[:300],
                                  "buy_tx": buy.tx_hash})
            return buy.amount_out_raw
        dec = rq.stable_decimals
        spent, back = buy.amount_in_raw / 10 ** dec, sell.amount_out_raw / 10 ** dec
        gas = buy.gas_usd + sell.gas_usd
        volume = spent + back if c.count_both_sides else spent
        loss = spent - back + gas
        self.totals.rounds += 1
        self.totals.volume_usd += volume
        self.totals.loss_usd += loss
        self.totals.gas_usd += gas
        self.session_rounds += 1
        await self.store.log({"kind": "round", "campaign": c.id, "mode": self.mode,
                              "spent_usd": round(spent, 6), "back_usd": round(back, 6), "gas_usd": round(gas, 6),
                              "volume_usd": round(volume, 6), "loss_usd": round(loss, 6),
                              "quote_loss_pct": round(rq.loss_pct, 4), "buy_tx": buy.tx_hash,
                              "sell_tx": sell.tx_hash})
        logger.info(f"LaunchX {c.id} {self.mode}: круг {self.totals.rounds}, ${spent:.2f} → ${back:.2f}, "
                    f"потери ${loss:.4f}")
        return None

    async def run(self) -> Outcome:
        self.c = await self.store.campaign(self.cid)
        if self.mode == "live":                              # live продолжает счёт после перезапуска
            self.totals = await self.store.totals(self.cid, "live")
        await self.notify("▶️ Старт\n" + self.status_text())
        reason = None
        while True:
            self.c = await self.store.campaign(self.cid)
            reason = self.stop_reason()
            if reason:
                break
            try:
                stuck = await self.do_round()
                self.errors = 0
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.errors += 1
                logger.error(f"LaunchX {self.cid}: ошибка круга: {e}")
                await self.store.log({"kind": "error", "campaign": self.cid, "mode": self.mode, "error": str(e)[:500]})
                await self.notify(f"⚠️ Ошибка круга ({self.errors}/{self.c.max_consecutive_errors}): {str(e)[:300]}")
                await self._pause(min(60, 5 * self.errors))
                continue
            if stuck:
                return Outcome("продажа не прошла после повторов", self.totals, stuck)
            if self.session_rounds and self.session_rounds % self.c.report_every_rounds == 0:
                await self.notify(self.status_text())
            await self._pause(self.c.pause_sec)
        return Outcome(reason, self.totals)
