"""Helius API helpers, flow parsing, and webhook registration."""

from __future__ import annotations

import json
import os
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx

from scanner import PINNED_TOKEN_LABELS, USDC_MINT, symbol_for_mint as scanner_symbol_for_mint

HELIUS_API_BASE = "https://mainnet.helius-rpc.com"
DATA_DIR = Path(os.getenv("BOT_DATA_DIR", "/app/data"))
WEBHOOK_STATE_FILE = DATA_DIR / "helius_webhook.json"
PRICE_CACHE_FILE = DATA_DIR / "flow_prices.json"

WHALE_SELL_MIN_USD = float(os.getenv("WHALE_SELL_MIN_USD", os.getenv("WHALE_MIN_USD", "30000")))
WHALE_BUY_MIN_USD = float(os.getenv("WHALE_BUY_MIN_USD", "100"))   # lowered default; env overrides
WHALE_INSTANT_EXIT_USD = float(os.getenv("WHALE_INSTANT_EXIT_USD", "75000"))
WHALE_EXIT_MODE = os.getenv("WHALE_EXIT_MODE", "tighten").lower()  # exit | tighten
WHALE_TIGHTEN_TRAIL_PCT = float(os.getenv("WHALE_TIGHTEN_TRAIL_PCT", "2.0"))
SWARM_WINDOW_SEC = float(os.getenv("SWARM_WINDOW_SEC", "8"))
SWARM_OTHER_WALLETS = int(os.getenv("SWARM_OTHER_WALLETS", "2"))
BOT_WALLET = os.getenv("BOT_WALLET", "")


@dataclass
class FlowSignal:
    mint: str
    symbol: str
    usd_estimate: float
    token_amount: float
    signature: str
    source: str
    side: str  # "buy" | "sell"
    wallet: str | None
    received_at: str

    def age_seconds(self) -> float:
        received = datetime.fromisoformat(self.received_at)
        return (datetime.now(timezone.utc) - received).total_seconds()


def extract_helius_api_key() -> str | None:
    explicit = os.getenv("HELIUS_API_KEY", "").strip()
    if explicit:
        return explicit
    rpc = os.getenv("SOLANA_RPC_URL", "")
    parsed = urlparse(rpc)
    query = parse_qs(parsed.query)
    if "api-key" in query and query["api-key"][0]:
        return query["api-key"][0]
    match = re.search(r"api-key=([^&]+)", rpc)
    if match:
        return match.group(1)
    return None


def watched_mints(extra: str | None = None) -> list[str]:
    from scanner import ENTRY_MINTS

    mints = sorted(ENTRY_MINTS)
    if extra and extra not in mints:
        mints.append(extra)
    return mints


def symbol_for_mint(mint: str) -> str:
    return scanner_symbol_for_mint(mint)


def load_price_cache() -> dict[str, float]:
    if not PRICE_CACHE_FILE.exists():
        return {}
    try:
        return json.loads(PRICE_CACHE_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def save_price_cache(prices: dict[str, float]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    PRICE_CACHE_FILE.write_text(json.dumps(prices, indent=2), encoding="utf-8")


def update_price_cache(mint: str, price_usd: float) -> None:
    if price_usd <= 0:
        return
    # Hard cap: no token in our watchlist should exceed $500.
    # Higher values indicate a GeckoTerminal pool-orientation bug where the
    # quote token's counterpart price is returned instead of the token's own price.
    if price_usd > 500:
        return
    prices = load_price_cache()
    existing = prices.get(mint)
    if existing and existing > 0:
        ratio = price_usd / existing
        if ratio > 10 or ratio < 0.1:
            return
    prices[mint] = price_usd
    save_price_cache(prices)


def _usd_from_transfers(tx: dict, mint: str, token_amount: float, prices: dict[str, float]) -> float:
    usdc_out = 0.0
    for transfer in tx.get("tokenTransfers", []):
        if transfer.get("mint") == USDC_MINT:
            usdc_out = max(usdc_out, float(transfer.get("tokenAmount") or 0))
    if usdc_out > 0:
        return usdc_out
    return token_amount * prices.get(mint, 0)


def parse_enhanced_events(
    payload: list | dict,
    *,
    watched: set[str],
    bot_wallet: str,
    source: str,
) -> list[FlowSignal]:
    events = payload if isinstance(payload, list) else [payload]
    prices = load_price_cache()
    bot_wallet = bot_wallet or BOT_WALLET
    signals: list[FlowSignal] = []
    now = datetime.now(timezone.utc).isoformat()

    for tx in events:
        if not isinstance(tx, dict):
            continue
        if tx.get("transactionError"):
            continue
        signature = str(tx.get("signature") or "")
        tx_type = str(tx.get("type") or "").upper()
        if tx_type and tx_type not in {"SWAP", "TRANSFER", "UNKNOWN"}:
            continue

        for transfer in tx.get("tokenTransfers", []):
            mint = transfer.get("mint")
            if mint not in watched:
                continue
            amount = float(transfer.get("tokenAmount") or 0)
            if amount <= 0:
                continue
            seller = transfer.get("fromUserAccount")
            buyer = transfer.get("toUserAccount")
            if seller and bot_wallet and seller == bot_wallet:
                continue
            if buyer and bot_wallet and buyer == bot_wallet:
                continue
            usd = _usd_from_transfers(tx, mint, amount, prices)
            if seller and usd >= WHALE_SELL_MIN_USD:
                signals.append(
                    FlowSignal(
                        mint=mint,
                        symbol=symbol_for_mint(mint),
                        usd_estimate=usd,
                        token_amount=amount,
                        signature=signature,
                        source=source,
                        side="sell",
                        wallet=seller,
                        received_at=now,
                    )
                )
            if buyer and usd >= WHALE_BUY_MIN_USD:
                signals.append(
                    FlowSignal(
                        mint=mint,
                        symbol=symbol_for_mint(mint),
                        usd_estimate=usd,
                        token_amount=amount,
                        signature=signature,
                        source=source,
                        side="buy",
                        wallet=buyer,
                        received_at=now,
                    )
                )
    return signals


def parse_balance_deltas(
    meta: dict,
    *,
    signature: str,
    watched: set[str],
    bot_wallet: str,
    source: str,
    signers: set[str] | None = None,
) -> list[FlowSignal]:
    if meta.get("err"):
        return []

    pre_balances = meta.get("preTokenBalances") or []
    post_balances = meta.get("postTokenBalances") or []
    prices = load_price_cache()
    bot_wallet = bot_wallet or BOT_WALLET
    now = datetime.now(timezone.utc).isoformat()

    pre_map: dict[tuple[str, str], float] = {}
    post_map: dict[tuple[str, str], float] = {}
    for row in pre_balances:
        key = (row.get("mint"), row.get("owner"))
        pre_map[key] = float((row.get("uiTokenAmount") or {}).get("uiAmount") or 0)
    for row in post_balances:
        key = (row.get("mint"), row.get("owner"))
        post_map[key] = float((row.get("uiTokenAmount") or {}).get("uiAmount") or 0)

    # Build per-owner USDC flow as a USD fallback when the price cache is cold.
    # If an owner's USDC balance dropped, they bought something; if it rose, they sold.
    usdc_spent: dict[str, float] = {}    # owner → USDC spent (positive = outflow)
    usdc_received: dict[str, float] = {}  # owner → USDC received (positive = inflow)
    all_map_keys = set(pre_map) | set(post_map)
    for m, o in all_map_keys:
        if m != USDC_MINT or not o:
            continue
        pre_val = pre_map.get((m, o), 0.0)
        post_val = post_map.get((m, o), 0.0)
        delta = pre_val - post_val
        if delta > 0:
            usdc_spent[o] = delta
        elif delta < 0:
            usdc_received[o] = -delta

    # Wash trade detection: for each mint, if total tokens bought across all owners
    # roughly equals total tokens sold, it's a net-zero market-maker round-trip.
    # These inflate USD estimates without representing real directional conviction.
    mint_total_bought: dict[str, float] = {}
    mint_total_sold: dict[str, float] = {}
    for mint, owner in all_map_keys:
        pre_amt = pre_map.get((mint, owner), 0.0)
        post_amt = post_map.get((mint, owner), 0.0)
        delta = post_amt - pre_amt
        if delta > 0:
            mint_total_bought[mint] = mint_total_bought.get(mint, 0.0) + delta
        elif delta < 0:
            mint_total_sold[mint] = mint_total_sold.get(mint, 0.0) + (-delta)
    # Flag mints where net flow is zero (bought ≈ sold within 5%)
    wash_mints: set[str] = set()
    for mint in set(mint_total_bought) & set(mint_total_sold):
        b, s = mint_total_bought[mint], mint_total_sold[mint]
        if b > 0 and s > 0 and abs(b - s) / max(b, s) < 0.05:
            wash_mints.add(mint)

    # Per-owner wash: same wallet both bought and sold same mint → internal rebalance
    owner_bought: set[tuple[str, str]] = set()
    owner_sold: set[tuple[str, str]] = set()
    for mint, owner in all_map_keys:
        if not owner:
            continue
        pre_amt = pre_map.get((mint, owner), 0.0)
        post_amt = post_map.get((mint, owner), 0.0)
        if post_amt > pre_amt:
            owner_bought.add((mint, owner))
        if pre_amt > post_amt:
            owner_sold.add((mint, owner))
    wash_keys: set[tuple[str, str]] = owner_bought & owner_sold

    signals: list[FlowSignal] = []
    watched_hits: list[str] = []
    for mint, owner in all_map_keys:
        if mint not in watched:
            continue
        if owner and bot_wallet and owner == bot_wallet:
            continue
        # Skip pool/program accounts — only count actual transaction signers.
        # If signers set is empty (caller didn't extract them), fall through.
        if signers and owner and owner not in signers:
            continue
        # Skip wash trades: net-zero mint flow (market maker) or same-wallet both sides.
        if mint in wash_mints or (mint, owner) in wash_keys:
            continue
        pre_amt = pre_map.get((mint, owner), 0.0)
        post_amt = post_map.get((mint, owner), 0.0)
        sold = pre_amt - post_amt
        bought = post_amt - pre_amt
        price = prices.get(mint, 0)

        if sold > 0:
            if price > 0:
                usd = sold * price
            else:
                # Fallback: USDC received by this owner in same tx
                usd = usdc_received.get(owner or "", 0.0)
            watched_hits.append(f"{symbol_for_mint(mint)} SELL {sold:.4g} ~${usd:,.0f}")
            if usd >= WHALE_SELL_MIN_USD:
                signals.append(
                    FlowSignal(
                        mint=mint,
                        symbol=symbol_for_mint(mint),
                        usd_estimate=usd,
                        token_amount=sold,
                        signature=str(signature),
                        source=source,
                        side="sell",
                        wallet=owner,
                        received_at=now,
                    )
                )

        if bought > 0:
            if price > 0:
                usd = bought * price
            else:
                # Fallback: USDC spent by this owner in same tx
                usd = usdc_spent.get(owner or "", 0.0)
            watched_hits.append(f"{symbol_for_mint(mint)} BUY {bought:.4g} ~${usd:,.0f}")
            if usd >= WHALE_BUY_MIN_USD:
                signals.append(
                    FlowSignal(
                        mint=mint,
                        symbol=symbol_for_mint(mint),
                        usd_estimate=usd,
                        token_amount=bought,
                        signature=str(signature),
                        source=source,
                        side="buy",
                        wallet=owner,
                        received_at=now,
                    )
                )

    if watched_hits:
        print(f"🎯 Watched-mint tx {signature[:16]}: {' | '.join(watched_hits[:4])}")
    return signals


def parse_ws_transaction(
    message: dict,
    *,
    watched: set[str],
    bot_wallet: str,
) -> list[FlowSignal]:
    result = message.get("params", {}).get("result", {})
    tx_wrap = result.get("transaction", {})
    meta = tx_wrap.get("meta") or {}
    signature = result.get("signature") or tx_wrap.get("signatures", [""])[0]
    return parse_balance_deltas(
        meta,
        signature=str(signature),
        watched=watched,
        bot_wallet=bot_wallet,
        source="transactionSubscribe",
    )


async def fetch_transaction_signals(
    rpc_url: str,
    signature: str,
    *,
    watched: set[str],
    bot_wallet: str,
) -> list[FlowSignal]:
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [
            signature,
            {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0},
        ],
    }
    try:
        async with httpx.AsyncClient(timeout=15.0) as http:
            response = await http.post(rpc_url, json=payload)
            data = response.json()
    except ValueError:
        print(f"⚠️ getTransaction empty response sig={signature[:18]}")
        return []
    except Exception as exc:
        print(f"⚠️ getTransaction network error sig={signature[:18]}: {exc}")
        return []

    rpc_err = data.get("error")
    if rpc_err:
        print(f"⚠️ getTransaction RPC error sig={signature[:18]}: {rpc_err}")
        return []

    result = data.get("result")
    if not result:
        return []
    meta = result.get("meta") or {}

    # Extract the actual human signers from the transaction — these are the
    # real trader wallets.  Pool/program accounts appear in tokenTransfers
    # but are NOT signers.  Filtering to signers eliminates the bonding curve
    # and AMM program accounts that inflate USD estimates into the millions.
    tx_msg = (result.get("transaction") or {}).get("message") or {}
    account_keys = tx_msg.get("accountKeys") or []
    signers: set[str] = {
        k.get("pubkey", "") if isinstance(k, dict) else str(k)
        for k in account_keys
        if (k.get("signer") if isinstance(k, dict) else False)
    }

    return parse_balance_deltas(
        meta,
        signature=signature,
        watched=watched,
        bot_wallet=bot_wallet,
        source="logsSubscribe",
        signers=signers,
    )


def load_webhook_state() -> dict:
    if not WEBHOOK_STATE_FILE.exists():
        return {}
    try:
        return json.loads(WEBHOOK_STATE_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def save_webhook_state(state: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    WEBHOOK_STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")


async def list_webhooks(api_key: str) -> list[dict]:
    async with httpx.AsyncClient(timeout=20.0) as http:
        response = await http.get(f"{HELIUS_API_BASE}/v0/webhooks", params={"api-key": api_key})
        response.raise_for_status()
        return response.json()


async def create_webhook(
    api_key: str,
    *,
    webhook_url: str,
    account_addresses: list[str],
    auth_token: str,
) -> dict:
    payload = {
        "webhookURL": webhook_url,
        "transactionTypes": ["SWAP"],
        "accountAddresses": account_addresses,
        "webhookType": "enhanced",
        "txnStatus": "success",
        "authHeader": auth_token,
    }
    async with httpx.AsyncClient(timeout=30.0) as http:
        response = await http.post(
            f"{HELIUS_API_BASE}/v0/webhooks",
            params={"api-key": api_key},
            json=payload,
        )
        response.raise_for_status()
        return response.json()


async def update_webhook(
    api_key: str,
    webhook_id: str,
    *,
    webhook_url: str,
    account_addresses: list[str],
    auth_token: str,
) -> dict:
    payload = {
        "webhookURL": webhook_url,
        "transactionTypes": ["SWAP"],
        "accountAddresses": account_addresses,
        "webhookType": "enhanced",
        "txnStatus": "success",
        "authHeader": auth_token,
    }
    async with httpx.AsyncClient(timeout=30.0) as http:
        response = await http.put(
            f"{HELIUS_API_BASE}/v0/webhooks/{webhook_id}",
            params={"api-key": api_key},
            json=payload,
        )
        response.raise_for_status()
        return response.json()


async def sync_webhook(
    api_key: str,
    *,
    webhook_url: str,
    account_addresses: list[str],
    auth_token: str,
) -> dict | None:
    addresses = sorted(set(account_addresses))
    state = load_webhook_state()
    webhook_id = state.get("webhook_id") or os.getenv("HELIUS_WEBHOOK_ID")

    try:
        if webhook_id:
            result = await update_webhook(
                api_key,
                webhook_id,
                webhook_url=webhook_url,
                account_addresses=addresses,
                auth_token=auth_token,
            )
        else:
            existing = await list_webhooks(api_key)
            match = next((w for w in existing if w.get("webhookURL") == webhook_url), None)
            if match:
                webhook_id = match["webhookID"]
                result = await update_webhook(
                    api_key,
                    webhook_id,
                    webhook_url=webhook_url,
                    account_addresses=addresses,
                    auth_token=auth_token,
                )
            else:
                result = await create_webhook(
                    api_key,
                    webhook_url=webhook_url,
                    account_addresses=addresses,
                    auth_token=auth_token,
                )
                webhook_id = result.get("webhookID")
        save_webhook_state(
            {
                "webhook_id": webhook_id,
                "webhook_url": webhook_url,
                "addresses": addresses,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
        )
        return result
    except Exception as exc:
        print(f"⚠️ Helius webhook sync failed: {exc}")
        return None


def signal_to_dict(signal: FlowSignal) -> dict:
    return asdict(signal)
