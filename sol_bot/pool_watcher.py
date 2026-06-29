"""
Real-time AMM pool price feed via Solana accountSubscribe (free on Helius).

Byte-offset reference (all verified against on-chain struct layouts)
─────────────────────────────────────────────────────────────────────
  Orca Whirlpool (CLMM) — Anchor program, 8-byte discriminator, Borsh packed
    sqrt_price u128   @ 65    (8 disc + 32 config + 1 bump + 2 ts + 2 seed + 2 fee + 2 pfee + 16 liq)
    token_mint_a Pubkey @ 101
    token_mint_b Pubkey @ 181

  Raydium CLMM — Anchor program, 8-byte discriminator, Borsh packed
    sqrt_price_x64 u128 @ 252  (8 + 32 amm_cfg + 32 owner + 32×3 mints/vaults/obs + 1+1+2 + 16 liq)
    token_mint_0 Pubkey @ 72
    token_mint_1 Pubkey @ 104

  Raydium AMM v4 — NOT Anchor, no discriminator, raw C struct layout
    28 u64 fields (224 bytes) + 4 u128 + u64 + u128 + u128 + u64 = 112 bytes of mixed
    pool_coin_token_account Pubkey @ 336
    pool_pc_token_account   Pubkey @ 368
    coin_mint_address       Pubkey @ 400
    pc_mint_address         Pubkey @ 432

  SPL Token account (vault balance)
    amount u64 @ 64

Price math — CLMM sqrtPrice
─────────────────────────────
  sqrt_val  = sqrtPriceX64 / 2^64
  raw_price = sqrt_val^2               # raw token_b per raw token_a
  price_usd = raw_price * decimal_adj  # adj = 10^(dec_target − dec_other)
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import struct
import time
from dataclasses import dataclass
from typing import Optional, Tuple

import aiohttp
import base58  # type: ignore
import websockets

from flow_listener import price_update_event, signal_price_update

# ── Constants ─────────────────────────────────────────────────────────────────
USDC_MINT            = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
DEXSCREENER_URL      = "https://api.dexscreener.com/latest/dex/tokens/{mint}"
PRICE_WAKE_THRESHOLD = float(os.getenv("PRICE_WAKE_THRESHOLD_PCT", "0.3")) / 100

# ── Verified byte offsets ─────────────────────────────────────────────────────
ORC_SQRT          = 65    # u128 (16 bytes)
ORC_MINT_A        = 101   # Pubkey (32 bytes)
ORC_MINT_B        = 181   # Pubkey (32 bytes)

RCLMM_SQRT        = 252   # u128 (16 bytes)
RCLMM_MINT_0      = 72    # Pubkey (32 bytes)
RCLMM_MINT_1      = 104   # Pubkey (32 bytes)

RAMM_COIN_VAULT   = 336   # Pubkey (32 bytes)
RAMM_PC_VAULT     = 368   # Pubkey (32 bytes)
RAMM_COIN_MINT    = 400   # Pubkey (32 bytes)
RAMM_PC_MINT      = 432   # Pubkey (32 bytes)

SPL_AMOUNT        = 64    # u64 (8 bytes) in SPL token account


# ── Module-level shared state (imported by bot.py) ────────────────────────────
latest_pool_state: dict = {"price": None, "timestamp": 0.0, "mint": None}
_watcher: "PoolWatcher | None" = None


def get_pool_price(mint: str) -> Optional[float]:
    p = latest_pool_state.get("price")
    return p if isinstance(p, float) else None


# ── PoolWatcher class ─────────────────────────────────────────────────────────

class PoolWatcher:
    """
    Subscribes to one AMM pool via accountSubscribe and publishes real-time
    prices to latest_pool_state.  Wakes the main event loop only when price
    moves beyond PRICE_WAKE_THRESHOLD (default 0.3%).

    Lifecycle
    ─────────
      await watcher.start(mint, decimals)   — discover pool + open subscription
      await watcher.stop()                  — accountUnsubscribe + cancel task
    """

    def __init__(self, rpc_ws_url: str, rpc_http_url: str) -> None:
        self.rpc_ws_url   = rpc_ws_url
        self.rpc_http_url = rpc_http_url

        # Subscription state
        self._ws: Optional[websockets.WebSocketClientProtocol] = None
        self._sub_ids: dict[int, int] = {}   # request_id → server subscription_id
        self.running = False
        self._task: Optional[asyncio.Task] = None

        # Pool discovery results
        self.active_mint: Optional[str]  = None
        self.active_pool: Optional[str]  = None
        self.amm_type:    Optional[str]  = None
        self.decimals:    int            = 6
        # orientation dict: invert (bool), decimal_adj (float)
        self.orientation: dict           = {"invert": False, "decimal_adj": 1.0}

        # AMM v4 vault state
        self.vault_a:     Optional[str]  = None
        self.vault_b:     Optional[str]  = None
        self.vault_a_bal: int            = 0
        self.vault_b_bal: int            = 0

        # Threshold filter
        self.last_signaled_price: float  = 0.0

    # ── Public API ─────────────────────────────────────────────────────────────

    async def start(self, mint: str, decimals: int) -> None:
        if self.running:
            await self.stop()

        self.active_mint = mint
        self.decimals    = decimals

        ok = await self._discover_pool(mint, decimals)
        if not ok:
            print(f"[PoolWatcher] Discovery failed for {mint[:8]} — Jupiter fallback active.")
            return

        if self.amm_type == "raydium_v4":
            self.vault_a, self.vault_b = await self._fetch_amm_vaults(self.active_pool)
            if not self.vault_a:
                print(f"[PoolWatcher] Vault resolution failed for {self.active_pool[:12]}.")
                return

        self.running = True
        self._sub_ids.clear()
        self.vault_a_bal = 0
        self.vault_b_bal = 0
        self.last_signaled_price = 0.0
        self._task = asyncio.create_task(self._subscribe_loop())

    async def stop(self) -> None:
        self.running = False
        n_subs = len(self._sub_ids)

        if self._ws is not None and not self._ws.closed:
            for req_id, sub_id in list(self._sub_ids.items()):
                try:
                    await self._ws.send(json.dumps({
                        "jsonrpc": "2.0",
                        "id": req_id + 100,   # avoid collision with original IDs
                        "method": "accountUnsubscribe",
                        "params": [sub_id],
                    }))
                except Exception:
                    pass

        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

        self._sub_ids.clear()
        self._ws = None
        self.active_pool          = None
        self.vault_a              = None
        self.vault_b              = None
        self.last_signaled_price  = 0.0

        print(f"[PoolWatcher] Unsubscribed from all targets ({n_subs} sub(s) cleared)")

    # ── Pool discovery ─────────────────────────────────────────────────────────

    async def _discover_pool(self, mint: str, decimals: int) -> bool:
        url = DEXSCREENER_URL.format(mint=mint)
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    data = await resp.json()
        except Exception as exc:
            print(f"[PoolWatcher] DexScreener error: {exc}")
            return False

        pairs = [
            p for p in (data.get("pairs") or [])
            if p.get("chainId") == "solana"
            and (
                p.get("quoteToken", {}).get("address") == USDC_MINT
                or p.get("baseToken",  {}).get("address") == USDC_MINT
            )
            and float((p.get("liquidity") or {}).get("usd") or 0) > 0
        ]
        if not pairs:
            print(f"[PoolWatcher] No Solana/USDC pair for {mint[:8]}")
            return False

        # Highest-liquidity pair wins (DexScreener ordering is not guaranteed)
        best   = max(pairs, key=lambda p: float((p.get("liquidity") or {}).get("usd") or 0))
        liq    = float((best.get("liquidity") or {}).get("usd") or 0)
        dex_id = best.get("dexId", "").lower()
        labels = best.get("labels", [])

        if "orca" in dex_id:
            self.amm_type = "orca_clmm"
        elif "raydium" in dex_id and ("clmm" in dex_id or "CLMM" in labels or "V3" in labels):
            self.amm_type = "raydium_clmm"
        elif "raydium" in dex_id:
            self.amm_type = "raydium_v4"
        else:
            print(f"[PoolWatcher] Unsupported DEX '{dex_id}' for {mint[:8]}")
            return False

        self.active_pool = best.get("pairAddress", "")
        is_base          = best.get("baseToken",  {}).get("address") == mint
        usdc_decimals    = 6
        token_decimals   = decimals   # passed from position — no heuristics

        # decimal_adj converts raw-unit price ratio to full-token USD price
        if is_base:
            # token is base (A), USDC is quote (B): raw_price = raw_B / raw_A
            # price_usd = raw_price * 10^(dec_A − dec_B)
            self.orientation = {
                "invert":      False,
                "decimal_adj": 10 ** (token_decimals - usdc_decimals),
            }
        else:
            # token is quote (B), USDC is base (A): raw_price = raw_B / raw_A = raw_token / raw_USDC
            # price_usd = (1 / raw_price) * 10^(dec_B − dec_A)
            self.orientation = {
                "invert":      True,
                "decimal_adj": 10 ** (token_decimals - usdc_decimals),
            }

        print(
            f"[PoolWatcher] {mint[:8]} → {self.amm_type} {self.active_pool[:12]}... "
            f"(${liq:,.0f} liq, invert={self.orientation['invert']})"
        )
        return True

    # ── Raydium AMM v4 vault resolution ───────────────────────────────────────

    async def _fetch_amm_vaults(self, pool_address: str) -> Tuple[Optional[str], Optional[str]]:
        payload = {
            "jsonrpc": "2.0", "id": 1,
            "method": "getAccountInfo",
            "params": [pool_address, {"encoding": "base64"}],
        }
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    self.rpc_http_url, json=payload,
                    timeout=aiohttp.ClientTimeout(total=10)
                ) as resp:
                    data = await resp.json()
            raw = base64.b64decode(data["result"]["value"]["data"][0])
        except Exception as exc:
            print(f"[PoolWatcher] AMM v4 getAccountInfo error: {exc}")
            return None, None

        if len(raw) < RAMM_PC_MINT + 32:
            print(f"[PoolWatcher] AMM v4 account too short ({len(raw)} bytes)")
            return None, None

        coin_vault = base58.b58encode(raw[RAMM_COIN_VAULT: RAMM_COIN_VAULT + 32]).decode()
        pc_vault   = base58.b58encode(raw[RAMM_PC_VAULT:   RAMM_PC_VAULT   + 32]).decode()
        coin_mint  = base58.b58encode(raw[RAMM_COIN_MINT:  RAMM_COIN_MINT  + 32]).decode()

        # Normalise: vault_a = token side, vault_b = USDC side
        if coin_mint == USDC_MINT:
            coin_vault, pc_vault = pc_vault, coin_vault

        return coin_vault, pc_vault

    # ── Subscribe loop ─────────────────────────────────────────────────────────

    async def _subscribe_loop(self) -> None:
        while self.running:
            try:
                async with websockets.connect(
                    self.rpc_ws_url, ping_interval=20, ping_timeout=20
                ) as ws:
                    self._ws = ws
                    await self._send_subscriptions(ws)
                    print(
                        f"[PoolWatcher] {self.active_mint[:8] if self.active_mint else '?'} "
                        f"accountSubscribe live ({self.amm_type})"
                    )

                    while self.running:
                        message = await ws.recv()
                        data    = json.loads(message)

                        # Capture server subscription IDs from ack messages
                        if "id" in data and isinstance(data.get("result"), int):
                            self._sub_ids[data["id"]] = data["result"]
                            continue

                        if data.get("method") == "accountNotification":
                            sub_id   = data["params"]["subscription"]
                            acct_val = data["params"]["result"]["value"]
                            raw      = base64.b64decode(acct_val["data"][0])
                            req_id   = next(
                                (k for k, v in self._sub_ids.items() if v == sub_id), 1
                            )
                            price = self._parse_price(raw, req_id)
                            if price > 0:
                                self._filter_and_signal(price)

            except asyncio.CancelledError:
                return
            except Exception as exc:
                if self.running:
                    print(f"[PoolWatcher] Stream dropped: {exc}. Reconnecting in 5s...")
                    await asyncio.sleep(5)

        self._ws = None

    async def _send_subscriptions(self, ws: websockets.WebSocketClientProtocol) -> None:
        if self.amm_type == "raydium_v4":
            for req_id, addr in [(1, self.vault_a), (2, self.vault_b)]:
                await ws.send(json.dumps({
                    "jsonrpc": "2.0", "id": req_id,
                    "method": "accountSubscribe",
                    "params": [addr, {"encoding": "base64", "commitment": "processed"}],
                }))
        else:
            await ws.send(json.dumps({
                "jsonrpc": "2.0", "id": 1,
                "method": "accountSubscribe",
                "params": [self.active_pool, {"encoding": "base64", "commitment": "processed"}],
            }))

    # ── Price parsers ──────────────────────────────────────────────────────────

    def _parse_price(self, raw: bytes, req_id: int) -> float:
        if self.amm_type in {"orca_clmm", "raydium_clmm"}:
            return self._sqrt_price(raw)
        if self.amm_type == "raydium_v4":
            return self._amm_vault_price(raw, req_id)
        return 0.0

    def _sqrt_price(self, raw: bytes) -> float:
        """
        Parse sqrtPriceX64 (u128) from CLMM pool state.

        Unpack two consecutive u64 little-endian words and combine into u128:
          u128 = lo + (hi << 64)

        Then:  price = (u128 / 2^64)^2  × decimal_adj
        """
        offset = ORC_SQRT if self.amm_type == "orca_clmm" else RCLMM_SQRT
        if len(raw) < offset + 16:
            return 0.0
        try:
            lo, hi       = struct.unpack_from("<QQ", raw, offset)
            sqrt_x64     = lo + (hi << 64)
            if sqrt_x64 == 0:
                return 0.0
            price_ratio  = (sqrt_x64 / (2 ** 64)) ** 2
            if self.orientation["invert"]:
                price_ratio = 1.0 / price_ratio if price_ratio > 0 else 0.0
            return price_ratio * self.orientation["decimal_adj"]
        except Exception:
            return 0.0

    def _amm_vault_price(self, raw: bytes, req_id: int) -> float:
        """
        Parse SPL token vault balance (u64 at byte 64) and update reserve state.

        req_id 1 → coin vault (our token)
        req_id 2 → USDC vault
        """
        if len(raw) < SPL_AMOUNT + 8:
            return 0.0
        amount = struct.unpack_from("<Q", raw, SPL_AMOUNT)[0]
        if req_id == 1:
            self.vault_a_bal = amount
        elif req_id == 2:
            self.vault_b_bal = amount

        if self.vault_a_bal == 0 or self.vault_b_bal == 0:
            return 0.0

        # vault_a = token, vault_b = USDC (normalised in _fetch_amm_vaults)
        raw_price = self.vault_b_bal / self.vault_a_bal
        return raw_price * self.orientation["decimal_adj"]

    # ── Threshold filter ───────────────────────────────────────────────────────

    def _filter_and_signal(self, price: float) -> None:
        """Wake the main loop only on first tick or moves ≥ threshold."""
        latest_pool_state["price"]     = price
        latest_pool_state["timestamp"] = time.monotonic()
        latest_pool_state["mint"]      = self.active_mint

        if self.last_signaled_price == 0.0:
            self.last_signaled_price = price
            signal_price_update(self.active_mint, price)
            return

        pct_change = abs(price - self.last_signaled_price) / self.last_signaled_price
        if pct_change >= PRICE_WAKE_THRESHOLD:
            self.last_signaled_price = price
            signal_price_update(self.active_mint, price)


# ── Module-level lifecycle (called by bot.py) ─────────────────────────────────

def _build_urls() -> Tuple[Optional[str], str]:
    # Prefer explicit RPC_HTTP_URL / RPC_WS_URL (e.g. Alchemy) over SOLANA_RPC_URL
    rpc_http = os.getenv("RPC_HTTP_URL", "") or os.getenv("SOLANA_RPC_URL", "")
    explicit_ws = os.getenv("RPC_WS_URL", "").strip()
    if explicit_ws:
        return explicit_ws, rpc_http
    # Legacy: derive Helius WS URL from SOLANA_RPC_URL api-key query param
    key = rpc_http.split("api-key=")[-1].split("&")[0].strip() if "api-key=" in rpc_http else ""
    if not key:
        key = os.getenv("HELIUS_API_KEY", "").strip()
    ws_url = f"wss://mainnet.helius-rpc.com/?api-key={key}" if key else None
    return ws_url, rpc_http


async def subscribe_position_pool(mint: str, decimals: int, symbol: str) -> None:
    """Discover pool + open accountSubscribe. Called after position is confirmed open."""
    global _watcher
    clear_position_pool()

    ws_url, http_url = _build_urls()
    if not ws_url:
        print("[PoolWatcher] No Helius API key — pool feed disabled.")
        return

    _watcher = PoolWatcher(ws_url, http_url)
    await _watcher.start(mint, decimals)


async def clear_position_pool() -> None:
    """Await full unsubscribe + state reset. Must be awaited from try_exit."""
    global _watcher
    if _watcher is not None:
        await _watcher.stop()   # blocks until accountUnsubscribe sent + task cancelled
        _watcher = None
    latest_pool_state["price"]     = None
    latest_pool_state["timestamp"] = 0.0
    latest_pool_state["mint"]      = None
