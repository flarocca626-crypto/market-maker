import asyncio
import base64
import json
import os
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import httpx
from dotenv import load_dotenv
from solders.keypair import Keypair
from solders.pubkey import Pubkey
from solders.transaction import VersionedTransaction
from solana.rpc.async_api import AsyncClient
from solana.rpc.commitment import Confirmed
from solana.rpc.models import TokenAccountOpts

from catalysts import entry_allowed, exit_reason, summarize_active
from trade_guard import (
    entry_allowed as guard_allows_entry,
    record_entry as guard_record_entry,
    record_exit as guard_record_exit,
    status_line as guard_status_line,
)
from flow_listener import (
    clear_flow_wake,
    consume_swarm_buy_signal,
    consume_signals_for_mint,
    flow_event,
    price_update_event,
    refresh_flow_watchlist,
    set_flow_position_mint,
    start_flow_listener,
    wait_flow_wake,
)
from pool_watcher import (
    clear_position_pool,
    get_pool_price,
    latest_pool_state,
    subscribe_position_pool,
)
from helius_flow import (
    SWARM_OTHER_WALLETS,
    SWARM_WINDOW_SEC,
    WHALE_BUY_MIN_USD,
    WHALE_EXIT_MODE,
    WHALE_INSTANT_EXIT_USD,
    WHALE_SELL_MIN_USD,
    WHALE_TIGHTEN_TRAIL_PCT,
    update_price_cache,
)
from scanner import (
    CATALYST_MIN_MOMENTUM_H1_PCT,
    ENTRY_MINTS,
    MIN_MOMENTUM_H1_PCT,
    PINNED_MINTS,
    PINNED_ONLY_ENTRIES,
    WATCH_ONLY_MINTS,
    VolumeLeader,
    fetch_token_leader,
    scan_watchlist,
)

USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDC_DECIMALS = 6

SECRETS_PATH = Path(os.getenv("SECRETS_PATH", "C:/secrets/sol_bot.env"))
if SECRETS_PATH.is_file():
    load_dotenv(SECRETS_PATH)
load_dotenv()

RPC_URL = os.getenv("SOLANA_RPC_URL")
PRIVATE_KEY = os.getenv("SOLANA_PRIVATE_KEY")
if not RPC_URL or not PRIVATE_KEY:
    raise ValueError("Missing SOLANA_RPC_URL or SOLANA_PRIVATE_KEY")

keypair = Keypair.from_base58_string(PRIVATE_KEY)
os.environ.setdefault("BOT_WALLET", str(keypair.pubkey()))
DATA_DIR = Path(os.getenv("BOT_DATA_DIR", "/app/data"))
POSITION_FILE = DATA_DIR / "position.json"

JUPITER_QUOTE_URL = os.getenv(
    "JUPITER_QUOTE_URL", "https://lite-api.jup.ag/swap/v1/quote"
)
JUPITER_SWAP_URL = os.getenv(
    "JUPITER_SWAP_URL", "https://lite-api.jup.ag/swap/v1/swap"
)

SLIPPAGE_BPS = int(os.getenv("SLIPPAGE_BPS", "150"))
TRADE_SIZE_USD = float(os.getenv("TRADE_SIZE_USD", "25"))
RESERVE_USDC = float(os.getenv("RESERVE_USDC", "20"))
MIN_GAS_LAMPORTS = int(os.getenv("MIN_BALANCE_LAMPORTS", "5000000"))
TAKE_PROFIT_PCT = float(os.getenv("TAKE_PROFIT_PCT", "22"))
STOP_LOSS_PCT = float(os.getenv("STOP_LOSS_PCT", "8"))
TRAIL_ACTIVATION_PCT = float(os.getenv("TRAIL_ACTIVATION_PCT", "10"))
TRAIL_STOP_PCT = float(os.getenv("TRAIL_STOP_PCT", "4"))
TIME_TIGHTEN_MINUTES = int(os.getenv("TIME_TIGHTEN_MINUTES", "90"))
TIME_TIGHTEN_TRAIL_PCT = float(os.getenv("TIME_TIGHTEN_TRAIL_PCT", "3"))
MOMENTUM_FADE_MIN_PROFIT_PCT = float(os.getenv("MOMENTUM_FADE_MIN_PROFIT_PCT", "2"))
MAX_HOLD_MINUTES = int(os.getenv("MAX_HOLD_MINUTES", "180"))
SCAN_INTERVAL_SEC = int(os.getenv("SCAN_INTERVAL_SEC", "180"))
POSITION_POLL_SEC = int(os.getenv("POSITION_POLL_SEC", "30"))
REACTIVE_MODE = os.getenv("REACTIVE_MODE", "true").lower() in {"1", "true", "yes"}
REACTIVE_WAIT_SEC = float(os.getenv("REACTIVE_WAIT_SEC", "12"))
WATCHLIST_REFRESH_SEC = float(os.getenv("WATCHLIST_REFRESH_SEC", "120"))
POSITION_HEARTBEAT_SEC = float(os.getenv("POSITION_HEARTBEAT_SEC", "2"))
EXIT_PRIORITY_FEE_LAMPORTS = int(os.getenv("EXIT_PRIORITY_FEE_LAMPORTS", "250000"))
SWAP_MAX_RETRIES = int(os.getenv("SWAP_MAX_RETRIES", "3"))
MAX_PRICE_IMPACT_PCT = float(os.getenv("MAX_PRICE_IMPACT_PCT", "2.0"))
HELIUS_FLOW_ENABLED = os.getenv("HELIUS_FLOW_ENABLED", "true").lower() in {"1", "true", "yes"}
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"


@dataclass
class OpenPosition:
    mint: str
    symbol: str
    entry_price_usd: float
    amount_raw: int
    decimals: int
    opened_at: str
    entry_signature: str
    hwm: float = 0.0
    trailing_active: bool = False
    whale_tightened: bool = False


def load_position() -> OpenPosition | None:
    if not POSITION_FILE.exists():
        return None
    data = json.loads(POSITION_FILE.read_text(encoding="utf-8"))
    data.setdefault("hwm", data.get("entry_price_usd", 0))
    data.setdefault("trailing_active", False)
    data.setdefault("whale_tightened", False)
    return OpenPosition(**data)


def save_position(position: OpenPosition | None) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if position is None:
        if POSITION_FILE.exists():
            POSITION_FILE.unlink()
        return
    POSITION_FILE.write_text(json.dumps(asdict(position), indent=2), encoding="utf-8")


async def get_mint_decimals(client: AsyncClient, mint: str) -> int:
    resp = await client.get_account_info_json_parsed(Pubkey.from_string(mint))
    if not resp.value:
        raise ValueError(f"Missing mint account for {mint}")
    return int(resp.value.data.parsed["info"]["decimals"])


async def get_usdc_balance_raw(client: AsyncClient) -> int:
    total = await get_token_balance_raw(client, USDC_MINT)
    return total or 0


async def get_token_balance_raw(client: AsyncClient, mint: str) -> int | None:
    try:
        total = 0
        seen_accounts: set[str] = set()
        for program_id in (TOKEN_PROGRAM, TOKEN_2022_PROGRAM):
            opts = TokenAccountOpts(
                mint=Pubkey.from_string(mint),
                program_id=Pubkey.from_string(program_id),
            )
            res = await client.get_token_accounts_by_owner(keypair.pubkey(), opts)
            for account in res.value or []:
                acct_key = str(account.pubkey)
                if acct_key in seen_accounts:
                    continue
                seen_accounts.add(acct_key)
                bal = await client.get_token_account_balance(account.pubkey)
                total += int(bal.value.amount)
        return total
    except Exception as exc:
        print(f"⚠️ Balance read failed for {mint}: {exc}")
        return None


async def wait_for_token_balance(client: AsyncClient, mint: str, retries: int = 8) -> int:
    for _ in range(retries):
        balance = await get_token_balance_raw(client, mint)
        if balance and balance > 0:
            return balance
        await asyncio.sleep(2)
    return 0


async def fetch_quote(
    http: httpx.AsyncClient,
    input_mint: str,
    output_mint: str,
    amount_raw: int,
    *,
    max_impact: float | None = None,
) -> dict | None:
    params = {
        "inputMint": input_mint,
        "outputMint": output_mint,
        "amount": str(amount_raw),
        "slippageBps": str(SLIPPAGE_BPS),
    }
    response = await http.get(JUPITER_QUOTE_URL, params=params)
    try:
        quote = response.json()
    except Exception:
        print(f"❌ Quote empty/invalid response ({response.status_code})")
        return None
    if response.status_code != 200 or "error" in quote or not quote.get("outAmount"):
        print(f"❌ Quote failed: {quote.get('error', response.status_code)}")
        return None

    impact_limit = MAX_PRICE_IMPACT_PCT if max_impact is None else max_impact
    impact = abs(float(quote.get("priceImpactPct") or 0))
    if impact > impact_limit:
        print(f"⏭️ Skip route: impact {impact:.2f}% > {impact_limit:.2f}%")
        return None
    return quote


async def build_swap(
    http: httpx.AsyncClient,
    quote: dict,
    *,
    priority_lamports: int | str | None = None,
) -> dict | None:
    payload = {
        "quoteResponse": quote,
        "userPublicKey": str(keypair.pubkey()),
        "wrapAndUnwrapSol": True,
        "dynamicComputeUnitLimit": True,
        "prioritizationFeeLamports": priority_lamports if priority_lamports is not None else "auto",
    }
    response = await http.post(JUPITER_SWAP_URL, json=payload)
    try:
        swap = response.json()
    except Exception:
        print(f"❌ Swap build empty/invalid response ({response.status_code})")
        return None
    if response.status_code != 200 or "swapTransaction" not in swap:
        print(f"❌ Swap build failed: {swap.get('error', response.status_code)}")
        return None
    return swap


async def confirm_signature(client: AsyncClient, signature) -> bool:
    try:
        await client.confirm_transaction(signature, commitment=Confirmed, sleep_seconds=1)
        status = await client.get_signature_statuses([signature])
        value = status.value[0] if status.value else None
        return value is not None and value.err is None
    except Exception as exc:
        print(f"⚠️ Confirmation error: {exc}")
        return False


async def execute_swap(
    client: AsyncClient,
    input_mint: str,
    output_mint: str,
    amount_raw: int,
    *,
    urgent: bool = False,
) -> str | None:
    from jito_executor import JITO_ENABLED, send_bundle
    priority = EXIT_PRIORITY_FEE_LAMPORTS if urgent else None
    for attempt in range(1, SWAP_MAX_RETRIES + 1):
        try:
            async with httpx.AsyncClient(timeout=30.0) as http:
                quote = await fetch_quote(http, input_mint, output_mint, amount_raw)
                if not quote:
                    return None
                swap = await build_swap(http, quote, priority_lamports=priority)
                if not swap:
                    continue

            unsigned = VersionedTransaction.from_bytes(base64.b64decode(swap["swapTransaction"]))
            signed = VersionedTransaction(unsigned.message, [keypair])
            signed_bytes = bytes(signed)

            if JITO_ENABLED:
                # Urgent exits (whale sell / stop loss) get a 3× tip to win the slot auction
                jito_tip = int(os.getenv("JITO_TIP_LAMPORTS", "1000000"))
                if urgent:
                    jito_tip = jito_tip * 3
                bundle_id = await send_bundle(signed_bytes, keypair, tip_lamports=jito_tip)
                if bundle_id:
                    # Give the bundle time to land then confirm the swap tx
                    await asyncio.sleep(3)
                    signature = signed.signatures[0]
                    print(f"🧾 Jito signature: {signature}")
                    if await confirm_signature(client, signature):
                        return str(signature)
                    # Jito missed the slot — blockhash is now stale; rebuild on next attempt
                    print(f"⚠️ Jito bundle not confirmed — rebuilding tx for retry")
                    continue
                # Jito submission failed (network error) — fall through to RPC immediately
                # while the blockhash is still fresh

            # Standard RPC path (fallback when Jito disabled or submission failed)
            tx_resp = await client.send_raw_transaction(signed_bytes)
            signature = tx_resp.value
            print(f"🧾 Signature: {signature}")
            if await confirm_signature(client, signature):
                return str(signature)
        except Exception as exc:
            print(f"⚠️ Swap attempt {attempt} failed: {str(exc)[:200]}")
            await asyncio.sleep(1.5)
    return None


async def estimate_token_price_usd(http: httpx.AsyncClient, mint: str, decimals: int) -> float | None:
    probe = 10 ** decimals
    quote = await fetch_quote(http, mint, USDC_MINT, probe, max_impact=5.0)
    if not quote:
        return None
    usdc_out = int(quote["outAmount"]) / (10 ** USDC_DECIMALS)
    return usdc_out


async def try_enter(
    client: AsyncClient,
    leader: VolumeLeader,
    *,
    flow_reason: str | None = None,
) -> None:
    allowed, catalyst_note = entry_allowed(leader.symbol)
    if not allowed:
        print(f"⏭️ Skip {leader.symbol}: blocked by catalyst ({catalyst_note}).")
        return

    guard_ok, guard_reason = guard_allows_entry()
    if not guard_ok:
        print(f"⏭️ Skip entry: {guard_reason}.")
        return

    usdc_raw = await get_usdc_balance_raw(client)
    usdc_balance = usdc_raw / (10 ** USDC_DECIMALS)
    spendable = usdc_balance - RESERVE_USDC
    if spendable < TRADE_SIZE_USD:
        print(f"🛑 Not enough deployable USDC ({usdc_balance:.2f}, reserve {RESERVE_USDC:.2f}).")
        return

    trade_usd = min(TRADE_SIZE_USD, spendable)
    amount_raw = int(trade_usd * (10 ** USDC_DECIMALS))

    async with httpx.AsyncClient(timeout=20.0) as http:
        decimals_probe = 9 if leader.symbol in {"JUP", "JTO", "PYTH", "RENDER", "PUMP", "HYPE"} else 6
        try:
            decimals_probe = await get_mint_decimals(client, leader.mint)
        except Exception:
            pass
        jupiter_price = await estimate_token_price_usd(http, leader.mint, decimals_probe)
    if jupiter_price and leader.price_usd > 0:
        ratio = max(jupiter_price, leader.price_usd) / min(jupiter_price, leader.price_usd)
        if ratio > 2.5:
            print(
                f"⏭️ Skip {leader.symbol}: scanner price ${leader.price_usd:.6f} "
                f"vs Jupiter ${jupiter_price:.6f} — bad pool data"
            )
            return
        leader.price_usd = jupiter_price

    print(
        f"\n🎯 ENTRY {leader.symbol} | vol24h ${leader.volume_usd_24h:,.0f} | "
        f"h1 {leader.change_h1_pct:+.1f}% | size ${trade_usd:.2f}"
        + (f" | {flow_reason}" if flow_reason else "")
        + (f" | catalyst: {catalyst_note}" if catalyst_note and not flow_reason else "")
    )

    signature = await execute_swap(client, USDC_MINT, leader.mint, amount_raw)
    if not signature:
        return

    decimals = await get_mint_decimals(client, leader.mint)
    token_raw = await wait_for_token_balance(client, leader.mint)
    if not token_raw:
        print("⚠️ Buy confirmed but token balance not visible yet.")
        return

    async with httpx.AsyncClient(timeout=20.0) as http:
        entry_price = await estimate_token_price_usd(http, leader.mint, decimals)
    if not entry_price:
        entry_price = leader.price_usd

    position = OpenPosition(
        mint=leader.mint,
        symbol=leader.symbol,
        entry_price_usd=entry_price,
        amount_raw=token_raw,
        decimals=decimals,
        opened_at=datetime.now(timezone.utc).isoformat(),
        entry_signature=signature,
        hwm=entry_price,
        trailing_active=False,
        whale_tightened=False,
    )
    save_position(position)
    guard_record_entry()
    from trade_logger import print_summary
    await refresh_flow_watchlist(position.mint)
    asyncio.create_task(subscribe_position_pool(leader.mint, decimals, leader.symbol))
    print(f"✅ Opened {leader.symbol} @ ~${entry_price:.8f} | pool feed starting...")
    print_summary()


async def try_exit(client: AsyncClient, position: OpenPosition, reason: str) -> None:
    token_raw = await get_token_balance_raw(client, position.mint)
    if not token_raw or token_raw <= 0:
        print(f"⚠️ No {position.symbol} left to sell. Clearing position.")
        save_position(None)
        guard_record_exit()
        await clear_position_pool()
        await refresh_flow_watchlist(None)
        return

    print(f"\n🚪 EXIT {position.symbol} | reason: {reason} | size {token_raw / (10 ** position.decimals):.4f}")
    signature = await execute_swap(client, position.mint, USDC_MINT, token_raw, urgent=True)
    if signature:
        save_position(None)
        guard_record_exit()
        await clear_position_pool()
        await refresh_flow_watchlist(None)
        print(f"✅ Closed {position.symbol}.")
        # Log the completed trade
        try:
            from trade_logger import log_trade, print_summary
            async with httpx.AsyncClient(timeout=15.0) as http:
                exit_price = await estimate_token_price_usd(http, position.mint, position.decimals)
            exit_price = exit_price or position.entry_price_usd
            trade_usd = (position.amount_raw / (10 ** position.decimals)) * position.entry_price_usd
            log_trade(
                symbol=position.symbol,
                mint=position.mint,
                opened_at=position.opened_at,
                entry_price=position.entry_price_usd,
                exit_price=exit_price,
                trade_usd=trade_usd,
                exit_reason=reason,
                entry_sig=position.entry_signature,
                exit_sig=signature,
            )
            print_summary()
        except Exception as _log_err:
            print(f"⚠️ Trade log error: {_log_err}")


def pick_entry_with_catalysts(candidates: list[VolumeLeader]) -> VolumeLeader | None:
    from catalysts import catalyst_bias_for_symbol

    pool = [c for c in candidates if c.pinned] if PINNED_ONLY_ENTRIES else candidates
    if not pool:
        return None

    eligible: list[VolumeLeader] = []
    for candidate in pool:
        threshold = (
            CATALYST_MIN_MOMENTUM_H1_PCT
            if catalyst_bias_for_symbol(candidate.symbol) == "long"
            else MIN_MOMENTUM_H1_PCT
        )
        if candidate.change_h1_pct >= threshold:
            eligible.append(candidate)

    if not eligible:
        return None
    return max(eligible, key=lambda c: c.score)


def _trail_stop_pct(hold_minutes: float, position: OpenPosition) -> float:
    if position.whale_tightened:
        return WHALE_TIGHTEN_TRAIL_PCT
    if hold_minutes >= TIME_TIGHTEN_MINUTES:
        return TIME_TIGHTEN_TRAIL_PCT
    return TRAIL_STOP_PCT


def _handle_whale_signals(position: OpenPosition) -> str | None:
    signals = consume_signals_for_mint(position.mint)
    if not signals:
        return None
    biggest = max(signals, key=lambda s: s.usd_estimate)

    if biggest.usd_estimate >= WHALE_INSTANT_EXIT_USD:
        return (
            f"whale dump ~${biggest.usd_estimate:,.0f} on {biggest.symbol} "
            f"(≥${WHALE_INSTANT_EXIT_USD:,.0f} instant exit)"
        )

    if WHALE_EXIT_MODE == "tighten":
        if position.whale_tightened:
            return (
                f"whale follow-through ~${biggest.usd_estimate:,.0f} on {biggest.symbol} "
                f"({biggest.source})"
            )
        position.whale_tightened = True
        position.trailing_active = True
        print(
            f"🐋 Whale pressure on {position.symbol} ~${biggest.usd_estimate:,.0f} "
            f"(${WHALE_SELL_MIN_USD:,.0f}–${WHALE_INSTANT_EXIT_USD:,.0f}) "
            f"— trail tightened to {WHALE_TIGHTEN_TRAIL_PCT}%"
        )
        return None
    return (
        f"whale sell ~${biggest.usd_estimate:,.0f} on {biggest.symbol} "
        f"({biggest.source})"
    )


async def manage_open_position(client: AsyncClient, position: OpenPosition) -> None:
    whale_reason = _handle_whale_signals(position)
    if whale_reason:
        await try_exit(client, position, whale_reason)
        return

    opened = datetime.fromisoformat(position.opened_at)
    hold_minutes = (datetime.now(timezone.utc) - opened).total_seconds() / 60

    catalyst_exit = exit_reason(position.symbol)
    if catalyst_exit:
        await try_exit(client, position, catalyst_exit)
        return

    # Primary: real-time pool price — sub-millisecond dict read.
    # Stale guard: if the pool feed dropped and the last tick is older than
    # 3× the heartbeat, fall through to Jupiter to avoid acting on a ghost price.
    _pool_state = latest_pool_state
    _pool_age = time.monotonic() - (_pool_state["timestamp"] or 0.0)
    _stale_limit = POSITION_HEARTBEAT_SEC * 3

    if _pool_state["price"] is not None and _pool_age < _stale_limit:
        current_price: float | None = _pool_state["price"]
        price_source = f"pool ({_pool_age * 1000:.0f}ms)"
    else:
        # Fallback: Jupiter quote (pool not yet subscribed, or RPC gap)
        async with httpx.AsyncClient(timeout=20.0) as http:
            current_price = await estimate_token_price_usd(http, position.mint, position.decimals)
        price_source = "jupiter (pool stale)" if _pool_state["price"] is not None else "jupiter"

    # Momentum-fade check still uses DexScreener (latency-insensitive — only triggers at +2%)
    leader: object | None = None
    if current_price is not None:
        try:
            leader = await fetch_token_leader(position.mint)
        except Exception:
            pass

    if current_price:
        update_price_cache(position.mint, current_price)

    if not current_price or position.entry_price_usd <= 0:
        print(f"⚠️ Could not price {position.symbol}; will retry.")
        return

    if current_price > position.hwm:
        position.hwm = current_price

    pnl_pct = ((current_price / position.entry_price_usd) - 1) * 100

    if not position.trailing_active and pnl_pct >= TRAIL_ACTIVATION_PCT:
        position.trailing_active = True
        print(f"🔒 {position.symbol} trailing armed at +{pnl_pct:.1f}% (HWM ${position.hwm:.8f})")

    trail_pct = _trail_stop_pct(hold_minutes, position)
    trail_line = ""
    if position.trailing_active:
        stop_price = position.hwm * (1 - trail_pct / 100)
        trail_line = f" | trail stop ${stop_price:.8f} ({trail_pct:.1f}%)"

    print(
        f"📊 {position.symbol} PnL {pnl_pct:+.2f}% | "
        f"entry ${position.entry_price_usd:.8f} | now ${current_price:.8f} [{price_source}] | "
        f"hold {hold_minutes:.0f}m{trail_line}"
    )

    save_position(position)

    if position.trailing_active:
        stop_price = position.hwm * (1 - trail_pct / 100)
        if current_price <= stop_price:
            await try_exit(client, position, f"trailing stop {pnl_pct:.1f}%")
            return

    if (
        leader
        and pnl_pct >= MOMENTUM_FADE_MIN_PROFIT_PCT
        and leader.change_h1_pct < 0
    ):
        await try_exit(
            client,
            position,
            f"momentum fade h1 {leader.change_h1_pct:+.1f}% at +{pnl_pct:.1f}%",
        )
        return

    if pnl_pct >= TAKE_PROFIT_PCT:
        await try_exit(client, position, f"take profit {pnl_pct:.1f}%")
    elif pnl_pct <= -STOP_LOSS_PCT:
        await try_exit(client, position, f"stop loss {pnl_pct:.1f}%")
    elif hold_minutes >= MAX_HOLD_MINUTES:
        await try_exit(client, position, f"max hold {hold_minutes:.0f}m")


async def main_loop() -> None:
    from jito_executor import JITO_ENABLED, refresh_tip_accounts
    if JITO_ENABLED:
        await refresh_tip_accounts()

    mode_label = "reactive flow trader" if REACTIVE_MODE else "pinned scanner"
    print(f"🚀 {mode_label} — whale flow drives entries/exits")
    print(f"👛 Wallet: {keypair.pubkey()}")
    print(
        f"⚙️ Trade ${TRADE_SIZE_USD} | risk -{STOP_LOSS_PCT}% | "
        f"trail activates +{TRAIL_ACTIVATION_PCT}% / {TRAIL_STOP_PCT}% stop | hard exit +{TAKE_PROFIT_PCT}%"
    )
    if REACTIVE_MODE:
        print(
            f"⚡ Reactive: swarm buy (≥${WHALE_BUY_MIN_USD:,.0f} + {SWARM_OTHER_WALLETS} others / "
            f"{SWARM_WINDOW_SEC:.0f}s) → enter | "
            f"sell ${WHALE_SELL_MIN_USD:,.0f}–${WHALE_INSTANT_EXIT_USD:,.0f} tighten | "
            f"≥${WHALE_INSTANT_EXIT_USD:,.0f} instant exit | "
            f"event-driven (heartbeat {POSITION_HEARTBEAT_SEC}s)"
        )
    if PINNED_ONLY_ENTRIES:
        print("🎯 Universe: pinned tokens only")
    if HELIUS_FLOW_ENABLED:
        whale_note = " tiered whale exits" if WHALE_EXIT_MODE == "tighten" else ""
        print(f"🐋 Helius logsSubscribe (free){whale_note}")
    print(f"🛡️ {guard_status_line()}")
    if PINNED_MINTS:
        print(f"📌 Watchlist: {len(ENTRY_MINTS)} tokens — all entry-eligible")
    active_catalysts = summarize_active()
    if active_catalysts:
        print("📰 Active catalysts:")
        for note in active_catalysts:
            print(f"   • {note}")

    if HELIUS_FLOW_ENABLED:
        for mint in PINNED_MINTS:
            leader = await fetch_token_leader(mint)
            if leader and leader.price_usd > 0:
                update_price_cache(mint, leader.price_usd)
        if not PINNED_ONLY_ENTRIES:
            try:
                leaders = await scan_watchlist()
                survivors = [ldr for ldr in leaders if ldr.survivor and ldr.mint not in PINNED_MINTS]
                volume = [ldr for ldr in leaders if not ldr.survivor and ldr.mint not in PINNED_MINTS]
                if survivors:
                    syms = ", ".join(ldr.symbol for ldr in survivors[:8])
                    print(f"🔭 Survivor watch: {len(survivors)} outliers ({syms})")
                if volume:
                    syms = ", ".join(ldr.symbol for ldr in volume[:6])
                    print(f"📡 Volume watch: {len(volume)} ({syms})")
                print(f"👀 Flow listening on {len(ENTRY_MINTS)} mints total")
            except Exception as _wl_err:
                print(f"⚠️ Startup watchlist scan: {_wl_err}")
        asyncio.create_task(start_flow_listener())

    last_watch_log = 0.0
    _last_watchlist_refresh = 0.0
    _start_time = time.monotonic()

    async with AsyncClient(RPC_URL) as client:
        while True:
            sol_balance = (await client.get_balance(keypair.pubkey())).value
            if sol_balance < MIN_GAS_LAMPORTS:
                print("🛑 SOL gas low. Pausing...")
                await asyncio.sleep(60)
                continue

            position = load_position()
            set_flow_position_mint(position.mint if position else None)

            # ── IN POSITION ───────────────────────────────────────────────────
            if position:
                # Race whale flow vs pool price vs heartbeat timeout.
                # Cancel the two losers to prevent task accumulation.
                flow_task    = asyncio.create_task(flow_event.wait())
                price_task   = asyncio.create_task(price_update_event.wait())
                timeout_task = asyncio.create_task(asyncio.sleep(POSITION_HEARTBEAT_SEC))

                done, pending = await asyncio.wait(
                    {flow_task, price_task, timeout_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for t in pending:
                    t.cancel()
                    try:
                        await t
                    except asyncio.CancelledError:
                        pass

                if flow_task in done:
                    flow_event.clear()
                if price_task in done:
                    price_update_event.clear()

                wake_label = (
                    "flow" if flow_task in done
                    else "pool-price" if price_task in done
                    else "heartbeat"
                )
                if wake_label != "heartbeat":
                    print(f"⚡ {wake_label} wake → checking {position.symbol}")

                try:
                    await manage_open_position(client, position)
                except Exception as _pos_err:
                    import traceback
                    print(f"⚠️ manage_open_position error: {_pos_err}")
                    traceback.print_exc()
                continue

            # ── IDLE (flat) ───────────────────────────────────────────────────
            if REACTIVE_MODE:
                # Wait for whale flow; also drain any stale price events
                price_update_event.clear()
                buy = consume_swarm_buy_signal(ENTRY_MINTS)
                if buy:
                    leader = await fetch_token_leader(buy.mint)
                    if not leader:
                        # Fallback: build a minimal VolumeLeader from the signal so
                        # try_enter can proceed. Jupiter will validate the live price.
                        est_price = (buy.usd_estimate / buy.token_amount) if buy.token_amount > 0 else 0
                        leader = VolumeLeader(
                            mint=buy.mint,
                            symbol=buy.symbol,
                            volume_usd_24h=buy.usd_estimate,
                            liquidity_usd=0,
                            price_usd=est_price,
                            change_h1_pct=0,
                            change_h24_pct=0,
                            pool_age_hours=999,
                            score=0,
                            pinned=buy.mint in ENTRY_MINTS,
                        )
                        print(f"⚡ fetch_token_leader failed for {buy.symbol} — proceeding with signal estimate")
                    reason = f"swarm buy ~${buy.usd_estimate:,.0f} ({buy.source})"
                    try:
                        await try_enter(client, leader, flow_reason=reason)
                    except Exception as _entry_err:
                        import traceback
                        print(f"⚠️ try_enter error ({buy.symbol}): {_entry_err}")
                        traceback.print_exc()
                else:
                    clear_flow_wake()
                    flow_woke = await wait_flow_wake(REACTIVE_WAIT_SEC)
                    if not flow_woke:
                        now = time.monotonic()
                        if now - last_watch_log > 900:  # 15 min heartbeat
                            uptime_h = (now - _start_time) / 3600
                            sol_bal = (await client.get_balance(keypair.pubkey())).value / 1e9
                            print(
                                f"💤 Idle | uptime {uptime_h:.1f}h | "
                                f"SOL {sol_bal:.4f} | swarm gate active on {len(ENTRY_MINTS)} mints"
                            )
                            last_watch_log = now
                        # Periodic dynamic watchlist expansion (every 5 min)
                        now = time.monotonic()
                        if not PINNED_ONLY_ENTRIES and now - _last_watchlist_refresh > WATCHLIST_REFRESH_SEC:
                            _last_watchlist_refresh = now
                            try:
                                before = set(ENTRY_MINTS)
                                leaders = await scan_watchlist()
                                after = set(ENTRY_MINTS)
                                if after != before:
                                    added = after - before
                                    if added:
                                        syms = [
                                            ldr.symbol for ldr in leaders if ldr.mint in added
                                        ]
                                        survivor_added = [
                                            ldr.symbol for ldr in leaders
                                            if ldr.mint in added and ldr.survivor
                                        ]
                                        tag = "🔭" if survivor_added else "📡"
                                        print(
                                            f"{tag} Watchlist +{', '.join(syms)} "
                                            f"({len(ENTRY_MINTS)} total)"
                                        )
                                    await refresh_flow_watchlist(None)
                            except Exception as _wl_err:
                                print(f"⚠️ Watchlist refresh: {_wl_err}")
                continue

            print("\n🔎 Scanning pinned watchlist...")
            leaders = await scan_watchlist()
            if not leaders:
                print("⏭️ No tradable tokens on watchlist.")
                continue

            print("📋 Watchlist:")
            for idx, leader in enumerate(leaders, start=1):
                pin = "📌 " if leader.pinned else "   "
                print(
                    f"  {idx}. {pin}{leader.symbol:12} ${leader.price_usd:.6f} | "
                    f"vol ${leader.volume_usd_24h:,.0f} | h1 {leader.change_h1_pct:+.1f}% | "
                    f"h24 {leader.change_h24_pct:+.1f}% | liq ${leader.liquidity_usd:,.0f}"
                )

            entry = pick_entry_with_catalysts(leaders)
            if not entry:
                print(
                    f"⏭️ No momentum (need >={MIN_MOMENTUM_H1_PCT}% or "
                    f"{CATALYST_MIN_MOMENTUM_H1_PCT}% with catalyst). Waiting..."
                )
                continue

            await try_enter(client, entry)


if __name__ == "__main__":
    while True:
        try:
            asyncio.run(main_loop())
        except Exception as _top_exc:
            print(f"💥 Main loop crashed: {_top_exc} — restarting in 10s")
            import time as _time
            _time.sleep(10)
