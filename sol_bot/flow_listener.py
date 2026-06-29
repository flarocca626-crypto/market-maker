"""Real-time Helius flow listener — logsSubscribe (free), transactionSubscribe (paid), webhooks."""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections import deque

from aiohttp import web
import httpx
import websockets

from helius_flow import (
    FlowSignal,
    WHALE_BUY_MIN_USD,
    SWARM_OTHER_WALLETS,
    SWARM_WINDOW_SEC,
    extract_helius_api_key,
    fetch_transaction_signals,
    parse_enhanced_events,
    parse_ws_transaction,
    sync_webhook,
    watched_mints,
)

HELIUS_FLOW_MODE = os.getenv("HELIUS_FLOW_MODE", "auto").lower()
HELIUS_FLOW_TRANSPORT = os.getenv("HELIUS_FLOW_TRANSPORT", "logs").lower()
RPC_URL = os.getenv("SOLANA_RPC_URL", "")
WEBHOOK_PUBLIC_URL = os.getenv("WEBHOOK_PUBLIC_URL", "").strip().rstrip("/")
WEBHOOK_AUTH_TOKEN = os.getenv("WEBHOOK_AUTH_TOKEN", "").strip()
WEBHOOK_PORT = int(os.getenv("WEBHOOK_PORT", "8787"))
WEBHOOK_PATH = os.getenv("WEBHOOK_PATH", "/helius")
SIGNAL_TTL_SEC = int(os.getenv("FLOW_SIGNAL_TTL_SEC", "180"))
LOGS_FETCH_MAX_PER_MIN = int(os.getenv("LOGS_FETCH_MAX_PER_MIN", "40"))
BOT_WALLET = os.getenv("BOT_WALLET", "")

LOGS_SWAP_HINTS = (
    "swap",
    "route",
    "jupiter",
    "whirlpool",
    "raydium",
    "meteora",
    "orca",
)

_recent_signals: deque[FlowSignal] = deque(maxlen=200)
_position_mint: str | None = None
_seen_signatures: set[str] = set()
_fetch_timestamps: deque[float] = deque(maxlen=LOGS_FETCH_MAX_PER_MIN)
_total_fetches: int = 0

# ── Public events (import and await these directly in bot.py) ─────────────────
# flow_event      — set by any incoming whale signal (buy or sell)
# price_update_event — set by pool_watcher on a significant pool price move
flow_event         = asyncio.Event()
price_update_event = asyncio.Event()


def clear_flow_wake() -> None:
    """Legacy helper — clears the whale flow event."""
    flow_event.clear()


async def wait_flow_wake(timeout: float) -> bool:
    """Legacy helper — block until a whale flow signal arrives or timeout."""
    try:
        await asyncio.wait_for(flow_event.wait(), timeout=timeout)
        return True
    except asyncio.TimeoutError:
        return False


def signal_price_update(_mint: str, _price: float) -> None:
    """Called by pool_watcher on a significant pool price move (≥ threshold)."""
    price_update_event.set()


def set_flow_position_mint(mint: str | None) -> None:
    global _position_mint
    _position_mint = mint


def _resolve_mode() -> str:
    if HELIUS_FLOW_MODE in {"webhook", "websocket", "both"}:
        return HELIUS_FLOW_MODE
    if WEBHOOK_PUBLIC_URL:
        return "webhook"
    return "websocket"


def _resolve_transport() -> str:
    if HELIUS_FLOW_TRANSPORT in {"logs", "transaction", "auto"}:
        return HELIUS_FLOW_TRANSPORT
    return "logs"


async def _enqueue_signals(signals: list[FlowSignal]) -> None:
    for signal in signals:
        _recent_signals.append(signal)
        arrow = "🟢 BUY" if signal.side == "buy" else "🔴 SELL"
        wallet_note = f" | {signal.wallet[:8]}..." if signal.wallet else ""
        print(
            f"🐋 Flow {arrow} {signal.symbol} ~${signal.usd_estimate:,.0f} "
            f"via {signal.source}{wallet_note} | sig {signal.signature[:12]}..."
        )
    if signals:
        flow_event.set()


def consume_sell_signals_for_mint(mint: str, max_age_sec: int | None = None) -> list[FlowSignal]:
    ttl = SIGNAL_TTL_SEC if max_age_sec is None else max_age_sec
    matched: list[FlowSignal] = []
    kept: deque[FlowSignal] = deque(maxlen=200)
    for signal in _recent_signals:
        if signal.mint == mint and signal.side == "sell" and signal.age_seconds() <= ttl:
            matched.append(signal)
        else:
            kept.append(signal)
    _recent_signals.clear()
    _recent_signals.extend(kept)
    return matched


def _swarm_buy_candidates(
    allowed_mints: set[str] | None = None,
) -> dict[str, list[FlowSignal]]:
    by_mint: dict[str, list[FlowSignal]] = {}
    for signal in _recent_signals:
        if signal.side != "buy":
            continue
        if signal.age_seconds() > SWARM_WINDOW_SEC:
            continue
        if allowed_mints is not None and signal.mint not in allowed_mints:
            continue
        by_mint.setdefault(signal.mint, []).append(signal)
    return by_mint


def _passes_swarm_gate(signals: list[FlowSignal]) -> FlowSignal | None:
    """Require whale buy above threshold; optionally require co-buyers."""
    if not signals:
        return None
    whale_candidates = [s for s in signals if s.usd_estimate >= WHALE_BUY_MIN_USD]
    if not whale_candidates:
        return None
    whale = max(whale_candidates, key=lambda s: s.usd_estimate)
    # With SWARM_OTHER_WALLETS=0 the whale signal alone is sufficient — no wallet
    # count check needed. Only enforce wallet diversity when co-buyers are required.
    if SWARM_OTHER_WALLETS > 0:
        wallets = {s.wallet for s in signals if s.wallet}
        if len(wallets) < 1 + SWARM_OTHER_WALLETS:
            return None
    return whale


def consume_swarm_buy_signal(allowed_mints: set[str] | None = None) -> FlowSignal | None:
    candidates = _swarm_buy_candidates(allowed_mints)
    best: FlowSignal | None = None
    for mint, signals in candidates.items():
        whale = _passes_swarm_gate(signals)
        if not whale:
            continue
        if best is None or whale.usd_estimate > best.usd_estimate:
            best = whale

    if not best:
        return None

    consumed_sigs = set(
        s.signature
        for s in candidates.get(best.mint, [])
        if s.age_seconds() <= SWARM_WINDOW_SEC
    )
    kept: deque[FlowSignal] = deque(maxlen=200)
    for signal in _recent_signals:
        if signal.signature in consumed_sigs and signal.mint == best.mint and signal.side == "buy":
            continue
        kept.append(signal)
    _recent_signals.clear()
    _recent_signals.extend(kept)

    wallets = len({s.wallet for s in candidates[best.mint] if s.wallet})
    print(
        f"🐝 Swarm confirmed on {best.symbol}: {wallets} wallets in {SWARM_WINDOW_SEC:.0f}s "
        f"(lead ~${best.usd_estimate:,.0f})"
    )
    return best


def consume_best_buy_signal(allowed_mints: set[str] | None = None) -> FlowSignal | None:
    """Legacy alias — entries require swarm confirmation."""
    return consume_swarm_buy_signal(allowed_mints)


def consume_signals_for_mint(mint: str, max_age_sec: int | None = None) -> list[FlowSignal]:
    return consume_sell_signals_for_mint(mint, max_age_sec)


def drain_signals_for_mint(mint: str, max_age_sec: int | None = None) -> list[FlowSignal]:
    ttl = SIGNAL_TTL_SEC if max_age_sec is None else max_age_sec
    return [
        signal
        for signal in list(_recent_signals)
        if signal.mint == mint and signal.age_seconds() <= ttl
    ]


def _rate_limit_ok() -> bool:
    now = time.monotonic()
    while _fetch_timestamps and now - _fetch_timestamps[0] > 60:
        _fetch_timestamps.popleft()
    return len(_fetch_timestamps) < LOGS_FETCH_MAX_PER_MIN


def _looks_like_swap(logs: list[str]) -> bool:
    blob = " ".join(logs).lower()
    return any(hint in blob for hint in LOGS_SWAP_HINTS)


async def _process_log_signature(signature: str) -> None:
    global _total_fetches
    if signature in _seen_signatures:
        return
    if not RPC_URL:
        return

    _seen_signatures.add(signature)
    if len(_seen_signatures) > 5000:
        _seen_signatures.clear()
    _fetch_timestamps.append(time.monotonic())

    _total_fetches += 1
    # Log every fetch for the first 20, then every 50th — lets us confirm WS is live
    if _total_fetches <= 20 or _total_fetches % 50 == 0:
        watched_count = len(watched_mints(_position_mint))
        print(f"🔍 getTransaction #{_total_fetches}: {signature[:18]}... (watching {watched_count} mints)")

    watched = set(watched_mints(_position_mint))
    try:
        signals = await fetch_transaction_signals(
            RPC_URL,
            signature,
            watched=watched,
            bot_wallet=BOT_WALLET,
        )
    except Exception as exc:
        print(f"⚠️ fetch_transaction_signals error sig={signature[:18]}: {exc}")
        return
    if signals:
        await _enqueue_signals(signals)


async def _handle_webhook_request(request: web.Request) -> web.Response:
    if WEBHOOK_AUTH_TOKEN:
        auth = request.headers.get("Authorization", "")
        if auth != WEBHOOK_AUTH_TOKEN:
            return web.Response(status=401, text="unauthorized")

    try:
        payload = await request.json()
    except json.JSONDecodeError:
        return web.Response(status=400, text="invalid json")

    watched = set(watched_mints(_position_mint))
    signals = parse_enhanced_events(
        payload,
        watched=watched,
        bot_wallet=BOT_WALLET,
        source="webhook",
    )
    if signals:
        await _enqueue_signals(signals)
    return web.Response(status=200, text="ok")


async def run_webhook_server() -> None:
    app = web.Application()
    app.router.add_post(WEBHOOK_PATH, _handle_webhook_request)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", WEBHOOK_PORT)
    await site.start()
    print(f"📡 Webhook listener on 0.0.0.0:{WEBHOOK_PORT}{WEBHOOK_PATH}")


async def run_logs_listener() -> None:
    api_key = extract_helius_api_key()
    if not api_key:
        print("⚠️ Helius flow disabled: no API key found.")
        return

    # Subscribe to individual TOKEN MINT addresses rather than DEX program accounts.
    # Helius free tier throttles/drops logsSubscribe for high-volume programs
    # (Jupiter alone handles millions of TXs/sec).  Subscribing per-mint is far
    # lower-volume and reliably delivered — each notification fires only when a swap
    # involving that specific token is confirmed.
    # logsSubscribe requires the Helius WS endpoint regardless of RPC_WS_URL.
    ws_url = f"wss://mainnet.helius-rpc.com/?api-key={api_key}"
    print(f"📡 Flow WS provider: Helius (logsSubscribe per-mint)")

    while True:
        mints = watched_mints(_position_mint)
        watched_set = set(mints)
        try:
            async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
                # One subscription per watched mint address.
                for idx, mint in enumerate(mints, start=1):
                    await ws.send(json.dumps({
                        "jsonrpc": "2.0",
                        "id": idx,
                        "method": "logsSubscribe",
                        "params": [
                            {"mentions": [mint]},
                            {"commitment": "confirmed"},
                        ],
                    }))
                print(
                    f"🔌 logsSubscribe → {len(mints)} mint addresses "
                    f"| max {LOGS_FETCH_MAX_PER_MIN} tx fetches/min"
                )

                _diag = {
                    "msgs": 0, "notifications": 0, "swap_hit": 0,
                    "rate_drop": 0, "last_print": time.monotonic(),
                    "acks": 0,
                }
                subscribed_mints = list(mints)
                last_watch_check = time.monotonic()

                async for raw in ws:
                    _diag["msgs"] += 1
                    now = time.monotonic()

                    if now - last_watch_check >= 30:
                        last_watch_check = now
                        current = watched_mints(_position_mint)
                        if set(current) != set(subscribed_mints):
                            print(
                                f"🔁 Watchlist changed ({len(subscribed_mints)} → "
                                f"{len(current)} mints), reconnecting WS..."
                            )
                            break

                    if now - _diag["last_print"] >= 60:  # 1-min summary
                        print(
                            f"📶 Flow WS | msgs={_diag['msgs']} acks={_diag['acks']} "
                            f"notifications={_diag['notifications']} "
                            f"swap_hit={_diag['swap_hit']} rate_drop={_diag['rate_drop']}"
                        )
                        _diag.update({
                            "msgs": 0, "acks": 0, "notifications": 0,
                            "swap_hit": 0, "rate_drop": 0, "last_print": now,
                        })

                    message = json.loads(raw)

                    # Catch both success and error ack formats:
                    # success: {"id":N, "result": <sub_id>}
                    # error:   {"id":N, "error": {...}}  (no "result" key)
                    msg_id = message.get("id")
                    if msg_id and "method" not in message:
                        _diag["acks"] += 1
                        if message.get("error"):
                            print(f"⚠️ logsSubscribe[{msg_id}] error: {message['error']}")
                        elif _diag["acks"] <= len(mints):
                            # Print first batch of acks then stay quiet
                            print(f"✅ logsSubscribe[{msg_id}] ack sub_id={message.get('result')}")
                        continue

                    if message.get("method") != "logsNotification":
                        continue
                    _diag["notifications"] += 1

                    # Log the first few notifications as proof the feed is working
                    if _diag["notifications"] <= 3:
                        print(f"📨 logsNotification #{_diag['notifications']} received")

                    value = message.get("params", {}).get("result", {}).get("value", {})
                    if value.get("err"):
                        continue
                    logs = value.get("logs") or []
                    # Any notification for a mint subscription is already swap-relevant;
                    # apply the swap-hint check as a cheap secondary guard.
                    if not _looks_like_swap(logs):
                        continue
                    _diag["swap_hit"] += 1
                    signature = value.get("signature")
                    if not signature:
                        continue
                    if not _rate_limit_ok():
                        _diag["rate_drop"] += 1
                        continue
                    asyncio.create_task(_process_log_signature(signature))
        except Exception as exc:
            print(f"⚠️ Helius logsSubscribe disconnected: {str(exc)[:160]}")
            await asyncio.sleep(5)


async def run_transaction_listener() -> None:
    api_key = extract_helius_api_key()
    if not api_key:
        print("⚠️ Helius flow disabled: no API key found.")
        return

    rpc_ws = os.getenv("RPC_WS_URL", "").strip()
    ws_url = rpc_ws if rpc_ws else f"wss://mainnet.helius-rpc.com/?api-key={api_key}"
    last_mints: list[str] = []

    while True:
        mints = watched_mints(_position_mint)
        try:
            async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
                subscribe = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "transactionSubscribe",
                    "params": [
                        {"accountInclude": mints, "failed": False},
                        {
                            "commitment": "confirmed",
                            "encoding": "jsonParsed",
                            "transactionDetails": "full",
                            "maxSupportedTransactionVersion": 0,
                        },
                    ],
                }
                await ws.send(json.dumps(subscribe))
                ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
                if ack.get("error"):
                    raise RuntimeError(ack["error"])
                last_mints = list(mints)
                print(f"🔌 Helius transactionSubscribe watching {len(mints)} mints (Developer+)")

                async for raw in ws:
                    message = json.loads(raw)
                    if message.get("id") == 1:
                        if message.get("error"):
                            raise RuntimeError(message["error"])
                        continue
                    if message.get("method") != "transactionNotification":
                        continue
                    watched = set(watched_mints(_position_mint))
                    signals = parse_ws_transaction(
                        message,
                        watched=watched,
                        bot_wallet=BOT_WALLET,
                    )
                    if signals:
                        await _enqueue_signals(signals)
        except Exception as exc:
            print(f"⚠️ transactionSubscribe unavailable: {str(exc)[:160]}")
            if _resolve_transport() == "auto":
                print("↪ Falling back to logsSubscribe (free tier)")
                await run_logs_listener()
                return
            await asyncio.sleep(5)

        if watched_mints(_position_mint) != last_mints:
            print(f"🔁 Flow watchlist changed ({len(watched_mints(_position_mint))} mints), reconnecting...")


async def run_flow_transport() -> None:
    transport = _resolve_transport()
    if transport == "logs":
        await run_logs_listener()
        return
    if transport == "transaction":
        await run_transaction_listener()
        return
    # auto: try transactionSubscribe once, fallback to logs
    try:
        await run_transaction_listener()
    except Exception:
        await run_logs_listener()


async def register_helius_webhook(position_mint: str | None = None) -> None:
    if not WEBHOOK_PUBLIC_URL:
        return
    api_key = extract_helius_api_key()
    if not api_key:
        print("⚠️ Cannot register webhook: missing Helius API key.")
        return
    if not WEBHOOK_AUTH_TOKEN:
        print("⚠️ WEBHOOK_AUTH_TOKEN not set — Helius webhook registration skipped.")
        return

    webhook_url = f"{WEBHOOK_PUBLIC_URL}{WEBHOOK_PATH}"
    addresses = watched_mints(position_mint)
    result = await sync_webhook(
        api_key,
        webhook_url=webhook_url,
        account_addresses=addresses,
        auth_token=WEBHOOK_AUTH_TOKEN,
    )
    if result:
        print(f"✅ Helius webhook synced ({len(addresses)} mints) -> {webhook_url}")


FLOW_POLL_INTERVAL_SEC = int(os.getenv("FLOW_POLL_INTERVAL_SEC", "20"))
_poll_last_seen: dict[str, str] = {}   # mint → most recently polled signature


def _helius_rpc_url() -> str:
    """Return the Helius HTTP RPC URL for polling — avoids Alchemy CU limits."""
    from helius_flow import extract_helius_api_key
    key = extract_helius_api_key()
    if key:
        return f"https://mainnet.helius-rpc.com/?api-key={key}"
    return RPC_URL  # fallback to configured RPC if no Helius key


async def run_polling_fallback() -> None:
    """Reliable fallback: every FLOW_POLL_INTERVAL_SEC seconds, call
    getSignaturesForAddress for each watched mint and enqueue any new
    transactions.  Uses Helius HTTP RPC to avoid exhausting Alchemy CU limits.
    Compensates for Helius free-tier WS delivery gaps."""
    if not RPC_URL:
        return
    poll_rpc = _helius_rpc_url()
    await asyncio.sleep(5)  # give WS a head start
    print(
        f"🔄 Polling fallback active — {FLOW_POLL_INTERVAL_SEC}s interval "
        f"across {len(watched_mints(_position_mint))} mints (RPC: {'Helius' if 'helius' in poll_rpc else 'default'})"
    )
    while True:
        mints = watched_mints(_position_mint)
        for mint in mints:
            try:
                payload = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "getSignaturesForAddress",
                    "params": [mint, {"limit": 8, "commitment": "confirmed"}],
                }
                async with httpx.AsyncClient(timeout=15.0) as http:
                    resp = await http.post(poll_rpc, json=payload)
                    data = resp.json()
                rpc_err = data.get("error")
                if rpc_err:
                    err_code = rpc_err.get("code") if isinstance(rpc_err, dict) else rpc_err
                    # 429 on poll is non-fatal — silently skip this mint this cycle
                    if err_code != 429:
                        print(f"⚠️ getSignaturesForAddress ({mint[:8]}): {rpc_err}")
                    continue
                sigs = data.get("result") or []
                if not sigs:
                    continue
                last = _poll_last_seen.get(mint)
                new_sigs: list[str] = []
                for item in sigs:
                    sig = item.get("signature")
                    if not sig or item.get("err"):
                        continue
                    if sig == last:
                        break
                    new_sigs.append(sig)
                if sigs:
                    _poll_last_seen[mint] = sigs[0].get("signature", "")
                for sig in new_sigs[:4]:  # at most 4 new sigs per mint per cycle
                    if _rate_limit_ok():
                        asyncio.create_task(_process_log_signature(sig))
            except Exception as exc:
                print(f"⚠️ Poll {mint[:8]}: {exc}")
            await asyncio.sleep(0.5)
        await asyncio.sleep(FLOW_POLL_INTERVAL_SEC)


async def start_flow_listener() -> None:
    mode = _resolve_mode()
    tasks: list[asyncio.Task] = []

    if mode in {"webhook", "both"}:
        if not WEBHOOK_PUBLIC_URL:
            print("⚠️ webhook mode requested but WEBHOOK_PUBLIC_URL is empty.")
        else:
            await run_webhook_server()
            await register_helius_webhook(_position_mint)
            if mode == "webhook":
                print("📡 Helius flow mode: webhook")
                await asyncio.Event().wait()
                return

    if mode in {"websocket", "both"}:
        transport = _resolve_transport()
        label = "logsSubscribe (free)" if transport in {"logs", "auto"} else "transactionSubscribe"
        print(f"📡 Helius flow transport: {label}")
        tasks.append(asyncio.create_task(run_flow_transport()))

    # Always run the polling fallback alongside WS — ensures signals are detected
    # even when Helius free-tier WS throttles logsNotification delivery.
    tasks.append(asyncio.create_task(run_polling_fallback()))

    if tasks:
        await asyncio.gather(*tasks)


async def refresh_flow_watchlist(position_mint: str | None) -> None:
    set_flow_position_mint(position_mint)
    mode = _resolve_mode()
    if mode in {"webhook", "both"} and WEBHOOK_PUBLIC_URL and WEBHOOK_AUTH_TOKEN:
        await register_helius_webhook(position_mint)
