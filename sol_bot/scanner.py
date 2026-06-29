import os
from dataclasses import dataclass
from datetime import datetime, timezone

import httpx

USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
NATIVE_SOL_MINT = "So11111111111111111111111111111111111111112"
STABLE_MINTS = {
    USDC_MINT,
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
}
STABLE_SYMBOLS = {"USDC", "USDT", "USD1", "USDC.E", "PYUSD", "CASH"}

# Official wrapped HYPE on Solana (~matches Hyperliquid spot).
HYPE_MINT = "98sMhvDwXj1RQi5c5Mndm3vPe9cBqPrbLaufMXFNMh5g"

PINNED_TOKEN_LABELS = {
    # Original pinned — liquid, established
    HYPE_MINT: "HYPE",
    "jtojtomepa8beP8AuQc6eXt5FriJwfFMwQx2v2f9mCL": "JTO",
    "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN": "JUP",
    "HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3": "PYTH",
    "rndrizKT3MK1iimdxRdWabcF7Zg7AR5T4nud4EkHBof": "RENDER",
    "pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn": "PUMP",
    # Added — verified mints, sufficient liquidity
    "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm": "WIF",
    "METvsvVRapdj9cFLzq4Tr43xK4tAjQfwX76z3n6mWQL": "MET",
    "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263": "BONK",
    "CARDSccUMFKoPRZxt5vt3ksUbxEFEcnZ3H2pd3dKxYjp": "CARDS",
    "9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump": "FARTCOIN",
    "Dz9mQ9NzkBcCsuGPFJ3r1bS4wgqKMHBPiVuniW8Mbonk": "USELESS",
    "2zMMhcVQEXDtdE6vsFS7S7D5oUodfJHE8vd1gnBouauv": "PENGU",
    "9cRCn9rGT8V2imeM2BaKs13yhMEais3ruM3rPvTGpump": "ANSEM",
}

# All pinned mints are entry-eligible — no watch-only restrictions.
WATCH_ONLY_MINTS: set[str] = set()

# Mispriced / unrelated HYPE tickers — never trade these.
BLOCKED_MINTS = {
    "HqPK7w3TYYHBjAkBN9BVZsLWzURhsE9APeCXhEko1CdT",
    "1au7jHDfseqzXwYoKrCz9i8H9X2URvU48dCsJnDXL17",
}

MAX_CANDIDATES = int(os.getenv("MAX_WATCHLIST", "10"))
MAX_FLOW_MINTS = int(os.getenv("MAX_FLOW_MINTS", "35"))
MAX_SURVIVOR_CANDIDATES = int(os.getenv("MAX_SURVIVOR_CANDIDATES", "12"))
MIN_VOLUME_USD_24H = float(os.getenv("MIN_VOLUME_USD_24H", "10000"))
MIN_LIQUIDITY_USD = float(os.getenv("MIN_LIQUIDITY_USD", "5000"))
PINNED_MIN_LIQUIDITY_USD = float(os.getenv("PINNED_MIN_LIQUIDITY_USD", "1000"))
MIN_MOMENTUM_H1_PCT = float(os.getenv("MIN_MOMENTUM_H1_PCT", "2.0"))
MAX_MOMENTUM_H24_PCT = float(os.getenv("MAX_MOMENTUM_H24_PCT", "200"))
MIN_POOL_AGE_HOURS = float(os.getenv("MIN_POOL_AGE_HOURS", "2"))

# Survivor window — early outliers (pump.fun grads, fresh momentum spikes)
SURVIVOR_ENABLED = os.getenv("SURVIVOR_ENABLED", "true").lower() in {"1", "true", "yes"}
SURVIVOR_MIN_POOL_AGE_HOURS = float(os.getenv("SURVIVOR_MIN_POOL_AGE_HOURS", "0.25"))
SURVIVOR_MAX_POOL_AGE_HOURS = float(os.getenv("SURVIVOR_MAX_POOL_AGE_HOURS", "48"))
SURVIVOR_MIN_VOLUME_USD_24H = float(os.getenv("SURVIVOR_MIN_VOLUME_USD_24H", "1500"))
SURVIVOR_MIN_LIQUIDITY_USD = float(os.getenv("SURVIVOR_MIN_LIQUIDITY_USD", "2500"))
SURVIVOR_MIN_H1_MOMENTUM_PCT = float(os.getenv("SURVIVOR_MIN_H1_MOMENTUM_PCT", "3"))
SURVIVOR_MIN_VOLUME_ACCEL = float(os.getenv("SURVIVOR_MIN_VOLUME_ACCEL", "1.8"))
PUMP_MINT_SUFFIX = os.getenv("PUMP_MINT_SUFFIX", "pump").lower()
TRACK_PINNED = os.getenv("TRACK_PINNED", os.getenv("TRACK_HYPE", "true")).lower() in {
    "1",
    "true",
    "yes",
}
PINNED_PRIORITY = os.getenv("PINNED_PRIORITY", "true").lower() in {"1", "true", "yes"}
PINNED_ONLY_ENTRIES = os.getenv("PINNED_ONLY_ENTRIES", "true").lower() in {
    "1",
    "true",
    "yes",
}
CATALYST_MIN_MOMENTUM_H1_PCT = float(os.getenv("CATALYST_MIN_MOMENTUM_H1_PCT", "1.0"))
JUPITER_QUOTE_URL = os.getenv(
    "JUPITER_QUOTE_URL", "https://lite-api.jup.ag/swap/v1/quote"
)


@dataclass
class VolumeLeader:
    mint: str
    symbol: str
    volume_usd_24h: float
    liquidity_usd: float
    price_usd: float
    change_h1_pct: float
    change_h24_pct: float
    pool_age_hours: float
    score: float
    pinned: bool = False
    survivor: bool = False


def _parse_pinned_mints() -> list[str]:
    env_mints = [
        m.strip()
        for m in os.getenv("PINNED_MINTS", "").split(",")
        if m.strip()
    ]
    default_mints = list(PINNED_TOKEN_LABELS.keys()) if TRACK_PINNED else []
    merged: list[str] = []
    for mint in env_mints + default_mints:
        if mint not in merged:
            merged.append(mint)
    return merged


PINNED_MINTS = _parse_pinned_mints()

# Entry-eligible mints — pinned + dynamic discoveries (updated by scan_watchlist)
ENTRY_MINTS: set[str] = {m for m in PINNED_MINTS if m not in WATCH_ONLY_MINTS}
# Labels for dynamically discovered tokens (not in PINNED_TOKEN_LABELS)
DYNAMIC_TOKEN_LABELS: dict[str, str] = {}


def _mint_from_gecko_token_id(token_id: str) -> str:
    return token_id.split("_", 1)[1]


def _symbol_from_pool_name(name: str) -> str:
    return name.split("/")[0].strip()[:16]


def symbol_for_mint(mint: str) -> str:
    return PINNED_TOKEN_LABELS.get(mint) or DYNAMIC_TOKEN_LABELS.get(mint) or mint[:6]


def apply_watchlist(
    leaders: list[VolumeLeader],
    *,
    survivors: list[VolumeLeader] | None = None,
) -> set[str]:
    """Update ENTRY_MINTS. Pinned always kept; survivors get first pick of dynamic slots."""
    global ENTRY_MINTS
    pinned_set = {m for m in PINNED_MINTS if m not in WATCH_ONLY_MINTS}
    slots = max(0, MAX_FLOW_MINTS - len(pinned_set))

    survivor_list = sorted(survivors or [], key=lambda c: c.score, reverse=True)
    survivor_mints: set[str] = set()
    for ldr in survivor_list:
        if ldr.mint in BLOCKED_MINTS:
            continue
        DYNAMIC_TOKEN_LABELS[ldr.mint] = ldr.symbol
        ldr.survivor = True

    other: list[VolumeLeader] = []
    survivor_mint_set = {s.mint for s in survivor_list}
    for leader in leaders:
        if leader.mint in pinned_set or leader.mint in BLOCKED_MINTS:
            continue
        if leader.mint in survivor_mint_set:
            continue
        DYNAMIC_TOKEN_LABELS[leader.mint] = leader.symbol
        other.append(leader)
    other.sort(key=lambda c: c.score, reverse=True)

    survivor_take = min(MAX_SURVIVOR_CANDIDATES, slots, len(survivor_list))
    remaining = max(0, slots - survivor_take)
    picked: set[str] = set()
    for ldr in survivor_list:
        if len(picked) >= survivor_take:
            break
        if ldr.mint not in BLOCKED_MINTS:
            picked.add(ldr.mint)
            survivor_mints.add(ldr.mint)
    for ldr in other:
        if len(picked) >= survivor_take + remaining:
            break
        picked.add(ldr.mint)

    new_mints = pinned_set | picked
    ENTRY_MINTS.clear()
    ENTRY_MINTS.update(new_mints)
    return new_mints


def _parse_float(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _leader_from_pool(
    pool: dict,
    *,
    pinned: bool,
    symbol_override: str | None = None,
    queried_mint: str | None = None,
) -> VolumeLeader | None:
    attrs = pool.get("attributes", {})
    rel = pool.get("relationships", {})
    base = rel.get("base_token", {}).get("data", {})
    quote = rel.get("quote_token", {}).get("data", {})
    base_mint = _mint_from_gecko_token_id(base.get("id", ""))
    quote_mint = _mint_from_gecko_token_id(quote.get("id", ""))

    # Determine which side our queried mint is on so we use the correct price.
    if queried_mint and queried_mint == quote_mint and queried_mint != base_mint:
        mint = quote_mint
        price_usd = _parse_float(attrs.get("quote_token_price_usd"))
    else:
        mint = base_mint
        price_usd = _parse_float(attrs.get("base_token_price_usd"))

    if not mint:
        return None

    volume_24h = _parse_float(attrs.get("volume_usd", {}).get("h24"))
    liquidity = _parse_float(attrs.get("reserve_in_usd"))
    change_h1 = _parse_float(attrs.get("price_change_percentage", {}).get("h1"))
    change_h24 = _parse_float(attrs.get("price_change_percentage", {}).get("h24"))

    created_raw = attrs.get("pool_created_at")
    pool_age_hours = 999.0
    if created_raw:
        created = datetime.fromisoformat(created_raw.replace("Z", "+00:00"))
        pool_age_hours = (datetime.now(timezone.utc) - created).total_seconds() / 3600

    symbol = symbol_override or PINNED_TOKEN_LABELS.get(mint) or _symbol_from_pool_name(attrs.get("name", mint[:6]))
    momentum_score = max(change_h1, 0) * 2 + max(change_h24, 0) * 0.25
    volume_score = min(volume_24h / 1_000_000, 10)
    liq_score = min(liquidity / 100_000, 5)
    score = volume_score + momentum_score + liq_score
    if pinned:
        score += 100

    return VolumeLeader(
        mint=mint,
        symbol=symbol,
        volume_usd_24h=volume_24h,
        liquidity_usd=liquidity,
        price_usd=price_usd,
        change_h1_pct=change_h1,
        change_h24_pct=change_h24,
        pool_age_hours=pool_age_hours,
        score=score,
        pinned=pinned,
    )


async def _jupiter_tradable(http: httpx.AsyncClient, mint: str) -> bool:
    params = {
        "inputMint": USDC_MINT,
        "outputMint": mint,
        "amount": "1000000",
        "slippageBps": "100",
    }
    try:
        response = await http.get(JUPITER_QUOTE_URL, params=params, timeout=15)
        data = response.json()
        return response.status_code == 200 and bool(data.get("outAmount"))
    except Exception:
        return False


async def _fetch_pinned_from_dexscreener(http: httpx.AsyncClient, mint: str) -> VolumeLeader | None:
    try:
        response = await http.get(
            f"https://api.dexscreener.com/latest/dex/tokens/{mint}", timeout=20
        )
        if response.status_code != 200:
            return None
        pairs = [
            p
            for p in response.json().get("pairs", [])
            if p.get("chainId") == "solana"
        ]
        if not pairs:
            return None
        best = max(pairs, key=lambda p: float(p.get("volume", {}).get("h24") or 0))
        volume_24h = float(best.get("volume", {}).get("h24") or 0)
        liquidity = float(best.get("liquidity", {}).get("usd") or 0)
        if liquidity < PINNED_MIN_LIQUIDITY_USD:
            return None
        change_h1 = float(best.get("priceChange", {}).get("h1") or 0)
        change_h24 = float(best.get("priceChange", {}).get("h24") or 0)
        price_usd = float(best.get("priceUsd") or 0)
        symbol = PINNED_TOKEN_LABELS.get(mint) or best.get("baseToken", {}).get("symbol", mint[:6])
        momentum_score = max(change_h1, 0) * 2 + max(change_h24, 0) * 0.25
        volume_score = min(volume_24h / 1_000_000, 10)
        liq_score = min(liquidity / 100_000, 5)
        return VolumeLeader(
            mint=mint,
            symbol=symbol,
            volume_usd_24h=volume_24h,
            liquidity_usd=liquidity,
            price_usd=price_usd,
            change_h1_pct=change_h1,
            change_h24_pct=change_h24,
            pool_age_hours=999.0,
            score=100 + volume_score + momentum_score + liq_score,
            pinned=True,
        )
    except Exception:
        return None


def _leader_from_dexscreener_pair(pair: dict, *, pinned: bool = False) -> VolumeLeader | None:
    if pair.get("chainId") != "solana":
        return None
    base = pair.get("baseToken") or {}
    quote = pair.get("quoteToken") or {}
    base_mint = base.get("address") or ""
    quote_mint = quote.get("address") or ""
    if not base_mint:
        return None

    # Prefer the non-stable / non-SOL leg as the tradable token.
    if quote_mint in STABLE_MINTS or quote_mint == NATIVE_SOL_MINT:
        mint = base_mint
        symbol = base.get("symbol") or mint[:6]
        price_usd = _parse_float(pair.get("priceUsd"))
    elif base_mint in STABLE_MINTS or base_mint == NATIVE_SOL_MINT:
        mint = quote_mint
        symbol = quote.get("symbol") or mint[:6]
        price_usd = _parse_float(pair.get("priceNative"))
    else:
        mint = base_mint
        symbol = base.get("symbol") or mint[:6]
        price_usd = _parse_float(pair.get("priceUsd"))

    volume_24h = _parse_float((pair.get("volume") or {}).get("h24"))
    liquidity = _parse_float((pair.get("liquidity") or {}).get("usd"))
    if liquidity <= 0:
        # Fresh pump.fun pairs sometimes omit pool liquidity on thin routes
        liquidity = _parse_float(pair.get("marketCap")) or _parse_float(pair.get("fdv"))
    change_h1 = _parse_float((pair.get("priceChange") or {}).get("h1"))
    change_h24 = _parse_float((pair.get("priceChange") or {}).get("h24"))

    created_ms = pair.get("pairCreatedAt")
    pool_age_hours = 999.0
    if created_ms:
        try:
            created = datetime.fromtimestamp(int(created_ms) / 1000, tz=timezone.utc)
            pool_age_hours = (datetime.now(timezone.utc) - created).total_seconds() / 3600
        except (TypeError, ValueError, OSError):
            pass

    symbol = PINNED_TOKEN_LABELS.get(mint) or symbol[:16]
    momentum_score = max(change_h1, 0) * 2 + max(change_h24, 0) * 0.25
    volume_score = min(volume_24h / 1_000_000, 10)
    liq_score = min(liquidity / 100_000, 5)
    score = volume_score + momentum_score + liq_score
    if pinned:
        score += 100

    return VolumeLeader(
        mint=mint,
        symbol=symbol,
        volume_usd_24h=volume_24h,
        liquidity_usd=liquidity,
        price_usd=price_usd,
        change_h1_pct=change_h1,
        change_h24_pct=change_h24,
        pool_age_hours=pool_age_hours,
        score=score,
        pinned=pinned,
    )


def _passes_volume_filters(leader: VolumeLeader) -> bool:
    if leader.mint in STABLE_MINTS or leader.mint == NATIVE_SOL_MINT:
        return False
    if leader.mint in BLOCKED_MINTS:
        return False
    if leader.symbol.upper() in STABLE_SYMBOLS:
        return False
    if leader.volume_usd_24h < MIN_VOLUME_USD_24H:
        return False
    if leader.liquidity_usd < MIN_LIQUIDITY_USD:
        return False
    if leader.pool_age_hours < MIN_POOL_AGE_HOURS:
        return False
    if leader.change_h24_pct > MAX_MOMENTUM_H24_PCT:
        return False
    return True


def _is_pump_graduate(mint: str) -> bool:
    return mint.lower().endswith(PUMP_MINT_SUFFIX)


def _volume_accel(pair: dict) -> float:
    """How much faster the last hour is vs the 24h hourly average (>1 = accelerating)."""
    h1 = _parse_float((pair.get("volume") or {}).get("h1"))
    h24 = _parse_float((pair.get("volume") or {}).get("h24"))
    hourly_avg = h24 / 24.0 if h24 > 0 else 0.0
    if hourly_avg <= 0:
        return 5.0 if h1 >= 500 else 0.0
    return h1 / hourly_avg


def _survivor_score(leader: VolumeLeader, accel: float) -> float:
    """Score early outliers — momentum + acceleration + survivor-window age."""
    score = 0.0
    age = leader.pool_age_hours
    if 1.0 <= age <= 8.0:
        score += 60  # sweet spot: survived sniper dump, still early
    elif SURVIVOR_MIN_POOL_AGE_HOURS <= age < 1.0:
        score += 35
    elif age <= SURVIVOR_MAX_POOL_AGE_HOURS:
        score += 15
    score += max(leader.change_h1_pct, 0) * 6
    score += min(accel, 12) * 8
    score += min(leader.volume_usd_24h / 3000, 15)
    if _is_pump_graduate(leader.mint):
        score += 30
    return score


def _passes_survivor_filters(leader: VolumeLeader, accel: float) -> bool:
    if leader.mint in STABLE_MINTS or leader.mint == NATIVE_SOL_MINT:
        return False
    if leader.mint in BLOCKED_MINTS:
        return False
    if leader.symbol.upper() in STABLE_SYMBOLS:
        return False
    if leader.pool_age_hours < SURVIVOR_MIN_POOL_AGE_HOURS:
        return False
    if leader.pool_age_hours > SURVIVOR_MAX_POOL_AGE_HOURS:
        return False
    if leader.volume_usd_24h < SURVIVOR_MIN_VOLUME_USD_24H:
        return False
    if leader.liquidity_usd < SURVIVOR_MIN_LIQUIDITY_USD:
        return False
    if leader.change_h1_pct < SURVIVOR_MIN_H1_MOMENTUM_PCT:
        return False
    if accel < SURVIVOR_MIN_VOLUME_ACCEL:
        return False
    # Fresh tokens (<24h) can have extreme h24 — that's the point of survivor mode
    if leader.change_h24_pct > MAX_MOMENTUM_H24_PCT and leader.pool_age_hours >= 24:
        return False
    return True


async def _dexscreener_fresh_mints(http: httpx.AsyncClient) -> list[str]:
    """Newly listed / freshly boosted Solana tokens — where outliers appear first."""
    urls = (
        "https://api.dexscreener.com/token-profiles/latest/v1",
        "https://api.dexscreener.com/token-boosts/latest/v1",
    )
    mints: list[str] = []
    seen: set[str] = set()
    for url in urls:
        try:
            response = await http.get(url, timeout=20)
            if response.status_code != 200:
                continue
            payload = response.json()
            if not isinstance(payload, list):
                continue
            for item in payload:
                if item.get("chainId") != "solana":
                    continue
                mint = item.get("tokenAddress") or ""
                if mint and mint not in seen:
                    seen.add(mint)
                    mints.append(mint)
        except Exception:
            continue
    return mints


async def scan_survivor_outliers(http: httpx.AsyncClient) -> list[VolumeLeader]:
    """Find pump.fun grads & fresh momentum spikes in the survivor window."""
    if not SURVIVOR_ENABLED:
        return []

    mints = await _dexscreener_fresh_mints(http)
    if not mints:
        return []

    by_mint: dict[str, VolumeLeader] = {}
    for i in range(0, len(mints), 30):
        batch = ",".join(mints[i : i + 30])
        try:
            response = await http.get(
                f"https://api.dexscreener.com/latest/dex/tokens/{batch}",
                timeout=20,
            )
            if response.status_code != 200:
                continue
            pairs = response.json().get("pairs") or []
        except Exception:
            continue

        # Pick the deepest-liquidity pair per mint before filtering
        best_for_mint: dict[str, tuple[VolumeLeader, float]] = {}
        for pair in pairs:
            leader = _leader_from_dexscreener_pair(pair, pinned=False)
            if not leader:
                continue
            accel = _volume_accel(pair)
            existing = best_for_mint.get(leader.mint)
            if existing is None or leader.liquidity_usd > existing[0].liquidity_usd:
                best_for_mint[leader.mint] = (leader, accel)

        for leader, accel in best_for_mint.values():
            if not _passes_survivor_filters(leader, accel):
                continue
            leader.survivor = True
            leader.score = _survivor_score(leader, accel)
            existing = by_mint.get(leader.mint)
            if existing is None or leader.score > existing.score:
                by_mint[leader.mint] = leader

    candidates = sorted(by_mint.values(), key=lambda c: c.score, reverse=True)
    tradable: list[VolumeLeader] = []
    deferred: list[VolumeLeader] = []
    for candidate in candidates:
        if await _jupiter_tradable(http, candidate.mint):
            tradable.append(candidate)
        else:
            deferred.append(candidate)
        if len(tradable) >= MAX_SURVIVOR_CANDIDATES:
            break
    # If Jupiter hiccups at scan time, still watch — entry validates live price/route
    if len(tradable) < MAX_SURVIVOR_CANDIDATES:
        for candidate in deferred:
            tradable.append(candidate)
            if len(tradable) >= MAX_SURVIVOR_CANDIDATES:
                break
    return tradable


async def _dexscreener_discover_mints(http: httpx.AsyncClient) -> list[str]:
    """Collect Solana token addresses from DexScreener discovery endpoints."""
    urls = (
        "https://api.dexscreener.com/token-boosts/top/v1",
        "https://api.dexscreener.com/token-boosts/latest/v1",
    )
    mints: list[str] = []
    seen: set[str] = set()
    for url in urls:
        try:
            response = await http.get(url, timeout=20)
            if response.status_code != 200:
                continue
            payload = response.json()
            if not isinstance(payload, list):
                continue
            for item in payload:
                if item.get("chainId") != "solana":
                    continue
                mint = item.get("tokenAddress") or ""
                if mint and mint not in seen:
                    seen.add(mint)
                    mints.append(mint)
        except Exception:
            continue
    return mints


async def scan_volume_leaders_dexscreener(http: httpx.AsyncClient) -> list[VolumeLeader]:
    """Fallback when GeckoTerminal rate-limits — uses DexScreener boosts + pair data."""
    mints = await _dexscreener_discover_mints(http)
    if not mints:
        return []

    by_mint: dict[str, VolumeLeader] = {}
    for i in range(0, len(mints), 30):
        batch = ",".join(mints[i : i + 30])
        try:
            response = await http.get(
                f"https://api.dexscreener.com/latest/dex/tokens/{batch}",
                timeout=20,
            )
            if response.status_code != 200:
                continue
            pairs = response.json().get("pairs") or []
        except Exception:
            continue

        for pair in pairs:
            leader = _leader_from_dexscreener_pair(pair, pinned=False)
            if not leader or not _passes_volume_filters(leader):
                continue
            existing = by_mint.get(leader.mint)
            if existing is None or leader.volume_usd_24h > existing.volume_usd_24h:
                by_mint[leader.mint] = leader

    candidates = sorted(by_mint.values(), key=lambda c: c.score, reverse=True)
    tradable: list[VolumeLeader] = []
    for candidate in candidates:
        if await _jupiter_tradable(http, candidate.mint):
            tradable.append(candidate)
        if len(tradable) >= MAX_CANDIDATES:
            break
    return tradable


async def _fetch_pinned_token(http: httpx.AsyncClient, mint: str) -> VolumeLeader | None:
    url = f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{mint}/pools"
    try:
        response = await http.get(url, params={"page": 1}, timeout=20)
        if response.status_code == 200:
            pools = response.json().get("data", [])
            if pools:
                best_pool = max(
                    pools,
                    key=lambda p: _parse_float(p.get("attributes", {}).get("volume_usd", {}).get("h24")),
                )
                leader = _leader_from_pool(
                    best_pool,
                    pinned=True,
                    symbol_override=PINNED_TOKEN_LABELS.get(mint),
                    queried_mint=mint,
                )
                if leader and leader.liquidity_usd >= PINNED_MIN_LIQUIDITY_USD:
                    if await _jupiter_tradable(http, mint):
                        return leader
    except Exception:
        pass

    leader = await _fetch_pinned_from_dexscreener(http, mint)
    if leader and await _jupiter_tradable(http, mint):
        return leader
    return None


async def fetch_token_leader(mint: str) -> VolumeLeader | None:
    headers = {"Accept": "application/json"}
    async with httpx.AsyncClient(timeout=20.0, headers=headers) as http:
        return await _fetch_pinned_token(http, mint)


async def scan_pinned_tokens() -> list[VolumeLeader]:
    if not PINNED_MINTS:
        return []

    headers = {"Accept": "application/json"}
    pinned: list[VolumeLeader] = []
    async with httpx.AsyncClient(timeout=20.0, headers=headers) as http:
        for mint in PINNED_MINTS:
            leader = await _fetch_pinned_token(http, mint)
            if leader:
                pinned.append(leader)
    return pinned


async def scan_volume_leaders(http: httpx.AsyncClient | None = None) -> list[VolumeLeader]:
    headers = {"Accept": "application/json"}
    if http is not None:
        return await _scan_volume_leaders(http)

    async with httpx.AsyncClient(timeout=20.0, headers=headers) as client:
        return await _scan_volume_leaders(client)


async def _scan_volume_leaders(http: httpx.AsyncClient) -> list[VolumeLeader]:
    url = (
        "https://api.geckoterminal.com/api/v2/networks/solana/pools"
        "?sort=h24_volume_usd_desc&page=1"
    )
    try:
        response = await http.get(url)
        response.raise_for_status()
        pools = response.json().get("data", [])

        candidates: list[VolumeLeader] = []
        for pool in pools:
            leader = _leader_from_pool(pool, pinned=False)
            if not leader or not _passes_volume_filters(leader):
                continue
            candidates.append(leader)

        candidates.sort(key=lambda c: c.score, reverse=True)
        tradable: list[VolumeLeader] = []
        for candidate in candidates:
            if await _jupiter_tradable(http, candidate.mint):
                tradable.append(candidate)
            if len(tradable) >= MAX_CANDIDATES:
                break
        if tradable:
            return tradable
    except Exception as exc:
        print(f"⚠️ GeckoTerminal scan failed ({exc}) — trying DexScreener")

    leaders = await scan_volume_leaders_dexscreener(http)
    if leaders:
        syms = ", ".join(ldr.symbol for ldr in leaders)
        print(f"📡 DexScreener discovery: {len(leaders)} tokens ({syms})")
    return leaders


async def scan_watchlist() -> list[VolumeLeader]:
    pinned = await scan_pinned_tokens()
    if PINNED_ONLY_ENTRIES:
        pinned.sort(key=lambda c: c.score, reverse=True)
        apply_watchlist(pinned)
        return pinned

    headers = {"Accept": "application/json"}
    survivors: list[VolumeLeader] = []
    leaders: list[VolumeLeader] = []

    async with httpx.AsyncClient(timeout=20.0, headers=headers) as http:
        survivors = await scan_survivor_outliers(http)
        try:
            leaders = await _scan_volume_leaders(http)
        except Exception as exc:
            print(f"⚠️ Volume leader scan skipped: {exc}")

    if survivors:
        syms = ", ".join(
            f"{ldr.symbol}({ldr.pool_age_hours:.1f}h +{ldr.change_h1_pct:.0f}%)"
            for ldr in survivors[:6]
        )
        extra = f" +{len(survivors) - 6} more" if len(survivors) > 6 else ""
        print(f"🔭 Survivor outliers: {len(survivors)} ({syms}{extra})")

    by_mint: dict[str, VolumeLeader] = {}
    for item in pinned + leaders + survivors:
        existing = by_mint.get(item.mint)
        if existing is None or item.pinned or (item.survivor and not existing.survivor):
            by_mint[item.mint] = item

    watchlist = list(by_mint.values())
    watchlist.sort(key=lambda c: (not c.pinned, not c.survivor, -c.score))
    apply_watchlist(watchlist, survivors=survivors)
    return watchlist


def pick_entry(candidates: list[VolumeLeader]) -> VolumeLeader | None:
    eligible = [c for c in candidates if c.change_h1_pct >= MIN_MOMENTUM_H1_PCT]
    if not eligible:
        return None
    if PINNED_PRIORITY:
        pinned_eligible = [c for c in eligible if c.pinned]
        if pinned_eligible:
            return max(pinned_eligible, key=lambda c: c.score)
    return max(eligible, key=lambda c: c.score)
