import json, urllib.request

mints = {
    "98sMhvDwXj1RQi5c5Mndm3vPe9cBqPrbLaufMXFNMh5g": "HYPE",
    "jtojtomepa8beP8AuQc6eXt5FriJwfFMwQx2v2f9mCL": "JTO",
    "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN": "JUP",
    "HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3": "PYTH",
    "rndrizKT3MK1iimdxRdWabcF7Zg7AR5T4nud4EkHBof": "RENDER",
    "pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn": "PUMP",
    "orcaEKTdK7LKz57vaAYr9QeNsVEPfiu6QeMU1kektZE": "ORCA",
    "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm": "WIF",
    "METvsvVRapdj9cFLzq4Tr43xK4tAjQfwX76z3n6mWQL": "MET",
    "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263": "BONK",
}

ids = ",".join(mints.keys())
# DexScreener individual lookups — no rate limit issues, no auth needed
data = {}
for mint in mints:
    try:
        req = urllib.request.urlopen(
            f"https://api.dexscreener.com/latest/dex/tokens/{mint}", timeout=10
        )
        pairs = json.loads(req.read()).get("pairs") or []
        sol_pairs = [p for p in pairs if p.get("chainId") == "solana"]
        if sol_pairs:
            best = max(sol_pairs, key=lambda p: float(p.get("volume", {}).get("h24") or 0))
            price = float(best.get("priceUsd") or 0)
            if price > 0:
                data[mint] = {"price": str(price)}
    except Exception as e:
        print(f"Error fetching {mints[mint]}: {e}")

with open("/app/data/flow_prices.json") as f:
    cache = json.load(f)

print(f"{'Token':<8} {'Cached':>12} {'Live':>12} {'Status':>10}")
print("-" * 48)
for mint, sym in mints.items():
    cached = cache.get(mint, 0)
    live_raw = (data.get(mint) or {}).get("price")
    live = float(live_raw) if live_raw else None
    if live:
        diff_pct = abs(cached - live) / live * 100
        status = "OK" if diff_pct < 20 else "*** FIX"
        print(f"{sym:<8} {cached:>12.5f} {live:>12.5f} {status:>10}  ({diff_pct:.0f}% off)")
        cache[mint] = live
    else:
        print(f"{sym:<8} {cached:>12.5f} {'N/A':>12} {'SKIP':>10}")

with open("/app/data/flow_prices.json", "w") as f:
    json.dump(cache, f, indent=2)
print("\nCache updated with live prices.")
