import urllib.request, json

req = urllib.request.urlopen("https://api.dexscreener.com/latest/dex/search?q=ANSEM", timeout=10)
pairs = json.loads(req.read()).get("pairs", [])
sol = [p for p in pairs if p.get("chainId") == "solana"]
sol.sort(key=lambda p: float(p.get("volume", {}).get("h24") or 0), reverse=True)
for p in sol[:5]:
    sym = p.get("baseToken", {}).get("symbol")
    addr = p.get("baseToken", {}).get("address")
    price = p.get("priceUsd")
    vol = float(p.get("volume", {}).get("h24") or 0)
    liq = float(p.get("liquidity", {}).get("usd") or 0)
    h1 = p.get("priceChange", {}).get("h1")
    h24 = p.get("priceChange", {}).get("h24")
    print(f"{sym} | {addr}")
    print(f"  price=${price} | vol24h=${vol:,.0f} | liq=${liq:,.0f} | 1h={h1}% | 24h={h24}%")
    print()
