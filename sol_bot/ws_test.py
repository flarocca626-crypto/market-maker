"""Test Helius WebSocket connection and Alchemy RPC."""
import asyncio, json, os
import websockets
import httpx
from dotenv import load_dotenv
load_dotenv()

HELIUS_KEY = os.getenv("HELIUS_API_KEY", "")
HELIUS_WS  = f"wss://mainnet.helius-rpc.com/?api-key={HELIUS_KEY}"
ALCHEMY_HTTP = os.getenv("RPC_HTTP_URL") or os.getenv("SOLANA_RPC_URL", "")
JUPITER_DEX  = "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4"

async def test_helius():
    print("── Helius WebSocket ──────────────────────────────────────")
    try:
        async with websockets.connect(HELIUS_WS, open_timeout=8) as ws:
            await ws.send(json.dumps({
                "jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
                "params": [{"mentions": [JUPITER_DEX]}, {"commitment": "confirmed"}]
            }))
            msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
            sub_id = msg.get("result")
            print(f"   Connected OK — subscription id={sub_id}")
            print("   Waiting 8s for live log message...")
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=8)
                data = json.loads(raw)
                logs = (data.get("params") or {}).get("result", {}).get("value", {}).get("logs", [])
                print(f"   Live message received — {len(logs)} log lines")
            except asyncio.TimeoutError:
                print("   No message in 8s (low traffic window) — connection is live")
    except Exception as exc:
        print(f"   FAILED: {exc}")

async def test_alchemy():
    print("── Alchemy RPC ───────────────────────────────────────────")
    try:
        async with httpx.AsyncClient(timeout=8) as http:
            resp = await http.post(ALCHEMY_HTTP, json={
                "jsonrpc": "2.0", "id": 1, "method": "getHealth"
            })
            data = resp.json()
            status = data.get("result", data.get("error", "unknown"))
            print(f"   Status: {status}")
    except Exception as exc:
        print(f"   FAILED: {exc}")

async def main():
    await test_helius()
    await test_alchemy()
    print("── Done ──────────────────────────────────────────────────")

asyncio.run(main())
