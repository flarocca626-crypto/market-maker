"""Live $1 USDC→SOL swap test via standard RPC — validates full execution path."""
import asyncio
import base64
import json
import os

import httpx
from dotenv import load_dotenv
from solana.rpc.async_api import AsyncClient
from solana.rpc.commitment import Confirmed
from solders.keypair import Keypair
from solders.transaction import VersionedTransaction

load_dotenv()

PRIVATE_KEY = os.environ["SOLANA_PRIVATE_KEY"]
RPC_URL = os.getenv("RPC_HTTP_URL") or os.getenv("SOLANA_RPC_URL")
JUPITER_QUOTE = "https://lite-api.jup.ag/swap/v1/quote"
JUPITER_SWAP  = "https://lite-api.jup.ag/swap/v1/swap"
USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
SOL  = "So11111111111111111111111111111111111111112"


def load_keypair() -> Keypair:
    raw = PRIVATE_KEY.strip()
    if raw.startswith("["):
        return Keypair.from_bytes(bytes(json.loads(raw)))
    import base58
    return Keypair.from_bytes(base58.b58decode(raw))


async def main():
    keypair = load_keypair()
    print(f"Wallet : {keypair.pubkey()}")
    print(f"RPC    : {RPC_URL}")

    async with httpx.AsyncClient(timeout=30) as http:
        print("Step 1: Jupiter quote...")
        q = await http.get(JUPITER_QUOTE, params={
            "inputMint": USDC, "outputMint": SOL,
            "amount": "1000000", "slippageBps": "100",
        })
        quote = q.json()
        sol_out = float(quote["outAmount"]) / 1e9
        impact = float(quote.get("priceImpactPct") or 0)
        print(f"        {sol_out:.6f} SOL | impact {impact:.4f}%")

        print("Step 2: Build swap transaction...")
        s = await http.post(JUPITER_SWAP, json={
            "quoteResponse": quote,
            "userPublicKey": str(keypair.pubkey()),
            "wrapAndUnwrapSol": True,
            "dynamicComputeUnitLimit": True,
            "prioritizationFeeLamports": 250000,
        })
        swap = s.json()
        if "swapTransaction" not in swap:
            print(f"FAIL: {swap}")
            return
        print("        swap transaction built OK")

    print("Step 3: Sign...")
    unsigned = VersionedTransaction.from_bytes(base64.b64decode(swap["swapTransaction"]))
    signed   = VersionedTransaction(unsigned.message, [keypair])
    sig      = signed.signatures[0]
    print(f"        signature: {sig}")

    print("Step 4: Submit via RPC...")
    async with AsyncClient(RPC_URL) as client:
        resp = await client.send_raw_transaction(bytes(signed))
        print(f"        submitted: {resp.value}")
        print("Step 5: Confirming (up to 30s)...")
        await client.confirm_transaction(sig, commitment=Confirmed, sleep_seconds=2)
        status = await client.get_signature_statuses([sig])
        val = status.value[0] if status.value else None
        if val and not val.err:
            print("CONFIRMED — full swap path works end-to-end")
        else:
            print(f"NOT confirmed: {val.err if val else 'timeout'}")


asyncio.run(main())
