"""Live $1 USDC→ANSEM swap test via standard RPC."""
import asyncio, base64, json, os
import httpx
from dotenv import load_dotenv
from solana.rpc.async_api import AsyncClient
from solana.rpc.commitment import Confirmed
from solders.keypair import Keypair
from solders.transaction import VersionedTransaction

load_dotenv()

PRIVATE_KEY = os.environ["SOLANA_PRIVATE_KEY"]
RPC_URL     = os.getenv("RPC_HTTP_URL") or os.getenv("SOLANA_RPC_URL")
USDC        = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
ANSEM       = "9cRCn9rGT8V2imeM2BaKs13yhMEais3ruM3rPvTGpump"
QUOTE_URL   = "https://lite-api.jup.ag/swap/v1/quote"
SWAP_URL    = "https://lite-api.jup.ag/swap/v1/swap"

def load_keypair():
    raw = PRIVATE_KEY.strip()
    if raw.startswith("["):
        return Keypair.from_bytes(bytes(json.loads(raw)))
    import base58
    return Keypair.from_bytes(base58.b58decode(raw))

async def main():
    keypair = load_keypair()
    print(f"Wallet : {keypair.pubkey()}")
    print(f"Token  : ANSEM ({ANSEM})")

    async with httpx.AsyncClient(timeout=30) as http:
        print("Step 1: Jupiter quote USDC→ANSEM...")
        q = await http.get(QUOTE_URL, params={
            "inputMint": USDC, "outputMint": ANSEM,
            "amount": "1000000", "slippageBps": "100",
        })
        quote = q.json()
        if "error" in quote:
            print(f"FAIL: {quote}"); return
        ansem_out = float(quote["outAmount"]) / 1e6
        impact    = float(quote.get("priceImpactPct") or 0)
        print(f"        {ansem_out:.4f} ANSEM | impact {impact:.4f}%")

        print("Step 2: Build swap transaction...")
        s = await http.post(SWAP_URL, json={
            "quoteResponse": quote,
            "userPublicKey": str(keypair.pubkey()),
            "wrapAndUnwrapSol": True,
            "dynamicComputeUnitLimit": True,
            "prioritizationFeeLamports": 250000,
        })
        swap = s.json()
        if "swapTransaction" not in swap:
            print(f"FAIL: {swap}"); return
        print("        built OK")

    print("Step 3: Sign...")
    unsigned = VersionedTransaction.from_bytes(base64.b64decode(swap["swapTransaction"]))
    signed   = VersionedTransaction(unsigned.message, [keypair])
    sig      = signed.signatures[0]
    print(f"        sig: {sig}")

    print("Step 4: Submit via RPC...")
    async with AsyncClient(RPC_URL) as client:
        resp = await client.send_raw_transaction(bytes(signed))
        print(f"        submitted: {resp.value}")
        print("Step 5: Confirming...")
        await client.confirm_transaction(sig, commitment=Confirmed, sleep_seconds=2)
        status = await client.get_signature_statuses([sig])
        val    = status.value[0] if status.value else None
        if val and not val.err:
            print("✅ CONFIRMED — ANSEM swap works end-to-end")
        else:
            print(f"❌ Not confirmed: {val.err if val else 'timeout'}")

asyncio.run(main())
