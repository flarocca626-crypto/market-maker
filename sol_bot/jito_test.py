"""
Standalone Jito bundle smoke test.

Fires a real $1 USDC → SOL swap through the Jito block engine and prints
the full raw response so you can validate serialization, blockhash, and tip
formatting before enabling Jito on live trades.

Usage (from inside the container or locally with env loaded):
    python jito_test.py

What it validates end-to-end:
  1. Jupiter quote + swap transaction build
  2. Keypair signing of the versioned transaction
  3. Base58 serialization (the most common first-run failure point)
  4. Tip transaction construction with the correct shared blockhash
  5. Jito block engine acceptance (returns bundle UUID) or rejection (returns error with reason)
  6. On-chain confirmation of the swap signature

Cost: ~$1 USDC + 0.001 SOL tip + ~0.000005 SOL network fee
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys

import httpx
from dotenv import load_dotenv
from solana.rpc.async_api import AsyncClient
from solana.rpc.commitment import Confirmed
from solders.keypair import Keypair
from solders.transaction import VersionedTransaction

load_dotenv()

PRIVATE_KEY = os.environ["SOLANA_PRIVATE_KEY"]
RPC_URL = os.getenv("RPC_HTTP_URL") or os.getenv("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com")

USDC_MINT  = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
SOL_MINT   = "So11111111111111111111111111111111111111112"
USDC_DECIMALS = 6

JUPITER_QUOTE_URL = "https://lite-api.jup.ag/swap/v1/quote"
JUPITER_SWAP_URL  = "https://lite-api.jup.ag/swap/v1/swap"

TEST_USDC_AMOUNT = 1_000_000  # $1.00 USDC in raw units


def _load_keypair() -> Keypair:
    raw = PRIVATE_KEY.strip()
    if raw.startswith("["):
        return Keypair.from_bytes(bytes(json.loads(raw)))
    import base58 as _b58
    return Keypair.from_bytes(_b58.b58decode(raw))


async def main() -> None:
    keypair = _load_keypair()
    print(f"🔑 Wallet : {keypair.pubkey()}")
    print(f"🌐 RPC    : {RPC_URL}")
    print(f"💸 Amount : $1.00 USDC → SOL (raw={TEST_USDC_AMOUNT})")
    print()

    async with httpx.AsyncClient(timeout=30.0) as http:
        # ── 1. Jupiter quote ────────────────────────────────────────────────
        print("── Step 1: Jupiter quote ──────────────────────────────────────")
        quote_resp = await http.get(JUPITER_QUOTE_URL, params={
            "inputMint":   USDC_MINT,
            "outputMint":  SOL_MINT,
            "amount":      str(TEST_USDC_AMOUNT),
            "slippageBps": "50",
        })
        quote = quote_resp.json()
        if quote_resp.status_code != 200 or "error" in quote:
            print(f"❌ Quote failed: {quote}")
            sys.exit(1)
        impact = float(quote.get("priceImpactPct") or 0)
        out_sol = int(quote["outAmount"]) / 1e9
        print(f"   outAmount : {out_sol:.6f} SOL | priceImpact: {impact:.4f}%")

        # ── 2. Jupiter swap transaction ─────────────────────────────────────
        print("── Step 2: Jupiter swap transaction ───────────────────────────")
        swap_resp = await http.post(JUPITER_SWAP_URL, json={
            "quoteResponse":           quote,
            "userPublicKey":           str(keypair.pubkey()),
            "wrapAndUnwrapSol":        True,
            "dynamicComputeUnitLimit": True,
            "prioritizationFeeLamports": 0,  # Jito tip replaces priority fee
        })
        swap = swap_resp.json()
        if swap_resp.status_code != 200 or "swapTransaction" not in swap:
            print(f"❌ Swap build failed: {swap}")
            sys.exit(1)
        print(f"   ✓ swapTransaction received ({len(swap['swapTransaction'])} chars base64)")

    # ── 3. Sign the swap transaction ────────────────────────────────────────
    print("── Step 3: Sign swap transaction ──────────────────────────────────")
    unsigned = VersionedTransaction.from_bytes(base64.b64decode(swap["swapTransaction"]))
    signed   = VersionedTransaction(unsigned.message, [keypair])
    signed_bytes = bytes(signed)
    swap_sig = signed.signatures[0]
    print(f"   ✓ Swap signature : {swap_sig}")

    # ── 4. Build Jito bundle ─────────────────────────────────────────────────
    print("── Step 4: Build Jito bundle ───────────────────────────────────────")
    from jito_executor import send_bundle, JITO_TIP_LAMPORTS
    print(f"   Tip amount : {JITO_TIP_LAMPORTS:,} lamports ({JITO_TIP_LAMPORTS/1e9:.6f} SOL)")

    # ── 5. Submit to block engine ────────────────────────────────────────────
    print("── Step 5: Submit to Jito block engine ─────────────────────────────")
    bundle_id = await send_bundle(signed_bytes, keypair)

    if bundle_id is None:
        print("❌ Bundle submission failed — check output above for error detail")
        print()
        print("Common causes:")
        print("  • 'invalid blockhash'    → Jupiter tx expired before submission (<30s window)")
        print("  • 'signature failed'     → base58 serialization dropped a byte")
        print("  • 'bundle too large'     → tx exceeds 1232 bytes (rare with Jupiter)")
        sys.exit(1)

    print(f"   ✓ Bundle UUID : {bundle_id}")
    print()

    # ── 6. Confirm the swap signature on-chain ───────────────────────────────
    print("── Step 6: Confirm swap signature on-chain ─────────────────────────")
    print(f"   Waiting up to 30s for {swap_sig} ...")
    client = AsyncClient(RPC_URL)
    try:
        await client.confirm_transaction(swap_sig, commitment=Confirmed, sleep_seconds=2)
        status = await client.get_signature_statuses([swap_sig])
        val = status.value[0] if status.value else None
        if val and val.err is None:
            print(f"   ✅ Confirmed on-chain — Jito integration is working correctly")
            print()
            print("Next step: set JITO_ENABLED=true in sol_bot.env and rebuild the container.")
        else:
            print(f"   ⚠️  Bundle accepted but swap not confirmed (err={val.err if val else 'timeout'})")
            print("   The bundle may have missed the slot — try resubmitting or raising the tip.")
    except Exception as exc:
        print(f"   ⚠️  Confirmation error: {exc}")
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
