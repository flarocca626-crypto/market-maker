"""
Jito bundle executor.

Wraps an existing Jupiter swap transaction with a Jito tip transfer and
submits the bundle to the Jito block engine, guaranteeing atomic inclusion
or full revert — no partial fills, no mempool exposure.

Env vars:
  JITO_ENABLED          — "true" to activate (default: false)
  JITO_TIP_LAMPORTS     — tip per bundle in lamports (default: 1_000_000 = 0.001 SOL)
                          Urgent exits apply a 3× multiplier automatically.
  JITO_BLOCK_ENGINE_URL — override default mainnet engine URL
"""

from __future__ import annotations

import os
import random

import httpx
from solders.hash import Hash
from solders.keypair import Keypair
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.system_program import TransferParams, transfer
from solders.transaction import VersionedTransaction

JITO_ENABLED = os.getenv("JITO_ENABLED", "false").lower() in {"1", "true", "yes"}
JITO_TIP_LAMPORTS = int(os.getenv("JITO_TIP_LAMPORTS", "1000000"))  # 0.001 SOL default
JITO_BLOCK_ENGINE_URL = os.getenv(
    "JITO_BLOCK_ENGINE_URL",
    "https://mainnet.block-engine.jito.wtf/api/v1/bundles",
)

# Fallback tip accounts (verified against live getTipAccounts on 2026-06-28).
# These are refreshed at startup via refresh_tip_accounts() — do not edit manually.
_TIP_ACCOUNT_STRINGS: list[str] = [
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
]
_TIP_ACCOUNTS: list[Pubkey] = [Pubkey.from_string(a) for a in _TIP_ACCOUNT_STRINGS]


async def refresh_tip_accounts() -> None:
    """
    Fetch the current tip account list from the Jito block engine at startup.
    Falls back silently to the hardcoded list if the call fails.
    """
    global _TIP_ACCOUNTS
    payload = {"jsonrpc": "2.0", "id": 1, "method": "getTipAccounts", "params": []}
    # Try NY first (usually fastest from US), then global endpoint
    for url in [
        "https://ny.mainnet.block-engine.jito.wtf/api/v1/bundles",
        JITO_BLOCK_ENGINE_URL,
    ]:
        try:
            async with httpx.AsyncClient(timeout=8.0) as http:
                resp = await http.post(url, json=payload)
                data = resp.json()
                accounts = data.get("result") or []
                if accounts:
                    _TIP_ACCOUNTS = [Pubkey.from_string(a) for a in accounts]
                    print(f"⚡ Jito tip accounts refreshed ({len(_TIP_ACCOUNTS)} accounts)")
                    return
        except Exception:
            continue
    print("⚠️ Jito tip account refresh failed — using hardcoded fallback")


def _b58encode(data: bytes) -> str:
    """Base58-encode raw bytes (Jito API expects base58, not base64)."""
    alphabet = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    n = int.from_bytes(data, "big")
    result = b""
    while n:
        n, r = divmod(n, 58)
        result = bytes([alphabet[r]]) + result
    pad = len(data) - len(data.lstrip(b"\x00"))
    return (alphabet[0:1] * pad + result).decode("ascii")


def _build_tip_transaction(
    keypair: Keypair,
    blockhash: Hash,
    lamports: int | None = None,
) -> VersionedTransaction:
    """Build a standalone SOL transfer to a random Jito tip account."""
    tip_ix = transfer(
        TransferParams(
            from_pubkey=keypair.pubkey(),
            to_pubkey=random.choice(_TIP_ACCOUNTS),
            lamports=lamports if lamports is not None else JITO_TIP_LAMPORTS,
        )
    )
    msg = MessageV0.try_compile(
        payer=keypair.pubkey(),
        instructions=[tip_ix],
        address_lookup_table_accounts=[],
        recent_blockhash=blockhash,
    )
    return VersionedTransaction(msg, [keypair])


async def send_bundle(
    swap_tx_bytes: bytes,
    keypair: Keypair,
    *,
    tip_lamports: int | None = None,
) -> str | None:
    """
    Submit a two-transaction Jito bundle:
      [0] Jupiter swap (pre-signed, passed in as raw bytes)
      [1] Jito tip transfer — uses the same blockhash as the swap tx

    Both transactions share the same blockhash extracted directly from the
    Jupiter swap message. Mismatched blockhashes cause instant bundle rejection.

    Returns the bundle UUID on acceptance, or None on failure.
    The UUID does not guarantee landing — confirm via the swap signature.
    """
    # Extract the blockhash Jupiter already baked into the swap transaction.
    # Do NOT fetch a fresh one — even a one-slot difference invalidates the bundle.
    swap_tx = VersionedTransaction.from_bytes(swap_tx_bytes)
    blockhash: Hash = swap_tx.message.recent_blockhash

    tip_tx = _build_tip_transaction(keypair, blockhash, lamports=tip_lamports)

    swap_b58 = _b58encode(swap_tx_bytes)
    tip_b58 = _b58encode(bytes(tip_tx))

    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "sendBundle",
        "params": [[swap_b58, tip_b58]],
    }

    try:
        async with httpx.AsyncClient(timeout=15.0) as http:
            resp = await http.post(JITO_BLOCK_ENGINE_URL, json=payload)

        # Always log the raw response — invaluable for first-run diagnostics
        try:
            data = resp.json()
        except Exception:
            print(f"⚠️ Jito non-JSON response (HTTP {resp.status_code}): {resp.text[:300]}")
            return None

        if "error" in data:
            err = data["error"]
            code = err.get("code") if isinstance(err, dict) else ""
            msg  = err.get("message") if isinstance(err, dict) else str(err)
            print(f"⚠️ Jito bundle rejected | code={code} | {msg}")
            # Surface actionable hints for the two most common first-run failures
            if "blockhash" in str(msg).lower():
                print("   ↳ hint: Jupiter tx took too long to sign — submit within 20s of build")
            elif "signature" in str(msg).lower():
                print("   ↳ hint: base58 serialization issue — check _b58encode output length")
            return None

        bundle_id = data.get("result")
        actual_tip = tip_lamports if tip_lamports is not None else JITO_TIP_LAMPORTS
        tip_sol = actual_tip / 1e9
        print(f"⚡ Jito bundle submitted | id={bundle_id} | tip={tip_sol:.4f} SOL")
        return bundle_id

    except Exception as exc:
        print(f"⚠️ Jito submission failed: {exc}")
        return None
