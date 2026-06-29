from datetime import datetime, timezone
from helius_flow import FlowSignal
from flow_listener import _recent_signals, consume_swarm_buy_signal
from scanner import ENTRY_MINTS, PINNED_TOKEN_LABELS

hype_mint = next(m for m, s in PINNED_TOKEN_LABELS.items() if s == "HYPE")

# Test 1: signal WITH wallet
_recent_signals.append(FlowSignal(
    mint=hype_mint, symbol="HYPE", usd_estimate=1200.0, token_amount=50.0,
    signature="TEST_WITH_WALLET", source="test", side="buy",
    wallet="Abc123Wallet",
    received_at=datetime.now(timezone.utc).isoformat(),
))
r1 = consume_swarm_buy_signal(ENTRY_MINTS)
print(f"Test 1 (wallet set)   : {'PASS' if r1 else 'FAIL'} — {r1.symbol + ' $' + str(int(r1.usd_estimate)) if r1 else 'blocked'}")

# Test 2: signal WITHOUT wallet (the previously broken case)
_recent_signals.append(FlowSignal(
    mint=hype_mint, symbol="HYPE", usd_estimate=800.0, token_amount=30.0,
    signature="TEST_NO_WALLET", source="test", side="buy",
    wallet=None,
    received_at=datetime.now(timezone.utc).isoformat(),
))
r2 = consume_swarm_buy_signal(ENTRY_MINTS)
print(f"Test 2 (wallet=None)  : {'PASS' if r2 else 'FAIL'} — {r2.symbol + ' $' + str(int(r2.usd_estimate)) if r2 else 'blocked'}")

# Test 3: below $500 threshold — must be blocked
_recent_signals.append(FlowSignal(
    mint=hype_mint, symbol="HYPE", usd_estimate=200.0, token_amount=10.0,
    signature="TEST_BELOW_MIN", source="test", side="buy",
    wallet="SomeWallet",
    received_at=datetime.now(timezone.utc).isoformat(),
))
r3 = consume_swarm_buy_signal(ENTRY_MINTS)
print(f"Test 3 (below $500)   : {'CORRECTLY BLOCKED' if not r3 else 'WRONGLY PASSED'}")
print("All tests complete.")
