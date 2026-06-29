"""
Append-only CSV trade log.  One row per completed round-trip.
File: /app/data/trades.csv  (persists across container restarts via volume).

Columns:
  opened_at, closed_at, symbol, mint, entry_price, exit_price,
  pnl_pct, pnl_usd, trade_usd, hold_minutes, exit_reason,
  entry_sig, exit_sig
"""

from __future__ import annotations

import csv
import os
from datetime import datetime, timezone
from pathlib import Path

DATA_DIR = Path(os.getenv("BOT_DATA_DIR", "/app/data"))
LOG_FILE = DATA_DIR / "trades.csv"

_HEADERS = [
    "opened_at",
    "closed_at",
    "symbol",
    "mint",
    "entry_price",
    "exit_price",
    "pnl_pct",
    "pnl_usd",
    "trade_usd",
    "hold_minutes",
    "exit_reason",
    "entry_sig",
    "exit_sig",
]


def _ensure_file() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not LOG_FILE.exists():
        with LOG_FILE.open("w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(_HEADERS)


def log_trade(
    *,
    symbol: str,
    mint: str,
    opened_at: str,
    entry_price: float,
    exit_price: float,
    trade_usd: float,
    exit_reason: str,
    entry_sig: str,
    exit_sig: str,
) -> None:
    _ensure_file()
    closed_at = datetime.now(timezone.utc).isoformat()

    # Hold time
    try:
        opened_dt = datetime.fromisoformat(opened_at)
        hold_minutes = (datetime.now(timezone.utc) - opened_dt).total_seconds() / 60
    except Exception:
        hold_minutes = 0.0

    pnl_pct = ((exit_price - entry_price) / entry_price * 100) if entry_price > 0 else 0.0
    pnl_usd = trade_usd * pnl_pct / 100

    row = [
        opened_at,
        closed_at,
        symbol,
        mint,
        f"{entry_price:.10f}",
        f"{exit_price:.10f}",
        f"{pnl_pct:.2f}",
        f"{pnl_usd:.4f}",
        f"{trade_usd:.2f}",
        f"{hold_minutes:.1f}",
        exit_reason,
        entry_sig,
        exit_sig,
    ]
    with LOG_FILE.open("a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow(row)

    emoji = "✅" if pnl_pct >= 0 else "🔴"
    print(
        f"{emoji} TRADE LOGGED | {symbol} | "
        f"entry ${entry_price:.6f} → exit ${exit_price:.6f} | "
        f"P&L {pnl_pct:+.2f}% (${pnl_usd:+.2f}) | "
        f"held {hold_minutes:.1f}m | {exit_reason}"
    )


def print_summary() -> None:
    """Print a quick P&L summary to stdout."""
    if not LOG_FILE.exists():
        print("📊 No trades logged yet.")
        return
    trades: list[dict] = []
    with LOG_FILE.open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            trades.append(row)
    if not trades:
        print("📊 No trades logged yet.")
        return
    total = len(trades)
    wins = sum(1 for t in trades if float(t["pnl_pct"]) >= 0)
    total_pnl = sum(float(t["pnl_usd"]) for t in trades)
    hit_rate = wins / total * 100 if total else 0
    avg_hold = sum(float(t["hold_minutes"]) for t in trades) / total if total else 0
    print(
        f"📊 Trades: {total} | Hit rate: {hit_rate:.0f}% ({wins}W/{total-wins}L) | "
        f"Total P&L: ${total_pnl:+.2f} | Avg hold: {avg_hold:.1f}m"
    )
