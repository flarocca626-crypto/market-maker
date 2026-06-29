"""Limit overtrading — cooldown and daily trade cap."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

DATA_DIR = Path(os.getenv("BOT_DATA_DIR", "/app/data"))
GUARD_FILE = DATA_DIR / "trade_guard.json"

TRADE_COOLDOWN_SEC = int(os.getenv("TRADE_COOLDOWN_SEC", "90"))
MAX_TRADES_PER_DAY = int(os.getenv("MAX_TRADES_PER_DAY", "0"))
REACTIVE_MODE = os.getenv("REACTIVE_MODE", "true").lower() in {"1", "true", "yes"}


def _load() -> dict:
    if not GUARD_FILE.exists():
        return {}
    try:
        return json.loads(GUARD_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def _save(state: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    GUARD_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")


def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _reset_daily(state: dict) -> dict:
    if state.get("trade_date") != _today():
        state["trade_date"] = _today()
        state["trade_count"] = 0
    return state


def entry_allowed() -> tuple[bool, str | None]:
    if REACTIVE_MODE:
        state = _reset_daily(_load())
        if state.get("last_exit_at"):
            last_exit = datetime.fromisoformat(state["last_exit_at"])
            elapsed = (datetime.now(timezone.utc) - last_exit).total_seconds()
            if elapsed < TRADE_COOLDOWN_SEC:
                remaining = int(TRADE_COOLDOWN_SEC - elapsed)
                return False, f"re-entry cooldown ({remaining}s)"
        return True, None

    state = _reset_daily(_load())
    _save(state)

    if state.get("last_exit_at"):
        last_exit = datetime.fromisoformat(state["last_exit_at"])
        elapsed = (datetime.now(timezone.utc) - last_exit).total_seconds()
        if elapsed < TRADE_COOLDOWN_SEC:
            remaining = int(TRADE_COOLDOWN_SEC - elapsed)
            return False, f"post-exit cooldown ({remaining}s left)"

    count = int(state.get("trade_count") or 0)
    if MAX_TRADES_PER_DAY > 0 and count >= MAX_TRADES_PER_DAY:
        return False, f"daily cap reached ({MAX_TRADES_PER_DAY} trades)"

    return True, None


def record_entry() -> None:
    state = _reset_daily(_load())
    state["trade_count"] = int(state.get("trade_count") or 0) + 1
    state["last_entry_at"] = datetime.now(timezone.utc).isoformat()
    _save(state)


def record_exit() -> None:
    state = _reset_daily(_load())
    state["last_exit_at"] = datetime.now(timezone.utc).isoformat()
    _save(state)


def status_line() -> str:
    if REACTIVE_MODE:
        return f"reactive flow mode | re-entry cooldown {TRADE_COOLDOWN_SEC}s"
    state = _reset_daily(_load())
    count = int(state.get("trade_count") or 0)
    cap = MAX_TRADES_PER_DAY if MAX_TRADES_PER_DAY > 0 else "∞"
    return f"trades today {count}/{cap} | cooldown {TRADE_COOLDOWN_SEC}s after exit"
