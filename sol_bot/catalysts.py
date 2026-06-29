"""Manual catalyst overrides — edit catalysts.json in the bot data dir."""

from __future__ import annotations

import json
import os
from datetime import date
from pathlib import Path

DATA_DIR = Path(os.getenv("BOT_DATA_DIR", "/app/data"))
CATALYSTS_FILE = Path(os.getenv("CATALYSTS_FILE", str(DATA_DIR / "catalysts.json")))


def load_catalysts(path: Path | None = None) -> dict:
    path = path or CATALYSTS_FILE
    if not path.exists():
        return {"items": [], "fomo_keywords": [], "risk_off_keywords": [], "risk_off_symbols": []}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"items": [], "fomo_keywords": [], "risk_off_keywords": [], "risk_off_symbols": []}


def _parse_expires(raw: str | None) -> date | None:
    if not raw:
        return None
    try:
        return date.fromisoformat(str(raw)[:10])
    except ValueError:
        return None


def active_catalysts(data: dict | None = None) -> list[dict]:
    data = data or load_catalysts()
    today = date.today()
    out = []
    for item in data.get("items") or []:
        exp = _parse_expires(item.get("expires"))
        if exp and today > exp:
            continue
        out.append(item)
    return out


def catalyst_bias_for_symbol(symbol: str, data: dict | None = None) -> str | None:
    sym = symbol.upper()
    for item in active_catalysts(data):
        if (item.get("symbol") or "").upper() == sym:
            return (item.get("bias") or "").lower() or None
    return None


def catalyst_note_for_symbol(symbol: str, data: dict | None = None) -> str | None:
    sym = symbol.upper()
    for item in active_catalysts(data):
        if (item.get("symbol") or "").upper() == sym:
            return item.get("note")
    return None


def expired_catalyst_for_symbol(symbol: str, data: dict | None = None) -> bool:
    sym = symbol.upper()
    today = date.today()
    for item in (data or load_catalysts()).get("items") or []:
        if (item.get("symbol") or "").upper() != sym:
            continue
        exp = _parse_expires(item.get("expires"))
        if exp and today > exp:
            return True
    return False


def is_risk_off_symbol(symbol: str, data: dict | None = None) -> bool:
    sym = symbol.upper()
    data = data or load_catalysts()
    blocked = {s.upper() for s in (data.get("risk_off_symbols") or [])}
    return sym in blocked


def entry_allowed(symbol: str, data: dict | None = None) -> tuple[bool, str | None]:
    data = data or load_catalysts()
    sym = symbol.upper()
    if is_risk_off_symbol(sym, data):
        return False, "risk-off symbol"
    bias = catalyst_bias_for_symbol(sym, data)
    if bias == "short":
        return False, "catalyst short bias"
    return True, catalyst_note_for_symbol(sym, data)


def exit_reason(symbol: str, data: dict | None = None) -> str | None:
    data = data or load_catalysts()
    sym = symbol.upper()
    if is_risk_off_symbol(sym, data):
        return "catalyst risk-off symbol"
    if catalyst_bias_for_symbol(sym, data) == "short":
        return "catalyst short bias"
    if expired_catalyst_for_symbol(sym, data):
        return "catalyst expired"
    return None


def summarize_active(data: dict | None = None) -> list[str]:
    notes = []
    for item in active_catalysts(data):
        notes.append(f"{item.get('symbol')}: {item.get('bias')} — {item.get('note', '')}")
    return notes
