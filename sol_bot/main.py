"""Backward-compatible entrypoint — use bot.py directly."""

from bot import main_loop
import asyncio

if __name__ == "__main__":
    asyncio.run(main_loop())
