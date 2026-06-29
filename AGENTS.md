# AGENTS.md

## Cursor Cloud specific instructions

### Scope

This environment is set up for the **`sol_bot/`** Python project only (a Solana
flow-driven trading bot). The Haskell/Cardano market-maker at the repo root
(`geniusyield-*` packages, `cabal.project`, `flake.nix`) is intentionally **out
of scope** and is not built or tested here.

### `sol_bot` — what it is

`sol_bot/` is an async Python (3.12) bot that watches Solana whale flow and
places Jupiter swaps. Single entrypoint: `python bot.py` (or `main.py`, which
just calls `bot.main_loop`). Supporting modules: `scanner.py` (DexScreener
market data), `helius_flow.py` / `flow_listener.py` (Helius logs/whale flow),
`catalysts.py`, `trade_guard.py`, `pool_watcher.py`, `jito_executor.py`,
`trade_logger.py`.

### Environment / how to run

- A virtualenv lives at `sol_bot/.venv` (created during setup, persisted in the
  snapshot). Activate with `source sol_bot/.venv/bin/activate`. Dependencies
  come from `sol_bot/requirements.txt`.
- `bot.py` **raises at import** unless `SOLANA_RPC_URL` and `SOLANA_PRIVATE_KEY`
  are set. There is no `.env` committed; copy values into env or a local
  `sol_bot/.env` (gitignored).
- `BOT_DATA_DIR` defaults to `/app/data` (the Docker path). When running
  locally you must override it, e.g. `export BOT_DATA_DIR=/workspace/sol_bot/data`,
  or state files (`position.json`, `trade_guard.json`, `flow_prices.json`) fail
  to write.
- Python buffers stdout when piped; run with `python -u` (or `PYTHONUNBUFFERED=1`)
  to see live logs through `tee`/timeouts.

### Safety caveat (important)

Running `bot.py` with a **funded** wallet places **real on-chain trades**. The
live test scripts `rpc_test.py` and `jito_test.py` each submit a real ~$1 USDC
swap. To exercise the runtime safely, run with a freshly generated keypair
(`python -c "from solders.keypair import Keypair; print(str(Keypair()))"`) and a
public RPC (`https://api.mainnet-beta.solana.com`): the bot boots, reads the
zero balance, and pauses with "SOL gas low" without trading. Set
`HELIUS_FLOW_ENABLED=false` to avoid needing a Helius API key.

### Tests / checks

- Offline core-logic test: `python gate_test.py` validates the swarm/whale
  entry gate. It assumes single-whale config — run it with
  `WHALE_BUY_MIN_USD=500 SWARM_OTHER_WALLETS=0` to get the intended 3/3 PASS
  (otherwise the default `SWARM_OTHER_WALLETS=2` correctly blocks lone signals).
- The other `*_test.py` scripts (`rpc_test`, `jito_test`, `ws_test`,
  `verify_prices`) require live network and/or secrets (Helius key, funded
  wallet) — they are not offline unit tests.
- No Python linter/formatter is configured in the repo; `python -m py_compile *.py`
  is a quick syntax sanity check.
