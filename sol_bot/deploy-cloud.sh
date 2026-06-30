#!/usr/bin/env bash
# One-command cloud deploy for sol_bot (Linux VPS / Railway shell / etc.)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

SECRETS_FILE="${SECRETS_FILE:-$SCRIPT_DIR/sol_bot.env}"
DATA_DIR="${DATA_DIR:-$SCRIPT_DIR/data}"
export SECRETS_FILE DATA_DIR

if [[ ! -f "$SECRETS_FILE" ]]; then
  echo "Missing secrets file: $SECRETS_FILE"
  echo ""
  echo "Copy your Windows secrets to the server, e.g.:"
  echo "  scp C:\\secrets\\sol_bot.env root@YOUR_SERVER:$SECRETS_FILE"
  echo ""
  echo "Or create from the template:"
  echo "  cp .env.example sol_bot.env && nano sol_bot.env"
  exit 1
fi

# shellcheck disable=SC1090
set -a
source "$SECRETS_FILE"
set +a

if [[ -z "${SOLANA_RPC_URL:-}" || -z "${SOLANA_PRIVATE_KEY:-}" ]]; then
  echo "sol_bot.env must set SOLANA_RPC_URL and SOLANA_PRIVATE_KEY"
  exit 1
fi

mkdir -p "$DATA_DIR"

if [[ ! -f "$DATA_DIR/catalysts.json" && -f catalysts.example.json ]]; then
  cp catalysts.example.json "$DATA_DIR/catalysts.json"
  echo "Initialized $DATA_DIR/catalysts.json from example"
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "Docker is not installed. On Ubuntu:"
  echo "  apt update && apt install -y docker.io docker-compose-plugin"
  exit 1
fi

COMPOSE="docker compose"
if ! docker compose version >/dev/null 2>&1; then
  COMPOSE="docker-compose"
fi

echo "Building solana-stealth-bot..."
$COMPOSE build

echo "Stopping any existing trading-bot..."
$COMPOSE down --remove-orphans 2>/dev/null || true
docker rm -f trading-bot 2>/dev/null || true

echo "Starting trading-bot (secrets: $SECRETS_FILE, data: $DATA_DIR)..."
$COMPOSE up -d

echo ""
$COMPOSE ps
echo ""
echo "Monitor:  docker logs -f trading-bot"
echo "Position: $DATA_DIR/position.json"
echo ""
echo "Cloud tip: HELIUS_FLOW_TRANSPORT=logs works without a public webhook URL."
echo "Stop local bot first if migrating from Windows (docker rm -f trading-bot)."
