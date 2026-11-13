#!/usr/bin/env zsh

PROJECT_ROOT="$(cd "$(dirname "${(%):-%x}")/.." && pwd)"

if [[ ! -f "$PROJECT_ROOT/.env" ]]; then
  echo "Error: .env file not found at $PROJECT_ROOT/.env" >&2
  return 1
fi

set -a
source "$PROJECT_ROOT/.env"
local_status=$?
set +a

if ((local_status != 0)); then
  echo "Error: failed to load .env" >&2
  return 1
fi

if [[ -z "${DATABASE_URL:-}" ]]; then
  echo "Error: DATABASE_URL is not configured" >&2
  return 1
fi

echo "Environment loaded"
