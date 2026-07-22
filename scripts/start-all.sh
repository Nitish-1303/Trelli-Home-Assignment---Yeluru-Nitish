#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

python -m app.workers.order_worker &
python -m app.workers.shipping_worker &
uvicorn app.api.main:app --reload
