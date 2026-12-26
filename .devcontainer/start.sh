#!/usr/bin/env bash
# Prepares a codespace: builds both images and starts the receiver, PostgreSQL and Prometheus.
set -euo pipefail
cd "$(dirname "$0")/.."
until docker info >/dev/null 2>&1; do sleep 1; done # the daemon starts together with the container
[ -e .env ] || (umask 077 && printf 'POSTGRES_PASSWORD=%s\nWEBHOOK_SECRETS=%s\n' "$(openssl rand -hex 24)" "$(openssl rand -hex 32)" >.env)
docker build -t payout-replay .
docker compose up -d --build --wait --quiet-pull receiver prometheus
