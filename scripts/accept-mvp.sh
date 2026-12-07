#!/usr/bin/env sh
set -eu

project=linkup-accept
cleanup() {
  docker compose -p "$project" -f compose.yaml --env-file .env.example down --remove-orphans -v
}
trap cleanup EXIT INT TERM

docker compose -p "$project" -f compose.yaml --env-file .env.example down --remove-orphans -v
docker compose -p "$project" -f compose.yaml --env-file .env.example up -d --build --wait --wait-timeout 180
MVP_BASE_URL="${MVP_BASE_URL:-http://127.0.0.1:${APP_PORT:-8080}}" python3 scripts/accept_mvp.py
