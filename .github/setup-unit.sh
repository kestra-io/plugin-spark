#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE=docker-compose-ci.yml

docker compose -f "$COMPOSE_FILE" up -d --wait

# Host ports are assigned by Docker, so read the ones actually published.
host_port() {
  local mapping
  mapping=$(docker compose -f "$COMPOSE_FILE" port spark-master "$1")
  local port="${mapping##*:}"
  if [[ ! "$port" =~ ^[0-9]+$ ]]; then
    echo "Unable to read the host port of spark-master:$1 (got '$mapping')" >&2
    exit 1
  fi
  echo "$port"
}

SPARK_MASTER_PORT=$(host_port 7077)
SPARK_REST_PORT=$(host_port 6066)

echo "SPARK_MASTER_PORT=$SPARK_MASTER_PORT"
echo "SPARK_REST_PORT=$SPARK_REST_PORT"

if [[ -n "${GITHUB_ENV:-}" ]]; then
  {
    echo "SPARK_MASTER_PORT=$SPARK_MASTER_PORT"
    echo "SPARK_REST_PORT=$SPARK_REST_PORT"
  } >> "$GITHUB_ENV"
else
  echo "Run locally: export SPARK_MASTER_PORT=$SPARK_MASTER_PORT SPARK_REST_PORT=$SPARK_REST_PORT"
fi
