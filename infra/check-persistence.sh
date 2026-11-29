#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --wait postgres rabbitmq seaweedfs
docker compose run --build --rm --no-deps bootstrap
probe=$(docker compose run --rm --no-deps -T bootstrap python -c 'from uuid import uuid4; print(uuid4())')
trap 'docker compose run --rm --no-deps -T bootstrap python -m infra.smoke clean "$probe"' EXIT

docker compose run --rm --no-deps -T bootstrap python -m infra.smoke seed "$probe"
docker compose up -d --force-recreate --wait postgres rabbitmq seaweedfs
docker compose run --rm --no-deps -T bootstrap python -m infra.smoke verify "$probe"
echo "PostgreSQL row, RabbitMQ queues and persistent message, and Bronze object survived container recreation."
