#!/usr/bin/env bash
# Run from the workspace root. No existing database is used.
set -eo pipefail
unset QUEUE_TEST_NEON_URL
POSTGRES_PASSWORD=$(openssl rand -hex 19)
export POSTGRES_PASSWORD
pg=$(docker run -d --rm --memory=360m --memory-swap=360m --cpus=1 --tmpfs /var/lib/postgresql/data:size=175m -e POSTGRES_PASSWORD -p 127.0.0.1::5432 postgres:17-alpine)
trap 'docker stop "$pg" ${redis:+"$redis"} >/dev/null' EXIT
redis=$(docker run -d --rm --memory=120m --memory-swap=120m --cpus=0.5 -p 127.0.0.1::6379 redis:7-alpine redis-server --save "" --requirepass "$POSTGRES_PASSWORD")
for i in {1..24};do docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null && break;sleep 1;done
export QUEUE_TEST_DATABASE_URL=postgres://postgres:$POSTGRES_PASSWORD@$(docker port "$pg" 5432/tcp)/postgres
export QUEUE_TEST_REDIS_URL=redis://:$POSTGRES_PASSWORD@$(docker port "$redis" 6379/tcp)
export DATABASE_URL=$QUEUE_TEST_DATABASE_URL QUEUE_TEST_POSTGRES_URL=$QUEUE_TEST_DATABASE_URL QUEUE_TEST_BUN_URL=$QUEUE_TEST_DATABASE_URL
(cd redis;bun run typecheck;bun test)
(cd postgres;bun run typecheck;bun test tests/store.test.ts; QUEUE_TEST_NEON_URL="$DATABASE_URL" bun test --preload ./tests/localNeon.mjs)
