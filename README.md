# @absolutejs/queue-adapters

Storage adapters for [`@absolutejs/queue`](https://github.com/absolutejs/queue) — a
private workspace monorepo. Each adapter is published as its own package and depends
on `@absolutejs/queue`; install only the one for your backend.

| Adapter | Package | Backend | Status |
| --- | --- | --- | --- |
| `postgres/` | `@absolutejs/queue-postgres` | Postgres (Drizzle, `FOR UPDATE SKIP LOCKED`) | ✅ |
| `sqlite/` | `@absolutejs/queue-sqlite` | SQLite | planned |
| `redis/` | `@absolutejs/queue-redis` | Redis | ✅ |

## Why a monorepo

Adapters share the `JobStore` contract from `@absolutejs/queue`. Keeping them in one
workspace means a contract change can update every adapter in a single PR, with one CI
and one `bun install` — while each still publishes independently so consumers pull only
the backend (and its heavy deps) they actually use.

## Develop

```bash
bun install          # installs every workspace member
bun run typecheck    # across all adapters
bun run test         # across all adapters
bun run build        # across all adapters
```

> Each adapter currently dev-links the core via `file:../../queue`. Once
> `@absolutejs/queue` is published, switch these to the published version (the model
> `@absolutejs/voice-adapters` uses).

## License

Apache License 2.0 — each published subpackage ships its own LICENSE.

### Local adapter verification

Run `bun install --frozen-lockfile` then `bash scripts/test-local.sh` from
the root with Docker available. The script starts temporary loopback
PostgreSQL 17 and Redis 7 containers with memory limits, runs the adapter
tests and stops both. The Neon driver uses a test-only local WebSocket
bridge into the same disposable PostgreSQL instance. This exercises its
transport and store behavior without verifying a hosted Neon deployment.
