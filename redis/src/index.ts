/**
 * @absolutejs/queue-redis — Redis-backed `JobStore` for
 * `@absolutejs/queue`. Sibling to `@absolutejs/queue-postgres` for
 * shops running Redis instead of (or alongside) Postgres.
 *
 * **Storage layout** (all keys parameterized by `keyPrefix`, default
 *  `"absolutejs:queue:"`):
 *
 *   - `<prefix>job:<id>` — Redis HASH per job; stores the full record.
 *   - `<prefix>due` — Redis ZSET keyed by `runAt`. Workers `ZRANGEBYSCORE`
 *     up to `now` to find claimable jobs.
 *   - `<prefix>claimed` — Redis ZSET keyed by `lockedAt + leaseMs`.
 *     `reapStuck` finds entries whose lease has expired
 *     (`ZRANGEBYSCORE -inf <now>`).
 *   - `<prefix>idempotency:<key>` — STRING mapping idempotency key →
 *     job id, set inside the enqueue script so a second enqueue with the same key returns
 *     the existing id.
 *   - `<prefix>kind:<kind>` — SET of job ids by kind. Optional;
 *     populated only when `countByStatus` is called (lazy index).
 *
 * **Atomic claim via Lua.** `claimDue` runs a Lua script that
 * atomically: (1) ZRANGEBYSCORE due 0 now LIMIT 0 N, (2) ZREM each from
 * due, (3) ZADD each to claimed with `lockedAt + leaseMs` score,
 * (4) HSET each job's status/lockedAt/lockedBy, (5) returns the
 * resulting hash payloads. Without Lua, two concurrent workers could
 * race the ZRANGEBYSCORE → ZREM gap and both think they own the same
 * job. With Lua, the entire 5-step sequence is one atomic operation.
 *
 * **Driver compatibility.** Same narrow-interface approach as
 * `sync-bus-redis`. The adapter takes a `RedisCommandClient` with the
 * minimal command set we use; both `ioredis` and `node-redis` v4+
 * structurally satisfy it. See README for wirings.
 *
 * **v0.0.1 surface coverage** (relative to `JobStore` from
 * `@absolutejs/queue`):
 *
 *   - Required: `enqueue`, `claimDue`, `complete`, `fail`, `reapStuck` ✓
 *   - Optional: `get` ✓, `countByStatus` ✓
 *   - Optional: `cancel`, `list`, `listByKind`, `retry` — deferred to
 *     0.1.0 (less hot; lazy indexing required).
 */

import { createJobId } from "@absolutejs/queue";
import type {
  ClaimDueOptions,
  FailOptions,
  Job,
  JobId,
  JobMap,
  JobStatus,
  JobStore,
  ReapStuckOptions,
} from "@absolutejs/queue";

/**
 * Minimal Redis command surface. Adapters for ioredis and node-redis v4+
 * structurally satisfy this (their typed wrappers expose the same
 * names + signatures). Reads/writes pass through as strings.
 */
export type RedisCommandClient = {
  hset: (key: string, fields: Record<string, string>) => Promise<unknown>;
  hgetall: (key: string) => Promise<Record<string, string> | null>;
  hdel: (key: string, ...fields: string[]) => Promise<unknown>;
  del: (...keys: string[]) => Promise<unknown>;
  zadd: (key: string, score: number, member: string) => Promise<unknown>;
  zrem: (key: string, ...members: string[]) => Promise<unknown>;
  zrangebyscore: (
    key: string,
    min: number | string,
    max: number | string,
    offset?: number,
    count?: number,
  ) => Promise<string[]>;
  zcard: (key: string) => Promise<number>;
  sadd: (key: string, ...members: string[]) => Promise<unknown>;
  srem: (key: string, ...members: string[]) => Promise<unknown>;
  set: (key: string, value: string, mode?: "NX") => Promise<string | null>;
  get: (key: string) => Promise<string | null>;
  scard: (key: string) => Promise<number>;
  smembers: (key: string) => Promise<string[]>;
  /**
   * Execute a Lua script with the given KEYS and ARGV. Both ioredis
   * (`eval(script, numkeys, ...keysAndArgs)`) and node-redis
   * (`EVAL` via `sendCommand` or its scripting API) satisfy this
   * via adapter wrapping — see README.
   */
  eval: (script: string, keys: string[], args: string[]) => Promise<unknown>;
};

// ioredis expects the number of keys before EVAL arguments and an explicit
// LIMIT token for score ranges. Preserve method receivers for all commands.
export function adaptIORedis(redis: {
  call(command: string, ...args: string[]): Promise<unknown>;
  hgetall(key: string): Promise<Record<string, string>>;
}): RedisCommandClient {
  const send = <T>(command: string, ...args: string[]) =>
    redis.call(command, ...args) as Promise<T>;
  return {
    hset: (key, values) => send("HSET", key, ...Object.entries(values).flat()),
    hgetall: (key) => redis.hgetall(key),
    hdel: (key, ...fields) => send("HDEL", key, ...fields),
    del: (...keys) => send("DEL", ...keys),
    zadd: (key, score, member) => send("ZADD", key, String(score), member),
    zrem: (key, ...members) => send("ZREM", key, ...members),
    zrangebyscore: (key, min, max, offset, count) =>
      send(
        "ZRANGEBYSCORE",
        key,
        String(min),
        String(max),
        ...(offset !== undefined && count !== undefined
          ? ["LIMIT", String(offset), String(count)]
          : []),
      ),
    zcard: (key) => send("ZCARD", key),
    sadd: (key, ...members) => send("SADD", key, ...members),
    srem: (key, ...members) => send("SREM", key, ...members),
    set: (key, value, mode) => send("SET", key, value, ...(mode ? [mode] : [])),
    get: (key) => send("GET", key),
    scard: (key) => send("SCARD", key),
    smembers: (key) => send("SMEMBERS", key),
    eval: (script, keys, args) =>
      send("EVAL", script, String(keys.length), ...keys, ...args),
  };
}

export type CreateRedisJobStoreOptions = {
  /** The Redis client. See README for ioredis / node-redis wiring. */
  client: RedisCommandClient;
  /**
   * Key prefix. Default `'absolutejs:queue:'`. Use a tenant- or
   * env-scoped prefix to isolate multiple stores on the same Redis.
   */
  keyPrefix?: string;
};

const DEFAULT_KEY_PREFIX = "absolutejs:queue:";
const DEFAULT_MAX_ATTEMPTS = 5;

const fields = {
  attempts: "attempts",
  createdAt: "createdAt",
  id: "id",
  idempotencyKey: "idempotencyKey",
  kind: "kind",
  lastError: "lastError",
  lockedAt: "lockedAt",
  lockedBy: "lockedBy",
  maxAttempts: "maxAttempts",
  payload: "payload",
  runAt: "runAt",
  status: "status",
  updatedAt: "updatedAt",
} as const;

// Redis scripts serialize callers but do not roll back writes on error.
// Check key types and the score before creating anything.
const ENQUEUE_LUA = `
if KEYS[3] then
 local prior = redis.call('GET', KEYS[3])
 if prior then return prior end
end
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'zset' then return redis.error_reply('Invalid due index') end
if redis.call('EXISTS', KEYS[2]) ~= 0 then return redis.error_reply('Job id collision') end
if not tonumber(ARGV[2]) then return redis.error_reply('Invalid job time') end
redis.call('HSET', KEYS[2], unpack(ARGV, 3))
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
if KEYS[3] then redis.call('SET', KEYS[3], ARGV[1]) end
return ARGV[1]
`;

/**
 * Atomic claim Lua. KEYS[1] = due ZSET, KEYS[2] = claimed ZSET,
 * KEYS[3] = job-key prefix (`<prefix>job:` — we concatenate ids on the
 * Lua side rather than threading them as ARGV). ARGV[1] = now,
 * ARGV[2] = limit, ARGV[3] = workerId, ARGV[4] = leaseMs.
 *
 * Returns a flat list of HGETALL payloads: each job is a sequence of
 * (field, value) pairs in the array — the caller stitches them back
 * to JS objects.
 */
const CLAIM_LUA = `
local dueKey = KEYS[1]
local claimedKey = KEYS[2]
local jobKeyPrefix = KEYS[3]
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local workerId = ARGV[3]
local leaseMs = tonumber(ARGV[4])

local ids = redis.call('ZRANGEBYSCORE', dueKey, '-inf', now, 'LIMIT', 0, limit)
local result = {}
for i, id in ipairs(ids) do
    redis.call('ZREM', dueKey, id)
    if redis.call('HGET', jobKeyPrefix .. id, 'status') == 'pending' then
        redis.call('ZADD', claimedKey, now + leaseMs, id)
        redis.call('HSET', jobKeyPrefix .. id,
            'status', 'claimed',
            'lockedAt', tostring(now),
            'lockedBy', workerId,
            'updatedAt', tostring(now))
        local job = redis.call('HGETALL', jobKeyPrefix .. id)
        table.insert(result, job)
    end
end
return result
`;

/**
 * Atomic completion. KEYS[1] = claimed ZSET, KEYS[2] = due ZSET,
 * KEYS[3] = the job hash, KEYS[4] = dead ZSET. ARGV = id, now. One script, so a connection that
 * drops halfway can't leave a job out of every index (where nothing would
 * ever reap or retry it). A job that no longer exists is not recreated.
 */
const COMPLETE_LUA = `
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
if redis.call('EXISTS', KEYS[3]) == 0 then return 0 end
redis.call('HSET', KEYS[3], 'status', 'done', 'updatedAt', ARGV[2])
redis.call('HDEL', KEYS[3], 'lockedAt', 'lockedBy')
return 1
`;

/**
 * Atomic failure. KEYS[1] = claimed ZSET, KEYS[2] = due ZSET, KEYS[3] =
 * dead ZSET, KEYS[4] = the job hash. ARGV[1] = id, ARGV[2] = now, ARGV[3]
 * = '1' when the job gave up, ARGV[4] = the error, ARGV[5] = retry time or
 * ''. Before 0.2.0 this was six commands after removing the claim: one
 * failing left the job in no index, so it was never retried.
 */
const FAIL_LUA = `
redis.call('ZREM', KEYS[1], ARGV[1])
if redis.call('EXISTS', KEYS[4]) == 0 then return 0 end
local attempts = tonumber(redis.call('HGET', KEYS[4], 'attempts')) or 0
local dead = ARGV[3] == '1'
redis.call('HSET', KEYS[4],
    'status', dead and 'dead' or 'pending',
    'updatedAt', ARGV[2],
    'lastError', ARGV[4],
    'attempts', tostring(attempts + 1))
if ARGV[5] ~= '' then redis.call('HSET', KEYS[4], 'runAt', ARGV[5]) end
redis.call('HDEL', KEYS[4], 'lockedAt', 'lockedBy')
if dead then
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZADD', KEYS[3], ARGV[2], ARGV[1])
else
    redis.call('ZREM', KEYS[3], ARGV[1])
    local runAt = tonumber(redis.call('HGET', KEYS[4], 'runAt')) or tonumber(ARGV[2])
    redis.call('ZADD', KEYS[2], runAt, ARGV[1])
end
return 1
`;

/**
 * Atomic reap Lua. KEYS[1] = claimed ZSET, KEYS[2] = due ZSET,
 * KEYS[3] = job-key prefix. ARGV[1] = now, ARGV[2] = the latest claim
 * time whose lease has expired (`now - leaseMs`; claimed scores are the
 * claim time). Moves every expired claim back to `due`. Returns the
 * count moved.
 */
const REAP_LUA = `
local claimedKey = KEYS[1]
local dueKey = KEYS[2]
local jobKeyPrefix = KEYS[3]
local now = tonumber(ARGV[1])
local moved = 0
local expiredBefore = tonumber(ARGV[2] or ARGV[1])

local ids = redis.call('ZRANGEBYSCORE', claimedKey, '-inf', expiredBefore)
for i, id in ipairs(ids) do
    redis.call('ZREM', claimedKey, id)
    if redis.call('HGET', jobKeyPrefix .. id, 'status') == 'claimed' then
        -- Restore to due at the job's runAt so it's picked up immediately.
        local runAtStr = redis.call('HGET', jobKeyPrefix .. id, 'runAt')
        local runAt = tonumber(runAtStr) or now
        redis.call('ZADD', dueKey, runAt, id)
        redis.call('HDEL', jobKeyPrefix .. id, 'lockedAt', 'lockedBy')
        redis.call('HSET', jobKeyPrefix .. id, 'status', 'pending', 'updatedAt', tostring(now))
        moved = moved + 1
    end
end
return moved
`;

const hashToJob = <Jobs extends JobMap>(
  hash: Record<string, string> | null,
): Job<Jobs> | undefined => {
  if (hash === null || Object.keys(hash).length === 0) return undefined;
  const get = (name: string): string | undefined => hash[name];
  const payloadRaw = get(fields.payload);
  const job: Job<Jobs> = {
    attempts: Number(get(fields.attempts) ?? 0),
    createdAt: Number(get(fields.createdAt) ?? 0),
    id: get(fields.id) as JobId,
    kind: get(fields.kind) as keyof Jobs,
    maxAttempts: Number(get(fields.maxAttempts) ?? DEFAULT_MAX_ATTEMPTS),
    payload: (payloadRaw !== undefined
      ? JSON.parse(payloadRaw)
      : undefined) as Jobs[keyof Jobs],
    runAt: Number(get(fields.runAt) ?? 0),
    status: (get(fields.status) ?? "pending") as JobStatus,
    updatedAt: Number(get(fields.updatedAt) ?? 0),
  };
  const idempotencyKey = get(fields.idempotencyKey);
  if (idempotencyKey !== undefined) job.idempotencyKey = idempotencyKey;
  const lastError = get(fields.lastError);
  if (lastError !== undefined) job.lastError = lastError;
  const lockedAt = get(fields.lockedAt);
  if (lockedAt !== undefined) job.lockedAt = Number(lockedAt);
  const lockedBy = get(fields.lockedBy);
  if (lockedBy !== undefined) job.lockedBy = lockedBy;
  return job;
};

/**
 * Parse a Lua-returned flat array (sequence of HGETALL payloads,
 * where each payload is itself a flat array of (field, value) pairs)
 * into Job objects.
 */
const parseClaimResult = <Jobs extends JobMap>(
  result: unknown[],
): { jobs: Job<Jobs>[]; unreadable: JobId[] } => {
  const jobs: Job<Jobs>[] = [];
  const unreadable: JobId[] = [];
  for (const entry of result) {
    if (!Array.isArray(entry)) continue;
    const hash: Record<string, string> = {};
    for (let i = 0; i < entry.length; i += 2) {
      const key = entry[i];
      const value = entry[i + 1];
      if (typeof key === "string" && typeof value === "string") {
        hash[key] = value;
      }
    }
    try {
      const job = hashToJob<Jobs>(hash);
      if (job !== undefined) jobs.push(job);
    } catch {
      if (hash[fields.id]) unreadable.push(hash[fields.id] as JobId);
    }
  }
  return { jobs, unreadable };
};

export const createRedisJobStore = <Jobs extends JobMap>(
  options: CreateRedisJobStoreOptions,
): JobStore<Jobs> => {
  const { client } = options;
  const prefix = options.keyPrefix ?? DEFAULT_KEY_PREFIX;
  const dueKey = `${prefix}due`;
  const claimedKey = `${prefix}claimed`;
  // Jobs that gave up, scored by when (0.1.0); counted by countByStatus.
  const deadKey = `${prefix}dead`;
  const jobKeyPrefix = `${prefix}job:`;
  const idempotencyKeyPrefix = `${prefix}idempotency:`;
  const jobKey = (id: JobId): string => `${jobKeyPrefix}${id}`;

  const encodeJob = (job: Job<Jobs>) => {
    const hash: Record<string, string> = {
      [fields.attempts]: String(job.attempts),
      [fields.createdAt]: String(job.createdAt),
      [fields.id]: job.id,
      [fields.kind]: String(job.kind),
      [fields.maxAttempts]: String(job.maxAttempts),
      [fields.payload]: JSON.stringify(job.payload),
      [fields.runAt]: String(job.runAt),
      [fields.status]: job.status,
      [fields.updatedAt]: String(job.updatedAt),
    };
    if (job.idempotencyKey !== undefined) {
      hash[fields.idempotencyKey] = job.idempotencyKey;
    }
    if (job.lastError !== undefined) {
      hash[fields.lastError] = job.lastError;
    }
    if (job.lockedAt !== undefined) {
      hash[fields.lockedAt] = String(job.lockedAt);
    }
    if (job.lockedBy !== undefined) {
      hash[fields.lockedBy] = job.lockedBy;
    }
    return Object.entries(hash).flat();
  };

  const failJob = (id: JobId, { dead, error, retryAt }: FailOptions) =>
    client.eval(
      FAIL_LUA,
      [claimedKey, dueKey, deadKey, jobKey(id)],
      [
        id,
        String(Date.now()),
        dead ? "1" : "0",
        error,
        retryAt === undefined ? "" : String(retryAt),
      ],
    );

  return {
    claimDue: async ({ limit, now, workerId }: ClaimDueOptions) => {
      // Redis treats a negative LIMIT count as unbounded.
      if (!Number.isSafeInteger(limit) || limit < 0)
        throw new RangeError("limit");
      if (limit === 0) return [];
      const result = await client.eval(
        CLAIM_LUA,
        [dueKey, claimedKey, jobKeyPrefix],
        [String(now), String(limit), workerId, String(0)],
      );
      if (!Array.isArray(result))
        throw Object.assign(new Error("Invalid Redis claim reply"), {
          queueFailure: "invalid",
        });
      const { jobs, unreadable } = parseClaimResult<Jobs>(result);
      // A job whose stored payload can't be decoded would otherwise
      // fail the whole batch after the script claimed it, and the
      // batch would be reaped and claimed again forever.
      for (const id of unreadable)
        await failJob(id, {
          dead: true,
          error: "The stored job payload could not be decoded",
        });
      return jobs;
    },

    complete: async (id: JobId) => {
      await client.eval(
        COMPLETE_LUA,
        [claimedKey, dueKey, jobKey(id), deadKey],
        [id, String(Date.now())],
      );
    },

    countByStatus: async () => {
      // Counts what the structured ZSETs hold: due (pending),
      // claimed and dead. done and canceled keep no index (it would
      // grow without bound) and read 0.
      const [pending, claimed, dead] = await Promise.all([
        client.zcard(dueKey),
        client.zcard(claimedKey),
        client.zcard(deadKey),
      ]);
      return {
        canceled: 0,
        claimed,
        dead,
        done: 0,
        pending,
      };
    },

    oldestDue: async (now: number) => {
      const [id] = await client.zrangebyscore(dueKey, "-inf", now, 0, 1);
      if (id === undefined) return undefined;
      const hash = await client.hgetall(jobKey(id as JobId));
      const runAt = Number(hash?.[fields.runAt]);
      return {
        kind: hash?.[fields.kind] ?? "unknown",
        runAt: Number.isFinite(runAt) ? runAt : now,
      };
    },

    enqueue: async (input) => {
      const now = Date.now();
      const id = createJobId();
      const job: Job<Jobs> = {
        attempts: 0,
        createdAt: now,
        id,
        kind: input.kind,
        maxAttempts: input.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
        payload: input.payload,
        runAt: input.runAt ?? now,
        status: "pending",
        updatedAt: now,
      };
      if (input.idempotencyKey !== undefined) {
        job.idempotencyKey = input.idempotencyKey;
      }
      if (!Number.isFinite(job.runAt)) throw new RangeError("Invalid runAt");
      const keys = [dueKey, jobKey(id)];
      if (job.idempotencyKey !== undefined)
        keys.push(idempotencyKeyPrefix + job.idempotencyKey);
      const result = await client.eval(ENQUEUE_LUA, keys, [
        id,
        String(job.runAt),
        ...encodeJob(job),
      ]);
      if (typeof result !== "string" || !result)
        throw new Error("Invalid Redis enqueue reply");
      return result as JobId;
    },

    fail: async (id: JobId, { dead, error, retryAt }: FailOptions) => {
      await failJob(id, { dead, error, retryAt });
    },

    get: async (id: JobId) => {
      const hash = await client.hgetall(jobKey(id));
      return hashToJob<Jobs>(hash);
    },

    reapStuck: async ({ leaseMs, now }: ReapStuckOptions) => {
      // Claimed scores are the claim time (CLAIM_LUA gets a lease of
      // 0), so a claim has expired once its score is <= now - leaseMs.
      // Before 0.1.0 this reaped every claim older than `now`: a job
      // running past one poll went back to due and could run twice.
      const result = await client.eval(
        REAP_LUA,
        [claimedKey, dueKey, jobKeyPrefix],
        [String(now), String(now - leaseMs)],
      );
      return typeof result === "number" ? result : 0;
    },
  };
};
export * from "./jobJournal";
