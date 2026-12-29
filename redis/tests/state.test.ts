import { test, expect } from "bun:test";
import { Redis } from "ioredis";
import {
  adaptIORedis,
  createRedisJobJournal,
  createRedisJobStore,
} from "../src";
const url = process.env.QUEUE_TEST_REDIS_URL;
for (const scenario of [
  "limit",
  "missing due",
  "missing claim",
  "dead",
  "journal",
])
  test.skipIf(!url)(
    "real Redis preserves queue state for " + scenario,
    async () => {
      const keyPrefix = "fixture:" + crypto.randomUUID() + ":";
      const redis = new Redis(url!);
      try {
        const client = adaptIORedis(redis);
        const store = createRedisJobStore({ client, keyPrefix });
        const claim = (limit: number) =>
          store.claimDue({ limit, workerId: "fixture", now: 2 });
        const id = await store.enqueue({ kind: "work", payload: {}, runAt: 1 });
        const key = keyPrefix + "job:" + id;
        if (scenario === "limit") {
          await expect(claim(-1)).rejects.toThrow(RangeError);
          expect(await claim(0)).toEqual([]);
          expect((await store.get!(id))?.status).toBe("pending");
        } else if (scenario === "missing due") {
          await redis.del(key);
          expect(await claim(1)).toEqual([]);
          expect(await redis.exists(key)).toBe(0);
          expect(await redis.zcard(keyPrefix + "claimed")).toBe(0);
        } else if (scenario === "missing claim") {
          await claim(1);
          await redis.del(key);
          expect(await store.reapStuck({ leaseMs: 1, now: 4 })).toBe(0);
          expect(await redis.exists(key)).toBe(0);
          expect(await redis.zcard(keyPrefix + "due")).toBe(0);
        } else if (scenario === "dead") {
          await store.fail(id, { dead: true, error: "failed" });
          expect(await claim(1)).toEqual([]);
          expect((await store.get!(id))?.status).toBe("dead");
          expect(await redis.zcard(keyPrefix + "due")).toBe(0);
          await store.fail(id, { dead: false, error: "retry", retryAt: 2 });
          expect(await redis.zcard(keyPrefix + "dead")).toBe(0);
          await store.fail(id, { dead: true, error: "failed" });
          await store.complete(id);
          expect(await redis.zcard(keyPrefix + "dead")).toBe(0);
        } else {
          const journal = createRedisJobJournal({
            client,
            persistent: true,
            prefix: keyPrefix,
          });
          await expect(
            journal.commit("t", "id", null, "row", "work", "pending", NaN),
          ).rejects.toThrow();
          await expect(
            journal.commit(
              "t",
              "id",
              null,
              "row",
              "work",
              "pending",
              1,
              "g",
              NaN,
            ),
          ).rejects.toThrow();
          expect(await journal.read("t", "id")).toBeNull();
        }
      } finally {
        const keys = await redis.keys(keyPrefix + "*");
        if (keys.length) await redis.del(...keys);
        redis.disconnect();
      }
    },
  );
