import { test, expect } from "bun:test";
import { Redis } from "ioredis";
import { adaptIORedis, createRedisJobStore } from "../src";

const url = process.env.QUEUE_TEST_REDIS_URL;
(url ? test : test.skip)(
  "real Redis serializes parallel producers and claims",
  async () => {
    const keyPrefix = "queue-test:" + crypto.randomUUID() + ":";
    const connections = Array.from(
      { length: 4 },
      () => new Redis(url!, { maxRetriesPerRequest: 1 }),
    );
    const client = connections[0]!;
    try {
      const stores = connections.map((redis) =>
        createRedisJobStore({ keyPrefix, client: adaptIORedis(redis) }),
      );
      await Promise.all(connections.map((redis) => redis.ping()));
      const enqueue = (i: number) =>
        stores[i % stores.length]!.enqueue({
          kind: "work",
          payload: { i },
          runAt: 10,
          idempotencyKey: "one",
        });
      const ids = await Promise.all(
        Array.from({ length: 64 }, (_, i) => enqueue(i)),
      );
      expect(new Set(ids).size).toBe(1);
      expect(await client.keys(keyPrefix + "job:*")).toEqual([
        keyPrefix + "job:" + ids[0],
      ]);
      const badPrefix = keyPrefix + "bad:";
      await client.set(badPrefix + "due", "wrong type");
      const bad = createRedisJobStore({
        client: adaptIORedis(client),
        keyPrefix: badPrefix,
      });
      await expect(
        bad.enqueue({ kind: "work", payload: {}, idempotencyKey: "one" }),
      ).rejects.toThrow("Invalid due index");
      expect(await client.keys(badPrefix + "*")).toEqual([badPrefix + "due"]);
      expect(await client.zcard(keyPrefix + "due")).toBe(1);
      expect(await client.get(keyPrefix + "idempotency:one")).toBe(ids[0]!);
      expect(await stores[0]!.oldestDue!(11)).toEqual({
        kind: "work",
        runAt: 10,
      });
      const claim = () =>
        Promise.all(
          stores.map((store, i) =>
            store.claimDue({ now: 20, limit: 5, workerId: "w" + i }),
          ),
        ).then((jobs) => jobs.flat());
      const claimed = await claim();
      expect(claimed.map((j) => j.id)).toEqual([ids[0]!]);
      await stores[0]!.complete(ids[0]!);
      expect(await enqueue(1)).toBe(ids[0]!);
      expect(await claim()).toHaveLength(0);
      const distinct = await Promise.all(
        stores.map((store) =>
          store.enqueue({ kind: "work", payload: {}, runAt: 10 }),
        ),
      );
      expect(new Set(distinct).size).toBe(4);
      expect(await claim()).toHaveLength(4);
    } finally {
      try {
        let cursor = "0";
        do {
          const [next, keys] = await client.scan(
            cursor,
            "MATCH",
            keyPrefix + "*",
          );
          if (keys.length) await client.del(...keys);
          cursor = next;
        } while (cursor !== "0");
      } finally {
        for (const redis of connections) redis.disconnect();
      }
    }
  },
);

(url ? test : test.skip)(
  "real Redis: fail and complete are atomic, and an unreadable payload is dead-lettered",
  async () => {
    const keyPrefix = "queue-test:" + crypto.randomUUID() + ":";
    const redis = new Redis(url!, { maxRetriesPerRequest: 1 });
    try {
      const store = createRedisJobStore({
        client: adaptIORedis(redis),
        keyPrefix,
      });
      const id = await store.enqueue({ kind: "work", payload: {}, runAt: 10 });
      await store.claimDue({ limit: 5, now: 20, workerId: "w" });
      await store.fail(id, { dead: false, error: "boom", retryAt: 30 });
      expect(await redis.zscore(keyPrefix + "due", id)).toBe("30");
      expect(await redis.zscore(keyPrefix + "claimed", id)).toBeNull();
      expect(await redis.hget(keyPrefix + "job:" + id, "attempts")).toBe("1");
      expect(await redis.hget(keyPrefix + "job:" + id, "lockedBy")).toBeNull();
      await store.claimDue({ limit: 5, now: 40, workerId: "w" });
      await store.complete(id);
      expect(await redis.hget(keyPrefix + "job:" + id, "status")).toBe("done");
      expect(await redis.zcard(keyPrefix + "claimed")).toBe(0);
      // A job deleted while it ran is not recreated by finishing it.
      await store.complete("gone" as typeof id);
      expect(await redis.exists(keyPrefix + "job:gone")).toBe(0);

      const good = await store.enqueue({
        kind: "work",
        payload: { ok: 1 },
        runAt: 50,
      });
      const bad = await store.enqueue({ kind: "work", payload: {}, runAt: 50 });
      await redis.hset(keyPrefix + "job:" + bad, "payload", "{not json");
      const claimed = await store.claimDue({
        limit: 5,
        now: 60,
        workerId: "w",
      });
      expect(claimed.map((job) => job.id)).toEqual([good]);
      expect(await redis.zscore(keyPrefix + "dead", bad)).not.toBeNull();
      expect(await redis.zscore(keyPrefix + "claimed", bad)).toBeNull();
    } finally {
      const keys = await redis.keys(keyPrefix + "*");
      if (keys.length > 0) await redis.del(...keys);
      redis.disconnect();
    }
  },
);
