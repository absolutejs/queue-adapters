import { test, expect } from "bun:test";
import { Redis } from "ioredis";
import { adaptIORedis, createRedisJobJournal } from "../src";
const url = process.env.QUEUE_TEST_REDIS_URL;
test.skipIf(!url)(
  "protected Redis jobs fence transitions and grants",
  async () => {
    const db = new Redis(url!);
    try {
      const j = createRedisJobJournal({
        client: adaptIORedis(db),
        persistent: true,
      });
      const t = crypto.randomUUID(),
        now = Date.now();
      const insert = (id: string) =>
        j.commit(t, id, null, "row", "email", "pending", now);
      expect(
        (await Promise.all([insert("a"), insert("a")])).filter(Boolean),
      ).toHaveLength(1);
      expect(await j.read(t, "a")).toBe("row");
      expect(await j.read(t + "x", "a")).toBeNull();
      expect(await j.scan(t, "email", "pending", now, 10)).toEqual(["row"]);
      expect(
        await j.commit(
          t,
          "a",
          "row",
          "late",
          "email",
          "leased",
          now,
          "grant",
          now - 1,
        ),
      ).toBe(false);
      const claim = (id: string) =>
        j.commit(
          t,
          id,
          "row",
          "owned",
          "email",
          "leased",
          now,
          "grant",
          now + 60000,
        );
      expect(
        (await Promise.all([claim("a"), claim("a")])).filter(Boolean),
      ).toHaveLength(1);
      expect(await insert("b")).toBe(true);
      expect(await claim("b").catch(() => false)).toBe(false);
      expect(await j.read(t, "b")).toBe("row");
      expect(
        await j.commit(t, "a", "owned", "uncertain", "email", "review", now),
      ).toBe(true);
      expect(await j.scan(t, "email", "leased", now, 10)).toEqual([]);
      expect(await j.scan(t, "email", "review", now, 10)).toEqual([
        "uncertain",
      ]);
      expect(
        await j.commit(t, "a", "owned", "stale", "email", "pending", now),
      ).toBe(false);
      expect(
        await j.commit(t, "a", "uncertain", "confirmed", "email", "done", now),
      ).toBe(true);
      expect(await j.scan(t, "email", "review", now, 10)).toEqual([]);
      expect(await insert("a")).toBe(false);
    } finally {
      db.disconnect();
    }
  },
);
