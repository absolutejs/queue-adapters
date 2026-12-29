import type { RedisCommandClient } from "./index";
const swap = `
local old=redis.call('HGET',KEYS[1],ARGV[1])
if (old or '')~=ARGV[2] then return 0 end
local untilMs=tonumber(ARGV[7])
if untilMs>0 then
 local t=redis.call('TIME')
 if tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000)>=untilMs then return 0 end
end
if ARGV[6]~='' and redis.call('HEXISTS',KEYS[2],ARGV[6])==1 then return 0 end
for i=3,5 do
 local kind=redis.call('TYPE',KEYS[i]).ok
 if kind~='none' and kind~='zset' then return redis.error_reply('invalid job index') end
end
if ARGV[6]~='' then redis.call('HSET',KEYS[2],ARGV[6],ARGV[1]) end
redis.call('HSET',KEYS[1],ARGV[1],ARGV[3])
for i=3,5 do
 if i==tonumber(ARGV[4]) then redis.call('ZADD',KEYS[i],ARGV[5],ARGV[1])
 else redis.call('ZREM',KEYS[i],ARGV[1]) end
end
return 1`;
const scan = `
local ids=redis.call('ZRANGEBYSCORE',KEYS[2],'-inf',ARGV[1],'LIMIT',0,ARGV[2])
if #ids==0 then return {} end
return redis.call('HMGET',KEYS[1],unpack(ids))`;
/** One cluster slot per tenant. The host must configure durable, non-evicting storage. */
export function createRedisJobJournal(options: {
  client: Pick<RedisCommandClient, "eval">;
  persistent: true;
  prefix?: string;
}) {
  const { client, prefix = "absolute:operations" } = options;
  if (options.persistent !== true || !prefix || /[{}]/.test(prefix))
    throw Error("Expected persistent Redis namespace");
  const base = (tenant: string) =>
    prefix + ":{" + encodeURIComponent(tenant) + "}:";
  const buckets = ["pending", "leased", "review"];
  const indexes = (tenant: string, kind: string) =>
    buckets.map((b) => base(tenant) + b + ":" + encodeURIComponent(kind));
  return {
    durable: true as const,
    async read(tenant: string, id: string) {
      const row = await client.eval(
        "return redis.call('HGET',KEYS[1],ARGV[1])",
        [base(tenant) + "jobs"],
        [id],
      );
      if (row === null || typeof row === "string") return row;
      throw Error("Invalid job reply");
    },
    async scan(
      tenant: string,
      kind: string,
      bucket: string,
      through: number,
      limit: number,
    ) {
      const index = indexes(tenant, kind)[buckets.indexOf(bucket)];
      if (!index || !Number.isInteger(limit) || limit <= 0 || limit > 1000)
        throw Error("Invalid scan");
      const rows = await client.eval(
        scan,
        [base(tenant) + "jobs", index],
        [String(through), String(limit)],
      );
      if (!Array.isArray(rows) || !rows.every((v) => typeof v === "string"))
        throw Error("Invalid job index");
      return rows as string[];
    },
    async commit(
      tenant: string,
      id: string,
      prior: string | null,
      next: string,
      kind: string,
      bucket: string,
      due: number,
      grant?: string,
      validUntil?: number,
    ) {
      // A Lua error after HSET does not roll back the body or a spent grant.
      if (!Number.isSafeInteger(due)) throw new RangeError("due");
      if (
        validUntil !== undefined &&
        (!Number.isSafeInteger(validUntil) || validUntil <= 0)
      )
        throw new RangeError("validUntil");
      const key = base(tenant);
      const result = await client.eval(
        swap,
        [key + "jobs", key + "grants", ...indexes(tenant, kind)],
        [
          id,
          prior ?? "",
          next,
          String(3 + buckets.indexOf(bucket)),
          String(due),
          grant ?? "",
          String(validUntil ?? 0),
        ],
      );
      if (result !== 1 && result !== 0) throw Error("Invalid commit reply");
      return result === 1;
    },
  };
}
