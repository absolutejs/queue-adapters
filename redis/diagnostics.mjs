// Structural checks only. Never issue a command or expose tenant or payload values.
const from = "@absolutejs/queue-redis";
const targets = [
  { from, name: "adaptIORedis", methods: ["eval", "zrangebyscore"] },
  {
    from,
    name: "createRedisJobStore",
    methods: [
      "enqueue",
      "claimDue",
      "reapStuck",
      "get",
      "complete",
      "fail",
      "oldestDue",
    ],
  },
  { from, name: "createRedisJobJournal", methods: ["read", "scan", "commit"] },
];
function inspectQueueRedis(r, { unknown, absent }) {
  const { call: c, get, pending, errors, warnings } = r;
  const text = (v) => typeof v === "string" && v.trim().length > 0;
  const whole = Number.isSafeInteger;
  const nonnegative = (v) => whole(v) && v >= 0;
  const positive = (v) => whole(v) && v > 0;
  const arg = (i, k) => c.argumentLiteral(i, k);
  function check(v, k, test = text, optional = false) {
    if (v === absent && optional) return;
    if (v === unknown) pending.add(k);
    else if (!test(v)) errors.add("Check " + k);
  }
  const optional = (v, k, test) => check(v, k, test, true);
  const m = c.method;
  if (c.name === "adaptIORedis") {
    if (!m) {
      r.callback("call");
      r.callback("hgetall");
      return;
    }
    if (m === "eval") {
      check(arg(0), "script");
      for (const i of [1, 2]) {
        const list = c.argumentMembers(i, "$self", "list");
        if (!list) check(arg(i), "array of keys or arguments", () => false);
        else
          for (const item of list)
            check(
              item.literal("$self"),
              "Redis string",
              (v) => typeof v === "string",
            );
      }
    } else {
      check(arg(0), "key");
      for (const i of [1, 2])
        check(arg(i), "score", (v) => Number.isFinite(v) || text(v));
      if ((arg(3) === absent) !== (arg(4) === absent))
        errors.add("Supply offset and count together");
      optional(arg(3), "offset", nonnegative);
      optional(arg(4), "count", nonnegative);
    }
    return;
  }
  const journal = c.name === "createRedisJobJournal";
  if (!m) {
    const f = c.factory("client");
    if (f?.from !== from || f.name !== "adaptIORedis")
      r.methods(
        "client",
        ...(journal ? ["eval"] : ["eval", "hgetall", "zcard", "zrangebyscore"]),
      );
    if (journal) {
      check(get("persistent"), "persistent", (v) => v === true);
      optional(get("prefix"), "prefix", (v) => text(v) && !/[{}]/.test(v));
    } else {
      r.optionalText("keyPrefix");
      if (r.prod && get("keyPrefix") === absent)
        warnings.add(
          "Confirm the default Redis keyPrefix is isolated per environment",
        );
    }
    return;
  }
  if (journal) {
    check(arg(0), "tenant");
    if (m === "scan") {
      check(arg(1), "kind");
      check(arg(2), "bucket", (v) =>
        ["pending", "leased", "review"].includes(v),
      );
      check(arg(3), "through", whole);
      check(arg(4), "limit", (v) => positive(v) && v <= 1000);
    } else {
      check(arg(1), "job ID");
      if (m === "commit") {
        check(arg(2), "prior", (v) => v === null || text(v));
        check(arg(3), "next");
        check(arg(4), "kind");
        check(arg(5), "bucket", (v) =>
          ["pending", "leased", "review", "done", "canceled"].includes(v),
        );
        check(arg(6), "due", whole);
        optional(arg(7), "grant", text);
        optional(arg(8), "validUntil", positive);
      }
    }
    return;
  }
  switch (m) {
    case "enqueue":
      r.text("kind");
      r.required("payload");
      r.optionalText("idempotencyKey");
      r.limit("maxAttempts");
      optional(get("runAt"), "runAt", whole);
      break;
    case "claimDue":
      check(get("now"), "now", whole);
      check(get("limit"), "limit", nonnegative);
      r.text("workerId");
      if (get("kinds") === unknown && !r.structured("kinds"))
        pending.add("kinds");
      if (
        get("kinds") !== absent &&
        (get("kinds") !== unknown || r.structured("kinds"))
      )
        warnings.add(
          "Redis claims do not filter kinds. Use separate queue prefixes for distinct worker sets",
        );
      break;
    case "reapStuck":
      check(get("leaseMs"), "leaseMs", positive);
      check(get("now"), "now", whole);
      break;
    case "oldestDue":
      check(arg(0), "now", whole);
      break;
    default:
      check(arg(0), "job ID");
      if (m === "fail") {
        check(arg(1, "error"), "error");
        optional(arg(1, "dead"), "dead", (v) => typeof v === "boolean");
        optional(arg(1, "retryAt"), "retryAt", whole);
      }
  }
}
export default {
  contract: 1,
  check(context) {
    if (!context.reviewSource)
      return [
        {
          id: "source",
          label: "queue-redis diagnostics",
          status: "skip",
          detail: "Use Doctor 0.147.0 or later for package source checks.",
        },
      ];
    return context.reviewSource(targets, inspectQueueRedis);
  },
};
