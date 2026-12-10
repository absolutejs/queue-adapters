import { describe, expect, test } from "bun:test";
import { Type } from "typebox";
import { Value } from "typebox/value";
import { manifest } from "../src/manifest";

describe("manifest schemas use typebox 1.x", () => {
  test("settings is a typebox 1.x object schema", () => {
    expect(Type.IsObject(manifest.settings)).toBe(true);
  });

  test("implementation settings are typebox 1.x and apply their defaults", () => {
    const settings = manifest.implements?.[0]?.settings;
    expect(manifest.implements?.[0]?.factory).toBe("createRedisJobStore");
    if (settings === undefined)
      throw new Error("createRedisJobStore declares no settings schema");
    expect(Type.IsObject(settings)).toBe(true);
    expect(Value.Default(settings, {})).toEqual({
      keyPrefix: "absolutejs:queue:",
    });
  });

  test("every tool input is a typebox 1.x object or union schema", () => {
    for (const [name, tool] of Object.entries(manifest.tools ?? {})) {
      expect({
        isObjectOrUnion: Type.IsObject(tool.input) || Type.IsUnion(tool.input),
        tool: name,
      }).toEqual({ isObjectOrUnion: true, tool: name });
    }
  });
});
