import { describe, expect, test } from 'bun:test';
import { Type } from 'typebox';
import { manifest } from '../src/manifest';

describe('manifest schemas use typebox 1.x', () => {
	test('settings is a typebox 1.x object schema', () => {
		expect(Type.IsObject(manifest.settings)).toBe(true);
	});

	test('every implementation settings schema is a typebox 1.x object schema', () => {
		for (const implementation of manifest.implements ?? []) {
			if (implementation.settings === undefined) continue;
			expect({
				factory: implementation.factory,
				isObject: Type.IsObject(implementation.settings)
			}).toEqual({ factory: implementation.factory, isObject: true });
		}
	});

	test('every tool input is a typebox 1.x object or union schema', () => {
		for (const [name, tool] of Object.entries(manifest.tools ?? {})) {
			expect({
				isObjectOrUnion:
					Type.IsObject(tool.input) || Type.IsUnion(tool.input),
				tool: name
			}).toEqual({ isObjectOrUnion: true, tool: name });
		}
	});
});
