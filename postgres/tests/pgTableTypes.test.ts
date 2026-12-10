import { describe, expect, test } from 'bun:test';
import { is } from 'drizzle-orm';
import { PgTable } from 'drizzle-orm/pg-core';
import { queueJobsTable, queueSchema } from '../src/drizzle';

// Typecheck-level guard: the exported table must stay assignable to the
// installed drizzle-orm's PgTable (rc.5+ table config carries `isAlias`).
// `tsc --noEmit` covers this file, so a stale table type fails the typecheck.
const asPgTable: PgTable = queueJobsTable;
const schemaTables: Record<string, PgTable> = queueSchema;

describe('drizzle table types', () => {
	test('queueJobsTable is a PgTable of the installed drizzle-orm', () => {
		expect(is(asPgTable, PgTable)).toBe(true);
		expect(Object.values(schemaTables).every((t) => is(t, PgTable))).toBe(
			true
		);
	});
});
