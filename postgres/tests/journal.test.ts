import { test, expect } from 'bun:test';
import postgres from 'postgres';
import {
	createPostgresJobJournal,
	protectedJobMigration
} from '../src/jobJournal';
const url = process.env.QUEUE_TEST_DATABASE_URL;
test.skipIf(!url)(
	'protected PostgreSQL jobs fence transitions and grants',
	async () => {
		const db = postgres(url!, { max: 3 });
		try {
			await db.unsafe(protectedJobMigration);
			const j = createPostgresJobJournal({
				query: async (sql, args) => db.unsafe(sql, args)
			});
			const t = crypto.randomUUID(),
				now = Date.now();
			const insert = (id: string) =>
				j.commit(t, id, null, 'row', 'email', 'pending', now);
			expect(
				(await Promise.all([insert('a'), insert('a')])).filter(Boolean)
			).toHaveLength(1);
			expect(await j.read(t, 'a')).toBe('row');
			expect(await j.read(t + 'x', 'a')).toBeNull();
			expect(await j.scan(t, 'email', 'pending', now, 10)).toEqual([
				'row'
			]);
			expect(
				await j.commit(
					t,
					'a',
					'row',
					'late',
					'email',
					'leased',
					now,
					'grant',
					now - 1
				)
			).toBe(false);
			const claim = (id: string) =>
				j.commit(
					t,
					id,
					'row',
					'owned',
					'email',
					'leased',
					now,
					'grant',
					now + 60000
				);
			expect(
				(await Promise.all([claim('a'), claim('a')])).filter(Boolean)
			).toHaveLength(1);
			expect(await insert('b')).toBe(true);
			expect(await claim('b').catch(() => false)).toBe(false);
			expect(await j.read(t, 'b')).toBe('row');
			expect(
				await j.commit(
					t,
					'a',
					'owned',
					'uncertain',
					'email',
					'review',
					now
				)
			).toBe(true);
			expect(await j.scan(t, 'email', 'leased', now, 10)).toEqual([]);
			expect(await j.scan(t, 'email', 'review', now, 10)).toEqual([
				'uncertain'
			]);
			expect(
				await j.commit(
					t,
					'a',
					'owned',
					'stale',
					'email',
					'pending',
					now
				)
			).toBe(false);
			expect(
				await j.commit(
					t,
					'a',
					'uncertain',
					'confirmed',
					'email',
					'done',
					now
				)
			).toBe(true);
			expect(await j.scan(t, 'email', 'review', now, 10)).toEqual([]);
			expect(await insert('a')).toBe(false);
		} finally {
			await db.end();
		}
	}
);
