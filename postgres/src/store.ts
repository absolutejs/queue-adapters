import {
	assertValidPayload,
	compileJobValidators,
	createJobId,
	DEFAULT_MAX_ATTEMPTS
} from '@absolutejs/queue';
import type {
	Job,
	JobDefinition,
	JobId,
	JobMap,
	JobMapFromDefinition,
	JobStatus,
	JobStore
} from '@absolutejs/queue';
import { and, asc, desc, eq, inArray, isNotNull, lte, sql } from 'drizzle-orm';
import type { PgAsyncDatabase } from 'drizzle-orm/pg-core';
import { queueJobsTable, type QueueJobRow } from './schema';

// Accepts any Drizzle Postgres database (postgres-js, node-postgres, …).
// drizzle 1.0: the base async db class is PgAsyncDatabase (was PgDatabase<…>).
type AnyPgDatabase = PgAsyncDatabase<any, any>;

const toJob = <Jobs extends JobMap>(row: QueueJobRow): Job<Jobs> => ({
	claimToken: row.claimToken ?? undefined,
	attempts: row.attempts,
	createdAt: row.createdAt,
	id: row.id as JobId,
	idempotencyKey: row.idempotencyKey ?? undefined,
	kind: row.kind as keyof Jobs,
	lastError: row.lastError ?? undefined,
	lockedAt: row.lockedAt ?? undefined,
	lockedBy: row.lockedBy ?? undefined,
	maxAttempts: row.maxAttempts,
	payload: row.payload as Jobs[keyof Jobs],
	runAt: row.runAt,
	status: row.status,
	updatedAt: row.updatedAt
});

export const buildPostgresJobStore = <
	const Def extends JobDefinition,
	DB extends AnyPgDatabase
>(
	db: DB,
	definition: Def
): JobStore<JobMapFromDefinition<Def>> => {
	type Jobs = JobMapFromDefinition<Def>;
	const validators = compileJobValidators(definition);

	return {
		supportsKindFiltering: true,
		cancel: async (id) => {
			const updated = await db
				.update(queueJobsTable)
				.set({
					claimToken: null,
					lockedAt: null,
					lockedBy: null,
					status: 'canceled',
					updatedAt: Date.now()
				})
				.where(
					and(
						eq(queueJobsTable.id, id),
						inArray(queueJobsTable.status, ['pending', 'claimed'])
					)
				)
				.returning({ id: queueJobsTable.id });

			return updated.length > 0;
		},
		claimDue: async ({ kinds, limit, now, workerId }) => {
			// Keep selection and mutation in one statement. An interrupted claim
			// must not schedule a client-side rollback on an already closed socket.
			if (!Number.isSafeInteger(limit) || limit < 0)
				throw new RangeError('limit');
			if (!limit) return [];
			const due = db.$with('due').as(
				db
					.select({ id: queueJobsTable.id })
					.from(queueJobsTable)
					.where(
						and(
							eq(queueJobsTable.status, 'pending'),
							inArray(
								queueJobsTable.kind,
								Object.keys(definition).filter(
									(kind) =>
										kinds === undefined ||
										kinds.includes(kind)
								)
							),
							lte(queueJobsTable.runAt, now)
						)
					)
					.orderBy(asc(queueJobsTable.runAt), asc(queueJobsTable.id))
					.limit(limit)
					.for('update', { skipLocked: true })
			);
			const claimed = await db
				.with(due)
				.update(queueJobsTable)
				.set({
					claimToken: sql`gen_random_uuid()::text`,
					lockedAt: now,
					lockedBy: workerId,
					status: 'claimed',
					updatedAt: now
				})
				.where(
					inArray(
						queueJobsTable.id,
						db.select({ id: due.id }).from(due)
					)
				)
				.returning();
			return claimed.map((row) => toJob<Jobs>(row));
		},
		completeClaim: async (id, claimToken) => {
			const updated = await db
				.update(queueJobsTable)
				.set({
					claimToken: null,
					lockedAt: null,
					lockedBy: null,
					status: 'done',
					updatedAt: Date.now()
				})
				.where(
					and(
						eq(queueJobsTable.id, id),
						eq(queueJobsTable.status, 'claimed'),
						eq(queueJobsTable.claimToken, claimToken)
					)
				)
				.returning({ id: queueJobsTable.id });
			return updated.length > 0;
		},
		failClaim: async (id, claimToken, { dead, error, retryAt }) => {
			const updated = await db
				.update(queueJobsTable)
				.set({
					attempts: sql`${queueJobsTable.attempts} + 1`,
					lastError: error,
					claimToken: null,
					lockedAt: null,
					lockedBy: null,
					status: dead ? 'dead' : 'pending',
					updatedAt: Date.now(),
					...(retryAt === undefined ? {} : { runAt: retryAt })
				})
				.where(
					and(
						eq(queueJobsTable.id, id),
						eq(queueJobsTable.status, 'claimed'),
						eq(queueJobsTable.claimToken, claimToken)
					)
				)
				.returning({ id: queueJobsTable.id });
			return updated.length > 0;
		},
		complete: async (id) => {
			await db
				.update(queueJobsTable)
				.set({
					claimToken: null,
					lockedBy: null,
					lockedAt: null,
					status: 'done',
					updatedAt: Date.now()
				})
				.where(eq(queueJobsTable.id, id));
		},
		oldestDue: async (now) => {
			// Every kind counts: a job no worker handles is late as well.
			const [row] = await db
				.select({
					kind: queueJobsTable.kind,
					runAt: queueJobsTable.runAt
				})
				.from(queueJobsTable)
				.where(
					and(
						eq(queueJobsTable.status, 'pending'),
						lte(queueJobsTable.runAt, now)
					)
				)
				.orderBy(asc(queueJobsTable.runAt))
				.limit(1);
			return row === undefined
				? undefined
				: { kind: row.kind, runAt: Number(row.runAt) };
		},
		countByStatus: async () => {
			const rows = await db
				.select({
					count: sql<number>`count(*)::int`,
					status: queueJobsTable.status
				})
				.from(queueJobsTable)
				.groupBy(queueJobsTable.status);
			const counts: Record<JobStatus, number> = {
				canceled: 0,
				claimed: 0,
				dead: 0,
				done: 0,
				pending: 0
			};
			for (const row of rows) counts[row.status] = Number(row.count);

			return counts;
		},
		enqueue: async (input) => {
			assertValidPayload(
				validators.get(String(input.kind)),
				String(input.kind),
				input.payload
			);

			const now = Date.now();
			const id = createJobId();
			const values = {
				attempts: 0,
				createdAt: now,
				id,
				idempotencyKey: input.idempotencyKey ?? null,
				kind: input.kind as string,
				maxAttempts: input.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
				payload: sql<unknown>`${JSON.stringify(input.payload)}::text::jsonb`,
				runAt: input.runAt ?? now,
				status: 'pending' as const,
				updatedAt: now
			};

			if (input.idempotencyKey === undefined) {
				await db.insert(queueJobsTable).values(values);

				return id;
			}

			// Atomic dedupe: the partial unique index guarantees one active job
			// per key even under concurrent enqueues. On conflict, return the
			// existing one.
			// The conflicting job can finish before the lookup. Retry admission
			// in that case, never returning an ID that was not persisted.
			for (let attempt = 0; attempt < 3; attempt++) {
				const inserted = await db
					.insert(queueJobsTable)
					.values(values)
					.onConflictDoNothing({
						target: queueJobsTable.idempotencyKey,
						where: sql`${queueJobsTable.status} in ('pending', 'claimed')`
					})
					.returning({ id: queueJobsTable.id });
				if (inserted[0]) return inserted[0].id as JobId;

				const [existing] = await db
					.select({ id: queueJobsTable.id })
					.from(queueJobsTable)
					.where(
						and(
							eq(
								queueJobsTable.idempotencyKey,
								input.idempotencyKey
							),
							inArray(queueJobsTable.status, [
								'pending',
								'claimed'
							])
						)
					)
					.limit(1);

				if (existing) return existing.id as JobId;
			}
			throw new Error(
				'Queue admission changed repeatedly. Retry with the same idempotency key.'
			);
		},
		fail: async (id, { dead, error, retryAt }) => {
			await db
				.update(queueJobsTable)
				.set({
					claimToken: null,
					attempts: sql`${queueJobsTable.attempts} + 1`,
					lastError: error,
					lockedAt: null,
					lockedBy: null,
					status: dead ? 'dead' : 'pending',
					updatedAt: Date.now(),
					...(retryAt === undefined ? {} : { runAt: retryAt })
				})
				.where(eq(queueJobsTable.id, id));
		},
		get: async (id) => {
			const [row] = await db
				.select()
				.from(queueJobsTable)
				.where(eq(queueJobsTable.id, id))
				.limit(1);

			return row ? toJob<Jobs>(row) : undefined;
		},
		list: async (options) => {
			const condition = and(
				options?.status === undefined
					? undefined
					: eq(queueJobsTable.status, options.status),
				options?.kind === undefined
					? undefined
					: eq(queueJobsTable.kind, options.kind)
			);
			const rows = await db
				.select()
				.from(queueJobsTable)
				.where(condition)
				.orderBy(desc(queueJobsTable.createdAt))
				.limit(options?.limit ?? 100)
				.offset(options?.offset ?? 0);

			return rows.map((row) => toJob<Jobs>(row));
		},
		listByKind: async (kind, options) => {
			const rows = await db
				.select()
				.from(queueJobsTable)
				.where(
					options?.status === undefined
						? eq(queueJobsTable.kind, kind as string)
						: and(
								eq(queueJobsTable.kind, kind as string),
								eq(queueJobsTable.status, options.status)
							)
				)
				.limit(options?.limit ?? 1000);

			return rows.map((row) => toJob<Jobs>(row)) as Job<
				Jobs,
				typeof kind
			>[];
		},
		reapStuck: async ({ leaseMs, now }) => {
			const reaped = await db
				.update(queueJobsTable)
				.set({
					claimToken: null,
					attempts: sql`${queueJobsTable.attempts} + 1`,
					lastError: 'Worker lease expired before completion.',
					lockedAt: null,
					lockedBy: null,
					status: sql`case when ${queueJobsTable.attempts} + 1 >= ${queueJobsTable.maxAttempts} then 'dead' else 'pending' end`,
					updatedAt: now
				})
				.where(
					and(
						eq(queueJobsTable.status, 'claimed'),
						isNotNull(queueJobsTable.lockedAt),
						lte(sql`${queueJobsTable.lockedAt} + ${leaseMs}`, now)
					)
				)
				.returning({ id: queueJobsTable.id });

			return reaped.length;
		},
		retry: async (id) => {
			const updated = await db
				.update(queueJobsTable)
				.set({
					claimToken: null,
					attempts: 0,
					lastError: null,
					lockedAt: null,
					lockedBy: null,
					runAt: Date.now(),
					status: 'pending',
					updatedAt: Date.now()
				})
				.where(eq(queueJobsTable.id, id))
				.returning({ id: queueJobsTable.id });

			return updated.length > 0;
		}
	};
};
