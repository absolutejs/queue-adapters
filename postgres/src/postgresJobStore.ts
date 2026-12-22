import type {
	JobDefinition,
	JobMapFromDefinition,
	JobStore
} from '@absolutejs/queue';
import { drizzle } from 'drizzle-orm/postgres-js';
import postgres from 'postgres';
import { buildPostgresJobStore } from './store';

type PostgresClient = ReturnType<typeof postgres>;

export type CreatePostgresJobStoreOptions<Def extends JobDefinition> = {
	jobs: Def;
} & ({ client: PostgresClient } | { connectionString: string });

// Pass an existing postgres.js `client` to share its connection pool, or a
// `connectionString` to let the adapter open its own. `jobs` is your defineJobs
// definition — it types and validates payloads.
export const createPostgresJobStore = <const Def extends JobDefinition>(
	options: CreatePostgresJobStoreOptions<Def>
): JobStore<JobMapFromDefinition<Def>> => {
	const client =
		'client' in options
			? options.client
			: // A database that never answers must not hold the worker's
				// poll forever: give up connecting after 10 s.
				postgres(options.connectionString, {
					connect_timeout: 10,
					prepare: false
				});
	const db = drizzle({ client });

	return buildPostgresJobStore(db, options.jobs);
};
