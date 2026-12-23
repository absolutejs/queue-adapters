/** One primary database, independent of the legacy queue_jobs table. */
export const protectedJobMigration = `
CREATE TABLE IF NOT EXISTS absolute_queue_operations(
 tenant text NOT NULL, id text NOT NULL, kind text NOT NULL, bucket text NOT NULL,
 due bigint NOT NULL, body text NOT NULL, PRIMARY KEY(tenant,id));
CREATE INDEX IF NOT EXISTS absolute_queue_operations_due
 ON absolute_queue_operations(tenant, kind, bucket, due, id);
CREATE TABLE IF NOT EXISTS absolute_queue_grants(
 tenant text NOT NULL, grant_id text NOT NULL, job text NOT NULL, PRIMARY KEY(tenant,grant_id));
`;

export function createPostgresJobJournal(options: {
	query: (
		sql: string,
		args: string[]
	) => Promise<readonly Record<string, unknown>[]>;
}) {
	const { query } = options;
	return {
		durable: true as const,
		async read(tenant: string, id: string) {
			const [row] = await query(
				'SELECT body FROM absolute_queue_operations WHERE tenant=$1 AND id=$2',
				[tenant, id]
			);
			return row ? String(row.body) : null;
		},
		async scan(
			tenant: string,
			kind: string,
			bucket: string,
			through: number,
			limit: number
		) {
			const rows = await query(
				'SELECT body FROM absolute_queue_operations WHERE tenant=$1 AND kind=$2 AND bucket=$3 AND due<=$4::bigint ORDER BY due,id LIMIT $5::int',
				[tenant, kind, bucket, String(through), String(limit)]
			);
			return rows.map((r) => String(r.body));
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
			validUntil?: number
		) {
			const args = [tenant, id, kind, bucket, String(due), next];
			if (prior === null) {
				if (grant !== undefined || validUntil !== undefined)
					throw Error('Unexpected job admission');
				return (
					(
						await query(
							'INSERT INTO absolute_queue_operations(tenant,id,kind,bucket,due,body) VALUES ($1,$2,$3,$4,$5::bigint,$6) ON CONFLICT DO NOTHING RETURNING id',
							args
						)
					).length === 1
				);
			}
			// Lock before checking server time. The unique grant insert rolls back
			// with the state transition on conflicts, including across different jobs.
			const rows = await query(
				`WITH held AS MATERIALIZED (
 SELECT id FROM absolute_queue_operations WHERE tenant=$1 AND id=$2 AND kind=$3 AND body=$7 FOR UPDATE
 ), changed AS (
 UPDATE absolute_queue_operations AS j SET bucket=$4,due=$5::bigint,body=$6
 FROM held WHERE j.tenant=$1 AND j.id=held.id AND j.body=$7
 AND ($8::bigint=0 OR extract(epoch FROM clock_timestamp())*1000<$8::bigint) RETURNING j.id
 ), spent AS (
 INSERT INTO absolute_queue_grants(tenant,grant_id,job) SELECT $1,$9::text,id FROM changed WHERE $9::text<>'' )
 SELECT id FROM changed`,
				[...args, prior, String(validUntil ?? 0), grant ?? '']
			);
			return rows.length === 1;
		}
	};
}
