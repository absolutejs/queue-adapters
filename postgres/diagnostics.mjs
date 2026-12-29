// Static review only. Do not load drivers, connect to databases or print job values.
const from = '@absolutejs/queue-postgres';
const methods = [
	'enqueue',
	'claimDue',
	'failClaim',
	'completeClaim',
	'fail',
	'complete',
	'cancel',
	'retry',
	'get',
	'list',
	'listByKind',
	'reapStuck',
	'oldestDue'
];
const targets = [
	...['', '/drizzle'].flatMap((path) => [
		{
			from: from + path,
			name: 'createPostgresJobJournal',
			methods: ['read', 'scan', 'commit']
		},
		{ from: from + path, name: 'buildPostgresJobStore', methods }
	]),
	...['', '/postgres'].map((path) => ({
		from: from + path,
		name: 'createPostgresJobStore',
		methods
	})),
	...['', '/neon'].map((path) => ({
		from: from + path,
		name: 'createNeonJobStore',
		methods
	}))
];
function inspectQueuePostgres(r, { unknown, absent }) {
	const { call: c, get, pending, errors, warnings } = r;
	const text = (v) => typeof v === 'string' && v.trim().length > 0;
	const whole = Number.isSafeInteger;
	const nonnegative = (v) => whole(v) && v >= 0;
	const positive = (v) => whole(v) && v > 0;
	const arg = (i, k) => c.argumentLiteral(i, k);
	function check(v, k, test = text, optional = false) {
		if (v === absent && optional) return;
		if (v === unknown) pending.add(k);
		else if (!test(v)) errors.add('Check ' + k);
	}
	const optional = (v, k, test) => check(v, k, test, true);
	if (c.method) {
		const m = c.method;
		if (c.name === 'createPostgresJobJournal') {
			check(arg(0), 'tenant');
			if (m === 'scan') {
				check(arg(1), 'kind');
				check(arg(2), 'bucket');
				check(arg(3), 'through', whole);
				check(
					arg(4),
					'limit',
					(v) => nonnegative(v) && v <= 2147483647
				);
			} else {
				check(arg(1), 'job ID');
				if (m === 'commit') {
					check(arg(2), 'prior', (v) => v === null || text(v));
					check(arg(3), 'next');
					check(arg(4), 'kind');
					check(arg(5), 'bucket');
					check(arg(6), 'due', whole);
					optional(arg(7), 'grant', text);
					optional(arg(8), 'validUntil', positive);
					if (
						arg(2) === null &&
						[arg(7), arg(8)].some(
							(v) => v !== absent && v !== unknown
						)
					)
						errors.add(
							'Initial job admission cannot spend a grant or set its expiry'
						);
				}
			}
			return;
		}
		switch (m) {
			case 'enqueue':
				r.text('kind');
				r.required('payload');
				r.optionalText('idempotencyKey');
				r.limit('maxAttempts');
				optional(get('runAt'), 'runAt', whole);
				break;
			case 'claimDue': {
				check(get('now'), 'now', whole);
				check(get('limit'), 'limit', nonnegative);
				r.text('workerId');
				if (get('kinds') !== absent) {
					const items = c.members('kinds', 'list');
					if (!items) {
						if (get('kinds') === unknown) pending.add('kinds');
						else errors.add('List the supported kinds');
					} else
						for (const item of items)
							check(item.literal('$self'), 'kind');
				}
				break;
			}
			case 'reapStuck':
				check(get('leaseMs'), 'leaseMs', positive);
				check(get('now'), 'now', whole);
				break;
			case 'oldestDue':
				check(arg(0), 'now', whole);
				break;
			case 'list':
			case 'listByKind': {
				const i = m === 'list' ? 0 : 1;
				if (i) check(arg(0), 'kind');
				else {
					optional(get('offset'), 'offset', nonnegative);
					r.optionalText('kind');
				}
				optional(arg(i, 'status'), 'status', (v) =>
					['canceled', 'pending', 'claimed', 'done', 'dead'].includes(
						v
					)
				);
				optional(arg(i, 'limit'), 'limit', nonnegative);
				break;
			}
			default: {
				check(arg(0), 'job ID');
				const claim = m.endsWith('Claim');
				if (claim) check(arg(1), 'claimToken');
				if (r.prod && (m === 'fail' || m === 'complete'))
					warnings.add(
						'Use the claim token for worker completion and failure'
					);
				if (m === 'fail' || m === 'failClaim') {
					const i = claim ? 2 : 1;
					check(arg(i, 'error'), 'error');
					optional(
						arg(i, 'dead'),
						'dead',
						(v) => typeof v === 'boolean'
					);
					optional(arg(i, 'retryAt'), 'retryAt', whole);
				}
			}
		}
		return;
	}
	if (c.name === 'createPostgresJobJournal') {
		r.callback('query');
		return;
	}
	const build = c.name === 'buildPostgresJobStore';
	if (build) {
		for (const method of ['select', 'insert', 'update', '$with', 'with'])
			r.callback(method);
	} else {
		const key = c.name === 'createNeonJobStore' ? 'pool' : 'client';
		if (get(key) !== absent) {
			if (key === 'pool') r.methods('pool', 'query', 'connect');
			else r.callback('client');
			if (text(get('connectionString')))
				warnings.add(
					'The supplied ' +
						key +
						' takes precedence over connectionString'
				);
		} else if (get('connectionString') === absent)
			errors.add('Supply connectionString or ' + key);
		if (get('connectionString') !== absent) {
			r.text('connectionString');
			if (text(get('connectionString')))
				try {
					const url = new URL(get('connectionString'));
					if (
						!['postgres:', 'postgresql:'].includes(url.protocol) ||
						!url.hostname
					)
						throw Error();
					if (r.prod && url.password)
						warnings.add(
							'Keep database credentials outside source'
						);
				} catch {
					errors.add('Use a PostgreSQL connectionString');
				}
		}
	}
	const factory = build
		? c.argumentAdapters(1, false)?.[0]
		: c.factory('jobs');
	if (factory?.from === '@absolutejs/queue' && factory.name === 'defineJobs')
		return;
	const jobs = build
		? c.argumentMembers(1, '$self', 'registry')
		: c.members('jobs', 'registry');
	if (!jobs) {
		const value = build ? arg(1) : get('jobs');
		if (value === unknown) pending.add('jobs');
		else errors.add('Provide a job schema map');
	} else {
		if (!jobs.length) errors.add('Define at least one job kind');
		for (const item of jobs) {
			check(item.name, 'job kind');
			if (item.literal('$self') !== unknown)
				errors.add('Supply a schema for each job kind');
			else if (!item.object('$self')) pending.add('job schema');
		}
	}
}
export default {
	contract: 1,
	check(context) {
		if (!context.reviewSource)
			return [
				{
					id: 'source',
					label: 'queue-postgres diagnostics',
					status: 'skip',
					detail: 'Use Doctor 0.147.0 or later for package source checks.'
				}
			];
		return context.reviewSource(targets, inspectQueuePostgres);
	}
};
