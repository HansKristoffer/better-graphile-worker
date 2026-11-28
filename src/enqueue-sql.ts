import type { AddJobsJobSpec, TaskSpec } from 'graphile-worker'
import type { PoolClient } from 'pg'
import { quoteSchemaName } from './schema-name.js'

/** Driver-neutral SQL: scalar parameters only, so pg, Prisma and others run it alike. */
export type SqlStatement = {
	text: string
	values: (string | number | boolean | null)[]
}

const ID_COLUMN = 'jobs.id::text AS id'

/**
 * How often to rerun an enqueue that returned no job for a key. Graphile's keyed upsert
 * frees a running job's key and then skips a job a worker locked in between; the rerun
 * sees that lock and frees the key.
 */
export const JOB_KEY_RACE_RERUNS = 2

function timestamp(value: TaskSpec['runAt']): string | null {
	if (value === undefined || value === null) return null
	return value instanceof Date ? value.toISOString() : String(value)
}

/** The single SQL path for `add_job`, shared by immediate and prepared enqueue. */
export function addJobSql(
	schema: string,
	identifier: string,
	payload: unknown,
	spec: TaskSpec = {},
	select = ID_COLUMN
): SqlStatement {
	return {
		text: `SELECT ${select} FROM ${quoteSchemaName(schema)}.add_job(
	identifier := $1::text, payload := $2::json, queue_name := $3::text,
	run_at := $4::timestamptz, max_attempts := $5::int, job_key := $6::text,
	priority := $7::int,
	flags := (SELECT array_agg(flag) FROM json_array_elements_text($8::json) AS flag),
	job_key_mode := $9::text
) AS jobs`,
		values: [
			identifier,
			JSON.stringify(payload),
			spec.queueName ?? null,
			timestamp(spec.runAt),
			spec.maxAttempts ?? null,
			spec.jobKey ?? null,
			spec.priority ?? null,
			spec.flags ? JSON.stringify(spec.flags) : null,
			spec.jobKeyMode ?? 'replace'
		]
	}
}

const DEFAULT_ADD_JOBS_MAX_ATTEMPTS = 25
const PRUNE_BATCH_LIMIT = 5000

/**
 * One `add_jobs` call, returned in spec order. Graphile's join may reorder inserts, so
 * keyed rows are matched by key and unkeyed rows by content (payload text, run_at,
 * max_attempts, priority, flags); specs with equal content are interchangeable.
 * Keys must be unique within one call.
 */
export function addJobsSql(
	schema: string,
	specs: readonly AddJobsJobSpec[],
	jobKeyPreserveRunAt = false,
	select = ID_COLUMN
): SqlStatement {
	assertDistinguishable(specs)
	const quoted = quoteSchemaName(schema)
	let allKeyed = specs.length > 0
	let anyKeyed = false
	let hasFlags = false
	let uniformMeta = true
	let firstRunAt: string | null | undefined
	let firstMaxAttempts: number | undefined
	let firstPriority: number | undefined

	const serialized = new Array<Record<string, unknown>>(specs.length)
	for (let i = 0; i < specs.length; i++) {
		const spec = specs[i]!
		const runAt = timestamp(spec.runAt)
		const keyed = typeof spec.jobKey === 'string' && spec.jobKey.length > 0
		if (keyed) anyKeyed = true
		else {
			allKeyed = false
			if (spec.flags && spec.flags.length > 0) hasFlags = true
			const maxAttempts = spec.maxAttempts ?? DEFAULT_ADD_JOBS_MAX_ATTEMPTS
			const priority = spec.priority ?? 0
			if (firstMaxAttempts === undefined) {
				firstRunAt = runAt
				firstMaxAttempts = maxAttempts
				firstPriority = priority
			} else if (
				runAt !== firstRunAt ||
				maxAttempts !== firstMaxAttempts ||
				priority !== firstPriority
			) {
				uniformMeta = false
			}
		}
		serialized[i] = {
			identifier: spec.identifier,
			payload: spec.payload,
			queue_name: spec.queueName,
			run_at: runAt ?? undefined,
			max_attempts: spec.maxAttempts,
			job_key: spec.jobKey,
			priority: spec.priority,
			flags: spec.flags
		}
	}

	const values: SqlStatement['values'] = [
		JSON.stringify(serialized),
		jobKeyPreserveRunAt
	]

	if (allKeyed) {
		return {
			text: `WITH input AS (
	SELECT json_populate_record(NULL::${quoted}.job_spec, item) AS spec, ord
	FROM json_array_elements($1::json) WITH ORDINALITY AS t(item, ord)
), jobs AS (
	SELECT * FROM ${quoted}.add_jobs(ARRAY(SELECT spec FROM input ORDER BY ord), $2::boolean)
)
SELECT ${select} FROM input
JOIN jobs ON jobs.key = (input.spec).job_key
ORDER BY input.ord`,
			values
		}
	}

	const idOnly = select === ID_COLUMN
	const finalSelect = idOnly ? 'added.id::text AS id' : select
	const jobsJoin = idOnly ? '' : '\nJOIN jobs ON jobs.id = added.id'

	if (!anyKeyed && uniformMeta && !hasFlags) {
		return {
			text: `WITH input AS (
	SELECT json_populate_record(NULL::${quoted}.job_spec, item) AS spec, ord
	FROM json_array_elements($1::json) WITH ORDINALITY AS t(item, ord)
), jobs AS (
	SELECT * FROM ${quoted}.add_jobs(ARRAY(SELECT spec FROM input ORDER BY ord), $2::boolean)
), added AS (
	SELECT id, row_number() OVER (PARTITION BY fp ORDER BY id) AS rn, fp
	FROM (SELECT id, payload::text COLLATE "C" AS fp FROM jobs) AS rows
), wanted AS (
	SELECT ord, row_number() OVER (PARTITION BY fp ORDER BY ord) AS rn, fp
	FROM (SELECT ord, coalesce((spec).payload, '{}'::json)::text COLLATE "C" AS fp FROM input) AS rows
)
SELECT ${finalSelect} FROM wanted
JOIN added ON added.fp = wanted.fp AND added.rn = wanted.rn${jobsJoin}
ORDER BY wanted.ord`,
			values
		}
	}

	const jobsFp =
		uniformMeta && !hasFlags
			? 'payload::text COLLATE "C"'
			: hasFlags
				? 'jsonb_build_array(run_at, max_attempts, priority, flags)::text || payload::text COLLATE "C"'
				: 'jsonb_build_array(run_at, max_attempts, priority)::text || payload::text COLLATE "C"'
	const inputFp =
		uniformMeta && !hasFlags
			? `coalesce((spec).payload, '{}'::json)::text COLLATE "C"`
			: hasFlags
				? `jsonb_build_array(
			coalesce((spec).run_at, now()), coalesce((spec).max_attempts, ${DEFAULT_ADD_JOBS_MAX_ATTEMPTS}), coalesce((spec).priority, 0),
			(SELECT jsonb_object_agg(flag, true) FROM unnest((spec).flags) AS flag)
		)::text || coalesce((spec).payload, '{}'::json)::text COLLATE "C"`
				: `jsonb_build_array(
			coalesce((spec).run_at, now()), coalesce((spec).max_attempts, ${DEFAULT_ADD_JOBS_MAX_ATTEMPTS}), coalesce((spec).priority, 0)
		)::text || coalesce((spec).payload, '{}'::json)::text COLLATE "C"`

	return {
		text: `WITH input AS (
	SELECT json_populate_record(NULL::${quoted}.job_spec, item) AS spec, ord
	FROM json_array_elements($1::json) WITH ORDINALITY AS t(item, ord)
), jobs AS (
	SELECT * FROM ${quoted}.add_jobs(ARRAY(SELECT spec FROM input ORDER BY ord), $2::boolean)
), added AS (
	-- One equality column lets PostgreSQL hash-join; keyed rows match by key.
	SELECT id, coalesce('k' || key, 'c' || row_number() OVER (PARTITION BY key IS NULL, fp ORDER BY id) || fp) AS match
	FROM (
		SELECT id, key, ${jobsFp} AS fp
		FROM jobs
	) AS rows
), wanted AS (
	SELECT ord, coalesce('k' || key, 'c' || row_number() OVER (PARTITION BY key IS NULL, fp ORDER BY ord) || fp) AS match
	FROM (
		SELECT ord, (spec).job_key AS key, ${inputFp} AS fp
		FROM input
	) AS rows
)
SELECT ${finalSelect} FROM wanted
JOIN added ON added.match = wanted.match${jobsJoin}
ORDER BY wanted.ord`,
		values
	}
}

/** A job spec that may carry an idempotency key; `idempotencyTtl` is in milliseconds. */
export type IdempotentJobSpec = Omit<AddJobsJobSpec, 'jobKeyMode'> &
	Pick<TaskSpec, 'jobKeyMode'> & {
		idempotencyKey?: string
		idempotencyTtl?: number
	}

export const IDEMPOTENCY_KEYS_TABLE = 'bgw_idempotency_keys'
const ADD_JOBS_FUNCTION = 'bgw_add_jobs'

/**
 * Enqueue specs in order through `migrate()`'s wrapper around `add_job`. A key claimed
 * within its TTL returns the job id recorded for it and enqueues nothing.
 */
export function addIdempotentJobsSql(
	schema: string,
	specs: readonly IdempotentJobSpec[]
): SqlStatement {
	return {
		text: `SELECT jobs.id::text AS id, jobs.deduplicated FROM ${quoteSchemaName(schema)}.${ADD_JOBS_FUNCTION}($1::json) AS jobs ORDER BY jobs.ord`,
		values: [
			JSON.stringify(
				specs.map((spec) => ({
					identifier: spec.identifier,
					payload: spec.payload,
					queue_name: spec.queueName,
					run_at: timestamp(spec.runAt) ?? undefined,
					max_attempts: spec.maxAttempts,
					job_key: spec.jobKey,
					job_key_mode: spec.jobKeyMode,
					priority: spec.priority,
					flags: spec.flags,
					idempotency_key: spec.idempotencyKey,
					idempotency_ttl: spec.idempotencyTtl
				}))
			)
		]
	}
}

/**
 * Creates the idempotency table and its enqueue function. Expired keys are reclaimed on
 * conflict here and deleted by worker maintenance. Must run after Graphile's own
 * migration. A key row is claimed with INSERT ... ON CONFLICT, which waits for a concurrent
 * claimer to commit, so concurrent producers create one job. The job id is written in a
 * later statement, which is why this is a function and not one prepared statement.
 */
export function idempotencyTablesSql(schema: string): string {
	const quoted = quoteSchemaName(schema)
	const table = `${quoted}.${IDEMPOTENCY_KEYS_TABLE}`
	return `CREATE TABLE IF NOT EXISTS ${table} (
	queue text NOT NULL,
	key text NOT NULL,
	job_id bigint,
	expires_at timestamptz NOT NULL,
	PRIMARY KEY (queue, key)
);
CREATE INDEX IF NOT EXISTS ${IDEMPOTENCY_KEYS_TABLE}_expires_at ON ${table} (expires_at);
CREATE OR REPLACE FUNCTION ${quoted}.${ADD_JOBS_FUNCTION}(specs json)
RETURNS TABLE (ord bigint, id bigint, deduplicated boolean)
LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
	item record;
	job_id_ bigint;
BEGIN
	FOR item IN
		SELECT t.value AS spec, t.n FROM json_array_elements(specs) WITH ORDINALITY AS t(value, n) ORDER BY t.n
	LOOP
		ord := item.n;
		deduplicated := false;
		job_id_ := NULL;
		IF item.spec->>'idempotency_key' IS NOT NULL THEN
			-- An unexpired key keeps its job id; an expired one is reclaimed.
			INSERT INTO ${table} AS k (queue, key, expires_at)
			VALUES (
				item.spec->>'identifier', item.spec->>'idempotency_key',
				now() + (item.spec->>'idempotency_ttl')::float8 * interval '1 millisecond'
			)
			ON CONFLICT (queue, key) DO UPDATE SET
				job_id = CASE WHEN k.expires_at > now() THEN k.job_id END,
				expires_at = CASE WHEN k.expires_at > now() THEN k.expires_at ELSE excluded.expires_at END
			RETURNING k.job_id INTO job_id_;
		END IF;
		IF job_id_ IS NOT NULL THEN
			deduplicated := true;
		ELSE
			-- A keyed add_job returns no id when a worker locks its job mid-upsert; a rerun frees the key.
			FOR rerun_ IN 0..${JOB_KEY_RACE_RERUNS} LOOP
				SELECT jobs.id INTO job_id_ FROM ${quoted}.add_job(
					identifier := item.spec->>'identifier',
					payload := item.spec->'payload',
					queue_name := item.spec->>'queue_name',
					run_at := (item.spec->>'run_at')::timestamptz,
					max_attempts := (item.spec->>'max_attempts')::int,
					job_key := item.spec->>'job_key',
					priority := (item.spec->>'priority')::int,
					flags := (SELECT array_agg(flag) FROM json_array_elements_text(item.spec->'flags') AS flag),
					job_key_mode := coalesce(item.spec->>'job_key_mode', 'replace')
				) AS jobs;
				EXIT WHEN job_id_ IS NOT NULL OR item.spec->>'job_key' IS NULL;
			END LOOP;
			IF item.spec->>'idempotency_key' IS NOT NULL THEN
				UPDATE ${table} SET job_id = job_id_
				WHERE queue = item.spec->>'identifier' AND key = item.spec->>'idempotency_key';
			END IF;
		END IF;
		id := job_id_;
		RETURN NEXT;
	END LOOP;
END
$fn$;`
}

/** Unkeyed specs that match by content must also agree on task and lane. */
function assertDistinguishable(specs: readonly AddJobsJobSpec[]): void {
	let firstIdentifier: string | undefined
	let firstQueueName: string | null | undefined
	let mixedTarget = false
	for (let i = 0; i < specs.length; i++) {
		const spec = specs[i]!
		if (spec.jobKey) continue
		const queueName = spec.queueName ?? null
		if (firstIdentifier === undefined) {
			firstIdentifier = spec.identifier
			firstQueueName = queueName
		} else if (
			spec.identifier !== firstIdentifier ||
			queueName !== firstQueueName
		) {
			mixedTarget = true
			break
		}
	}
	if (!mixedTarget) return
	const seen = new Map<string, string>()
	for (const spec of specs) {
		if (spec.jobKey) continue
		const content = JSON.stringify([
			spec.payload,
			timestamp(spec.runAt),
			spec.maxAttempts,
			spec.priority,
			spec.flags
		])
		const target = JSON.stringify([spec.identifier, spec.queueName ?? null])
		if ((seen.get(content) ?? target) !== target)
			throw new Error(
				'addJobs cannot match identical unkeyed specs that differ only by identifier or queueName; enqueue them separately'
			)
		seen.set(content, target)
	}
}

export async function pruneIdempotencyKeys(
	client: Pick<PoolClient, 'query'>,
	schema: string
): Promise<void> {
	const table = `${quoteSchemaName(schema)}.${IDEMPOTENCY_KEYS_TABLE}`
	// SKIP LOCKED keeps the sweep from waiting on producers claiming a key; LIMIT bounds lock duration.
	await client.query(
		`DELETE FROM ${table} WHERE (queue, key) IN (
	SELECT queue, key FROM ${table} WHERE expires_at <= now() FOR UPDATE SKIP LOCKED LIMIT ${PRUNE_BATCH_LIMIT}
)`
	)
}
