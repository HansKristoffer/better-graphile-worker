import type { AnyQueueContract, ZodParserSchema } from './queue.js'
import {
	ChildJobFailedError,
	JobValidationError,
	WaitTimeoutError
} from './errors.js'
import { isPlainObject } from './payload.js'
import { quoteSchemaName } from './schema-name.js'
import {
	cloneJsonValue,
	safeParseSchema,
	type JsonValue
} from './validation.js'

export type WaitOptions = {
	/**
	 * Milliseconds, counted from the first time this wait enqueued its children. Past it,
	 * the wait throws `WaitTimeoutError` if children are still unfinished.
	 */
	timeout?: number
}

/** One child's final state, in input order. `id` is the child's job id. */
export type WaitResult<T> =
	| { ok: true; id: string; output: T }
	| { ok: false; id: string; error: ChildJobFailedError }

/** A child's final state as reported by its worker; `output` is absent for undefined. */
export type ChildReport =
	| { ok: true; output?: JsonValue }
	| { ok: false; error: { name: string; message: string } }

/** Checkpointed under the wait id: every child's report, or the ones still pending. */
export type WaitCheckpoint =
	| (ChildReport & { id: string })[]
	| { timedOut: string[] }

export const WAIT_GROUPS_TABLE = 'bgw_wait_groups'
export const WAITS_TABLE = 'bgw_waits'

/**
 * A group is one wait of one parent run; `remaining` counts its unreported children.
 * Both the parent's suspend and every child's report lock the group row, so a wakeup
 * cannot fall between them. The wait deletes its group once it checkpoints the results.
 */
export function waitTablesSql(schema: string): string {
	const quoted = quoteSchemaName(schema)
	return `CREATE TABLE IF NOT EXISTS ${quoted}.${WAIT_GROUPS_TABLE} (
	parent_job_id bigint NOT NULL,
	wait_id text NOT NULL,
	remaining integer NOT NULL CHECK (remaining >= 0),
	deadline timestamptz,
	created_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (parent_job_id, wait_id)
);
CREATE TABLE IF NOT EXISTS ${quoted}.${WAITS_TABLE} (
	parent_job_id bigint NOT NULL,
	wait_id text NOT NULL,
	idx integer NOT NULL,
	child_job_id bigint NOT NULL,
	result jsonb,
	finished_at timestamptz,
	PRIMARY KEY (parent_job_id, wait_id, idx),
	FOREIGN KEY (parent_job_id, wait_id) REFERENCES ${quoted}.${WAIT_GROUPS_TABLE} ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS ${WAITS_TABLE}_pending ON ${quoted}.${WAITS_TABLE} (child_job_id) WHERE result IS NULL;
CREATE INDEX IF NOT EXISTS ${WAIT_GROUPS_TABLE}_ready ON ${quoted}.${WAIT_GROUPS_TABLE} (parent_job_id) WHERE remaining = 0;`
}

/** Validated on both sides, like inputs: by the child's worker and by the parent. */
async function parseOutput(queue: AnyQueueContract, value: unknown) {
	if (!queue.outputSchema) return undefined
	const parsed = safeParseSchema(queue.outputSchema as ZodParserSchema, value)
	const resolved = parsed instanceof Promise ? await parsed : parsed
	if (!resolved.success)
		throw new JobValidationError(
			queue.name,
			resolved.error!.issues.map((issue) => ({
				path: [...issue.path],
				message: issue.message
			})),
			'output'
		)
	return resolved.data
}

/** Validate a handler's return value against `outputSchema` and keep its JSON input. */
export async function encodeQueueOutput(
	queue: AnyQueueContract,
	value: unknown
): Promise<JsonValue | undefined> {
	if (!queue.outputSchema) return undefined
	await parseOutput(queue, value)
	return cloneJsonValue(value, true) as JsonValue | undefined
}

/** Results in input order; a stored timeout throws again so replays stay deterministic. */
export async function decodeWaitCheckpoint(
	waitId: string,
	queue: AnyQueueContract,
	stored: unknown
): Promise<WaitResult<unknown>[]> {
	if (isPlainObject(stored) && Array.isArray(stored.timedOut))
		throw new WaitTimeoutError(waitId, stored.timedOut.map(String))
	if (!Array.isArray(stored))
		throw new TypeError(`Checkpoint "${waitId}" does not hold wait results`)
	return Promise.all(
		stored.map(async (report: ChildReport & { id: string }) => {
			if (!report.ok)
				return {
					ok: false as const,
					id: report.id,
					error: new ChildJobFailedError(report.id, queue.name, report.error)
				}
			const output = await parseOutput(queue, report.output)
			return { ok: true as const, id: report.id, output }
		})
	)
}
