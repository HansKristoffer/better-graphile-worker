import type z from 'zod'
import type { ZodParserSchema, ZodSchemaLike } from './queue.js'
import {
	cloneJsonValue,
	safeParseSchema,
	type JsonValue
} from './validation.js'

/** Progress of the running job, persisted in its PostgreSQL row. */
export type JobProgress<TValue = JsonValue, TInput = TValue> = {
	/** The latest value set in this run, or the value persisted by an earlier attempt. */
	get(): TValue | undefined
	/** Validate and keep a value; writes are throttled and coalesced. */
	set(value: TInput): Promise<void>
	/** Persist the latest value now. */
	flush(): Promise<void>
}

type ProgressTypes<P, S = Exclude<P, undefined>> = [S] extends [never]
	? [JsonValue, JsonValue]
	: ZodSchemaLike extends S
		? [JsonValue, JsonValue]
		: z.ZodType extends S
			? [JsonValue, JsonValue]
			: S extends ZodSchemaLike
				? [S['_zod']['output'], S['_zod']['input']]
				: [JsonValue, JsonValue]
/** Progress for a queue's optional `progressSchema`; untyped queues use JSON values. */
export type ProgressOf<P> = JobProgress<
	ProgressTypes<P>[0],
	ProgressTypes<P>[1]
>
export type ProgressValueOf<P> = ProgressTypes<P>[0]

/** `getJobProgress` result; progress is undefined until the job sets it. */
export type JobProgressSnapshot<T = unknown> = { progress: T | undefined }

/** The interval between persisted writes; `flush()` writes immediately. */
const PROGRESS_WRITE_INTERVAL_MS = 1000

export type ProgressRunner = JobProgress<unknown, unknown> & {
	/** Stop accepting values, optionally persist the latest one, and await writes. */
	close(persist: boolean): Promise<void>
	/** Sync fast-path for callers: returns undefined if nothing was written or pending. */
	closeFast(persist: boolean): Promise<void> | undefined
}

/**
 * The first value is written at once; later values within the interval coalesce into one
 * trailing write. A failed write rejects the next `set` or `flush` and is retried.
 */
export function createProgressRunner(options: {
	write: (value: unknown) => Promise<void>
	initial: unknown
	schema?: ZodParserSchema | undefined
}): ProgressRunner {
	let value = options.initial
	let dirty = false
	let queued = false
	let closed = false
	let lastWrite = Number.NEGATIVE_INFINITY
	let timer: ReturnType<typeof setTimeout> | undefined
	let writes: Promise<void> | undefined
	let failure: { error: unknown } | undefined

	function write(): Promise<void> {
		clearTimeout(timer)
		timer = undefined
		if (!dirty || queued) return writes ?? Promise.resolve()
		queued = true
		lastWrite = Date.now()
		const run = async () => {
			queued = false
			if (!dirty) return
			dirty = false
			await options.write(value)
		}
		writes = (writes ? writes.then(run) : run()).catch((error: unknown) => {
			failure = { error }
			dirty = true
		})
		return writes
	}
	function rethrow() {
		if (!failure) return
		const { error } = failure
		failure = undefined
		throw error
	}
	function assertOpen() {
		if (closed) throw new Error('ctx.progress was used after the job finished')
	}

	async function closeAsync(persist: boolean): Promise<void> {
		closed = true
		if (persist) await write()
		clearTimeout(timer)
		timer = undefined
		if (writes) await writes
		rethrow()
	}

	return {
		get: () => value,
		async set(input) {
			assertOpen()
			rethrow()
			let next: unknown
			if (options.schema) {
				const parsed = safeParseSchema(options.schema, input)
				const resolved = parsed instanceof Promise ? await parsed : parsed
				if (!resolved.success) throw resolved.error
				next = resolved.data
			} else {
				next = input
			}
			const cloned = cloneJsonValue(next)
			assertOpen()
			value = cloned
			dirty = true
			if (timer) return
			const wait = lastWrite + PROGRESS_WRITE_INTERVAL_MS - Date.now()
			if (wait <= 0) void write()
			else {
				timer = setTimeout(write, wait)
				timer.unref?.()
			}
		},
		async flush() {
			assertOpen()
			await write()
			rethrow()
		},
		close: closeAsync,
		closeFast(persist) {
			if (!dirty && !queued && !timer && !writes && !failure) {
				closed = true
				return undefined
			}
			return closeAsync(persist)
		}
	}
}
