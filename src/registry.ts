import { assertUniqueQueueNames } from './define-queues.js'
import type {
	AnyQueueContract,
	JobContext,
	InlineJobContext,
	QueueFailureHandler,
	QueueHandlers
} from './queue.js'
import { UnknownQueueError } from './errors.js'
import { assertInteger, parseDuration } from './validation.js'

/** Internal handler erasure; public APIs retain their registry-specific signatures. */
export type NormalizedQueue = AnyQueueContract & {
	processFn: (payload: unknown, ctx: JobContext) => unknown
	initFn?: (ctx: JobContext) => Promise<readonly unknown[]> | readonly unknown[]
	onPermanentFailure?: QueueFailureHandler<unknown> | undefined
	/** `retryDelay` in milliseconds, one entry per retry; the last repeats. */
	retryDelays?: readonly number[] | undefined
}

/** The wait before the retry that follows `attempt`, from a queue's `retryDelays`. */
export function retryDelayAfter(
	delays: readonly number[] | undefined,
	attempt: number
): number | undefined {
	if (!delays?.length) return undefined
	return delays[Math.min(attempt, delays.length) - 1]
}

/** Single erasure boundary for inline definitions and shared contracts. */
export function normalizeWorkerQueues<T extends readonly AnyQueueContract[]>(
	queues: T,
	handlers?: QueueHandlers<T>
): NormalizedQueue[] {
	assertUniqueQueueNames(queues)
	if (handlers !== undefined && (!handlers || typeof handlers !== 'object'))
		throw new TypeError('A handlers registry must be an object')
	if (handlers !== undefined && queues.some((queue) => 'processFn' in queue))
		throw new TypeError(
			'Use inline processFn definitions or a handlers registry, not both'
		)
	const registered = new Set<AnyQueueContract>(queues)
	const available = queues.map((queue) => queue.name)
	function queueName(queue: AnyQueueContract): string {
		if (!registered.has(queue))
			throw new UnknownQueueError(queue.name, available)
		return queue.name
	}
	function referenceContext(ctx: JobContext): InlineJobContext {
		return {
			...ctx,
			createJob: (queue, ...[data, options]) =>
				ctx.createJob(queueName(queue), data, options),
			createJobs: (queue, data, options) =>
				ctx.createJobs(queueName(queue), data, options)
		}
	}
	return queues.map((queue) => {
		const configured =
			handlers === undefined
				? queue
				: Object.hasOwn(handlers, queue.name)
					? (handlers as Record<string, unknown>)[queue.name]
					: undefined
		const value =
			typeof configured === 'function' ? { processFn: configured } : configured
		if (
			!value ||
			typeof value !== 'object' ||
			!('processFn' in value) ||
			typeof value.processFn !== 'function'
		)
			throw new TypeError(`Queue "${queue.name}" requires a processFn`)
		if (queue.timeout !== undefined && queue.timeout !== false)
			assertInteger(
				queue.timeout,
				`Queue "${queue.name}" timeout`,
				1,
				2147483647
			)
		if (queue.cron === undefined && !queue.inputSchema)
			throw new TypeError(
				`Queue "${queue.name}" requires an inputSchema or cron schedule`
			)
		if (
			queue.cron !== undefined &&
			queue.inputSchema &&
			(!('initFn' in value) || typeof value.initFn !== 'function')
		)
			throw new TypeError(`Cron-init queue "${queue.name}" requires an initFn`)
		if (
			(queue.cron === undefined || !queue.inputSchema) &&
			'initFn' in value &&
			value.initFn !== undefined
		)
			throw new TypeError(
				`initFn requires a cron schedule and inputSchema for "${queue.name}"`
			)
		if (queue.spread !== undefined) {
			if (queue.cron === undefined || !queue.inputSchema)
				throw new TypeError(
					`spread requires a cron schedule and inputSchema for "${queue.name}"`
				)
			parseDuration(queue.spread, `Queue "${queue.name}" spread`)
		}
		const onPermanentFailure =
			'onPermanentFailure' in value ? value.onPermanentFailure : undefined
		if (
			onPermanentFailure !== undefined &&
			typeof onPermanentFailure !== 'function'
		)
			throw new TypeError(
				`onPermanentFailure for "${queue.name}" must be a function`
			)
		const retryDelays =
			queue.retryDelay === undefined
				? undefined
				: (Array.isArray(queue.retryDelay)
						? queue.retryDelay
						: [queue.retryDelay]
					).map((delay) =>
						parseDuration(delay, `Queue "${queue.name}" retryDelay`)
					)
		if (retryDelays?.length === 0)
			throw new TypeError(`Queue "${queue.name}" retryDelay must not be empty`)
		const processFn = value.processFn as (
			payload: unknown,
			ctx: JobContext | InlineJobContext
		) => unknown
		const initFn = ('initFn' in value ? value.initFn : undefined) as
			| ((
					ctx: JobContext | InlineJobContext
			  ) => Promise<readonly unknown[]> | readonly unknown[])
			| undefined
		return {
			...queue,
			...(onPermanentFailure
				? {
						onPermanentFailure:
							onPermanentFailure as QueueFailureHandler<unknown>
					}
				: {}),
			...(retryDelays ? { retryDelays } : {}),
			processFn:
				handlers === undefined
					? (payload, ctx) => processFn(payload, referenceContext(ctx))
					: processFn,
			...(initFn
				? {
						initFn:
							handlers === undefined
								? (ctx: JobContext) => initFn(referenceContext(ctx))
								: initFn
					}
				: {})
		}
	})
}
